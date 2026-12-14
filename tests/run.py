"""Проверки отдельных процессов и UDP-обмена через loopback."""

from contextlib import ExitStack
from pathlib import Path
import os
import signal
import socket
import subprocess
import sys
import tempfile
import time

from check_log import verify


def bound_socket():
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind(('127.0.0.1', 0))
    return sock


def stop(proc):
    if proc.poll() is None:
        proc.kill()
        proc.wait(timeout=3)


class Session:
    def __init__(self, stack, build, directory, config, server_output=None, admin=False):
        self.stack, self.build, self.directory = stack, build, directory
        self.config = config
        path = directory / 'input.conf'
        path.write_text(config)
        with bound_socket() as sock, bound_socket() as control:
            self.address = sock.getsockname()
            self.control = control.getsockname() if admin else None
        extra = (str(self.control[1]),) if admin else ()
        self.server = self.start('server', 'server', self.address, path, server_output, extra)

    def start(self, role, name, address, argument=None, output_fd=None, extra=()):
        output = self.directory / f'{name}.out'
        errors = self.directory / f'{name}.err'
        with output.open('wb') as stdout, errors.open('wb') as stderr:
            command = [str(self.build / f'crossroad_{role}'), address[0], str(address[1])]
            if argument is not None:
                command.append(str(argument))
            command.extend(extra)
            proc = subprocess.Popen(command,
                                    stdout=stdout if output_fd is None else output_fd,
                                    stderr=stderr)
        self.stack.callback(stop, proc)
        return proc, output, errors

    def client(self, name, stream, address=None):
        return self.start('client', name, address or self.address, stream)

    def check_log(self):
        return verify(finish(self.server, 0), self.config)


def finish(job, expected):
    proc, output, errors = job
    code = proc.wait(timeout=6)
    stdout, stderr = output.read_text(), errors.read_text()
    assert code == expected, (output.name, code, stderr, stdout[-1000:])
    assert not any(word in stderr for word in ('Sanitizer', 'runtime error:')), stderr
    return stdout


def events(text):
    return [line for line in text.splitlines() if line.startswith('EVENT ')]


def scenarios(stack, build, directory):
    config = '''ticks 220
tick_ms 10
strategy fixed
min_green 2
max_green 4
clearance 1
stream A car north straight 3 2 1000
stream P pedestrian east walk 3 1 1000
stream Z car west right 3 1 0
phase cars A
phase pedestrians P
phase idle Z
'''
    session = Session(stack, build, directory, config)
    unknown = session.client('unknown', 'missing')
    finish(unknown, 2)
    assert 'неизвестное направление' in unknown[2].read_text()
    clients = {name: session.client(name, name) for name in ('A', 'P', 'Z')}
    result = session.check_log()
    assert result['arrived'] > 2 and result['passed'] > 0, result
    for name, job in clients.items():
        out = finish(job, 0)
        assert 'STOP причина=1 сигнал=0' in out
        assert f'Регистрация: поток={name}' in out
        if name != 'Z':
            events = [line for line in out.splitlines() if line.startswith('Прибытие:')]
            assert events and all(line.startswith(f'Прибытие: поток={name} ') for line in events)
        else:
            assert 'Прибытие:' not in out


def requests(stack, build, directory):
    config = '''ticks 200
target 1
tick_ms 10
strategy fixed
min_green 2
max_green 60
stream A car north straight 2 50 1000
phase cars A
'''
    session = Session(stack, build, directory, config)
    with bound_socket() as relay, bound_socket() as stranger:
        relay.settimeout(0.05)
        client = session.client('client', 'A', relay.getsockname())
        first, dropped, repeated = None, None, 0
        busy = None
        client_address = None
        delivered = False
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            if client[0].poll() is not None:
                break
            try:
                data, address = relay.recvfrom(1024)
            except socket.timeout:
                continue
            if address == session.address:
                assert client_address is not None
                if data.startswith(b'CR1 RESULT '):
                    if dropped is None:
                        dropped = data
                        fields = first.split()
                        fields[5] = b'0' if fields[5] == b'1' else b'1'
                        relay.sendto(b' '.join(fields), session.address)
                        fields[4] = b'2'
                        stranger.sendto(b' '.join(fields), session.address)
                        fields[4] = b'3'
                        relay.sendto(b' '.join(fields), session.address)
                        continue
                    assert data == dropped and repeated >= 2, (data, dropped, repeated)
                    relay.sendto(data, client_address)
                    delivered = True
                    continue
                relay.sendto(data, client_address)
                if busy is None and data.startswith(b'CR1 WELCOME '):
                    busy = session.client('busy', 'A')
            else:
                client_address = address
                if data.startswith(b'CR1 ARRIVE '):
                    if delivered:
                        continue
                    if first is None:
                        first = data
                    assert data == first, (data, first)
                    repeated += 1
                relay.sendto(data, session.address)
        else:
            raise AssertionError('Нет ответа на повторный ARRIVE')
        assert dropped is not None and repeated >= 2 and delivered
        assert busy is not None
        finish(busy, 2)
        assert 'направление уже занято' in busy[2].read_text()
        result = session.check_log()
        assert result['arrived'] == result['passed'] == 1, result
        out = finish(client, 0)
        assert out.count('Прибытие: поток=A ') == 1 and 'STOP причина=2 сигнал=0' in out


def register(peer, address, nonce=1):
    deadline = time.monotonic() + 4
    peer.settimeout(0.1)
    while time.monotonic() < deadline:
        peer.sendto(f'CR1 HELLO {nonce} A'.encode(), address)
        try:
            data, source = peer.recvfrom(1024)
        except socket.timeout:
            continue
        assert source == address and data.startswith(f'CR1 WELCOME {nonce} '.encode()), data
        return tuple(map(int, data.split()[3:5]))
    raise AssertionError('Нет WELCOME')


def boundaries(stack, build, directory):
    config = '''tick_ms 1000
delay_ms 15
ticks 0
target 0
stream A car north straight 2 1 0
phase cars A
'''
    display = directory / 'display'
    display.mkdir()
    session = Session(stack, build, display, config)
    with bound_socket() as peer:
        register(peer, session.address)
        # После WELCOME не отправляем трафик. Записи должны идти по delay_ms.
        observation_end = time.monotonic() + 0.25
        while True:
            remaining = observation_end - time.monotonic()
            if remaining <= 0:
                break
            peer.settimeout(remaining)
            try:
                peer.recvfrom(1024)
            except socket.timeout:
                break
        observed = session.server[1].read_text().count('Состояние:')
        assert observed >= 3, observed
    session.server[0].terminate()
    assert verify(finish(session.server, 143), config)['arrived'] == 0

    flood = directory / 'flood'
    flood.mkdir()
    config = config.replace('tick_ms 1000', 'tick_ms 20').replace('ticks 0', 'ticks 15')
    session = Session(stack, build, flood, config)
    with bound_socket() as peer:
        register(peer, session.address)
        deadline = time.monotonic() + 2
        sent = 0
        while time.monotonic() < deadline and session.server[0].poll() is None:
            for _ in range(32):
                peer.sendto(b'CR1 INVALID', session.address)
                sent += 1
        assert sent > 32 and session.server[0].poll() == 0, sent
    assert session.check_log()['arrived'] == 0

    broken = directory / 'broken'
    broken.mkdir()
    reader, writer = os.pipe()
    with os.fdopen(reader, 'rb') as read_end, os.fdopen(writer, 'wb') as output:
        session = Session(stack, build, broken, config, server_output=output)
        with bound_socket() as peer:
            register(peer, session.address)
        read_end.close()
        finish(session.server, 1)
        assert 'Ошибка записи журнала в stdout' in session.server[2].read_text()
        assert os.get_blocking(output.fileno())


def observer_case(stack, build, directory, faults):
    config = '''ticks 65
tick_ms 20
strategy fixed
min_green 2
max_green 4
stream A car north straight 3 2 1000
phase cars A
'''
    session = Session(stack, build, directory, config)
    with bound_socket() as relay:
        relay.settimeout(0.05)
        view = session.start('observer', 'observer', relay.getsockname())
        watcher = None
        initial = {}
        requests_seen = set()
        initial_sent = retried = lost_event = False
        worker = None
        deadline = time.monotonic() + 8
        while time.monotonic() < deadline:
            output = view[1].read_text()
            if worker is None and 'SNAP_END 0\n' in output:
                worker = session.client('worker', 'A')
            if view[0].poll() is not None:
                break
            try:
                data, address = relay.recvfrom(1024)
            except socket.timeout:
                continue
            if address != session.address:
                watcher = address
                fields = data.split()
                kind = fields[1]
                if kind in (b'WATCH_KEEP', b'WATCH_BYE', b'STOP_ACK'):
                    relay.sendto(data, session.address)
                    continue
                assert kind == b'WATCH', data
                number = int(fields[3])
                requests_seen.add(number)
                if faults and number == 1 and initial_sent and not retried:
                    assert 'SNAP_BEGIN' not in output
                    retried = True
                if faults and number > 1:
                    relay.sendto(initial[0], watcher)
                relay.sendto(data, session.address)
                continue
            assert watcher is not None
            fields = data.split(maxsplit=9)
            if faults and fields[1] == b'SNAP' and fields[5] == b'1' and not initial_sent:
                part, count = map(int, fields[7:9])
                initial[part] = data
                if len(initial) == count:
                    for i in range(count - 1, 0, -1):
                        relay.sendto(initial[i], watcher)
                    relay.sendto(initial[count - 1], watcher)
                    initial_sent = True
                continue
            if faults and fields[1] == b'EVENT' and fields[4] == b'4':
                lost_event = True
                continue
            relay.sendto(data, watcher)
        else:
            raise AssertionError((view[2].read_text(), view[1].read_text()[-2000:]))
        assert worker is not None
        output = finish(view, 0)
        server_output = finish(session.server, 0)
        assert 'STOP причина=1 сигнал=0' in finish(worker, 0)

    assert 'META TIMING 20' in output and 'META STREAM 0 A' in output
    assert 'META PHASE 0 cars 1' in output and 'STATE 0 0 0 0 0 0' in output
    assert 'FLOW 0 0 0 0 0 0 0 0 0 0 0' in output
    assert events(output) and events(output)[-1] == events(server_output)[-1]
    if not faults:
        assert events(output) == events(server_output)
        assert verify(output, config)['passed'] > 0
        return

    assert retried and lost_event and requests_seen == {1, 2}, requests_seen
    assert output.count('SNAP_BEGIN ') == output.count('SNAP_END ') == 2
    assert '\nСинхронизация: пропуск после события=3\n' in output
    received = set(events(output))
    sequence = 0
    for line in output.splitlines():
        if line.startswith('SNAP_END '):
            sequence = int(line.split()[1])
        elif line.startswith('EVENT '):
            assert int(line.split()[1]) == sequence + 1, line
            sequence += 1
    assert received <= set(events(server_output))


def observer(stack, build, directory):
    for faults in (False, True):
        path = directory / str(faults)
        path.mkdir()
        observer_case(stack, build, path, faults)


def wait_output(job, predicate):
    deadline = time.monotonic() + 4
    while time.monotonic() < deadline:
        output = job[1].read_text(errors='replace')
        if predicate(output):
            return output
        assert job[0].poll() is None, (job[2].read_text(), output[-1000:])
        time.sleep(0.01)
    raise AssertionError((job[2].read_text(), output[-1000:]))


def simultaneous_observers(stack, build, directory, config):
    session = Session(stack, build, directory, config)
    first = session.start('observer', 'first', session.address)
    wait_output(first, lambda text: 'SNAP_END 0\n' in text)
    worker = session.client('worker', 'A')
    wait_output(first, lambda text: 'Выход:' in text)
    second = session.start('observer', 'second', session.address)
    second_output = wait_output(second, lambda text: len(events(text)) >= 3)
    assert 'SNAP_BEGIN 0 ' not in second_output
    second[0].terminate()
    second_output = finish(second, 143)
    last_seen = int(events(second_output)[-1].split()[1])
    wait_output(first, lambda text: len(events(text)) > last_seen)

    third = session.start('observer', 'returned', session.address)
    third_output = wait_output(third, lambda text: len(events(text)) >= 3)
    snapshot = next(line for line in third_output.splitlines() if line.startswith('SNAP_BEGIN '))
    assert int(snapshot.split()[1]) > last_seen, snapshot
    session.server[0].terminate()
    server_output = finish(session.server, 143)
    full_output = finish(first, 143)
    assert events(full_output) == events(server_output)
    assert verify(full_output, config)['passed'] > 0
    assert events(finish(third, 143))[-1] == events(full_output)[-1]
    assert 'STOP причина=3' in finish(worker, 143)


def watched(peer, server, nonce, request=1):
    peer.sendto(f'CR1 WATCH {nonce} {request}'.encode(), server)
    deadline = time.monotonic() + 0.1
    while time.monotonic() < deadline:
        peer.settimeout(max(0.001, deadline - time.monotonic()))
        try:
            data, address = peer.recvfrom(1024)
        except socket.timeout:
            return None
        assert address == server
        fields = data.split(maxsplit=9)
        if fields[1] == b'SNAP' and int(fields[2]) == nonce and int(fields[5]) == request:
            return int(fields[3])
        if fields[1] == b'REJECT' and int(fields[2]) == nonce:
            assert fields[3] == b'3', data
            return 0
    return None


def subscription_limit(stack, build, directory, config):
    session = Session(stack, build, directory, config)
    peers = [(stack.enter_context(bound_socket()), n) for n in range(1, 9)]
    with bound_socket() as extra, bound_socket() as returned:
        deadline = time.monotonic() + 4
        epoch = None
        while epoch is None and time.monotonic() < deadline:
            epoch = watched(peers[0][0], session.address, peers[0][1])
        assert epoch
        for peer, nonce in peers[1:]:
            assert watched(peer, session.address, nonce) == epoch
        worker = session.client('worker', 'A')
        assert watched(extra, session.address, 9) == 0

        # Чужой адрес и эпоха предыдущего запуска не подходят для WATCH_BYE.
        extra.sendto(f'CR1 WATCH_BYE 1 {epoch}'.encode(), session.address)
        peers[0][0].sendto(f'CR1 WATCH_BYE 1 {epoch + 1}'.encode(), session.address)
        assert watched(extra, session.address, 9) == 0
        peers[0][0].sendto(f'CR1 WATCH_BYE 1 {epoch}'.encode(), session.address)
        deadline = time.monotonic() + 0.5
        while time.monotonic() < deadline:
            if watched(extra, session.address, 9) == epoch:
                break
        else:
            raise AssertionError('WATCH_BYE не освободил место')

        vanished, nonce = peers[1]
        assert vanished.getsockname()[1] != returned.getsockname()[1]
        vanished.sendto(f'CR1 WATCH_KEEP {nonce} {epoch}'.encode(), session.address)
        assert watched(returned, session.address, 10) == 0
        vanished.close()
        survivors = [*peers[2:], (extra, 9)]
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            for peer, nonce in survivors:
                peer.sendto(f'CR1 WATCH_KEEP {nonce} {epoch}'.encode(), session.address)
            if watched(returned, session.address, 10) == epoch:
                break
            time.sleep(0.05)
        else:
            raise AssertionError('Место пропавшего наблюдателя не освободилось')
        assert watched(extra, session.address, 9, request=2) == epoch
        assert watched(peers[2][0], session.address, 3, request=2) == epoch
    session.server[0].terminate()
    assert verify(finish(session.server, 143), config)['passed'] > 0
    assert 'STOP причина=3' in finish(worker, 143)


def observers(stack, build, directory):
    config = '''ticks 0
target 0
tick_ms 20
strategy fixed
min_green 2
max_green 4
stream A car north straight 3 2 1000
phase cars A
'''
    for check in (simultaneous_observers, subscription_limit):
        path = directory / check.__name__
        path.mkdir()
        check(stack, build, path, config)


def ctl(session, *command, status=0):
    result = subprocess.run([str(session.build / 'crossroad_ctl'), str(session.control[1]),
                             *command], capture_output=True, text=True, timeout=3)
    assert result.returncode == status, (command, result.stdout, result.stderr)
    return result.stdout, result.stderr


def control(stack, build, directory):
    config = '''ticks 0
target 0
tick_ms 20
strategy fixed
min_green 2
max_green 130
stream A car north straight 3 100 1000
stream B car east right 2 1 0
phase cars A
phase idle B
'''
    session = Session(stack, build, directory, config, admin=True)
    other = session.client('other', 'B')
    with bound_socket() as worker, bound_socket() as console:
        epoch, old = register(worker, session.address)
        worker.settimeout(0.5)
        console.settimeout(0.5)

        def exchange(peer, address, request):
            peer.sendto(request, address)
            answer, source = peer.recvfrom(1024)
            assert source == address
            return answer

        for i in (1, 2):
            reply = exchange(worker, session.address, f'CR1 ARRIVE {epoch} {old} {i} 0'.encode())
            assert reply == f'CR1 RESULT {epoch} {old} {i} 1'.encode(), reply
        assert 'A=active B=active' in ctl(session, 'list')[0]

        off = b'CR1 CTL 100 off A'
        applied = exchange(console, session.control, off)
        assert applied.startswith(b'CR1 CTL_RESULT 100 0 '), applied
        assert worker.recvfrom(1024)[0] == f'CR1 KICK {epoch} {old}'.encode()
        assert exchange(worker, session.address, b'CR1 HELLO 2 A') == b'CR1 REJECT 2 4'
        assert 'A=off' in ctl(session, 'list')[0]
        ctl(session, 'off', 'B')
        assert 'Клиент отключён сервером' in finish(other, 0)
        assert 'Неизвестное направление' in ctl(session, 'off', 'bad', status=1)[1]

        before = session.start('observer', 'before', session.address)
        snapshot = wait_output(before, lambda text: 'SNAP_END ' in text)
        assert 'FLOW 0 1 2 1 ' in snapshot, snapshot
        listing = ctl(session, 'list')[0]
        identifier, = listing.split('| observers')[1].split()
        ctl(session, 'unwatch', identifier)
        assert 'Наблюдатель отключён сервером' in finish(before, 0)
        after = session.start('observer', 'after', session.address)
        wait_output(after, lambda text: 'SNAP_END ' in text)
        listing = ctl(session, 'list')[0]
        identifier_after, = listing.split('| observers')[1].split()
        assert identifier_after != identifier

        ctl(session, 'on', 'A')
        assert exchange(console, session.control, off) == applied
        assert 'A=idle' in ctl(session, 'list')[0]
        assert exchange(worker, session.address, b'CR1 HELLO 1 A') == b'CR1 REJECT 1 4'
        same_epoch, new = register(worker, session.address, nonce=2)
        assert same_epoch == epoch and new != old
        worker.sendto(f'CR1 ARRIVE {epoch} {old} 3 0'.encode(), session.address)
        reply = exchange(worker, session.address, f'CR1 ARRIVE {epoch} {new} 1 0'.encode())
        assert reply == f'CR1 RESULT {epoch} {new} 1 1'.encode(), reply

        wait_output(session.server, lambda text: 'Разрешение: поток=A id=2 ' in text)
        session.server[0].terminate()
        log = finish(session.server, 143)
        assert 'Выход: поток=A id=1 ' in log
        assert verify(log, config)['arrived'] == 3
        assert 'STOP причина=3' in finish(after, 143)


def shutdown_case(stack, build, directory, blackout):
    config = '''ticks 0
target 0
tick_ms 20
strategy fixed
min_green 2
max_green 4
stream A car north straight 3 2 1000
phase cars A
'''
    session = Session(stack, build, directory, config)
    with bound_socket() as relay:
        relay.settimeout(0.05)
        watcher = session.start('observer', 'watcher', relay.getsockname())
        worker = session.client('worker', 'A', relay.getsockname())
        destinations = [None, None]
        stops, acknowledgements = [0, 0], [0, 0]
        sent_signal, server_elapsed, final_event = None, None, None
        deadline = time.monotonic() + 8
        while time.monotonic() < deadline:
            if sent_signal is None and 'Прибытие:' in worker[1].read_text() and 'Выход:' in watcher[1].read_text():
                sent_signal = time.monotonic()
                session.server[0].send_signal(signal.SIGINT)
            if sent_signal is not None and server_elapsed is None and session.server[0].poll() is not None:
                server_elapsed = time.monotonic() - sent_signal
            if server_elapsed is not None and all(job[0].poll() is not None for job in (worker, watcher)):
                break
            try:
                data, address = relay.recvfrom(1024)
            except socket.timeout:
                continue
            fields = data.split()
            kind = fields[1]
            if address == session.address:
                if kind == b'STOP':
                    role = 0 if int(fields[3]) else 1
                    stops[role] += 1
                    assert fields[5:7] == [b'3', b'2'], data
                    if blackout or stops[role] == 1:
                        continue
                    relay.sendto(data, destinations[role])
                    if role == 1 and final_event is not None:
                        relay.sendto(final_event, destinations[role])
                        final_event = None
                    continue
                role = 0 if kind in (b'WELCOME', b'RESULT', b'PONG') else 1
                if sent_signal is not None and blackout:
                    continue
                if kind == b'EVENT' and 'ИТОГО:'.encode() in data:
                    final_event = data
                    continue
                relay.sendto(data, destinations[role])
                continue
            if kind == b'HELLO':
                destinations[0] = address
            elif kind == b'WATCH':
                destinations[1] = address
            if kind == b'STOP_ACK':
                role = 0 if int(fields[3]) else 1
                acknowledgements[role] += 1
                if acknowledgements[role] == 1:
                    continue
            if sent_signal is None or not blackout:
                relay.sendto(data, session.address)
        else:
            raise AssertionError((stops, acknowledgements, worker[2].read_text(), watcher[2].read_text()))

        log = finish(session.server, 130)
        assert log.count('ИТОГО:') == 1 and verify(log, config)['passed'] > 0
        assert server_elapsed < 2.5, server_elapsed
        if blackout:
            assert min(stops) >= 2 and acknowledgements == [0, 0]
            assert server_elapsed >= 0.8, server_elapsed
            for job in (worker, watcher):
                finish(job, 1)
                assert 'таймаут' in job[2].read_text()
        else:
            assert min(stops) >= 3 and min(acknowledgements) >= 2, (stops, acknowledgements)
            out = finish(watcher, 130)
            assert out.count('STOP причина=3 сигнал=2') == 1
            assert events(out)[-1] == events(log)[-1] and final_event is None
            assert finish(worker, 130).count('STOP причина=3 сигнал=2') == 1


def lifecycle(stack, build, directory):
    for blackout in (False, True):
        path = directory / str(blackout)
        path.mkdir()
        shutdown_case(stack, build, path, blackout)


if __name__ == '__main__':
    suite = {'scenarios': scenarios, 'requests': requests, 'boundaries': boundaries,
             'observer': observer, 'observers': observers, 'control': control,
             'lifecycle': lifecycle}[sys.argv[2]]
    with tempfile.TemporaryDirectory() as directory, ExitStack() as stack:
        suite(stack, Path(sys.argv[1]), Path(directory))
