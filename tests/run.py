"""Проверки отдельных процессов и UDP-обмена через loopback."""

from contextlib import ExitStack
from pathlib import Path
import os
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
    def __init__(self, stack, build, directory, config, server_output=None):
        self.stack, self.build, self.directory = stack, build, directory
        self.config = config
        path = directory / 'input.conf'
        path.write_text(config)
        with bound_socket() as sock:
            self.address = sock.getsockname()
        self.server = self.start('server', 'server', self.address, path, server_output)

    def start(self, role, name, address, argument=None, output_fd=None):
        output = self.directory / f'{name}.out'
        errors = self.directory / f'{name}.err'
        with output.open('wb') as stdout, errors.open('wb') as stderr:
            command = [str(self.build / f'crossroad_{role}'), address[0], str(address[1])]
            if argument is not None:
                command.append(str(argument))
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
    # Сервер останавливается по периоду; STOP появится на этапе 8.
    for name, job in clients.items():
        assert job[0].poll() is None, (name, job[2].read_text())
    for name, job in clients.items():
        out = finish(job, 1)
        assert 'таймаут' in job[2].read_text()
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
        relay.settimeout(4)
        client = session.client('client', 'A', relay.getsockname())
        first, dropped, repeated = None, None, 0
        busy = None
        client_address = None
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            data, address = relay.recvfrom(1024)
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
                    break
                relay.sendto(data, client_address)
                if busy is None and data.startswith(b'CR1 WELCOME '):
                    busy = session.client('busy', 'A')
            else:
                client_address = address
                if data.startswith(b'CR1 ARRIVE '):
                    if first is None:
                        first = data
                    assert data == first, (data, first)
                    repeated += 1
                relay.sendto(data, session.address)
        else:
            raise AssertionError('Нет ответа на повторный ARRIVE')
        assert dropped is not None and repeated >= 2
        assert busy is not None
        finish(busy, 2)
        assert 'направление уже занято' in busy[2].read_text()
        result = session.check_log()
        assert result['arrived'] == result['passed'] == 1, result
        client[0].terminate()
        assert finish(client, 143).count('Прибытие: поток=A ') == 1


def register(peer, address):
    deadline = time.monotonic() + 4
    peer.settimeout(0.1)
    while time.monotonic() < deadline:
        peer.sendto(b'CR1 HELLO 1 A', address)
        try:
            data, source = peer.recvfrom(1024)
        except socket.timeout:
            continue
        assert source == address and data.startswith(b'CR1 WELCOME 1 '), data
        return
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
            if 'ИТОГО:' in output:
                break
            try:
                data, address = relay.recvfrom(1024)
            except socket.timeout:
                continue
            if address != session.address:
                watcher = address
                _, kind, _, number = data.split()
                assert kind == b'WATCH', data
                number = int(number)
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
        view[0].terminate()
        output = finish(view, 143)
        server_output = finish(session.server, 0)
        if worker[0].poll() is None:
            worker[0].terminate()
        finish(worker, 143)

    def events(text):
        return [line for line in text.splitlines() if line.startswith('EVENT ')]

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


if __name__ == '__main__':
    suite = {'scenarios': scenarios, 'requests': requests, 'boundaries': boundaries,
             'observer': observer}[sys.argv[2]]
    with tempfile.TemporaryDirectory() as directory, ExitStack() as stack:
        suite(stack, Path(sys.argv[1]), Path(directory))
