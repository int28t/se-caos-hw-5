"""Запуски программ и управляемые потери датаграмм на loopback."""
from collections import Counter
from contextlib import ExitStack
from pathlib import Path
import os
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time

from check_log import verify


def udp():
    peer = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    peer.bind(('127.0.0.1', 0))
    peer.settimeout(0.05)
    return peer


def wait_for(check, timeout=4):
    until = time.monotonic() + timeout
    while time.monotonic() < until:
        result = check()
        if result:
            return result
        time.sleep(0.01)
    raise AssertionError('Истёк срок ожидания')


class Job:
    def __init__(self, stack, command, path, stdout=None):
        self.path, self.error = path, path.with_suffix('.err')
        with path.open('wb') as output, self.error.open('wb') as errors:
            self.proc = subprocess.Popen(command, stdout=stdout or output, stderr=errors)
        stack.callback(self.close)

    def close(self):
        if self.proc.poll() is None:
            self.proc.kill()
        self.proc.wait(timeout=3)

    def text(self):
        return self.path.read_text()

    def finish(self, status):
        code = self.proc.wait(timeout=6)
        error = self.error.read_text()
        assert code == status and 'Sanitizer' not in error and 'runtime error:' not in error, (code, error)
        return self.text()


class Session:
    def __init__(self, stack, directory, config, admin=False, stdout=None):
        self.stack, self.directory = stack, directory
        self.directory.mkdir(exist_ok=True)
        path = directory / 'input.conf'
        path.write_text(config)
        with udp() as server, udp() as control:
            self.address = server.getsockname()
            self.port = str(control.getsockname()[1])
        args = [str(path), self.port] if admin else [str(path)]
        self.server = self.start('server', 'server', *args, stdout=stdout)

    def start(self, role, name, *args, address=None, stdout=None):
        ip, port = address or self.address
        return Job(self.stack, [str(BUILD / f'crossroad_{role}'), ip, str(port), *args],
                   self.directory / name, stdout)

    def ctl(self, *args):
        return subprocess.check_output([str(BUILD / 'crossroad_ctl'), self.port, *args],
                                       text=True, timeout=3).strip()


def config(ticks=0, clock=20, crossing=2, rate=1000, maximum=4):
    return (f'ticks {ticks}\ntick_ms {clock}\nstrategy fixed\nmin_green 2\nmax_green {maximum}\n'
            f'stream A car north straight 3 {crossing} {rate}\nphase cars A\n')


def ask(peer, address, command, prefix, timeout=2):
    command, prefix = command.encode(), prefix.encode()

    def exchange():
        peer.sendto(command, address)
        until = time.monotonic() + 0.1
        while time.monotonic() < until:
            try:
                data, sender = peer.recvfrom(1024)
            except socket.timeout:
                break
            if sender == address and data.startswith(prefix):
                return data.decode().split()

    return wait_for(exchange, timeout)


class Relay:
    def __init__(self, stack, server, fault):
        self.socket = stack.enter_context(udp())
        self.address = self.socket.getsockname()
        self.server, self.fault = server, fault
        self.done, self.destinations = threading.Event(), {}
        self.thread = threading.Thread(target=self.forward, daemon=True)
        self.thread.start()
        stack.callback(self.close)

    def forward(self):
        while not self.done.is_set():
            try:
                data, source = self.socket.recvfrom(1024)
            except socket.timeout:
                continue
            fields = data.split()
            kind = fields[1]
            if source != self.server:
                if kind in (b'HELLO', b'WATCH'):
                    self.destinations[kind == b'WATCH'] = source
                target = self.server
            else:
                observer = kind in (b'MARK', b'EVENT', b'SNAP') or (kind == b'STOP' and fields[3] == b'0')
                target = self.destinations[observer]
            for packet in self.fault(kind, fields, data):
                self.socket.sendto(packet, target)

    def close(self):
        self.done.set()
        self.thread.join(1)
        assert not self.thread.is_alive()


def scenarios(stack, path):
    setup = config(ticks=100) + 'stream P pedestrian east walk 2 1 1000\nphase walk P\n'
    session = Session(stack, path, setup)
    session.start('client', 'unknown', 'missing').finish(2)
    jobs = [session.start('client', role, role) for role in ('A', 'P')]
    assert verify(session.server.finish(0), setup)['passed']
    for job in jobs:
        assert 'STOP причина=1' in job.finish(0)
    assert 'Запрос пешехода' in session.server.text()


def requests(stack, path):
    setup = config(crossing=35, maximum=45) + 'target 1\n'
    session = Session(stack, path, setup)
    counts = Counter()
    def fault(kind, fields, data):
        counts[kind] += 1
        if kind == b'RESULT' and counts[kind] == 1:
            return ()
        if kind == b'ARRIVE' and fields[4] != b'1':
            return ()
        return (data, data) if kind == b'ARRIVE' else (data,)

    relay = Relay(stack, session.address, fault)
    worker = session.start('client', 'worker', 'A', address=relay.address)
    stats = verify(session.server.finish(0), setup)
    assert stats['arrived'] == stats['passed'] == 1 and counts[b'ARRIVE'] >= 2
    out = worker.finish(0)
    assert out.count('Прибытие:') == 1 and 'STOP причина=2' in out


def boundaries(stack, path):
    setup = config(clock=1000, rate=0) + 'delay_ms 15\n'
    session = Session(stack, path, setup)
    with udp() as peer:
        ask(peer, session.address, 'CR1 HELLO 1 A', 'CR1 WELCOME')
        wait_for(lambda: session.server.text().count('Состояние:') >= 3, 0.5)
    session.server.proc.terminate()
    assert verify(session.server.finish(143), setup)['arrived'] == 0

    reader, writer = os.pipe()
    with os.fdopen(reader, 'rb') as read_end, os.fdopen(writer, 'wb') as output, udp() as peer:
        session = Session(stack, path / 'broken', config(), stdout=output)
        ask(peer, session.address, 'CR1 HELLO 1 A', 'CR1 WELCOME')
        read_end.close()
        session.server.finish(1)
        assert os.get_blocking(output.fileno())


def observer(stack, path):
    session = Session(stack, path, config(ticks=55))
    initial, dropped = {}, set()

    def fault(kind, fields, data):
        if kind == b'SNAP' and fields[5] == b'1' and 'snapshot' not in dropped:
            initial[int(fields[7])] = data
            if len(initial) == int(fields[8]):
                dropped.add('snapshot')
                return [initial[i] for i in sorted(initial, reverse=True) if i] * 2
            return ()
        if kind == b'EVENT' and fields[4] == b'4':
            dropped.add('event')
            return ()
        return (data,)

    relay = Relay(stack, session.address, fault)
    nominal = session.start('observer', 'nominal')
    watcher = session.start('observer', 'lossy', address=relay.address)
    for job in (nominal, watcher):
        wait_for(lambda: 'SNAP_END 0' in job.text())
    worker = session.start('client', 'A', 'A')
    log = session.server.finish(0)
    worker.finish(0)
    assert [s for s in nominal.finish(0).splitlines() if s.startswith('EVENT ')] == log.splitlines()
    view = watcher.finish(0)
    assert 'META STREAM 0 A' in view and 'ИТОГО:' in view
    assert dropped == {'event', 'snapshot'} and view.count('SNAP_END ') == 2
    assert 'пропуск после события=3' in view


def observers(stack, path):
    session = Session(stack, path, config())
    worker = session.start('client', 'A', 'A')
    anchor = session.start('observer', 'anchor')
    wait_for(lambda: 'Выход:' in anchor.text())
    peers = [stack.enter_context(udp()) for _ in range(8)]
    for i, peer in enumerate(peers[:7], 1):
        ask(peer, session.address, f'CR1 WATCH {i} 1', 'CR1 SNAP')
    assert ask(peers[7], session.address, 'CR1 WATCH 8 1', 'CR1 REJECT')[3] == '3'
    peers[0].close()
    ask(peers[7], session.address, 'CR1 WATCH 8 1', 'CR1 SNAP', 3)
    assert anchor.text().count('SNAP_BEGIN ') == 1
    session.server.proc.terminate()
    for job in (session.server, worker, anchor):
        assert job.finish(143)


def control(stack, path):
    setup = config(crossing=70, maximum=100)
    session = Session(stack, path, setup, admin=True)
    with udp() as peer, udp() as console:
        _, _, _, epoch, old, *_ = ask(peer, session.address, 'CR1 HELLO 1 A', 'CR1 WELCOME')
        for number in (1, 2):
            ask(peer, session.address, f'CR1 ARRIVE {epoch} {old} {number} 0', 'CR1 RESULT')
        ask(console, ('127.0.0.1', int(session.port)), 'CR1 CTL 99 off A', 'CR1 CTL_RESULT')
        ask(peer, session.address, 'CR1 HELLO 2 A', 'CR1 REJECT')
        watcher = session.start('observer', 'before')
        wait_for(lambda: 'FLOW 0 1 2 1 ' in watcher.text())
        nonce, = session.ctl('list').split('| observers')[1].split()
        session.ctl('unwatch', nonce)
        watcher.finish(0)
        returned = session.start('observer', 'returned')
        wait_for(lambda: 'SNAP_END ' in returned.text())
        session.ctl('on', 'A')
        ask(console, ('127.0.0.1', int(session.port)), 'CR1 CTL 99 off A', 'CR1 CTL_RESULT')
        assert 'A=idle' in session.ctl('list')
        _, _, _, _, new, *_ = ask(peer, session.address, 'CR1 HELLO 2 A', 'CR1 WELCOME')
        assert new != old
        peer.sendto(f'CR1 ARRIVE {epoch} {old} 3 0'.encode(), session.address)
        ask(peer, session.address, f'CR1 ARRIVE {epoch} {new} 1 0', 'CR1 RESULT')
        wait_for(lambda: 'Разрешение: поток=A id=2 ' in session.server.text())
        session.server.proc.terminate()
        log = session.server.finish(143)
        assert 'Выход: поток=A id=1 ' in log and verify(log, setup)['arrived'] == 3
        returned.finish(143)


def lifecycle(stack, path):
    for blackout in (False, True):
        session = Session(stack, path / str(blackout), config())
        stopping, counts, tail = threading.Event(), Counter(), []
        def fault(kind, fields, data):
            if kind in (b'STOP', b'STOP_ACK'):
                key = kind, fields[3]
                counts[key] += 1
                if blackout or counts[key] == 1:
                    return ()
                if kind == b'STOP' and fields[3] == b'0' and tail:
                    return (data, tail.pop())
            elif blackout and stopping.is_set():
                return ()
            elif kind == b'EVENT' and 'ИТОГО:'.encode() in data:
                tail.append(data)
                return ()
            return (data,)

        relay = Relay(stack, session.address, fault)
        worker = session.start('client', 'A', 'A', address=relay.address)
        watcher = session.start('observer', 'watcher', address=relay.address)
        wait_for(lambda: 'Выход:' in watcher.text())
        stopping.set()
        start = time.monotonic()
        session.server.proc.send_signal(signal.SIGINT)
        log = session.server.finish(130)
        assert log.count('ИТОГО:') == 1 and time.monotonic() - start < 2.5
        for job in (worker, watcher):
            out = job.finish(1 if blackout else 130)
            if not blackout:
                assert out.count('STOP причина=3 сигнал=2') == 1
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as reopened:
            reopened.bind(session.address)
        if blackout:
            assert sum(counts.values()) >= 4
        else:
            assert len(counts) == 4 and min(counts.values()) >= 2
            assert 'ИТОГО:' in watcher.text() and not tail


if __name__ == '__main__':
    BUILD = Path(sys.argv[1])
    suites = (scenarios, requests, boundaries, observer, observers, control, lifecycle)
    suite = {test.__name__: test for test in suites}[sys.argv[2]]
    with tempfile.TemporaryDirectory() as directory, ExitStack() as stack:
        suite(stack, Path(directory))
