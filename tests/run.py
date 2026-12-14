"""Проверки отдельных процессов и UDP-обмена через loopback."""

from contextlib import ExitStack
from pathlib import Path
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
    def __init__(self, stack, build, directory, config):
        self.stack, self.build, self.directory = stack, build, directory
        self.config = config
        path = directory / 'input.conf'
        path.write_text(config)
        with bound_socket() as sock:
            self.address = sock.getsockname()
        self.server = self.start('server', 'server', self.address, path)

    def start(self, role, name, address, argument):
        output = self.directory / f'{name}.out'
        errors = self.directory / f'{name}.err'
        with output.open('wb') as stdout, errors.open('wb') as stderr:
            proc = subprocess.Popen([str(self.build / f'crossroad_{role}'), address[0],
                                     str(address[1]), str(argument)], stdout=stdout,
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


if __name__ == '__main__':
    suite = {'scenarios': scenarios, 'requests': requests}[sys.argv[2]]
    with tempfile.TemporaryDirectory() as directory, ExitStack() as stack:
        suite(stack, Path(sys.argv[1]), Path(directory))
