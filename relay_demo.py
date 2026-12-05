"""Local real-socket demonstrations for session.relay.

Run with ``python3 -B relay_demo.py``. Each scenario uses actual local
blocking socket pairs; the results printed are measured, not asserted.
"""
import fcntl
import json
import socket
import sys
import termios
import threading

from session import FRAME_LIMIT, RELAY_BUFFER, relay, serve

WELCOME_V2 = b'{"version":2,"operations":["count","batch"]}\n'
ZERO_COUNT = b'{"op":"count","value":0}\n'


def pending_bytes(sock):
    """Bytes still queued in this socket's kernel receive buffer."""
    raw = fcntl.ioctl(sock.fileno(), termios.FIONREAD, b'\0' * 4)
    return int.from_bytes(raw, sys.byteorder)


class LineReader:
    """Buffered line reader that records every byte it pulls."""

    def __init__(self, sock, record=None):
        self.sock = sock
        self.record = record
        self.buffer = bytearray()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def readline(self, size=FRAME_LIMIT + 1):
        limit = size if size and size > 0 else 1 << 30
        while True:
            newline = self.buffer.find(b'\n')
            if newline >= 0:
                end = min(newline + 1, limit)
                result = bytes(self.buffer[:end])
                del self.buffer[:end]
                return result
            if len(self.buffer) >= limit:
                result = bytes(self.buffer[:limit])
                del self.buffer[:limit]
                return result
            data = self.sock.recv(min(4096, limit - len(self.buffer)))
            if not data:
                result = bytes(self.buffer)
                self.buffer.clear()
                return result
            if self.record is not None:
                self.record.extend(data)
            self.buffer.extend(data)


def one_line(sock):
    """Read exactly one line, taking no byte beyond the newline."""
    data = bytearray()
    while True:
        chunk = sock.recv(1)
        if not chunk:
            return bytes(data)
        data += chunk
        if chunk == b'\n':
            return bytes(data)


def drain(sock, idle=0.3):
    sock.settimeout(idle)
    data = bytearray()
    try:
        while True:
            chunk = sock.recv(65536)
            if not chunk:
                break
            data += chunk
    except OSError:
        pass
    return bytes(data)


class RecordingSocket:
    """The socket surface serve() uses, recording every inbound byte."""

    def __init__(self, sock):
        self.sock = sock
        self.received = bytearray()

    def recv(self, size):
        data = self.sock.recv(size)
        self.received.extend(data)
        return data

    def sendall(self, data):
        self.sock.sendall(data)

    def makefile(self, mode='rb'):
        return LineReader(self)

    def shutdown(self, how):
        try:
            self.sock.shutdown(how)
        except OSError:
            pass

    def close(self):
        self.sock.close()


def hello(versions, requires):
    return json.dumps({'type': 'hello', 'versions': versions, 'requires': requires},
                      separators=(',', ':')).encode('ascii') + b'\n'


def start_relay(client, factories):
    task = threading.Thread(target=relay, args=(client, factories), daemon=True)
    task.start()
    return task


def failover(full=True):
    """Dead-after-hello, v1-only, then a real v2 backend."""
    hello_frame = hello([1, 2], ['batch'])
    requests = (b'{"op":"batch","values":[2,3]}\n'
                b'{"op":"batch","values":[9,-1]}\n'
                b'{"op":"count","value":2}\n'
                + ZERO_COUNT * 1500)
    closed = []
    winner = {}
    at_first_hello = threading.Event()
    release = threading.Event()

    def dies():
        proxy, backend = socket.socketpair()

        def run():
            closed.append((1, 1))
            one_line(backend)
            at_first_hello.set()
            release.wait(5)
            extra = drain(backend, 0.05)
            closed[-1] = (1, 1, len(extra))
            backend.close()

        threading.Thread(target=run, daemon=True).start()
        return proxy

    def v1_only():
        proxy, backend = socket.socketpair()

        def run():
            closed.append((2, 1))
            one_line(backend)
            backend.sendall(b'{"error":"no compatible version and capabilities"}\n')
            extra = drain(backend, 1)
            closed[-1] = (2, 1, len(extra))
            backend.close()

        threading.Thread(target=run, daemon=True).start()
        return proxy

    def real_v2():
        proxy, backend = socket.socketpair()

        def run():
            recorder = RecordingSocket(backend)
            serve(recorder, offered=(1, 2))
            winner['bytes'] = bytes(recorder.received)
            backend.close()

        threading.Thread(target=run, daemon=True).start()
        return proxy

    client_io, client_proxy = socket.socketpair()
    for sock in (client_io, client_proxy):
        sock.settimeout(10)
    factories = [dies, v1_only] + ([real_v2] if full else [])
    task = start_relay(client_proxy, factories)
    client_io.sendall(hello_frame + requests)
    client_io.shutdown(socket.SHUT_WR)

    assert at_first_hello.wait(5), 'first candidate never read hello'
    consumed = len(hello_frame) + len(requests) - pending_bytes(client_proxy)
    measured = {
        'buffer': consumed - len(hello_frame),
        'limit': RELAY_BUFFER,
        'requests_bytes': len(requests),
    }
    release.set()

    with client_io.makefile('rb') as responses:
        welcome = json.loads(responses.readline())
        results = []
        if 'version' in welcome:
            while True:
                line = responses.readline()
                if not line:
                    break
                results.append(json.loads(line))
    task.join(10)
    details = {
        'welcome': welcome,
        'results': results,
        'closed': closed,
        'winner_exact': winner.get('bytes') == (hello_frame + requests) if full else None,
        'measured': measured,
    }
    client_io.close()
    client_proxy.close()
    return details


def backend_loss():
    """The winner answers once, reads one more batch, then dies."""
    hello_frame = hello([1, 2], ['batch'])
    state = {}

    def winner():
        proxy, backend = socket.socketpair()

        def run():
            reader = LineReader(backend)
            reader.readline()
            backend.sendall(WELCOME_V2)
            reader.readline()
            backend.sendall(b'{"total":5}\n')
            state['dead_batch'] = reader.readline()
            backend.close()

        threading.Thread(target=run, daemon=True).start()
        return proxy

    def spare():
        state['spare'] = state.get('spare', 0) + 1
        proxy, backend = socket.socketpair()
        backend.close()
        return proxy

    client_io, client_proxy = socket.socketpair()
    client_io.settimeout(5)
    task = start_relay(client_proxy, [winner, spare])
    client_io.sendall(hello_frame + b'{"op":"batch","values":[2,3]}\n')
    with client_io.makefile('rb') as responses:
        state['welcome'] = json.loads(responses.readline())
        state['first'] = json.loads(responses.readline())
        client_io.sendall(b'{"op":"batch","values":[9,-1]}\n')
        client_io.shutdown(socket.SHUT_WR)
        state['eof'] = responses.readline() == b''
    task.join(5)
    state['spare_attempts'] = state.get('spare', 0)
    client_io.close()
    client_proxy.close()
    return state


def backpressure(n_requests=80, n_responses=60000):
    """Pause the client reader while the backend keeps sending and reading."""
    hello_frame = hello([1, 2], ['batch'])
    state = {}
    reading = threading.Event()

    def winner():
        proxy, backend = socket.socketpair()

        def run():
            reader = LineReader(backend)
            reader.readline()
            backend.sendall(WELCOME_V2)
            got = [0]

            def read_requests():
                while True:
                    line = reader.readline()
                    if not line:
                        break
                    got[0] += 1
                if got[0] >= n_requests:
                    reading.set()

            thread = threading.Thread(target=read_requests, daemon=True)
            thread.start()
            for number in range(n_responses):
                backend.sendall(b'{"total":%d}\n' % number)
            thread.join(5)
            state['requests'] = got[0]
            backend.close()

        threading.Thread(target=run, daemon=True).start()
        return proxy

    client_io, client_proxy = socket.socketpair()
    client_io.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
    client_proxy.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 4096)
    client_io.settimeout(10)
    task = start_relay(client_proxy, [winner])
    client_io.sendall(hello_frame + b'{"op":"count","value":0}\n' * n_requests)
    client_io.shutdown(socket.SHUT_WR)
    state['while_paused'] = reading.wait(5)
    with client_io.makefile('rb') as responses:
        state['welcome'] = json.loads(responses.readline())
        totals = []
        while True:
            line = responses.readline()
            if not line:
                break
            totals.append(json.loads(line)['total'])
    state['responses'] = len(totals)
    state['ordered'] = totals == list(range(n_responses))
    task.join(10)
    client_io.close()
    client_proxy.close()
    return state


if __name__ == '__main__':
    ok = failover(full=True)
    print('场景一（三候选）')
    print('  实际选中版本：', ok['welcome']['version'])
    print('  关闭的候选实际收到帧数：', [(n, got, extra) for n, got, extra in ok['closed']])
    print('  客户端主要结果：', ok['results'][:3], '零增量样本：', ok['results'][3])
    print('  胜出连接字节与客户端一致：', ok['winner_exact'])
    print('  选路前已离开前端内核队列的业务字节：',
          ok['measured']['buffer'], '/', ok['measured']['limit'])

    reduced = failover(full=False)
    print('场景一（仅前两候选）')
    print('  客户端收到：', reduced['welcome'])
    print('  关闭的候选实际收到帧数：',
          [(n, got, extra) for n, got, extra in reduced['closed']])

    lost = backend_loss()
    print('场景二（获选后端中断）')
    print('  实际选中版本：', lost['welcome']['version'])
    print('  客户端先收到的正常响应：', lost['first'])
    print('  客户端随后 EOF：', lost['eof'])
    print('  备用连接实际尝试次数：', lost['spare_attempts'])

    stalled = backpressure()
    print('场景三（暂停客户端读取）')
    print('  实际选中版本：', stalled['welcome']['version'])
    print('  暂停期间后端收到请求数：', stalled['requests'])
    print('  恢复后收到的响应数：', stalled['responses'], '完整有序：', stalled['ordered'])
