"""Real local-socket tests for session.relay."""
import json
import socket
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor

from session import FRAME_LIMIT, RELAY_BUFFER, ProtocolError, relay, serve


WELCOME_V2 = b'{"version":2,"operations":["count","batch"]}\n'
ZERO_COUNT = b'{"op":"count","value":0}\n'


class LineReader:
    """Buffered reader that records every byte it pulls from the socket."""

    def __init__(self, sock):
        self.sock = sock
        self.buffer = bytearray()
        self.received = bytearray()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def readline(self, limit=FRAME_LIMIT + 1):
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
            try:
                data = self.sock.recv(min(4096, limit - len(self.buffer)))
            except OSError:
                return b''
            if not data:
                result = bytes(self.buffer)
                self.buffer.clear()
                return result
            self.received.extend(data)
            self.buffer.extend(data)

    def read_all(self):
        while True:
            try:
                data = self.sock.recv(65536)
            except OSError:
                return
            if not data:
                return
            self.received.extend(data)


class RecordingSocket:
    """Minimal socket surface for serve(), recording inbound bytes."""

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


def one_line(sock):
    data = bytearray()
    while True:
        chunk = sock.recv(1)
        if not chunk:
            return bytes(data)
        data += chunk
        if chunk == b'\n':
            return bytes(data)


def drain_until_closed(sock, timeout=1.0):
    sock.settimeout(timeout)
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


def start_relay(client, candidates):
    task = threading.Thread(target=relay, args=(client, candidates), daemon=True)
    task.start()
    return task


class RelayTests(unittest.TestCase):
    def test_rejects_bad_candidates_before_touching_anything(self):
        made = []

        def factory():
            made.append(1)
            return socket.socketpair()[0]

        client, proxy = socket.socketpair()
        with client:
            for bad in ('nope', [], (), [None], [factory] * 9,
                        (factory,) + tuple(factory for _ in range(8))):
                with self.assertRaises(ValueError):
                    relay(proxy, bad)
            self.assertEqual(made, [])
            client.sendall(hello([1, 2], ['batch']))
            proxy.close()
            # Unread client data plus an abrupt close may surface as a reset;
            # no factory ran and no frame was ever answered.
            with self.assertRaises((ConnectionResetError, BrokenPipeError)):
                self.assertEqual(one_line(client), b'')

    def test_corrupt_hello_is_reported_without_any_backend(self):
        made = []

        def factory():
            made.append(1)
            return socket.socketpair()[0]

        client, proxy = socket.socketpair()
        with client, proxy:
            client.sendall(b'not json\n')
            start_relay(proxy, (factory,)).join(2)
            reply = json.loads(one_line(client))
            self.assertEqual(reply, {'error': 'invalid JSON frame'})
            self.assertEqual(one_line(client), b'')
            self.assertEqual(made, [])

    def test_oversized_hello_is_rejected_before_factories(self):
        client, proxy = socket.socketpair()
        with client, proxy:
            client.sendall(b' ' * FRAME_LIMIT + b'\n')
            start_relay(proxy, (lambda: socket.socketpair()[0],)).join(2)
            self.assertEqual(json.loads(one_line(client)), {'error': 'invalid frame length'})

    def test_failover_keeps_prewritten_requests_and_backpressure(self):
        hello_frame = hello([1, 2], ['batch'])
        requests = (b'{"op":"batch","values":[2,3]}\n'
                    b'{"op":"batch","values":[9,-1]}\n'
                    b'{"op":"count","value":2}\n'
                    + ZERO_COUNT * 1500)
        client_io, client_proxy = socket.socketpair()
        for sock in (client_io, client_proxy):
            sock.settimeout(10)
        at_first_hello = threading.Event()
        release = threading.Event()
        seen = {}
        winner = {}

        def dies_after_hello():
            proxy, backend = socket.socketpair()

            def run():
                seen['first'] = one_line(backend)
                at_first_hello.set()
                release.wait(5)
                seen['first_extra'] = drain_until_closed(backend, 0.05)
                backend.close()

            threading.Thread(target=run, daemon=True).start()
            return proxy

        def v1_only():
            proxy, backend = socket.socketpair()

            def run():
                seen['second'] = one_line(backend)
                backend.sendall(json.dumps(
                    {'error': 'no compatible version and capabilities'}).encode() + b'\n')
                seen['second_extra'] = drain_until_closed(backend, 1)
                backend.close()

            threading.Thread(target=run, daemon=True).start()
            return proxy

        def real_v2():
            proxy, backend = socket.socketpair()

            def run():
                recorder = RecordingSocket(backend)
                try:
                    serve(recorder, offered=(1, 2))
                finally:
                    winner['bytes'] = bytes(recorder.received)
                    backend.close()

            threading.Thread(target=run, daemon=True).start()
            return proxy

        task = start_relay(client_proxy, [dies_after_hello, v1_only, real_v2])
        client_io.sendall(hello_frame + requests)
        client_io.shutdown(socket.SHUT_WR)

        self.assertTrue(at_first_hello.wait(5))
        # Everything already pulled from the client's kernel queue before a
        # backend is chosen must fit in one relay buffer.
        buffered = len(hello_frame) + len(requests) - self._pending(client_proxy)
        self.assertLessEqual(buffered - len(hello_frame), RELAY_BUFFER)
        self.assertGreater(len(requests), RELAY_BUFFER)
        release.set()

        with client_io.makefile('rb') as responses:
            welcome = json.loads(responses.readline())
            results = []
            while True:
                line = responses.readline()
                if not line:
                    break
                results.append(json.loads(line))
        task.join(10)
        self.assertFalse(task.is_alive())
        self.assertEqual(welcome, {'version': 2, 'operations': ['batch', 'count']})
        self.assertEqual(results[:3], [{'total': 5}, {'error': 'invalid counter values'},
                                       {'total': 7}])
        self.assertEqual(set(map(json.dumps, map(dict, results[3:]))), {json.dumps({'total': 7})})
        self.assertEqual(len(results), 1503)
        self.assertEqual(seen['first'], hello_frame)
        self.assertEqual(seen['first_extra'], b'')
        self.assertEqual(seen['second'], hello_frame)
        self.assertEqual(seen['second_extra'], b'')
        self.assertEqual(winner['bytes'], hello_frame + requests)
        client_io.close()

    @staticmethod
    def _pending(sock):
        import fcntl
        import sys
        import termios
        raw = fcntl.ioctl(sock.fileno(), termios.FIONREAD, b'\0' * 4)
        return int.from_bytes(raw, sys.byteorder)

    def test_no_compatible_backend_after_two_failures(self):
        seen = {}

        def dies():
            proxy, backend = socket.socketpair()

            def run():
                seen['first'] = one_line(backend)
                drain_until_closed(backend, 0.5)
                backend.close()

            threading.Thread(target=run, daemon=True).start()
            return proxy

        def v1_only():
            proxy, backend = socket.socketpair()

            def run():
                seen['second'] = one_line(backend)
                backend.sendall(b'{"error":"no compatible version and capabilities"}\n')
                drain_until_closed(backend, 0.5)
                backend.close()

            threading.Thread(target=run, daemon=True).start()
            return proxy

        hello_frame = hello([1, 2], ['batch'])
        requests = b'{"op":"batch","values":[2,3]}\n' + ZERO_COUNT * 400
        client_io, client_proxy = socket.socketpair()
        client_io.settimeout(10)
        task = start_relay(client_proxy, [dies, v1_only])
        client_io.sendall(hello_frame + requests)
        client_io.shutdown(socket.SHUT_WR)
        with client_io.makefile('rb') as responses:
            reply = json.loads(responses.readline())
            self.assertEqual(reply, {'error': 'no compatible backend'})
            self.assertEqual(responses.readline(), b'')
        task.join(5)
        self.assertFalse(task.is_alive())
        self.assertEqual(seen, {'first': hello_frame, 'second': hello_frame})
        client_io.close()

    def test_handshake_response_must_be_exact(self):
        good = WELCOME_V2

        def backend(frame):
            proxy, other = socket.socketpair()

            def run():
                one_line(other)
                other.sendall(frame)
                drain_until_closed(other, 0.2)
                other.close()

            threading.Thread(target=run, daemon=True).start()
            return proxy

        def successful():
            proxy, other = socket.socketpair()

            def run():
                reader = LineReader(other)
                reader.readline()
                other.sendall(WELCOME_V2)
                request = reader.readline()
                other.sendall(b'{"total":1}\n')
                drain_until_closed(other, 0.2)
                other.close()

            threading.Thread(target=run, daemon=True).start()
            return proxy

        bad_frames = (
            b'{"error":"no compatible version and capabilities"}\n',
            b'{"version":2,"operations":["count"]}\n',
            b'{"version":2,"operations":["batch","count","extra"]}\n',
            b'{"version":3,"operations":["batch","count"]}\n',
            b'{"version":2,"operations":["batch","batch","count"]}\n',
            b'{"version":2,"operations":["batch","count"],"error":"x"}\n',
            None,  # EOF without a response
        )
        for bad in bad_frames:
            with self.subTest(bad=bad):
                if bad is None:
                    def fail():
                        proxy, other = socket.socketpair()

                        def run():
                            one_line(other)
                            other.close()

                        threading.Thread(target=run, daemon=True).start()
                        return proxy
                else:
                    def fail():
                        return backend(bad)

                client_io, client_proxy = socket.socketpair()
                client_io.settimeout(5)
                task = start_relay(client_proxy, [fail, successful])
                client_io.sendall(hello([1, 2], ['batch']) + b'{"op":"count","value":1}\n')
                client_io.shutdown(socket.SHUT_WR)
                with client_io.makefile('rb') as responses:
                    welcome = json.loads(responses.readline())
                    self.assertEqual(welcome, {'version': 2,
                                               'operations': ['count', 'batch']})
                    self.assertEqual(json.loads(responses.readline()), {'total': 1})
                    self.assertEqual(responses.readline(), b'')
                task.join(5)
                client_io.close()

    def test_selected_backend_loss_is_not_redone_or_invented(self):
        spare_calls = []
        dead_batch = {}

        def winner():
            proxy, backend = socket.socketpair()

            def run():
                reader = LineReader(backend)
                reader.readline()
                backend.sendall(WELCOME_V2)
                reader.readline()
                backend.sendall(b'{"total":5}\n')
                dead_batch['frame'] = reader.readline()
                backend.close()

            threading.Thread(target=run, daemon=True).start()
            return proxy

        def spare():
            spare_calls.append(1)
            proxy, backend = socket.socketpair()
            backend.close()
            return proxy

        client_io, client_proxy = socket.socketpair()
        client_io.settimeout(5)
        task = start_relay(client_proxy, [winner, spare])
        client_io.sendall(hello([1, 2], ['batch']) + b'{"op":"batch","values":[2,3]}\n')
        with client_io.makefile('rb') as responses:
            welcome = json.loads(responses.readline())
            self.assertEqual(welcome['version'], 2)
            self.assertEqual(json.loads(responses.readline()), {'total': 5})
            client_io.sendall(b'{"op":"batch","values":[9,-1]}\n')
            client_io.shutdown(socket.SHUT_WR)
            # The backend died before answering; the client reads EOF with no
            # substituted total.
            self.assertEqual(responses.readline(), b'')
        task.join(5)
        self.assertFalse(task.is_alive())
        self.assertEqual(spare_calls, [])
        self.assertEqual(dead_batch['frame'], b'{"op":"batch","values":[9,-1]}\n')
        client_io.close()

    def test_stalled_reader_does_not_block_the_other_direction(self):
        request_count = 80
        response_count = 60000
        state = {}

        def winner():
            proxy, backend = socket.socketpair()

            def run():
                reader = LineReader(backend)
                reader.readline()
                backend.sendall(WELCOME_V2)
                got = []

                def read_requests():
                    while True:
                        line = reader.readline()
                        if not line:
                            break
                        got.append(line)
                        state['requests'] = len(got)
                    got.append(b'<eof>')

                thread = threading.Thread(target=read_requests, daemon=True)
                thread.start()
                for number in range(response_count):
                    backend.sendall(b'{"total":%d}\n' % number)
                thread.join(5)
                backend.close()

            threading.Thread(target=run, daemon=True).start()
            return proxy

        client_io, client_proxy = socket.socketpair()
        client_io.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
        client_proxy.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 4096)
        client_io.settimeout(10)
        task = start_relay(client_proxy, [winner])
        client_io.sendall(hello([1, 2], ['batch']) + b'{"op":"count","value":0}\n' * request_count)
        client_io.shutdown(socket.SHUT_WR)
        # The client reads nothing yet; requests must still reach the backend.
        for _ in range(200):
            if state.get('requests') == request_count:
                break
            threading.Event().wait(0.02)
        self.assertEqual(state.get('requests'), request_count)
        with client_io.makefile('rb') as responses:
            welcome = json.loads(responses.readline())
            self.assertEqual(welcome['version'], 2)
            totals = [json.loads(responses.readline())['total'] for _ in range(response_count)]
            self.assertEqual(totals, list(range(response_count)))
            self.assertEqual(responses.readline(), b'')
        task.join(10)
        client_io.close()


if __name__ == '__main__':
    unittest.main()
