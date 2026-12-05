"""Negotiate which telemetry operations are legal on a framed connection."""
import json
import select
import socket
import threading
from dataclasses import dataclass


FRAME_LIMIT = 4096
PROTOCOLS = {1: frozenset({'count'}), 2: frozenset({'count', 'batch'})}
RELAY_BUFFER = 16384


class ProtocolError(ValueError):
    pass


@dataclass(frozen=True)
class Agreement:
    version: int
    operations: frozenset


def _read_frame(stream):
    """Return (raw, frame) or None at EOF, using the serve frame rules."""
    raw = stream.readline(FRAME_LIMIT + 1)
    if not raw:
        return None
    if len(raw) > FRAME_LIMIT or not raw.endswith(b'\n'):
        raise ProtocolError('invalid frame length')
    try:
        frame = json.loads(raw)
    except (ValueError, RecursionError) as error:
        raise ProtocolError('invalid JSON frame') from error
    if not isinstance(frame, dict):
        raise ProtocolError('expected an object')
    return raw, frame


def _receive(stream):
    result = _read_frame(stream)
    return None if result is None else result[1]


class _FrameBuffer:
    """A bounded line reader that keeps bytes read past a newline.

    Handshake reads must not pull far ahead of a frame: any leftover is
    forwarded byte-for-byte once a backend is selected.
    """

    def __init__(self, sock, chunk=4096):
        self.sock = sock
        self.chunk = chunk
        self._buffer = bytearray()

    def readline(self, limit):
        while True:
            newline = self._buffer.find(b'\n')
            if newline >= 0:
                end = newline + 1
                if end > limit:
                    end = limit
                result = bytes(self._buffer[:end])
                del self._buffer[:end]
                return result
            if len(self._buffer) >= limit:
                result = bytes(self._buffer[:limit])
                del self._buffer[:limit]
                return result
            data = self.sock.recv(min(self.chunk, limit - len(self._buffer)))
            if not data:
                result = bytes(self._buffer)
                self._buffer.clear()
                return result
            self._buffer.extend(data)

    def take_pending(self):
        data = bytes(self._buffer)
        self._buffer.clear()
        return data


def _hello_terms(hello):
    if hello is None or hello.get('type') != 'hello':
        raise ProtocolError('hello required')
    versions, required = hello.get('versions'), hello.get('requires')
    if (not isinstance(versions, list) or any(type(v) is not int or v < 1 for v in versions)
            or not isinstance(required, list) or any(not isinstance(op, str) for op in required)):
        raise ProtocolError('invalid hello')
    return versions, required


def _welcome_matches(frame, proposed, required):
    """Check a backend handshake response against the client's hello."""
    if frame is None or 'error' in frame:
        return False
    version = frame.get('version')
    if type(version) is not int or version not in proposed or version not in PROTOCOLS:
        return False
    operations = frame.get('operations')
    if not isinstance(operations, list):
        return False
    if any(not isinstance(op, str) for op in operations):
        return False
    if len(operations) != len(set(operations)):
        return False
    if set(operations) != set(PROTOCOLS[version]):
        return False
    return set(operations).issuperset(required)


def send(sock, frame):
    data = json.dumps(frame, separators=(',', ':')).encode('ascii') + b'\n'
    if len(data) > FRAME_LIMIT:
        raise ProtocolError('frame exceeds limit')
    sock.sendall(data)


def negotiate(hello, offered):
    versions, required = _hello_terms(hello)
    for version in sorted(set(versions) & set(offered), reverse=True):
        operations = PROTOCOLS[version]
        if operations.issuperset(required):
            return Agreement(version, operations)
    raise ProtocolError('no compatible version and capabilities')


def serve(sock, offered=(1, 2)):
    """Serve one trusted blocking socket. The caller owns timeout and closure."""
    offered = tuple(offered)
    if not offered or any(type(v) is not int or v not in PROTOCOLS for v in offered):
        raise ValueError('unsupported server version')
    count = 0
    with sock.makefile('rb') as incoming:
        try:
            agreement = negotiate(_receive(incoming), offered)
        except ProtocolError as error:
            send(sock, {'error': str(error)})
            return
        send(sock, {'version': agreement.version, 'operations': sorted(agreement.operations)})
        while True:
            try:
                frame = _receive(incoming)
            except ProtocolError as error:
                send(sock, {'error': str(error)})
                return
            if frame is None:
                return
            op = frame.get('op')
            if not isinstance(op, str) or op not in agreement.operations:
                send(sock, {'error': 'operation not negotiated'})
                continue
            values = [frame.get('value')] if op == 'count' else frame.get('values')
            if (not isinstance(values, list) or not values
                    or any(type(value) is not int or not 0 <= value <= 1_000_000 for value in values)):
                send(sock, {'error': 'invalid counter values'})
                continue
            count += sum(values)
            send(sock, {'total': count})


def _close_quietly(*socks):
    for sock in socks:
        if sock is None:
            continue
        try:
            sock.close()
        except OSError:
            pass


def _try_candidate(factory, hello_raw, proposed, required):
    """Attempt one handshake.

    Returns ``(backend, welcome_raw, pre_read)`` on success, where ``pre_read``
    holds business bytes that arrived behind the backend's welcome. Returns
    ``None`` if the candidate must be skipped.
    """
    try:
        backend = factory()
    except Exception:
        # Connection failures and broken factories are failed candidates,
        # never a client-visible crash or an extra attempt.
        return None
    incoming = _FrameBuffer(backend)
    try:
        backend.sendall(hello_raw)
        result = _read_frame(incoming)
        if result is None:
            _close_quietly(backend)
            return None
        welcome_raw, welcome = result
        if not _welcome_matches(welcome, proposed, required):
            _close_quietly(backend)
            return None
    except (OSError, ValueError, AttributeError):
        _close_quietly(backend)
        return None
    return backend, welcome_raw, incoming.take_pending()


def _deliver(sock, data):
    """Write one chunk to a recipient; a stalled peer blocks only this side."""
    view = memoryview(data)
    while view:
        try:
            sent = sock.send(view)
        except (BlockingIOError, socket.timeout):
            # A caller-installed finite timeout must not abort a live stream.
            try:
                select.select([], [sock], [], 1.0)
            except (OSError, ValueError):
                return False
            continue
        except OSError:
            return False
        if sent <= 0:
            return False
        view = view[sent:]
    return True


def _pump(source, sink, stop):
    """Forward chunks until EOF ('eof'), source failure or sink failure."""
    while True:
        if stop.is_set():
            return 'stop'
        try:
            ready, _, _ = select.select([source], [], [], 0.2)
        except (OSError, ValueError):
            return 'source'
        if not ready:
            continue
        try:
            data = source.recv(RELAY_BUFFER)
        except (BlockingIOError, socket.timeout):
            continue
        except OSError:
            return 'source'
        if not data:
            return 'eof'
        if not _deliver(sink, data):
            return 'sink'


def _shutdown(sock, direction):
    try:
        sock.shutdown(direction)
    except OSError:
        pass


def _drain(sock, idle=0.25, budget=1 << 20):
    """Best-effort read of leftover client input so closing cannot RST it.

    Bounded in time and bytes: the goal is to let a final error frame be
    delivered, not to consume an unbounded client stream.
    """
    while budget > 0:
        try:
            ready, _, _ = select.select([sock], [], [], idle)
        except (OSError, ValueError):
            return
        if not ready:
            return
        try:
            data = sock.recv(min(65536, budget))
        except (BlockingIOError, socket.timeout):
            continue
        except OSError:
            return
        if not data:
            return
        budget -= len(data)


def _run_relay(client, backend, pending, pre_read):
    """Pump both directions after the welcome, preserving each half-close.

    ``pending`` are client business bytes read behind the hello; ``pre_read``
    are backend business bytes read behind its welcome. Each travels only
    along its own direction, once. The welcome was already published.
    """
    stop = threading.Event()

    def forward(name, source, sink, initial):
        status = 'sink' if initial and not _deliver(sink, initial) else _pump(
            source, sink, stop)
        if status == 'eof':
            # A clean EOF is relayed as a half-close: the opposite direction
            # keeps carrying whatever it still has.
            _shutdown(sink, socket.SHUT_WR)
        elif name == 'request':
            if status == 'source':
                # The client vanished; no recipient remains for responses.
                stop.set()
                _shutdown(backend, socket.SHUT_RDWR)
            # A backend write failure means the backend is gone; the response
            # pump settles it by draining until EOF/reset. Do not touch the
            # client: its already-delivered responses remain valid.
        else:
            # Backend EOF/reset. The client reads EOF, either naturally or
            # because we half-close after any remaining read bytes go out.
            _shutdown(client, socket.SHUT_WR)
            if status == 'source':
                stop.set()
                _shutdown(backend, socket.SHUT_RDWR)
        return status

    threads = []
    forwarders = (
        ('request', client, backend, pending),
        ('response', backend, client, pre_read),
    )
    for name, source, sink, initial in forwarders:
        thread = threading.Thread(
            target=forward, args=(name, source, sink, initial), daemon=True)
        threads.append(thread)
    for thread in threads:
        thread.start()
    # Either direction may stop early (the client went away); the other
    # settles by itself. Join both, bounded when the session is torn down.
    while True:
        alive = [t for t in threads if t.is_alive()]
        if not alive:
            break
        alive[0].join(0.2)
    _close_quietly(backend)


def relay(client, candidates):
    """Serve a client from the first candidate that accepts its hello.

    ``candidates`` is a list or tuple of 1-8 zero-argument factories, each
    returning a connected blocking backend socket. The caller owns ``client``
    and closes it. Every backend socket accepted here is closed here.
    """
    if not isinstance(candidates, (list, tuple)):
        raise ValueError('candidates must be a list or tuple')
    if not 1 <= len(candidates) <= 8:
        raise ValueError('candidates must contain 1 to 8 factories')
    if any(not callable(factory) for factory in candidates):
        raise ValueError('each candidate must be callable')

    incoming = _FrameBuffer(client)
    try:
        result = _read_frame(incoming)
    except (OSError, ValueError) as error:
        # A corrupt first client frame is the existing handshake error.
        try:
            send(client, {'error': str(error)})
            _drain(client)
        except OSError:
            pass
        _shutdown(client, socket.SHUT_WR)
        return
    if result is None:
        return
    hello_raw, hello = result
    try:
        proposed, required = _hello_terms(hello)
    except ProtocolError as error:
        # A client whose own hello is unusable gets the same handshake error
        # `serve` would give; no backend is contacted.
        try:
            send(client, {'error': str(error)})
            _drain(client)
        except OSError:
            pass
        _shutdown(client, socket.SHUT_WR)
        return
    # Requests written behind the hello travel only to the winning backend.
    pending = incoming.take_pending()

    selected = None
    for factory in candidates:
        selected = _try_candidate(factory, hello_raw, proposed, required)
        if selected is not None:
            break

    if selected is None:
        try:
            send(client, {'error': 'no compatible backend'})
            _drain(client)
        except OSError:
            pass
        _shutdown(client, socket.SHUT_WR)
        return

    backend, welcome_raw, pre_read = selected
    # From the welcome's first byte the session is fixed: no further factory
    # may run. Publish the backend's own successful response verbatim.
    try:
        client.sendall(welcome_raw)
    except OSError:
        _drain(client)
        _close_quietly(backend)
        return

    _run_relay(client, backend, pending, pre_read)
