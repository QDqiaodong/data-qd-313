"""Negotiate which telemetry operations are legal on a framed connection."""
import json
from dataclasses import dataclass


FRAME_LIMIT = 4096
PROTOCOLS = {1: frozenset({'count'}), 2: frozenset({'count', 'batch'})}


class ProtocolError(ValueError):
    pass


@dataclass(frozen=True)
class Agreement:
    version: int
    operations: frozenset


def _receive(stream):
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
    return frame


def send(sock, frame):
    data = json.dumps(frame, separators=(',', ':')).encode('ascii') + b'\n'
    if len(data) > FRAME_LIMIT:
        raise ProtocolError('frame exceeds limit')
    sock.sendall(data)


def negotiate(hello, offered):
    if hello is None or hello.get('type') != 'hello':
        raise ProtocolError('hello required')
    versions, required = hello.get('versions'), hello.get('requires')
    if (not isinstance(versions, list) or any(type(v) is not int or v < 1 for v in versions)
            or not isinstance(required, list) or any(not isinstance(op, str) for op in required)):
        raise ProtocolError('invalid hello')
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
