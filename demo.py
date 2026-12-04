import json
import socket
from concurrent.futures import ThreadPoolExecutor

from session import send, serve


def exchange(versions, required, requests, offered=(1, 2)):
    client, server = socket.socketpair()
    with client, server, ThreadPoolExecutor(max_workers=1) as pool:
        for sock in (client, server):
            sock.settimeout(2)

        def worker():
            with server:
                serve(server, offered)

        task = pool.submit(worker)
        with client.makefile('rb') as responses:
            send(client, {'type': 'hello', 'versions': versions, 'requires': required})
            welcome = json.loads(responses.readline())
            results = []
            if 'version' in welcome:
                for frame in requests:
                    send(client, frame)
                    results.append(json.loads(responses.readline()))
                client.shutdown(socket.SHUT_WR)
        task.result(timeout=3)
    return welcome, results


def exercise():
    old = exchange([1], [], [{'op': 'batch', 'values': [100]}, {'op': 'count', 'value': 2}])
    new = exchange([1, 2], ['batch'], [{'op': 'batch', 'values': [2, 3]}])
    return old, new


if __name__ == '__main__':
    old, new = exercise()
    assert old == ({'version': 1, 'operations': ['count']}, [{'error': 'operation not negotiated'}, {'total': 2}])
    assert new == ({'version': 2, 'operations': ['batch', 'count']}, [{'total': 5}])
    print('legacy_version=1 unnegotiated_batch=rejected legacy_total=2 modern_version=2 batch_total=5')
