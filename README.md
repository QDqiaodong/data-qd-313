# Versioned telemetry sessions

The first JSON line on a connected stream is a `hello` with offered protocol `versions` and minimum required operations in `requires`. The server chooses the highest shared version satisfying those operations, or returns a handshake error. Version 1 supports single counter increments. Version 2 also supports atomic batches. Each message uses the operations negotiated for that session, and rejected operations leave the session counter unchanged.

`session.serve` processes one blocking bidirectional socket with a 4 KiB frame limit. The caller owns endpoints, lifecycle and timeouts. Use trusted local peers. The counter is scoped to the live connection. There is no authentication or persistent store.

## Relay across backends

`session.relay(client, candidates)` sits between one connected client and a
priority list of 1-8 backend connection factories. `client` is a blocking
connected stream socket owned and eventually closed by the caller.
`candidates` is a list or tuple of zero-argument callables; each returns a
new connected blocking socket or raises `OSError`. The relay owns and closes
every backend it accepts. An invalid candidate container, count or
non-callable entry raises `ValueError` before the client is read and before
any factory runs.

The relay reads one `hello` line, then hands that exact frame to candidates
in order. A candidate is selected only when its handshake response is
complete and valid: a version the client offered and this project knows,
exactly that version's operation set, no repeats, and all of the client's
`requires`. Connection failures, timeouts, EOF, `error` replies, and
malformed responses skip that candidate. No factory is called twice.

```python
import socket
import session

def connect_to(host, port):
    return socket.create_connection((host, port), timeout=2)

client = socket.create_connection(("127.0.0.1", 9000), timeout=5)
try:
    session.relay(client, (
        lambda: connect_to("127.0.0.1", 9001),
        lambda: connect_to("127.0.0.1", 9002),
    ))
finally:
    client.close()
```

The caller sets finite socket timeouts for the first `hello` read and for
backend negotiation. A corrupt first client frame gets the existing
handshake error and no backend is contacted. If every candidate is skipped
the client receives `{"error": "no compatible backend"}` and EOF; failed
candidate error frames are never forwarded.

After selection the backend's own `welcome` frame is published, then both
directions are pumped byte-for-byte. The only frame sent to any failed
candidate is that one `hello`. Requests the client wrote behind its `hello`
reach the winner unchanged, in order, exactly once. Each direction keeps at
most 16 KiB of already-read business bytes, and a stalled reader holds back
only its own direction.

### Half-closes and unknown results

Each clean EOF is relayed as a half-close (`shutdown(SHUT_WR)`), so after the
client half-closes its send side it can still read the backend's remaining
`total` frames or business errors until the response stream ends. If the
selected backend disappears after some responses were delivered, those
responses stay valid and the client then reads EOF. The relay never
fabricates a `total`, re-sends `welcome`, or retries the request on another
backend: a missing response means the caller must treat that result as
unknown. The counter lives only on the winning connection.

## Run locally

Python 3.9+ and a POSIX host providing local socket pairs. The sample uses two actual local socket connections and self-generated counter frames.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
.venv/bin/python -B relay_demo.py
```

Expected demonstration output

```text
legacy_version=1 unnegotiated_batch=rejected legacy_total=2 modern_version=2 batch_total=5
```

`relay_demo.py` prints the observed version, how many frames each failed
candidate really received, the client's main results, and how many times a
spare factory was tried after the selected backend died.
