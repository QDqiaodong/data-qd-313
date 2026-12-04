# Versioned telemetry sessions

The first JSON line on a connected stream is a `hello` with offered protocol `versions` and minimum required operations in `requires`. The server chooses the highest shared version satisfying those operations, or returns a handshake error. Version 1 supports single counter increments. Version 2 also supports atomic batches. Each message uses the operations negotiated for that session, and rejected operations leave the session counter unchanged.

`session.serve` processes one blocking bidirectional socket with a 4 KiB frame limit. The caller owns endpoints, lifecycle and timeouts. Use trusted local peers. The counter is scoped to the live connection. There is no authentication or persistent store.

## Run locally

Python 3.9+ and a POSIX host providing local socket pairs. The sample uses two actual local socket connections and self-generated counter frames.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
```

Expected demonstration output

```text
legacy_version=1 unnegotiated_batch=rejected legacy_total=2 modern_version=2 batch_total=5
```
