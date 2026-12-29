# Takt Python SDK

An async client, worker and resource governor for Python 3.10+. The SDK uses
`grpc.aio`, `protobuf` and `xxhash`. Run each client on one event loop.

## First job

Install a compatible release with `python -m pip install 'takt-sdk>=0.1.1,<0.2'`.
To use a checkout instead, run `uv sync --locked` from `sdks/python`.
Start a local `taktd` on its default ports and run the [quickstart](examples/quickstart.py).

```sh
uv run --locked python examples/quickstart.py
```

The example submits a new job on every run, starts a worker, waits up to five
seconds for success and drains the worker on every exit. Set `TAKT_ENDPOINT`
to override `127.0.0.1:7233`. The example needs no configured resource pool.

## Connecting and processing work

Use `takt.Config(address=...)` for standalone and `takt.Config(seeds=[...])`
for HA. Only configured addresses receive credentials. Choose a unique
`worker_id` per concurrent worker and keep it stable during reconnects.
Each data shard grants the configured credits independently. For example,
four credits across sixteen shards permit up to 64 concurrent callbacks.

A worker watches topology once across its shard sessions. Stop via the event
passed to `worker.run(stop)` and await that task before closing the client.
Pending registrations stop immediately. Registered sessions drain in-flight
handlers and wait for completion acknowledgements. If a session loses
transport progress, an unacknowledged operation may already have committed.
Use idempotency keys for external effects. Set `drain_timeout` in seconds on
`worker.run` to bound the graceful phase. When a same-ID replacement is
confirmed, the old worker exits with `WorkerReplacedError` and stops retrying.

A routed call spends its `timeout` budget across all attempts, including
backoff and discovery. Workers discover and watch topology with their
own credential. Closing the shared client is final.

The [SDK guide](../../docs/python-sdk.md) covers routing, governor usage,
cancellation and typed errors.

## Development and release checks

From the repository root with a built release daemon and `uv` installed, run

```sh
make python-check
PYTHON_VERSION="3.10 3.11 3.12 3.13" sdks/python/check-release.sh
```

The release check builds a wheel and uses isolated environments for both the
lowest and highest compatible runtime dependency versions. It checks the
external example with mypy, races registration against shutdown and runs
two real jobs per environment.
