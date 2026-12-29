# Takt Python SDK (`takt-sdk`)

Official async Python SDK for [Takt](../../README.md) (`asyncio` + `grpcio`).

## Install

```sh
pip install takt-sdk
# or with uv:
uv add takt-sdk
```

Requires Python 3.10+.

## Features

- **Pure-Python async (`asyncio` + `grpc.aio`)**: Zero Rust or C++ toolchain required to install.
- **Exact XXH3-64 consistent shard routing**: Matches Rust (`takt-sdk`) and Go (`sdks/go`) shard placement byte-for-byte.
- **Topology-aware HA & Multi-Raft client**: Per-shard and per-pool redirect epoch tracking, seed allow-list for credentials, safe retry rules, and linearizable reads.
- **Credit-paced bidirectional Worker**: Shared single `WatchTopology` stream across all shards, decoupled outbound flow control so `Cancel` frames are never blocked by backpressure, exact `asyncio.Task` cancellation, and independent bidirectional drain timeouts.
- **Zero-leak diagnostics**: Redacted `__repr__` / `__str__` across all SDK types so tokens, payloads, and checkpoints never leak into logs or tracebacks.

## Quick Example

```python
import asyncio
import os
import uuid
import takt
from takt.v1 import takt_pb2 as v1


async def handle_refresh(inv: takt.Invocation) -> takt.Outcome:
    grants = await inv.governor.acquire_batch([takt.Demand.scoped("shared", 1)])
    try:
        await inv.governor.report_all(grants, takt.CallOutcome.HEALTHY)
    except asyncio.CancelledError:
        raise
    return takt.Outcome.completed()


async def main() -> None:
    endpoint = os.environ.get("TAKT_ENDPOINT", "127.0.0.1:7233")
    async with takt.Client(takt.Config(address=endpoint)) as client:
        job_id = str(uuid.uuid4())
        await client.submit_job(
            v1.JobSpec(
                id=job_id,
                shard_key="demo",
                namespace="example",
                idempotency_key="py-demo-1",
                work=v1.WorkPayload(kind="refresh"),
                execution=v1.ExecutionSpec(
                    timeout_ms=5000,
                    max_failures=2,
                    fixed=v1.FixedBackoff(),
                ),
                retention_hold=takt.RetentionHold.RECLAIMABLE,
            )
        )
        stop = asyncio.Event()
        worker = takt.Worker(
            client=client,
            worker_id="py-runner-1",
            credits=4,
            handlers={"refresh": handle_refresh},
        )
        task = asyncio.create_task(worker.run(stop))
        while True:
            view = await client.job_with_key(job_id, "demo")
            if view.summary.phase == v1.JOB_PHASE_SUCCEEDED:
                break
            await asyncio.sleep(0.05)
        stop.set()
        await task


if __name__ == "__main__":
    asyncio.run(main())
```

## Development & Tests

```sh
cd sdks/python
uv sync
uv run ruff check src tests
uv run mypy src
TAKTD_BIN=../../target/release/taktd uv run pytest -v
```
