# Python SDK

The official async Python SDK lives in [`sdks/python`](../sdks/python) (`takt-sdk` on PyPI, imported as `takt`, Python 3.10+). It is pure Python built on `asyncio`, `grpcio`, `protobuf`, and `xxhash` — no Rust or C++ toolchain is required.

```python
import asyncio
import os
import uuid
import takt
from takt.v1 import takt_pb2 as v1


async def refresh(inv: takt.Invocation) -> takt.Outcome:
    grants = await inv.governor.acquire_batch([takt.Demand.scoped("shared", 1)])
    await inv.governor.report_all(grants, takt.CallOutcome.HEALTHY)
    return takt.Outcome.completed()


async def main() -> None:
    seeds = os.environ.get("TAKT_SEEDS", "127.0.0.1:17231,127.0.0.1:17232,127.0.0.1:17233").split(",")
    async with takt.Client(
        takt.Config(
            seeds=seeds,
            control_token=os.environ.get("TAKT_CONTROL_TOKEN"),
            worker_token=os.environ.get("TAKT_WORKER_TOKEN"),
        )
    ) as client:
        job_id = str(uuid.uuid4())
        await client.submit_job(
            v1.JobSpec(
                id=job_id,
                shard_key="group-a",
                namespace="demo",
                idempotency_key=f"refresh-{job_id}",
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
            handlers={"refresh": refresh},
        )
        task = asyncio.create_task(worker.run(stop))
        try:
            for _ in range(100):
                view = await client.job_with_key(job_id, "group-a")
                if view.summary.phase == v1.JOB_PHASE_SUCCEEDED:
                    break
                await asyncio.sleep(0.05)
        finally:
            stop.set()
            await task


if __name__ == "__main__":
    asyncio.run(main())
```

## Operating rules

- Use `Config(address=...)` for standalone and `Config(seeds=[...])` for HA or Multi-Raft. Outside loopback, configure `TlsConfig(ca_pem=..., cert_pem=..., key_pem=...)` or set `allow_insecure=True`.
- Consistent shard placement uses `XXH3_64(UTF8(shard_key or entity_id)) % total_shards + 1` — identical to the Rust and Go SDKs. Always pass the original `shard_key` to `job_with_key`, `cancel_job_with_key`, `monitor_with_key`, `ack_failure`, and `ack_terminal`.
- Single-shard helpers (`put_policy`, `job`, `cancel_job`, `monitor`) raise `RoutingRequiredError` on a known multi-shard cluster.
- Setting `stop` triggers graceful drain: the worker sends `WorkerDrain`, finishes in-flight handlers, waits for completion ACKs (bounded by three heartbeat intervals of silence in either direction), and closes cleanly. Incoming `Cancel` frames cancel the exact handler `asyncio.Task`.
- All SDK types redact tokens, payloads, and checkpoints in `__repr__` and `__str__`.

Run `make generate-python` after editing `proto/takt/v1/takt.proto`, and verify with `make python-check`.
