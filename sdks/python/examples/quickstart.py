"""Quickstart example: submit a job and process it with an async Python Worker."""

from __future__ import annotations

import asyncio
import os
import uuid

import takt
from takt.v1 import takt_pb2 as v1


async def handle_refresh(inv: takt.Invocation) -> takt.Outcome:
    """Process a single invocation cleanly."""
    _ = inv.payload
    return takt.Outcome.completed()


async def main() -> None:
    endpoint = os.environ.get("TAKT_ENDPOINT", "127.0.0.1:7233")
    async with takt.Client(takt.Config(address=endpoint)) as client:
        job_id = str(uuid.uuid4())
        await client.submit_job(
            v1.JobSpec(
                id=job_id,
                shard_key="demo-group",
                namespace="example",
                idempotency_key=f"py-demo-{job_id}",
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
            worker_id="python-quickstart-worker",
            credits=4,
            handlers={"refresh": handle_refresh},
        )
        runner = asyncio.create_task(worker.run(stop))
        try:
            for _ in range(100):
                view = await client.job_with_key(job_id, "demo-group")
                if view.summary.phase == v1.JOB_PHASE_SUCCEEDED:
                    print(f"Job {job_id} succeeded")
                    break
                await asyncio.sleep(0.05)
        finally:
            stop.set()
            await runner


if __name__ == "__main__":
    asyncio.run(main())
