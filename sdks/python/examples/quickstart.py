"""Submit a job to a local taktd and process it with an async Worker."""

from __future__ import annotations

import asyncio
import os
import uuid

import takt
from takt.v1 import takt_pb2 as v1


async def handle_refresh(inv: takt.Invocation) -> takt.Outcome:
    """Process a single invocation."""
    _ = inv.payload
    return takt.Outcome.completed()


async def wait_for_success(client: takt.Client, job_id: str, key: str) -> None:
    """Return only when this run's unique job has succeeded."""
    while True:
        phase = (await client.job_with_key(job_id, key)).summary.phase
        if phase == v1.JOB_PHASE_SUCCEEDED:
            return
        if phase in (v1.JOB_PHASE_CANCELLED, v1.JOB_PHASE_SKIPPED, v1.JOB_PHASE_FAILED):
            raise RuntimeError(f"job ended with {v1.JobPhase.Name(phase)}")
        await asyncio.sleep(0.05)


async def main() -> None:
    endpoint = os.environ.get("TAKT_ENDPOINT", "127.0.0.1:7233")
    async with takt.Client(takt.Config(address=endpoint)) as client:
        job_id = str(uuid.uuid4())
        job = v1.JobSpec(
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
            retention_hold=v1.RETENTION_HOLD_RECLAIMABLE,
        )
        await client.submit_job(job, timeout=5)
        stop = asyncio.Event()
        worker = takt.Worker(
            client=client,
            worker_id=f"python-quickstart-{job_id}",
            credits=4,
            handlers={"refresh": handle_refresh},
        )
        runner = asyncio.create_task(worker.run(stop))
        try:
            await asyncio.wait_for(wait_for_success(client, job_id, job.shard_key), timeout=5)
        except asyncio.TimeoutError:
            raise TimeoutError("job did not finish within 5 seconds") from None
        finally:
            stop.set()
            await runner
        print(f"Job {job_id} succeeded")


if __name__ == "__main__":
    asyncio.run(main())
