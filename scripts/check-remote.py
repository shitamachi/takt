"""Check the Rust example against independent, linearizable gRPC observations."""

import asyncio
import os
import re
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

import grpc
from takt.v1 import takt_pb2 as pb
from takt.v1 import takt_pb2_grpc as rpc


async def run_example(address: str, *, success: bool) -> None:
    child = await asyncio.create_subprocess_exec(
        sys.argv[1],
        env={**os.environ, "TAKT_ENDPOINT": f"http://{address}"},
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        stdout, stderr = await asyncio.wait_for(child.communicate(), 15)
        if success:
            assert child.returncode == 0 and b"succeeded" in stdout
        else:
            assert child.returncode != 0 and b"succeeded" not in stdout
            assert b"Timeout" in stderr
    finally:
        if child.returncode is None:
            child.kill()
            await child.wait()


async def check(address: str) -> None:
    async with grpc.aio.insecure_channel(address) as channel:
        control = rpc.ControlServiceStub(channel)
        request = pb.ListJobsRequest(shard_id=1, limit=8, consistency=pb.CONSISTENCY_LINEARIZABLE)
        for _ in range(2):
            await run_example(address, success=True)
        jobs = (await control.ListJobs(request, timeout=5)).jobs
        assert len({job.id for job in jobs if job.phase == pb.JOB_PHASE_SUCCEEDED}) == 2
        disabled = pb.SetDispatchRequest(shard_id=1, enabled=False)
        assert not (await control.SetDispatch(disabled, timeout=5)).dispatch_enabled
        await run_example(address, success=False)
        jobs = (await control.ListJobs(request, timeout=5)).jobs
        assert sum(job.phase == pb.JOB_PHASE_SCHEDULED for job in jobs) == 1


async def main(directory: Path) -> None:
    config = directory / "node.toml"
    config.write_text('grpc_addr = "127.0.0.1:0"\nhttp_addr = "127.0.0.1:0"\n')
    daemon = await asyncio.create_subprocess_exec(
        os.environ["TAKTD_BIN"], "--config", config, cwd=directory, stdout=asyncio.subprocess.PIPE
    )
    try:
        assert daemon.stdout is not None
        line = await asyncio.wait_for(daemon.stdout.readline(), 10)
        match = re.match(rb"grpc=(\S+) ", line)
        assert match, "taktd did not bind"
        await check(match[1].decode())
    finally:
        if daemon.returncode is None:
            daemon.terminate()
            try:
                await asyncio.wait_for(daemon.wait(), 20)
            except asyncio.TimeoutError:
                daemon.kill()
                await daemon.wait()
                raise
        assert daemon.returncode == 0


if __name__ == "__main__":
    with TemporaryDirectory() as root:
        asyncio.run(main(Path(root)))
