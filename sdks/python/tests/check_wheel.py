"""Import and run the quickstart from a clean wheel installation."""

from __future__ import annotations

import asyncio
import os
import re
import sys
from importlib import metadata
from pathlib import Path
from tempfile import TemporaryDirectory

import takt


def verify_install(resolution: str) -> None:
    dist = metadata.distribution("takt-sdk")
    assert dist.version == takt.__version__
    assert Path(takt.__file__).is_relative_to(sys.prefix)
    assert Path(takt.__file__).with_name("py.typed").exists()
    for requirement in dist.requires or ():
        match = re.fullmatch(r"([\w-]+)>=([\d.]+)", requirement)
        assert match is not None, f"check version constraint for {requirement}"
        name, minimum = match.groups()
        actual = metadata.version(name)
        print(f"{name}=={actual}", flush=True)
        if resolution == "lowest":
            assert actual == minimum, (name, actual, minimum)


async def smoke(quickstart: str, directory: Path) -> None:
    config = directory / "node.toml"
    config.write_text('grpc_addr = "127.0.0.1:0"\nhttp_addr = "127.0.0.1:0"\n')
    daemon = await asyncio.create_subprocess_exec(
        os.environ["TAKTD_BIN"], "--config", config, cwd=directory, stdout=asyncio.subprocess.PIPE
    )
    try:
        assert daemon.stdout is not None
        line = await asyncio.wait_for(daemon.stdout.readline(), 10)
        match = re.match(rb"grpc=(\S+) ", line)
        assert match is not None, "taktd did not bind"
        env = {**os.environ, "TAKT_ENDPOINT": match[1].decode()}
        # Repeated runs against one daemon must create distinct jobs.
        for _ in range(2):
            proc = await asyncio.create_subprocess_exec(
                sys.executable, "-I", quickstart, env=env, cwd=directory
            )
            try:
                assert await asyncio.wait_for(proc.wait(), timeout=30) == 0
            finally:
                if proc.returncode is None:
                    proc.kill()
                    await proc.wait()
    finally:
        if daemon.returncode is None:
            daemon.terminate()
            try:
                await asyncio.wait_for(daemon.wait(), timeout=20)
            except asyncio.TimeoutError:
                daemon.kill()
                await daemon.wait()
                raise
        assert daemon.returncode == 0


if __name__ == "__main__":
    verify_install(sys.argv[2])
    with TemporaryDirectory() as root:
        asyncio.run(smoke(sys.argv[1], Path(root)))
