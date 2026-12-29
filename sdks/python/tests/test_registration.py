"""Run the registration/stop race from source and from the installed wheel."""

from __future__ import annotations

import asyncio
import unittest
from unittest.mock import patch

import takt
from takt.v1 import takt_pb2 as v1
from takt.v1 import takt_pb2_grpc as rpc


class RegistrationRace(unittest.IsolatedAsyncioTestCase):
    async def test_stop_as_first_write_completes(self) -> None:
        async def handler(_: takt.Invocation) -> takt.Outcome:
            raise AssertionError("no work was registered")

        async with takt.Client(takt.Config(address="127.0.0.1:1")) as client:
            worker = takt.Worker(client=client, worker_id="race", handlers={"work": handler})
            # Cover both sides of the scheduler turn in which the write and
            # cancellation finish together on Python 3.10 and 3.11.
            for turns in range(10):
                with self.subTest(turns=turns), patch.object(rpc, "WorkerServiceStub") as stub:
                    stream = RegisterStream(turns)
                    stub.return_value.Session.return_value = stream
                    task = asyncio.create_task(worker.run(stream.stop))
                    try:
                        done, _ = await asyncio.wait({task}, timeout=1)
                        self.assertTrue(done, "registration writer failed to exit")
                        task.result()
                        self.assertTrue(stream.closed.is_set())
                        self.assertTrue(stream.reader_joined.is_set())
                    finally:
                        task.cancel()
                        await asyncio.gather(task, return_exceptions=True)


class RegisterStream:
    def __init__(self, turns: int) -> None:
        self.turns = turns
        self.stop = asyncio.Event()
        self.closed = asyncio.Event()
        self.reader_joined = asyncio.Event()

    async def read(self) -> None:
        try:
            await self.closed.wait()
            raise asyncio.CancelledError
        finally:
            self.reader_joined.set()

    async def write(self, frame: v1.WorkerFrame) -> None:
        assert frame.HasField("register")
        self.stop.set()
        for _ in range(self.turns):
            await asyncio.sleep(0)
        if self.closed.is_set():
            raise asyncio.CancelledError

    def cancel(self) -> None:
        self.closed.set()


if __name__ == "__main__":
    unittest.main()
