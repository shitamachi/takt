"""Session races with protocol-level barriers instead of time-based ordering."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import grpc
import pytest

import takt
from takt.v1 import takt_pb2 as v1
from takt.v1 import takt_pb2_grpc as rpc
from takt.worker import _Session, _session_error


class Stream:
    """A single writer, independent inbound frames and explicit delivery barriers."""

    def __init__(self, interval: int = 1000) -> None:
        self.interval = interval
        self.inbound: asyncio.Queue[Any] = asyncio.Queue()
        self.connected = asyncio.Event()
        self.worker_id = ""
        self.writing = asyncio.Event()
        self.deliver = asyncio.Event()
        self.deliver.set()
        self.drain = asyncio.Event()
        self.ack = asyncio.Event()
        self.ack.set()
        self.heartbeat = asyncio.Event()
        self.accept = asyncio.Event()
        self.accept.set()
        self.heartbeat_acks = True
        self.active: set[int] = set()
        self.completions: list[int] = []
        self.handled = asyncio.Event()
        self.closed = False

    def dispatch(self, lease: int) -> None:
        self.active.add(lease)
        self.inbound.put_nowait(v1.EngineFrame(dispatch=dispatch(lease)))

    def cancel_lease(self, lease: int) -> None:
        self.inbound.put_nowait(v1.EngineFrame(cancel=v1.EngineCancel(lease_id=lease)))

    def cancel(self) -> None:
        self.closed = True

    async def read(self) -> Any:
        return await self.inbound.get()

    async def write(self, frame: v1.WorkerFrame) -> None:
        which = frame.WhichOneof("payload")
        if which == "register":
            self.worker_id = frame.register.worker_id
            self.connected.set()
            await self.accept.wait()
            self.inbound.put_nowait(
                v1.EngineFrame(
                    registered=v1.EngineRegistered(
                        shard_id=frame.register.shard_id, heartbeat_interval_ms=self.interval
                    )
                )
            )
            return
        self.writing.set()
        await self.deliver.wait()
        if which == "complete":
            lease = frame.complete.lease_id
            assert frame.complete.credit_replenish == 1
            assert frame.complete.fencing_token.term == lease
            self.completions.append(lease)
            self.handled.set()
            await self.ack.wait()
            self.active.remove(lease)
            self.inbound.put_nowait(
                v1.EngineFrame(complete_ack=v1.EngineCompleteAck(lease_id=lease))
            )
        elif which == "drain":
            self.drain.set()
        elif which == "heartbeat":
            self.heartbeat.set()
            if self.heartbeat_acks:
                self.inbound.put_nowait(v1.EngineFrame(heartbeat_ack=v1.EngineHeartbeatAck()))
        if self.drain.is_set() and not self.active:
            self.inbound.put_nowait(grpc.aio.EOF)


def dispatch(lease: int) -> v1.EngineDispatch:
    return v1.EngineDispatch(
        kind="work", lease_id=lease, fencing_token=v1.FencingToken(shard_id=1, term=lease)
    )


async def success(_: takt.Invocation) -> takt.Outcome:
    return takt.Outcome.completed()


@asynccontextmanager
async def running(
    monkeypatch: pytest.MonkeyPatch,
    stream: Stream,
    handler: takt.Handler = success,
    *,
    credits: int = 66,
    drain_timeout: float | None = None,
    **hooks: Any,
) -> AsyncIterator[tuple[asyncio.Event, asyncio.Task[None]]]:
    monkeypatch.setattr(rpc.WorkerServiceStub, "__init__", lambda self, ch: None)
    monkeypatch.setattr(
        rpc.WorkerServiceStub, "Session", lambda self, **kwargs: stream, raising=False
    )
    async with takt.Client(takt.Config(address="127.0.0.1:1")) as client:
        worker = takt.Worker(
            client=client,
            worker_id="session",
            handlers={"work": handler},
            credits=credits,
            **hooks,
        )
        stop = asyncio.Event()
        task = asyncio.create_task(worker.run(stop, drain_timeout=drain_timeout))
        try:
            await asyncio.wait_for(stream.connected.wait(), 1)
            yield stop, task
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)


async def test_cancel_before_first_handler_poll_still_returns_credit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen = False
    sent: list[v1.WorkerFrame] = []

    class Capture:
        async def write(self, frame: v1.WorkerFrame) -> None:
            sent.append(frame)

        def cancel(self) -> None:
            pass

    monkeypatch.setattr(rpc.WorkerServiceStub, "__init__", lambda self, ch: None)
    monkeypatch.setattr(
        rpc.WorkerServiceStub, "Session", lambda self, **kwargs: Capture(), raising=False
    )

    async def handler(_: takt.Invocation) -> takt.Outcome:
        nonlocal seen
        seen = True
        return takt.Outcome.completed()

    async with takt.Client(takt.Config(address="127.0.0.1:1")) as client:
        worker = takt.Worker(client=client, worker_id="new", handlers={"work": handler})
        session = _Session(worker, v1.WorkerRegister(shard_id=1, max_credits=1))
        try:
            session._receive(
                v1.EngineFrame(
                    registered=v1.EngineRegistered(shard_id=1, heartbeat_interval_ms=1000)
                )
            )
            session._wake.clear()  # consume the registration notification
            session._receive(v1.EngineFrame(dispatch=dispatch(1)))
            session._receive(v1.EngineFrame(cancel=v1.EngineCancel(lease_id=1)))
            await asyncio.wait_for(session._wake.wait(), 1)
            assert not seen
            assert list(session._ready) == [1]
            ack = v1.EngineFrame(complete_ack=v1.EngineCompleteAck(lease_id=1))
            with pytest.raises(takt.WorkerProtocolError):
                session._receive(ack)
            await session._send_completion(session._ready.popleft())
            complete = sent[0].complete
            assert complete.credit_replenish == 1
            assert complete.outcome.WhichOneof("kind") == "retryable"
            session._receive(ack)
            assert not session._active
            with pytest.raises(takt.WorkerProtocolError):
                session._receive(ack)
        finally:
            session._stream.cancel()


@pytest.mark.parametrize("stage", ["handler", "queued", "sent"])
async def test_cancel_preserves_exactly_one_completion(
    monkeypatch: pytest.MonkeyPatch, stage: str
) -> None:
    stream = Stream()
    cancelled = asyncio.Event()
    entered = asyncio.Event()
    target = 66 if stage == "queued" else 1
    if stage == "queued":
        stream.deliver.clear()
    if stage == "sent":
        stream.ack.clear()

    async def handler(inv: takt.Invocation) -> takt.Outcome:
        if inv.lease_id == target:
            entered.set()
            if stage == "handler":
                await asyncio.Future()
        return takt.Outcome.completed()

    async with running(monkeypatch, stream, handler, on_cancel=lambda _: cancelled.set()) as (
        stop,
        task,
    ):
        for lease in range(1, target + 1):
            stream.dispatch(lease)
        await asyncio.wait_for(entered.wait(), 1)
        if stage == "queued":
            await asyncio.wait_for(stream.writing.wait(), 1)
        if stage == "sent":
            await asyncio.wait_for(stream.handled.wait(), 1)
        stream.cancel_lease(target)
        await asyncio.wait_for(cancelled.wait(), 1)
        stop.set()
        stream.deliver.set()
        stream.ack.set()
        await asyncio.wait_for(task, 1)
        assert sorted(stream.completions) == list(range(1, target + 1))
        assert not stream.active and stream.closed and stream.drain.is_set()


async def test_stop_interrupts_initial_registration(monkeypatch: pytest.MonkeyPatch) -> None:
    stream = Stream()
    stream.accept.clear()
    async with running(monkeypatch, stream) as (stop, task):
        stop.set()
        await asyncio.wait_for(task, 1)
        assert stream.closed and not stream.drain.is_set()


@pytest.mark.parametrize("drain", [False, True])
@pytest.mark.parametrize("stall", ["reader", "writer"])
async def test_stalled_transport_fails_without_waiting_for_delivery(
    monkeypatch: pytest.MonkeyPatch, stall: str, drain: bool
) -> None:
    stream = Stream(interval=30)
    cancelled = asyncio.Event()
    if stall == "writer":
        stream.deliver.clear()
    else:
        stream.heartbeat_acks = False

    async def handler(_: takt.Invocation) -> takt.Outcome:
        if stall == "reader":
            await asyncio.Future()
        return takt.Outcome.completed()

    async def keep_readable() -> None:
        while True:
            stream.inbound.put_nowait(v1.EngineFrame(heartbeat_ack=v1.EngineHeartbeatAck()))
            await asyncio.sleep(0.01)

    async with running(monkeypatch, stream, handler, on_cancel=lambda _: cancelled.set()) as (
        stop,
        task,
    ):
        n = 65 if stall == "writer" else 1
        for lease in range(1, n + 1):
            stream.dispatch(lease)
        await asyncio.wait_for(stream.writing.wait(), 1)
        peer = None
        if stall == "writer":
            peer = asyncio.create_task(keep_readable())
            stream.cancel_lease(n)
            await asyncio.wait_for(cancelled.wait(), 1)
        if drain:
            stop.set()
        try:
            with pytest.raises(takt.SessionError, match="stalled"):
                await asyncio.wait_for(task, 1)
            assert stream.closed
            if stall == "reader":
                assert stream.heartbeat.is_set()
        finally:
            if peer is not None:
                peer.cancel()
                await asyncio.gather(peer, return_exceptions=True)


async def test_failing_hook_stops_session_and_joins_handlers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stream = Stream()
    joined = asyncio.Event()

    async def handler(inv: takt.Invocation) -> takt.Outcome:
        if inv.lease_id == 2:
            raise RuntimeError("private")
        try:
            await asyncio.Future()
        finally:
            joined.set()
        return takt.Outcome.completed()

    def hook(_: str, err: Exception) -> None:
        raise ValueError("private callback detail") from err

    async with running(monkeypatch, stream, handler, on_handler_error=hook) as (_, task):
        stream.dispatch(1)
        stream.dispatch(2)
        with pytest.raises(takt.InvalidConfigError, match="callback failed") as caught:
            await asyncio.wait_for(task, 1)
        assert joined.is_set() and stream.closed
        assert "private" not in str(caught.value)


async def test_stop_during_seed_discovery_joins_pending_call(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    querying, joined, stop = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def refresh(*, worker: bool) -> None:
        assert worker
        querying.set()
        try:
            await asyncio.Future()
        finally:
            joined.set()

    client = takt.Client(takt.Config(seeds=["127.0.0.1:1"]))
    monkeypatch.setattr(client.routes, "refresh", refresh)
    worker = takt.Worker(client=client, worker_id="new", handlers={"work": success})
    task = asyncio.create_task(worker.run(stop))
    await asyncio.wait_for(querying.wait(), 1)
    stop.set()
    await asyncio.wait_for(task, 1)
    assert joined.is_set()


async def test_route_move_retires_pending_registration_and_reuses_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = takt.Client(takt.Config(seeds=["127.0.0.1:1", "127.0.0.1:2"]))
    routes = client.routes
    routes.learn(v1.ClusterTopology(total_shards=1, epoch=1))
    streams = [Stream(), Stream()]
    streams[0].accept.clear()

    async def refresh(*, worker: bool) -> None:
        assert worker
        pass

    async def watch(stop: asyncio.Event) -> None:
        await streams[0].connected.wait()
        routes.learn(
            v1.ClusterTopology(
                total_shards=1,
                epoch=2,
                nodes=[v1.NodeInfo(node_id=2, client_addr="127.0.0.1:2")],
                shards=[v1.ShardRoute(shard_id=1, leader_node_id=2)],
            )
        )
        await stop.wait()

    class Stub:
        def __init__(self, index: int) -> None:
            self.index = index

        def Session(self, **kwargs: Any) -> Stream:
            return streams[self.index]

    monkeypatch.setattr(routes, "refresh", refresh)
    monkeypatch.setattr(routes, "watch_shared", watch)
    monkeypatch.setattr(routes, "_channel_at", lambda index: index)
    monkeypatch.setattr(rpc, "WorkerServiceStub", Stub)
    worker = takt.Worker(client=client, worker_id="stable", handlers={"work": success})
    stop = asyncio.Event()
    task = asyncio.create_task(worker.run(stop))
    try:
        await asyncio.wait_for(streams[1].connected.wait(), 1)
        assert streams[0].closed
        streams[1].dispatch(1)
        await asyncio.wait_for(streams[1].handled.wait(), 1)
        stop.set()
        await asyncio.wait_for(task, 1)
        assert streams[1].closed and streams[1].drain.is_set()
        assert streams[0].worker_id == streams[1].worker_id == "stable"
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


async def test_healthy_session_can_drain_a_slow_handler(monkeypatch: pytest.MonkeyPatch) -> None:
    stream = Stream(interval=30)
    started = asyncio.Event()
    finish = asyncio.Event()

    async def handle(_: takt.Invocation) -> takt.Outcome:
        started.set()
        await finish.wait()
        return takt.Outcome.completed()

    async with running(monkeypatch, stream, handle) as (stop, task):
        stream.dispatch(1)
        await asyncio.wait_for(started.wait(), 1)
        stop.set()
        await asyncio.wait_for(stream.drain.wait(), 1)
        for _ in range(5):
            stream.heartbeat.clear()
            await asyncio.wait_for(stream.heartbeat.wait(), 1)
        finish.set()
        await asyncio.wait_for(task, 1)
        assert stream.completions == [1] and not stream.active


async def test_external_cancellation_joins_live_handler(monkeypatch: pytest.MonkeyPatch) -> None:
    stream = Stream()
    started, joined = asyncio.Event(), asyncio.Event()

    async def handle(_: takt.Invocation) -> takt.Outcome:
        started.set()
        try:
            await asyncio.Future()
        finally:
            joined.set()
        return takt.Outcome.completed()

    async with running(monkeypatch, stream, handle) as (_, task):
        stream.dispatch(1)
        await asyncio.wait_for(started.wait(), 1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 1)
        assert joined.is_set() and stream.closed and not stream.completions


@pytest.mark.parametrize("mismatch", ["registration", "token", "heartbeat"])
async def test_reject_wrong_shard_or_invalid_heartbeat_before_dispatch(
    monkeypatch: pytest.MonkeyPatch, mismatch: str
) -> None:
    stream = Stream()
    entered = False

    async def handler(_: takt.Invocation) -> takt.Outcome:
        nonlocal entered
        entered = True
        return takt.Outcome.completed()

    stream.inbound.put_nowait(
        v1.EngineFrame(
            registered=v1.EngineRegistered(
                shard_id=2 if mismatch == "registration" else 1,
                heartbeat_interval_ms=0 if mismatch == "heartbeat" else 1000,
            )
        )
    )
    bad = dispatch(1)
    if mismatch == "token":
        bad.fencing_token.shard_id = 2
    stream.inbound.put_nowait(v1.EngineFrame(dispatch=bad))
    async with running(monkeypatch, stream, handler) as (_, task):
        with pytest.raises(takt.WorkerProtocolError):
            await asyncio.wait_for(task, 1)
    assert stream.closed and not entered


async def test_early_ack_cannot_free_a_running_credit(monkeypatch: pytest.MonkeyPatch) -> None:
    stream = Stream()
    started, joined = asyncio.Event(), asyncio.Event()
    entries: list[int] = []

    async def handler(inv: takt.Invocation) -> takt.Outcome:
        entries.append(inv.lease_id)
        started.set()
        try:
            await asyncio.Future()
        finally:
            joined.set()
        return takt.Outcome.completed()

    async with running(monkeypatch, stream, handler, credits=1) as (_, task):
        stream.dispatch(1)
        await asyncio.wait_for(started.wait(), 1)
        stream.inbound.put_nowait(v1.EngineFrame(complete_ack=v1.EngineCompleteAck(lease_id=1)))
        stream.dispatch(2)
        with pytest.raises(takt.WorkerProtocolError, match="acknowledgement"):
            await asyncio.wait_for(task, 1)
    assert entries == [1] and joined.is_set() and stream.closed


async def test_drain_budget_expires_waiting_for_ack(monkeypatch: pytest.MonkeyPatch) -> None:
    stream = Stream()
    stream.ack.clear()
    async with running(monkeypatch, stream, drain_timeout=0.05) as (stop, task):
        stream.dispatch(1)
        await asyncio.wait_for(stream.handled.wait(), 1)
        stop.set()
        with pytest.raises(takt.DrainTimeoutError, match="unknown"):
            await asyncio.wait_for(task, 1)
    assert stream.completions == [1] and stream.closed


@pytest.mark.parametrize("offset", [-1, 0, 1])
def test_completion_limit_counts_the_entire_frame(offset: int) -> None:
    from takt.routes import MAX_WORKER_FRAME_BYTES
    from takt.worker import _completion_frame

    token = v1.FencingToken(shard_id=1, term=7, log_index=9, attempt=1)
    limit = MAX_WORKER_FRAME_BYTES
    sample = v1.WorkerFrame(
        complete=v1.WorkerComplete(
            lease_id=1,
            fencing_token=token,
            outcome=takt.Outcome.yield_(1, bytes(limit)).proto,
            credit_replenish=1,
        )
    )
    envelope = sample.ByteSize() - limit
    original = takt.Outcome.yield_(1, bytes(limit + offset - envelope))
    sample.complete.outcome.CopyFrom(original.proto)
    assert sample.ByteSize() == limit + offset
    frame = _completion_frame(1, token, original)
    assert frame.ByteSize() <= limit and frame.complete.fencing_token == token
    assert frame.complete.credit_replenish == 1 and frame.complete.lease_id == 1
    if offset > 0:
        assert frame.complete.outcome == takt.Outcome.failed("completion exceeds frame limit").proto
    else:
        assert frame == sample


@pytest.mark.parametrize("retry", [True, False])
@pytest.mark.parametrize("reason", ["x" * 256, "界" * 86])
def test_failure_reason_limit_preserves_retry_semantics(retry: bool, reason: str) -> None:
    from takt.worker import _completion_frame

    outcome = (
        takt.Outcome.from_proto(
            v1.Outcome(retryable=v1.OutcomeRetryable(until_ms=7, reason=reason))
        )
        if retry
        else takt.Outcome.failed(reason)
    )
    expected = reason if len(reason.encode()) <= 256 else "failure reason exceeds limit"
    result = _completion_frame(1, dispatch(1).fencing_token, outcome).complete.outcome
    if retry:
        assert result.retryable.until_ms == 7 and result.retryable.reason == expected
    else:
        assert result.permanent_failure.reason == expected

def test_unmarked_session_conflict_is_not_replacement() -> None:
    err = grpc.aio.AioRpcError(
        grpc.StatusCode.ALREADY_EXISTS, grpc.aio.Metadata(), grpc.aio.Metadata()
    )
    assert isinstance(_session_error(err), takt.ConflictError)
