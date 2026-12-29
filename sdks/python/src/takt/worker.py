"""Credit-paced async bidirectional gRPC Worker for Takt."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Callable, Mapping
from typing import Any

import grpc

from takt.client import Client
from takt.errors import InvalidConfigError, SessionError, decode_redirect
from takt.governor import GovernorClient
from takt.types import Handler, Invocation, Outcome
from takt.v1 import takt_pb2 as v1
from takt.v1 import takt_pb2_grpc as rpc


def _valid_frame(frame: v1.EngineFrame, registered: bool) -> bool:
    which = frame.WhichOneof("payload")
    if which == "registered":
        return not registered
    if which in ("dispatch", "cancel", "complete_ack", "heartbeat_ack"):
        return registered
    return False


def _session_error(err: grpc.aio.AioRpcError) -> Exception:
    if err.code() in (
        grpc.StatusCode.UNAUTHENTICATED,
        grpc.StatusCode.PERMISSION_DENIED,
        grpc.StatusCode.INVALID_ARGUMENT,
    ):
        return InvalidConfigError(f"session rejected ({err.code().name})")
    return SessionError(f"worker session closed ({err.code().name})")


class Worker:
    """Credit-paced async worker maintaining one direct stream per data shard."""

    def __init__(
        self,
        *,
        client: Client,
        worker_id: str,
        handlers: Mapping[str, Handler],
        credits: int = 16,
        on_cancel: Callable[[int], None] | None = None,
        on_handler_error: Callable[[str, Exception], None] | None = None,
    ) -> None:
        self._client = client
        self._worker_id = worker_id
        self._handlers = dict(handlers)
        self._credits = credits
        self._on_cancel = on_cancel
        self._on_handler_error = on_handler_error

    def __repr__(self) -> str:
        return "takt.Worker([redacted])"

    __str__ = __repr__

    async def run(self, stop: asyncio.Event) -> None:
        """Run all shard sessions until `stop` is set or a fatal error occurs."""
        if not self._handlers or not (1 <= self._credits <= 4096):
            raise InvalidConfigError("handlers must be non-empty and credits in 1..=4096")
        routes = self._client.routes
        if routes.ha:
            await routes.discover(stop)
            if stop.is_set():
                return

        child_stop = asyncio.Event()

        async def _forward_stop() -> None:
            await stop.wait()
            child_stop.set()

        stop_task = asyncio.create_task(_forward_stop())
        watch_task = (
            asyncio.create_task(routes.watch_shared(child_stop)) if routes.ha else None
        )
        shard_tasks = [
            asyncio.create_task(self._run_shard(shard, child_stop))
            for shard in range(1, routes.total + 1)
        ]

        first_error: BaseException | None = None
        try:
            pending = set(shard_tasks)
            while pending:
                done, pending = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
                for task in done:
                    exc = task.exception()
                    if exc is not None and first_error is None:
                        first_error = exc
                        child_stop.set()
        finally:
            child_stop.set()
            stop_task.cancel()
            if watch_task is not None:
                watch_task.cancel()
            for task in shard_tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(
                stop_task,
                *([] if watch_task is None else [watch_task]),
                *shard_tasks,
                return_exceptions=True,
            )

        if first_error is not None:
            raise first_error

    async def _run_shard(self, shard: int, stop: asyncio.Event) -> None:
        routes = self._client.routes
        attempt = 0
        while not stop.is_set():
            if routes.ha and attempt > 0:
                await routes.refresh()
            target = routes.target_for(shard)
            channel = routes.channel_for(shard)
            try:
                reset_attempt = await self._session(shard, target, channel, stop)
                if reset_attempt:
                    attempt = 0
                return
            except SessionError:
                if not routes.ha or stop.is_set():
                    raise
            if not await routes.backoff(attempt, stop):
                return
            attempt += 1

    async def _session(
        self,
        shard: int,
        target: str,
        channel: grpc.aio.Channel,
        stop: asyncio.Event,
    ) -> bool:
        routes = self._client.routes
        stub = rpc.WorkerServiceStub(channel)  # type: ignore[no-untyped-call]
        stream = stub.Session(metadata=routes.worker_metadata())

        register = v1.WorkerRegister(
            worker_id=self._worker_id,
            shard_id=shard,
            kinds=sorted(self._handlers.keys()),
            max_credits=self._credits,
        )
        try:
            await stream.write(v1.WorkerFrame(register=register))
        except grpc.aio.AioRpcError as err:
            redirect = decode_redirect(err.trailing_metadata())
            if redirect is not None:
                routes.accept_redirect(redirect)
            raise _session_error(err) from None

        active: dict[int, asyncio.Task[None]] = {}
        outbound: asyncio.Queue[v1.WorkerFrame] = asyncio.Queue(maxsize=64)
        session_dead = asyncio.Event()
        writer_error: list[Exception] = []
        last_write = [time.monotonic()]
        last_read = [time.monotonic()]
        registered = False
        draining = False
        drain_sent = False
        heartbeat_s = 5.0

        async def _writer() -> None:
            try:
                while not session_dead.is_set():
                    frame = await outbound.get()
                    await stream.write(frame)
                    last_write[0] = time.monotonic()
            except grpc.aio.AioRpcError as err:
                writer_error.append(_session_error(err))
                session_dead.set()
            except asyncio.CancelledError:
                raise
            except Exception as err:
                writer_error.append(SessionError(str(err)))
                session_dead.set()

        async def _route_watcher() -> None:
            if not routes.ha:
                return
            while not session_dead.is_set():
                ev = routes.change_event()
                if routes.target_for(shard) != target:
                    session_dead.set()
                    stream.cancel()
                    return
                await ev.wait()

        async def _heartbeat_loop() -> None:
            while not session_dead.is_set():
                await asyncio.sleep(heartbeat_s)
                if session_dead.is_set():
                    return
                if draining:
                    now = time.monotonic()
                    silence = 3.0 * heartbeat_s
                    if (now - last_read[0]) >= silence or (now - last_write[0]) >= silence:
                        writer_error.append(SessionError("drain silence timeout"))
                        session_dead.set()
                        stream.cancel()
                        return
                if registered:
                    hb = v1.WorkerFrame(
                        heartbeat=v1.WorkerHeartbeat(inflight_lease_ids=list(active.keys()))
                    )
                    try:
                        outbound.put_nowait(hb)
                    except asyncio.QueueFull:
                        pass

        async def _run_handler(dispatch: v1.EngineDispatch) -> None:
            handler = self._handlers[dispatch.kind]
            inv = Invocation(
                id=dispatch.entity_id,
                kind=dispatch.kind,
                namespace=dispatch.namespace,
                entity_kind=dispatch.entity_kind,
                lease_id=dispatch.lease_id,
                window=dispatch.monitor_window,
                revision=dispatch.monitor_revision,
                deadline_ms=dispatch.deadline_ms,
                payload_version=dispatch.payload_version,
                payload=dispatch.payload,
                checkpoint=dispatch.checkpoint,
                governor=GovernorClient(routes, dispatch.lease_id, dispatch.fencing_token),
            )
            try:
                outcome = await handler(inv)
                if not isinstance(outcome, Outcome):
                    outcome = Outcome.retryable()
            except asyncio.CancelledError:
                outcome = Outcome.retryable()
            except Exception as err:
                if self._on_handler_error is not None:
                    self._on_handler_error(dispatch.kind, err)
                outcome = Outcome.retryable()
            if session_dead.is_set():
                return
            complete = v1.WorkerFrame(
                complete=v1.WorkerComplete(
                    lease_id=dispatch.lease_id,
                    fencing_token=dispatch.fencing_token,
                    outcome=outcome.proto,
                    credit_replenish=1,
                )
            )
            await outbound.put(complete)

        writer_task = asyncio.create_task(_writer())
        route_task = asyncio.create_task(_route_watcher())
        hb_task = asyncio.create_task(_heartbeat_loop())
        stop_wait = asyncio.create_task(stop.wait())
        dead_wait = asyncio.create_task(session_dead.wait())

        try:
            while True:
                read_task: asyncio.Task[Any] = asyncio.create_task(stream.read())
                wait_set: set[asyncio.Task[Any]] = {read_task, dead_wait}
                if not draining:
                    wait_set.add(stop_wait)

                done, _ = await asyncio.wait(wait_set, return_when=asyncio.FIRST_COMPLETED)

                if dead_wait in done:
                    read_task.cancel()
                    if writer_error:
                        raise writer_error[0]
                    raise SessionError("route moved or stream closed")

                if stop_wait in done and not draining:
                    if not registered:
                        read_task.cancel()
                        stream.cancel()
                        return False
                    draining = True
                    now = time.monotonic()
                    last_read[0] = now
                    last_write[0] = now
                    await outbound.put(v1.WorkerFrame(drain=v1.WorkerDrain()))
                    drain_sent = True
                    if read_task not in done:
                        # Continue awaiting the pending read_task in the next iteration.
                        try:
                            frame = await self._await_read_or_dead(read_task, dead_wait)
                        except grpc.aio.AioRpcError as err:
                            raise self._handle_rpc_eof(err, stream, routes) from None
                    else:
                        frame = read_task.result()
                else:
                    frame = read_task.result()

                if frame is grpc.aio.EOF:
                    trailers = await stream.trailing_metadata()
                    redirect = decode_redirect(trailers)
                    if redirect is not None:
                        routes.accept_redirect(redirect)
                    if registered and drain_sent and not active:
                        return True
                    raise SessionError("stream closed with active or un-drained work")

                last_read[0] = time.monotonic()
                if not _valid_frame(frame, registered):
                    raise SessionError("invalid engine frame ordering")

                which = frame.WhichOneof("payload")
                if which == "registered":
                    registered = True
                    ms = frame.registered.heartbeat_interval_ms
                    if ms <= 0:
                        raise SessionError("invalid heartbeat interval")
                    heartbeat_s = max(0.001, ms / 1000.0)
                    hb_task.cancel()
                    hb_task = asyncio.create_task(_heartbeat_loop())
                elif which == "cancel":
                    lease_id = frame.cancel.lease_id
                    if self._on_cancel is not None:
                        self._on_cancel(lease_id)
                    handler_task = active.get(lease_id)
                    if handler_task is not None:
                        handler_task.cancel()
                elif which == "complete_ack":
                    active.pop(frame.complete_ack.lease_id, None)
                elif which == "dispatch":
                    d = frame.dispatch
                    if (
                        d.kind not in self._handlers
                        or d.lease_id in active
                        or len(active) >= self._credits
                    ):
                        raise SessionError("invalid dispatch or credit overflow")
                    active[d.lease_id] = asyncio.create_task(_run_handler(d))
                elif which == "heartbeat_ack":
                    pass
        except grpc.aio.AioRpcError as err:
            raise self._handle_rpc_eof(err, stream, routes) from None
        finally:
            session_dead.set()
            stream.cancel()
            for task in list(active.values()):
                task.cancel()
            bg_tasks: tuple[asyncio.Task[Any], ...] = (
                writer_task,
                route_task,
                hb_task,
                stop_wait,
                dead_wait,
            )
            for bg_task in bg_tasks:
                bg_task.cancel()
            await asyncio.gather(
                *bg_tasks,
                *active.values(),
                return_exceptions=True,
            )

    async def _await_read_or_dead(
        self,
        read_task: asyncio.Task[Any],
        dead_wait: asyncio.Task[bool],
    ) -> Any:
        done, _ = await asyncio.wait(
            {read_task, dead_wait}, return_when=asyncio.FIRST_COMPLETED
        )
        if dead_wait in done and read_task not in done:
            read_task.cancel()
            raise SessionError("session closed during drain")
        return read_task.result()

    def _handle_rpc_eof(
        self,
        err: grpc.aio.AioRpcError,
        stream: grpc.aio.StreamStreamCall[v1.WorkerFrame, v1.EngineFrame],
        routes: object,
    ) -> Exception:
        redirect = decode_redirect(err.trailing_metadata())
        if redirect is not None and hasattr(routes, "accept_redirect"):
            routes.accept_redirect(redirect)
        return _session_error(err)
