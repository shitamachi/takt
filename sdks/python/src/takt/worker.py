"""Credit-paced async bidirectional gRPC Worker for Takt."""

from __future__ import annotations

import asyncio
import math
from collections import deque
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from enum import Enum, auto
from typing import Any

import grpc

from takt._async import within
from takt.client import Client
from takt.errors import (
    ConflictError,
    DrainTimeoutError,
    InvalidConfigError,
    SessionError,
    WorkerProtocolError,
    WorkerReplacedError,
    decode_redirect,
    extract_bin_metadata,
)
from takt.governor import GovernorClient
from takt.routes import MAX_WORKER_FRAME_BYTES, Routes
from takt.types import FencingToken, Handler, Invocation, Outcome
from takt.v1 import takt_pb2 as v1
from takt.v1 import takt_pb2_grpc as rpc

_HANDSHAKE_TIMEOUT = 15.0
_MISSED_HEARTBEATS = 3
_MAX_REASON_BYTES = 256


def _conflict(trailers: Any) -> Exception:
    if extract_bin_metadata(trailers, "takt-superseded-bin") is not None:
        return WorkerReplacedError("worker session replaced")
    return ConflictError("conflicting identity or revision")


def _session_error(err: grpc.aio.AioRpcError) -> Exception:
    if err.code() == grpc.StatusCode.ALREADY_EXISTS:
        return _conflict(err.trailing_metadata())
    if err.code() in (
        grpc.StatusCode.UNAUTHENTICATED,
        grpc.StatusCode.PERMISSION_DENIED,
        grpc.StatusCode.INVALID_ARGUMENT,
    ):
        return InvalidConfigError(f"session rejected ({err.code().name})")
    return SessionError(f"worker session closed ({err.code().name})")


async def _cancel_and_join(tasks: list[asyncio.Task[Any]]) -> None:
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)


class Worker:
    """Run a direct session per data shard, with independent credits per session."""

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

    async def run(self, stop: asyncio.Event, *, drain_timeout: float | None = None) -> None:
        """Drain registered sessions on stop or fatal error, optionally bounded in seconds.

        On expiry all sessions are cancelled and joined. Unacknowledged
        completions may have committed. Handlers must cooperate with cancellation.
        """
        if drain_timeout is not None and (drain_timeout <= 0 or not math.isfinite(drain_timeout)):
            raise InvalidConfigError("drain_timeout must be positive and finite")
        if not 1 <= len(self._worker_id.encode()) <= 128:
            raise InvalidConfigError("worker_id must be 1..=128 bytes")
        if not 1 <= len(self._handlers) <= 256 or any(
            not 1 <= len(kind.encode()) <= 64 for kind in self._handlers
        ):
            raise InvalidConfigError("expected 1..=256 handlers with kinds of 1..=64 bytes")
        if not 1 <= self._credits <= 4096:
            raise InvalidConfigError("credits must be in 1..=4096")
        routes = self._client.routes
        await routes.discover(stop)
        if stop.is_set():
            return

        child_stop = asyncio.Event()
        sessions = {
            asyncio.create_task(self._run_shard(shard, child_stop))
            for shard in range(1, routes.total + 1)
        }
        stop_task = asyncio.create_task(stop.wait())
        tasks: set[asyncio.Task[Any]] = {*sessions, stop_task}
        if routes.ha:
            tasks.add(asyncio.create_task(routes.watch_shared(child_stop)))
        first_error: Exception | None = None
        deadline: float | None = None
        loop = asyncio.get_running_loop()
        try:
            while sessions:
                remaining = None if deadline is None else max(0.0, deadline - loop.time())
                done, tasks = await asyncio.wait(
                    tasks, timeout=remaining, return_when=asyncio.FIRST_COMPLETED
                )
                if not done:
                    if first_error is not None:
                        raise first_error
                    raise DrainTimeoutError("drain timed out, completion status unknown")
                sessions.difference_update(done)
                for task in done:
                    if task is stop_task:
                        child_stop.set()
                        continue
                    try:
                        task.result()
                    except Exception as err:
                        if first_error is None:
                            first_error = err
                        child_stop.set()
                if child_stop.is_set() and deadline is None and drain_timeout is not None:
                    deadline = loop.time() + drain_timeout
        finally:
            child_stop.set()
            await _cancel_and_join(list(tasks))
        if first_error is not None:
            raise first_error

    async def _run_shard(self, shard: int, stop: asyncio.Event) -> None:
        routes = self._client.routes
        register = v1.WorkerRegister(
            worker_id=self._worker_id,
            shard_id=shard,
            kinds=sorted(self._handlers),
            max_credits=self._credits,
        )
        attempt = 0
        while not stop.is_set():
            session = _Session(self, register)
            try:
                await session.run(stop)
                return
            except SessionError:
                if not routes.ha or stop.is_set():
                    raise
            if session.registered:
                attempt = 0
            if not await routes.backoff(attempt, stop):
                return
            attempt += 1
            await routes.refresh_until_stopped(stop)

    async def _invoke(self, dispatch: v1.EngineDispatch) -> Outcome:
        ft = dispatch.fencing_token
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
            governor=GovernorClient(self._client.routes, dispatch.lease_id, dispatch.fencing_token),
            fencing_token=FencingToken(
                shard_id=ft.shard_id,
                term=ft.term,
                log_index=ft.log_index,
                attempt=ft.attempt,
            ),
        )
        try:
            result = await self._handlers[dispatch.kind](inv)
            return result if isinstance(result, Outcome) else Outcome.retryable()
        except Exception as err:
            if self._on_handler_error is not None:
                try:
                    self._on_handler_error(dispatch.kind, err)
                except Exception:
                    raise InvalidConfigError("on_handler_error callback failed") from None
            return Outcome.retryable()


@dataclass(slots=True)
class _Lease:
    task: asyncio.Task[Outcome]
    token: v1.FencingToken


def _completion_frame(lease_id: int, token: v1.FencingToken, outcome: Outcome) -> v1.WorkerFrame:
    """Apply the transport and domain limits while preserving the lease identity."""
    frame = v1.WorkerFrame(
        complete=v1.WorkerComplete(
            lease_id=lease_id, fencing_token=token, outcome=outcome.proto, credit_replenish=1
        )
    )
    # Include the envelope and fencing token. A locally invalid completion
    # must never tear down the stream and defer this lease indefinitely.
    result = frame.complete.outcome
    if frame.ByteSize() > MAX_WORKER_FRAME_BYTES:
        result.permanent_failure.reason = "completion exceeds frame limit"
        return frame

    failure: v1.OutcomePermanentFailure | v1.OutcomeRetryable
    if result.HasField("permanent_failure"):
        failure = result.permanent_failure
    elif result.HasField("retryable"):
        failure = result.retryable
    else:
        return frame
    if len(failure.reason.encode()) > _MAX_REASON_BYTES:
        failure.reason = "failure reason exceeds limit"
    return frame


class _Drain(Enum):
    RUNNING = auto()
    REQUESTED = auto()
    SENT = auto()


class _Session:
    """Own one stream and all its tasks through cancellation or acknowledged EOF."""

    def __init__(self, worker: Worker, register: v1.WorkerRegister) -> None:
        self._worker = worker
        self._register = register
        self._routes: Routes = worker._client.routes
        channel = self._routes.channel_for(register.shard_id)
        stub = rpc.WorkerServiceStub(channel)  # type: ignore[no-untyped-call]
        self._stream = stub.Session(metadata=self._routes.worker_metadata())
        self._heartbeat = 0.0
        self._wake = asyncio.Event()
        self._drain = _Drain.RUNNING
        # Once the writer takes a result, retain only the ID until the ACK.
        self._active: dict[int, _Lease | None] = {}
        # Each lease contributes at most one ID until its completion is sent.
        # The credit limit bounds both collections. No payload is copied here.
        self._ready: deque[int] = deque()

    @property
    def registered(self) -> bool:
        return self._heartbeat > 0

    async def run(self, stop: asyncio.Event) -> None:
        reader = asyncio.create_task(self._read())
        writer = asyncio.create_task(self._write())
        stopped = asyncio.create_task(stop.wait())
        tasks: list[asyncio.Task[Any]] = [reader, writer, stopped]
        if self._routes.ha:
            target = self._routes.target_for(self._register.shard_id)
            tasks.append(asyncio.create_task(self._watch_route(target)))
        pending = set(tasks)
        try:
            while pending:
                done, pending = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
                if stopped in done:
                    if not self.registered:
                        return
                    self._drain = _Drain.REQUESTED
                    self._wake.set()
                # A clean EOF after the last ACK wins a race with a late write.
                if reader in done and not reader.cancelled():
                    reader.result()
                    return
                for task in done:
                    if task.cancelled():
                        raise SessionError("stream interrupted")
                    task.result()
        except grpc.aio.AioRpcError as err:
            redirect = decode_redirect(err.trailing_metadata())
            if redirect is not None and redirect.shard_id == self._register.shard_id:
                self._routes.accept_redirect(redirect)
            raise _session_error(err) from None
        except asyncio.TimeoutError:
            raise SessionError("worker stream stalled") from None
        except asyncio.InvalidStateError:
            # A concurrent write may notice closure before the reader gets
            # the terminal status. Preserve a definitive takeover in that race.
            if self._stream.done() and await self._stream.code() == grpc.StatusCode.ALREADY_EXISTS:
                raise _conflict(await self._stream.trailing_metadata()) from None
            raise SessionError("stream already closed") from None
        finally:
            self._stream.cancel()
            # Stop the reader before taking the final set of handlers. A read
            # may already have completed when its cancellation was requested.
            try:
                await _cancel_and_join(tasks)
            finally:
                await _cancel_and_join(
                    [lease.task for lease in self._active.values() if lease is not None]
                )

    async def _watch_route(self, target: str) -> None:
        while self._routes.target_for(self._register.shard_id) == target:
            await self._routes.change_event().wait()
        raise SessionError("leader changed")

    def _dispatch(self, dispatch: v1.EngineDispatch) -> None:
        lease_id = dispatch.lease_id
        if (
            not lease_id
            or dispatch.fencing_token.shard_id != self._register.shard_id
            or dispatch.kind not in self._worker._handlers
            or lease_id in self._active
            or len(self._active) >= self._register.max_credits
        ):
            raise WorkerProtocolError("invalid dispatch or credit overflow")

        def completed(_: asyncio.Task[Outcome]) -> None:
            # Also runs on cancellation before the first poll of the handler.
            self._ready.append(lease_id)
            self._wake.set()

        task = asyncio.create_task(self._worker._invoke(dispatch))
        self._active[lease_id] = _Lease(task, dispatch.fencing_token)
        task.add_done_callback(completed)

    async def _read(self) -> None:
        while True:
            timeout = _MISSED_HEARTBEATS * self._heartbeat or _HANDSHAKE_TIMEOUT
            frame = await within(self._stream.read(), timeout)
            if frame is grpc.aio.EOF:
                if self._drain is _Drain.SENT and not self._active:
                    return
                raise SessionError("stream closed with active or un-drained work")

            self._receive(frame)

    def _receive(self, frame: v1.EngineFrame) -> None:
        """Handle input without ever waiting for writable transport capacity."""
        which = frame.WhichOneof("payload")
        if not self.registered:
            if (
                which != "registered"
                or frame.registered.shard_id != self._register.shard_id
                or not 0 < frame.registered.heartbeat_interval_ms <= (2**63 - 1) // 3_000_000
            ):
                raise WorkerProtocolError("invalid registration response")
            self._heartbeat = frame.registered.heartbeat_interval_ms / 1000.0
            self._wake.set()
        elif which == "dispatch":
            self._dispatch(frame.dispatch)
        elif which == "cancel":
            lease_id = frame.cancel.lease_id
            lease = self._active.get(lease_id)
            if lease is not None:
                # Only the handler is cancellable. The writer owns delivery.
                lease.task.cancel()
            if self._worker._on_cancel is not None:
                try:
                    self._worker._on_cancel(lease_id)
                except Exception:
                    raise InvalidConfigError("on_cancel callback failed") from None
        elif which == "complete_ack":
            lease_id = frame.complete_ack.lease_id
            if lease_id not in self._active or self._active[lease_id] is not None:
                raise WorkerProtocolError("unexpected completion acknowledgement")
            del self._active[lease_id]
        elif which != "heartbeat_ack":
            raise WorkerProtocolError("invalid engine frame ordering")

    async def _send_completion(self, lease_id: int) -> None:
        lease = self._active[lease_id]
        if lease is None:
            raise WorkerProtocolError("duplicate completion")
        outcome = Outcome.retryable() if lease.task.cancelled() else lease.task.result()
        frame = _completion_frame(lease_id, lease.token, outcome)
        # Enter AwaitingAck only when the writer actually hands off the
        # frame. A peer may reply before the write awaitable returns.
        self._active[lease_id] = None
        await self._stream.write(frame)

    async def _write(self) -> None:
        # Registration is supervised from the first write, including TCP setup.
        register = v1.WorkerFrame(register=self._register)
        await within(self._stream.write(register), _HANDSHAKE_TIMEOUT)
        while not self.registered:
            await self._wake.wait()
        loop = asyncio.get_running_loop()
        heartbeat_at = loop.time() + self._heartbeat
        while True:
            if self._drain is _Drain.REQUESTED:
                self._drain = _Drain.SENT
                frame = v1.WorkerFrame(drain=v1.WorkerDrain())
            elif loop.time() >= heartbeat_at:
                frame = v1.WorkerFrame(
                    heartbeat=v1.WorkerHeartbeat(inflight_lease_ids=self._active.keys())
                )
            elif self._ready:
                await within(
                    self._send_completion(self._ready.popleft()),
                    _MISSED_HEARTBEATS * self._heartbeat,
                )
                continue
            else:
                self._wake.clear()
                try:
                    await within(self._wake.wait(), heartbeat_at - loop.time())
                except asyncio.TimeoutError:
                    pass
                continue
            await within(self._stream.write(frame), _MISSED_HEARTBEATS * self._heartbeat)
            if frame.HasField("heartbeat"):
                heartbeat_at = loop.time() + self._heartbeat
