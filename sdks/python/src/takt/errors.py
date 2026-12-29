"""Typed exceptions and gRPC trailer decoding for Takt."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import grpc

from takt.v1 import takt_pb2 as v1


class TaktError(Exception):
    """Base error for all Takt SDK failures without exposing sensitive payloads."""


class InvalidConfigError(TaktError):
    """Invalid client configuration, arguments, or wire frame."""


class ConnectionError(TaktError):
    """No configured endpoint could serve the operation."""


class RoutingRequiredError(TaktError):
    """A single-shard helper was called against a multi-shard cluster."""


class ConflictError(TaktError):
    """Conflicting entity identity, idempotency key, or CAS revision."""


class AdmissionError(TaktError):
    """Admission control rejected the request."""

    def __init__(self, cause: int, message: str) -> None:
        super().__init__(message)
        self.cause = cause


class QuotaExhaustedError(AdmissionError):
    """Windowed quota pool rejected the submission."""

    def __init__(self) -> None:
        super().__init__(v1.ADMISSION_CAUSE_QUOTA, "quota exhausted")


class StoragePressureError(AdmissionError):
    """Shard WAL exceeded its admission reserve."""

    def __init__(self) -> None:
        super().__init__(v1.ADMISSION_CAUSE_STORAGE, "storage admission pressure")


class CapacityError(AdmissionError):
    """Shard job capacity or admission budget is exhausted."""

    def __init__(self) -> None:
        super().__init__(v1.ADMISSION_CAUSE_CAPACITY, "capacity exhausted")


class OccupiedError(TaktError):
    """Exclusive admission key is already owned by an active or held job."""


class FencedError(TaktError):
    """Stale fencing token, expired lease, or lost leadership."""


class SessionError(TaktError):
    """Worker bidirectional stream closed before completion."""


class WorkerReplacedError(TaktError):
    """A new session took over this worker identity. Do not reconnect."""


class WorkerProtocolError(TaktError):
    """The peer violated the session protocol. The worker stopped."""


class DrainTimeoutError(SessionError):
    """Graceful shutdown expired. Unacknowledged outcomes may have committed."""


class DeferredError(TaktError):
    """Non-blocking resource acquisition was deferred."""

    def __init__(self, cause: int, retry_after_ms: int) -> None:
        super().__init__("resource deferred")
        self.cause = cause
        self.retry_after_ms = retry_after_ms


@dataclass(frozen=True)
class LeaderRedirect:
    """Explicit pre-execution redirect hint returned in gRPC trailers."""

    shard_id: int
    leader_addr: str
    leader_node_id: int
    topology_epoch: int

    def __repr__(self) -> str:
        return (
            f"LeaderRedirect(shard_id={self.shard_id}, "
            f"topology_epoch={self.topology_epoch})"
        )


class NotLeaderError(TaktError):
    """The contacted node rejected the operation before execution."""

    def __init__(self, redirect: LeaderRedirect) -> None:
        super().__init__("not leader")
        self.shard_id = redirect.shard_id
        self.leader_addr = redirect.leader_addr
        self.leader_node_id = redirect.leader_node_id
        self.topology_epoch = redirect.topology_epoch
        self.redirect = redirect

    def __repr__(self) -> str:
        return (
            f"NotLeaderError(shard_id={self.shard_id}, "
            f"topology_epoch={self.topology_epoch})"
        )


class RpcError(TaktError):
    """gRPC failure without a recognized structured Takt hint."""

    def __init__(self, code: grpc.StatusCode) -> None:
        super().__init__(f"RPC failed ({code.name})")
        self.code = code


def extract_bin_metadata(metadata: Any, key: str) -> bytes | None:
    """Read the first binary trailer/metadata entry matching key."""
    if not metadata:
        return None
    for k, v in metadata:
        if k == key:
            if isinstance(v, bytes):
                return v
            if isinstance(v, str):
                return v.encode("latin-1")
    return None


def decode_redirect(metadata: Any) -> LeaderRedirect | None:
    """Decode `takt-redirect-bin` trailer metadata if present."""
    raw = extract_bin_metadata(metadata, "takt-redirect-bin")
    if not raw:
        return None
    hint = v1.LeaderRedirect()
    try:
        hint.ParseFromString(raw)
    except Exception:
        return None
    return LeaderRedirect(
        shard_id=hint.shard_id,
        leader_addr=hint.leader_addr,
        leader_node_id=hint.leader_node_id,
        topology_epoch=hint.topology_epoch,
    )


def map_rpc_error(err: grpc.aio.AioRpcError, *, is_submit: bool = False) -> TaktError:
    """Translate a gRPC AioRpcError and its binary trailers into a typed TaktError."""
    code = err.code()
    trailers = err.trailing_metadata()

    if code in (grpc.StatusCode.ALREADY_EXISTS, grpc.StatusCode.ABORTED):
        return ConflictError("conflicting identity or revision")

    if code == grpc.StatusCode.FAILED_PRECONDITION:
        redirect = decode_redirect(trailers)
        if redirect is not None:
            return NotLeaderError(redirect)
        if is_submit:
            return OccupiedError("exclusive key occupied")
        return FencedError("stale execution")

    if code == grpc.StatusCode.RESOURCE_EXHAUSTED:
        wait_raw = extract_bin_metadata(trailers, "takt-wait-hint-bin")
        if wait_raw:
            wait_hint = v1.ResourceWaitHint()
            try:
                wait_hint.ParseFromString(wait_raw)
                return DeferredError(wait_hint.cause, wait_hint.retry_after_ms)
            except Exception:
                pass
        adm_raw = extract_bin_metadata(trailers, "takt-admission-bin")
        if adm_raw:
            adm_hint = v1.AdmissionHint()
            try:
                adm_hint.ParseFromString(adm_raw)
                if adm_hint.cause == v1.ADMISSION_CAUSE_QUOTA:
                    return QuotaExhaustedError()
                if adm_hint.cause == v1.ADMISSION_CAUSE_STORAGE:
                    return StoragePressureError()
                return CapacityError()
            except Exception:
                pass
        return CapacityError()

    if code == grpc.StatusCode.INVALID_ARGUMENT:
        return InvalidConfigError("invalid configuration or input")

    return RpcError(code)
