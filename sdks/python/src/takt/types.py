"""Typed domain helpers, enum aliases, and redacted value types for Takt."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from enum import IntEnum
from typing import TYPE_CHECKING

from takt.errors import InvalidConfigError
from takt.v1 import takt_pb2 as v1

if TYPE_CHECKING:
    from takt.governor import GovernorClient


class UpdateMode(IntEnum):
    """How monitor updates interact with an in-flight invocation."""

    APPLY_WHEN_IDLE = v1.UPDATE_MODE_APPLY_WHEN_IDLE
    IMMEDIATE_CANCEL_IN_FLIGHT = v1.UPDATE_MODE_IMMEDIATE_CANCEL_IN_FLIGHT
    KEEP_IN_FLIGHT_CONTINUE = v1.UPDATE_MODE_KEEP_IN_FLIGHT_CONTINUE


class RetentionHold(IntEnum):
    """Retention policy controlling when terminal or failed jobs can be reclaimed."""

    RECLAIMABLE = v1.RETENTION_HOLD_RECLAIMABLE
    UNTIL_FAILURE_ACK = v1.RETENTION_HOLD_UNTIL_FAILURE_ACK
    UNTIL_TERMINAL_ACK = v1.RETENTION_HOLD_UNTIL_TERMINAL_ACK


class CallOutcome(IntEnum):
    """Outcome reported back to a resource governor pool after a governed call."""

    HEALTHY = v1.CALL_OUTCOME_HEALTHY
    RESOURCE_FAILURE = v1.CALL_OUTCOME_RESOURCE_FAILURE
    NEUTRAL = v1.CALL_OUTCOME_NEUTRAL


@dataclass(frozen=True)
class Demand:
    """Single resource demand inside an atomic `acquire_batch` request."""

    pool: str
    tokens: int
    units: int
    is_scoped: bool

    def __post_init__(self) -> None:
        if not 1 <= len(self.pool.encode()) <= 64:
            raise InvalidConfigError("pool must be 1..=64 bytes")
        if type(self.tokens) is not int or not 0 <= self.tokens < 2**32:
            raise InvalidConfigError("tokens must be a uint32")
        if self.is_scoped and self.tokens == 0:
            raise InvalidConfigError("scoped demands require positive tokens")
        if type(self.units) is not int or not 0 <= self.units < 2**32:
            raise InvalidConfigError("units must be a uint32")
        if self.is_scoped is not (self.units > 0):
            raise InvalidConfigError("only scoped demands require positive units")

    @classmethod
    def scoped(cls, pool: str, tokens: int = 1, units: int = 1) -> Demand:
        """Request concurrency units and rate tokens scoped to one call (acquire-on-charge)."""
        return cls(pool=pool, tokens=tokens, units=units, is_scoped=True)

    @classmethod
    def declared(cls, pool: str, tokens: int = 1) -> Demand:
        """Charge rate tokens against a concurrency slot reserved at dispatch time.

        Passing ``tokens=0`` verifies that the live lease holds the reservation
        without consuming rate tokens or issuing a call ticket.
        """
        return cls(pool=pool, tokens=tokens, units=0, is_scoped=False)

    scoped_call = scoped


@dataclass(frozen=True)
class Grant:
    """Acquired governor resource ticket that must be reported via `report_all`."""

    pool: str
    ticket: int

    def __repr__(self) -> str:
        return "takt.Grant([redacted])"

    __str__ = __repr__


class Outcome:
    """Completion returned by a worker handler for one fenced attempt."""

    def __init__(self, proto: v1.Outcome) -> None:
        if not proto.WhichOneof("kind"):
            raise InvalidConfigError("outcome requires a kind")
        self._proto = v1.Outcome()
        self._proto.CopyFrom(proto)

    @property
    def proto(self) -> v1.Outcome:
        """Return a copy so mutations cannot invalidate an in-flight result."""
        result = v1.Outcome()
        result.CopyFrom(self._proto)
        return result

    def __repr__(self) -> str:
        return "takt.Outcome([redacted])"

    __str__ = __repr__

    @classmethod
    def from_proto(cls, proto: v1.Outcome) -> Outcome:
        """Wrap an existing protobuf Outcome."""
        return cls(proto)

    @classmethod
    def completed(cls) -> Outcome:
        """Report successful execution."""
        return cls(v1.Outcome(completed=v1.OutcomeCompleted()))

    @classmethod
    def skipped(cls) -> Outcome:
        """Report a deliberately skipped invocation."""
        return cls(v1.Outcome(skipped=v1.OutcomeSkipped()))

    @classmethod
    def deferred(cls, until_ms: int) -> Outcome:
        """Reschedule execution until at least `until_ms` (UTC milliseconds)."""
        return cls(v1.Outcome(deferred=v1.OutcomeDeferred(until_ms=until_ms)))

    @classmethod
    def retryable(cls, until_ms: int | None = None) -> Outcome:
        """Request retry under backoff policy, or at explicit `until_ms` (UTC ms)."""
        if until_ms is None:
            return cls(v1.Outcome(retryable=v1.OutcomeRetryable()))
        return cls(v1.Outcome(retryable=v1.OutcomeRetryable(until_ms=until_ms)))

    @classmethod
    def failed(cls, reason: str) -> Outcome:
        """Report permanent terminal failure with a non-sensitive reason string."""
        return cls(v1.Outcome(permanent_failure=v1.OutcomePermanentFailure(reason=reason)))

    @classmethod
    def yield_(
        cls,
        until_ms: int,
        checkpoint: bytes = b"",
        *,
        rebuildable: bool = False,
    ) -> Outcome:
        """Suspend a job until `until_ms` while storing a bounded checkpoint."""
        return cls(
            v1.Outcome(
                **{
                    "yield": v1.OutcomeYield(
                        until_ms=until_ms,
                        checkpoint=checkpoint,
                        rebuildable=rebuildable,
                    )
                }
            )
        )

    @classmethod
    def completion_next(
        cls,
        next_due_ms: int,
        *,
        skipped: bool = False,
        next_progress_checkpoint: bytes = b"",
    ) -> Outcome:
        """Advance a completion-driven monitor to its next due timestamp."""
        return cls(
            v1.Outcome(
                completion_next=v1.OutcomeCompletionNext(
                    next_due_ms=next_due_ms,
                    skipped=skipped,
                    next_progress_checkpoint=next_progress_checkpoint,
                )
            )
        )

    @classmethod
    def policy_result(cls, outcome_tag: int, variant: int = 0) -> Outcome:
        """Select a declarative `SchedulePolicy` rule by tag and variant."""
        return cls(
            v1.Outcome(
                policy_result=v1.OutcomePolicyResult(
                    outcome_tag=outcome_tag,
                    variant=variant,
                )
            )
        )

    @classmethod
    def emit_batch(
        cls,
        next_due_ms: int,
        checkpoint: bytes = b"",
        children: Sequence[v1.JobSpec] = (),
        ack_failure_job_ids: Sequence[str] = (),
    ) -> Outcome:
        """Atomically advance a monitor checkpoint and enqueue same-shard child jobs."""
        return cls(
            v1.Outcome(
                emit_batch=v1.OutcomeEmitBatch(
                    next_due_ms=next_due_ms,
                    checkpoint=checkpoint,
                    children=list(children),
                    ack_failure_job_ids=list(ack_failure_job_ids),
                )
            )
        )


@dataclass(frozen=True)
class FencingToken:
    """Monotonic execution coordinates for a single fenced attempt."""

    shard_id: int = 0
    term: int = 0
    log_index: int = 0
    attempt: int = 0


@dataclass(frozen=True)
class Invocation:
    """Attempt-local dispatch metadata, payload, checkpoint, and governor client."""

    id: str
    kind: str
    namespace: str
    entity_kind: int
    lease_id: int
    window: int
    revision: int
    deadline_ms: int
    payload_version: int
    payload: bytes
    checkpoint: bytes
    governor: GovernorClient
    fencing_token: FencingToken = FencingToken()

    def __repr__(self) -> str:
        return "takt.Invocation([redacted])"

    __str__ = __repr__


Handler = Callable[[Invocation], Awaitable[Outcome]]
