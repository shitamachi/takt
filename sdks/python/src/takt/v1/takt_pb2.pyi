from google.protobuf.internal import containers as _containers
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class AdmissionCause(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    ADMISSION_CAUSE_UNSPECIFIED: _ClassVar[AdmissionCause]
    ADMISSION_CAUSE_QUOTA: _ClassVar[AdmissionCause]
    ADMISSION_CAUSE_CAPACITY: _ClassVar[AdmissionCause]
    ADMISSION_CAUSE_STORAGE: _ClassVar[AdmissionCause]

class Consistency(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    CONSISTENCY_UNSPECIFIED: _ClassVar[Consistency]
    CONSISTENCY_LINEARIZABLE: _ClassVar[Consistency]
    CONSISTENCY_EVENTUAL: _ClassVar[Consistency]

class ResourceWaitCause(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    RESOURCE_WAIT_CAUSE_UNSPECIFIED: _ClassVar[ResourceWaitCause]
    RESOURCE_WAIT_CAUSE_CAPACITY: _ClassVar[ResourceWaitCause]
    RESOURCE_WAIT_CAUSE_RATE: _ClassVar[ResourceWaitCause]
    RESOURCE_WAIT_CAUSE_CIRCUIT: _ClassVar[ResourceWaitCause]

class CounterOpKind(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    COUNTER_OP_KIND_UNSPECIFIED: _ClassVar[CounterOpKind]
    COUNTER_OP_KIND_PRESERVE: _ClassVar[CounterOpKind]
    COUNTER_OP_KIND_RESET_ALL: _ClassVar[CounterOpKind]
    COUNTER_OP_KIND_INCREMENT_SLOT: _ClassVar[CounterOpKind]

class ClassTransitionKind(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    CLASS_TRANSITION_KIND_UNSPECIFIED: _ClassVar[ClassTransitionKind]
    CLASS_TRANSITION_KIND_KEEP: _ClassVar[ClassTransitionKind]
    CLASS_TRANSITION_KIND_TO_INITIAL: _ClassVar[ClassTransitionKind]
    CLASS_TRANSITION_KIND_TO_HEALTHY: _ClassVar[ClassTransitionKind]
    CLASS_TRANSITION_KIND_TO_FIXED: _ClassVar[ClassTransitionKind]

class MissedPolicyKind(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    MISSED_POLICY_KIND_UNSPECIFIED: _ClassVar[MissedPolicyKind]
    MISSED_POLICY_KIND_SKIP: _ClassVar[MissedPolicyKind]
    MISSED_POLICY_KIND_COALESCE: _ClassVar[MissedPolicyKind]
    MISSED_POLICY_KIND_CATCH_UP: _ClassVar[MissedPolicyKind]

class OverlapPolicy(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    OVERLAP_POLICY_UNSPECIFIED: _ClassVar[OverlapPolicy]
    OVERLAP_POLICY_SERIAL: _ClassVar[OverlapPolicy]
    OVERLAP_POLICY_PARALLEL: _ClassVar[OverlapPolicy]
    OVERLAP_POLICY_COALESCE: _ClassVar[OverlapPolicy]

class MonitorStatus(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    MONITOR_STATUS_UNSPECIFIED: _ClassVar[MonitorStatus]
    MONITOR_STATUS_ENABLED: _ClassVar[MonitorStatus]
    MONITOR_STATUS_PAUSED: _ClassVar[MonitorStatus]
    MONITOR_STATUS_DELETED: _ClassVar[MonitorStatus]

class UpdateMode(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    UPDATE_MODE_UNSPECIFIED: _ClassVar[UpdateMode]
    UPDATE_MODE_IMMEDIATE_CANCEL_IN_FLIGHT: _ClassVar[UpdateMode]
    UPDATE_MODE_APPLY_WHEN_IDLE: _ClassVar[UpdateMode]
    UPDATE_MODE_KEEP_IN_FLIGHT_CONTINUE: _ClassVar[UpdateMode]

class CursorUpdateMode(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    CURSOR_UPDATE_MODE_UNSPECIFIED: _ClassVar[CursorUpdateMode]
    CURSOR_UPDATE_MODE_CONTINUE: _ClassVar[CursorUpdateMode]
    CURSOR_UPDATE_MODE_RESET: _ClassVar[CursorUpdateMode]

class RetentionHold(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    RETENTION_HOLD_UNSPECIFIED: _ClassVar[RetentionHold]
    RETENTION_HOLD_RECLAIMABLE: _ClassVar[RetentionHold]
    RETENTION_HOLD_UNTIL_FAILURE_ACK: _ClassVar[RetentionHold]
    RETENTION_HOLD_UNTIL_TERMINAL_ACK: _ClassVar[RetentionHold]

class JobPhase(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    JOB_PHASE_UNSPECIFIED: _ClassVar[JobPhase]
    JOB_PHASE_SCHEDULED: _ClassVar[JobPhase]
    JOB_PHASE_RUNNING: _ClassVar[JobPhase]
    JOB_PHASE_CANCELLING: _ClassVar[JobPhase]
    JOB_PHASE_SUCCEEDED: _ClassVar[JobPhase]
    JOB_PHASE_SKIPPED: _ClassVar[JobPhase]
    JOB_PHASE_FAILED: _ClassVar[JobPhase]
    JOB_PHASE_CANCELLED: _ClassVar[JobPhase]

class EntityKind(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    ENTITY_KIND_UNSPECIFIED: _ClassVar[EntityKind]
    ENTITY_KIND_MONITOR: _ClassVar[EntityKind]
    ENTITY_KIND_JOB: _ClassVar[EntityKind]

class AcquireWaitMode(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    ACQUIRE_WAIT_MODE_UNSPECIFIED: _ClassVar[AcquireWaitMode]
    ACQUIRE_WAIT_MODE_WAIT: _ClassVar[AcquireWaitMode]
    ACQUIRE_WAIT_MODE_NON_BLOCKING: _ClassVar[AcquireWaitMode]

class CallOutcome(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    CALL_OUTCOME_UNSPECIFIED: _ClassVar[CallOutcome]
    CALL_OUTCOME_HEALTHY: _ClassVar[CallOutcome]
    CALL_OUTCOME_RESOURCE_FAILURE: _ClassVar[CallOutcome]
    CALL_OUTCOME_NEUTRAL: _ClassVar[CallOutcome]

class CircuitState(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    CIRCUIT_STATE_UNSPECIFIED: _ClassVar[CircuitState]
    CIRCUIT_STATE_CLOSED: _ClassVar[CircuitState]
    CIRCUIT_STATE_OPEN: _ClassVar[CircuitState]
    CIRCUIT_STATE_HALF_OPEN: _ClassVar[CircuitState]
ADMISSION_CAUSE_UNSPECIFIED: AdmissionCause
ADMISSION_CAUSE_QUOTA: AdmissionCause
ADMISSION_CAUSE_CAPACITY: AdmissionCause
ADMISSION_CAUSE_STORAGE: AdmissionCause
CONSISTENCY_UNSPECIFIED: Consistency
CONSISTENCY_LINEARIZABLE: Consistency
CONSISTENCY_EVENTUAL: Consistency
RESOURCE_WAIT_CAUSE_UNSPECIFIED: ResourceWaitCause
RESOURCE_WAIT_CAUSE_CAPACITY: ResourceWaitCause
RESOURCE_WAIT_CAUSE_RATE: ResourceWaitCause
RESOURCE_WAIT_CAUSE_CIRCUIT: ResourceWaitCause
COUNTER_OP_KIND_UNSPECIFIED: CounterOpKind
COUNTER_OP_KIND_PRESERVE: CounterOpKind
COUNTER_OP_KIND_RESET_ALL: CounterOpKind
COUNTER_OP_KIND_INCREMENT_SLOT: CounterOpKind
CLASS_TRANSITION_KIND_UNSPECIFIED: ClassTransitionKind
CLASS_TRANSITION_KIND_KEEP: ClassTransitionKind
CLASS_TRANSITION_KIND_TO_INITIAL: ClassTransitionKind
CLASS_TRANSITION_KIND_TO_HEALTHY: ClassTransitionKind
CLASS_TRANSITION_KIND_TO_FIXED: ClassTransitionKind
MISSED_POLICY_KIND_UNSPECIFIED: MissedPolicyKind
MISSED_POLICY_KIND_SKIP: MissedPolicyKind
MISSED_POLICY_KIND_COALESCE: MissedPolicyKind
MISSED_POLICY_KIND_CATCH_UP: MissedPolicyKind
OVERLAP_POLICY_UNSPECIFIED: OverlapPolicy
OVERLAP_POLICY_SERIAL: OverlapPolicy
OVERLAP_POLICY_PARALLEL: OverlapPolicy
OVERLAP_POLICY_COALESCE: OverlapPolicy
MONITOR_STATUS_UNSPECIFIED: MonitorStatus
MONITOR_STATUS_ENABLED: MonitorStatus
MONITOR_STATUS_PAUSED: MonitorStatus
MONITOR_STATUS_DELETED: MonitorStatus
UPDATE_MODE_UNSPECIFIED: UpdateMode
UPDATE_MODE_IMMEDIATE_CANCEL_IN_FLIGHT: UpdateMode
UPDATE_MODE_APPLY_WHEN_IDLE: UpdateMode
UPDATE_MODE_KEEP_IN_FLIGHT_CONTINUE: UpdateMode
CURSOR_UPDATE_MODE_UNSPECIFIED: CursorUpdateMode
CURSOR_UPDATE_MODE_CONTINUE: CursorUpdateMode
CURSOR_UPDATE_MODE_RESET: CursorUpdateMode
RETENTION_HOLD_UNSPECIFIED: RetentionHold
RETENTION_HOLD_RECLAIMABLE: RetentionHold
RETENTION_HOLD_UNTIL_FAILURE_ACK: RetentionHold
RETENTION_HOLD_UNTIL_TERMINAL_ACK: RetentionHold
JOB_PHASE_UNSPECIFIED: JobPhase
JOB_PHASE_SCHEDULED: JobPhase
JOB_PHASE_RUNNING: JobPhase
JOB_PHASE_CANCELLING: JobPhase
JOB_PHASE_SUCCEEDED: JobPhase
JOB_PHASE_SKIPPED: JobPhase
JOB_PHASE_FAILED: JobPhase
JOB_PHASE_CANCELLED: JobPhase
ENTITY_KIND_UNSPECIFIED: EntityKind
ENTITY_KIND_MONITOR: EntityKind
ENTITY_KIND_JOB: EntityKind
ACQUIRE_WAIT_MODE_UNSPECIFIED: AcquireWaitMode
ACQUIRE_WAIT_MODE_WAIT: AcquireWaitMode
ACQUIRE_WAIT_MODE_NON_BLOCKING: AcquireWaitMode
CALL_OUTCOME_UNSPECIFIED: CallOutcome
CALL_OUTCOME_HEALTHY: CallOutcome
CALL_OUTCOME_RESOURCE_FAILURE: CallOutcome
CALL_OUTCOME_NEUTRAL: CallOutcome
CIRCUIT_STATE_UNSPECIFIED: CircuitState
CIRCUIT_STATE_CLOSED: CircuitState
CIRCUIT_STATE_OPEN: CircuitState
CIRCUIT_STATE_HALF_OPEN: CircuitState

class Empty(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class AdmissionHint(_message.Message):
    __slots__ = ("cause",)
    CAUSE_FIELD_NUMBER: _ClassVar[int]
    cause: AdmissionCause
    def __init__(self, cause: _Optional[_Union[AdmissionCause, str]] = ...) -> None: ...

class FencingToken(_message.Message):
    __slots__ = ("shard_id", "term", "log_index", "attempt")
    SHARD_ID_FIELD_NUMBER: _ClassVar[int]
    TERM_FIELD_NUMBER: _ClassVar[int]
    LOG_INDEX_FIELD_NUMBER: _ClassVar[int]
    ATTEMPT_FIELD_NUMBER: _ClassVar[int]
    shard_id: int
    term: int
    log_index: int
    attempt: int
    def __init__(self, shard_id: _Optional[int] = ..., term: _Optional[int] = ..., log_index: _Optional[int] = ..., attempt: _Optional[int] = ...) -> None: ...

class LogPosition(_message.Message):
    __slots__ = ("shard_id", "term", "log_index")
    SHARD_ID_FIELD_NUMBER: _ClassVar[int]
    TERM_FIELD_NUMBER: _ClassVar[int]
    LOG_INDEX_FIELD_NUMBER: _ClassVar[int]
    shard_id: int
    term: int
    log_index: int
    def __init__(self, shard_id: _Optional[int] = ..., term: _Optional[int] = ..., log_index: _Optional[int] = ...) -> None: ...

class LeaderRedirect(_message.Message):
    __slots__ = ("shard_id", "leader_node_id", "leader_addr", "topology_epoch")
    SHARD_ID_FIELD_NUMBER: _ClassVar[int]
    LEADER_NODE_ID_FIELD_NUMBER: _ClassVar[int]
    LEADER_ADDR_FIELD_NUMBER: _ClassVar[int]
    TOPOLOGY_EPOCH_FIELD_NUMBER: _ClassVar[int]
    shard_id: int
    leader_node_id: int
    leader_addr: str
    topology_epoch: int
    def __init__(self, shard_id: _Optional[int] = ..., leader_node_id: _Optional[int] = ..., leader_addr: _Optional[str] = ..., topology_epoch: _Optional[int] = ...) -> None: ...

class ResourceWaitHint(_message.Message):
    __slots__ = ("cause", "retry_after_ms")
    CAUSE_FIELD_NUMBER: _ClassVar[int]
    RETRY_AFTER_MS_FIELD_NUMBER: _ClassVar[int]
    cause: ResourceWaitCause
    retry_after_ms: int
    def __init__(self, cause: _Optional[_Union[ResourceWaitCause, str]] = ..., retry_after_ms: _Optional[int] = ...) -> None: ...

class ResourceDemand(_message.Message):
    __slots__ = ("resource", "units", "tokens", "release_early")
    RESOURCE_FIELD_NUMBER: _ClassVar[int]
    UNITS_FIELD_NUMBER: _ClassVar[int]
    TOKENS_FIELD_NUMBER: _ClassVar[int]
    RELEASE_EARLY_FIELD_NUMBER: _ClassVar[int]
    resource: str
    units: int
    tokens: int
    release_early: bool
    def __init__(self, resource: _Optional[str] = ..., units: _Optional[int] = ..., tokens: _Optional[int] = ..., release_early: _Optional[bool] = ...) -> None: ...

class FixedBackoff(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class ExponentialBackoff(_message.Message):
    __slots__ = ("max_delay_ms",)
    MAX_DELAY_MS_FIELD_NUMBER: _ClassVar[int]
    max_delay_ms: int
    def __init__(self, max_delay_ms: _Optional[int] = ...) -> None: ...

class ExecutionSpec(_message.Message):
    __slots__ = ("timeout_ms", "retry_delay_ms", "fixed", "exponential", "max_failures", "resources")
    TIMEOUT_MS_FIELD_NUMBER: _ClassVar[int]
    RETRY_DELAY_MS_FIELD_NUMBER: _ClassVar[int]
    FIXED_FIELD_NUMBER: _ClassVar[int]
    EXPONENTIAL_FIELD_NUMBER: _ClassVar[int]
    MAX_FAILURES_FIELD_NUMBER: _ClassVar[int]
    RESOURCES_FIELD_NUMBER: _ClassVar[int]
    timeout_ms: int
    retry_delay_ms: int
    fixed: FixedBackoff
    exponential: ExponentialBackoff
    max_failures: int
    resources: _containers.RepeatedCompositeFieldContainer[ResourceDemand]
    def __init__(self, timeout_ms: _Optional[int] = ..., retry_delay_ms: _Optional[int] = ..., fixed: _Optional[_Union[FixedBackoff, _Mapping]] = ..., exponential: _Optional[_Union[ExponentialBackoff, _Mapping]] = ..., max_failures: _Optional[int] = ..., resources: _Optional[_Iterable[_Union[ResourceDemand, _Mapping]]] = ...) -> None: ...

class WorkPayload(_message.Message):
    __slots__ = ("kind", "payload_version", "payload")
    KIND_FIELD_NUMBER: _ClassVar[int]
    PAYLOAD_VERSION_FIELD_NUMBER: _ClassVar[int]
    PAYLOAD_FIELD_NUMBER: _ClassVar[int]
    kind: str
    payload_version: int
    payload: bytes
    def __init__(self, kind: _Optional[str] = ..., payload_version: _Optional[int] = ..., payload: _Optional[bytes] = ...) -> None: ...

class PhaseAlignedAction(_message.Message):
    __slots__ = ("period_ms",)
    PERIOD_MS_FIELD_NUMBER: _ClassVar[int]
    period_ms: int
    def __init__(self, period_ms: _Optional[int] = ...) -> None: ...

class FixedDelayAction(_message.Message):
    __slots__ = ("delay_ms",)
    DELAY_MS_FIELD_NUMBER: _ClassVar[int]
    delay_ms: int
    def __init__(self, delay_ms: _Optional[int] = ...) -> None: ...

class StreakBackoffAction(_message.Message):
    __slots__ = ("counter_slot", "base_ms", "max_ms", "park_at")
    COUNTER_SLOT_FIELD_NUMBER: _ClassVar[int]
    BASE_MS_FIELD_NUMBER: _ClassVar[int]
    MAX_MS_FIELD_NUMBER: _ClassVar[int]
    PARK_AT_FIELD_NUMBER: _ClassVar[int]
    counter_slot: int
    base_ms: int
    max_ms: int
    park_at: int
    def __init__(self, counter_slot: _Optional[int] = ..., base_ms: _Optional[int] = ..., max_ms: _Optional[int] = ..., park_at: _Optional[int] = ...) -> None: ...

class ParkAction(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class CounterOp(_message.Message):
    __slots__ = ("kind", "slot", "reset_other", "cap")
    KIND_FIELD_NUMBER: _ClassVar[int]
    SLOT_FIELD_NUMBER: _ClassVar[int]
    RESET_OTHER_FIELD_NUMBER: _ClassVar[int]
    CAP_FIELD_NUMBER: _ClassVar[int]
    kind: CounterOpKind
    slot: int
    reset_other: bool
    cap: int
    def __init__(self, kind: _Optional[_Union[CounterOpKind, str]] = ..., slot: _Optional[int] = ..., reset_other: _Optional[bool] = ..., cap: _Optional[int] = ...) -> None: ...

class ClassTransition(_message.Message):
    __slots__ = ("kind", "fixed_class")
    KIND_FIELD_NUMBER: _ClassVar[int]
    FIXED_CLASS_FIELD_NUMBER: _ClassVar[int]
    kind: ClassTransitionKind
    fixed_class: str
    def __init__(self, kind: _Optional[_Union[ClassTransitionKind, str]] = ..., fixed_class: _Optional[str] = ...) -> None: ...

class OutcomeRule(_message.Message):
    __slots__ = ("outcome_tag", "variant", "phase_aligned", "fixed_delay", "streak_backoff", "park", "counter_op", "class_transition", "set_condition")
    OUTCOME_TAG_FIELD_NUMBER: _ClassVar[int]
    VARIANT_FIELD_NUMBER: _ClassVar[int]
    PHASE_ALIGNED_FIELD_NUMBER: _ClassVar[int]
    FIXED_DELAY_FIELD_NUMBER: _ClassVar[int]
    STREAK_BACKOFF_FIELD_NUMBER: _ClassVar[int]
    PARK_FIELD_NUMBER: _ClassVar[int]
    COUNTER_OP_FIELD_NUMBER: _ClassVar[int]
    CLASS_TRANSITION_FIELD_NUMBER: _ClassVar[int]
    SET_CONDITION_FIELD_NUMBER: _ClassVar[int]
    outcome_tag: int
    variant: int
    phase_aligned: PhaseAlignedAction
    fixed_delay: FixedDelayAction
    streak_backoff: StreakBackoffAction
    park: ParkAction
    counter_op: CounterOp
    class_transition: ClassTransition
    set_condition: int
    def __init__(self, outcome_tag: _Optional[int] = ..., variant: _Optional[int] = ..., phase_aligned: _Optional[_Union[PhaseAlignedAction, _Mapping]] = ..., fixed_delay: _Optional[_Union[FixedDelayAction, _Mapping]] = ..., streak_backoff: _Optional[_Union[StreakBackoffAction, _Mapping]] = ..., park: _Optional[_Union[ParkAction, _Mapping]] = ..., counter_op: _Optional[_Union[CounterOp, _Mapping]] = ..., class_transition: _Optional[_Union[ClassTransition, _Mapping]] = ..., set_condition: _Optional[int] = ...) -> None: ...

class SchedulePolicy(_message.Message):
    __slots__ = ("name", "default_cadence_ms", "rules")
    NAME_FIELD_NUMBER: _ClassVar[int]
    DEFAULT_CADENCE_MS_FIELD_NUMBER: _ClassVar[int]
    RULES_FIELD_NUMBER: _ClassVar[int]
    name: str
    default_cadence_ms: int
    rules: _containers.RepeatedCompositeFieldContainer[OutcomeRule]
    def __init__(self, name: _Optional[str] = ..., default_cadence_ms: _Optional[int] = ..., rules: _Optional[_Iterable[_Union[OutcomeRule, _Mapping]]] = ...) -> None: ...

class MissedPolicy(_message.Message):
    __slots__ = ("kind", "catch_up_limit")
    KIND_FIELD_NUMBER: _ClassVar[int]
    CATCH_UP_LIMIT_FIELD_NUMBER: _ClassVar[int]
    kind: MissedPolicyKind
    catch_up_limit: int
    def __init__(self, kind: _Optional[_Union[MissedPolicyKind, str]] = ..., catch_up_limit: _Optional[int] = ...) -> None: ...

class FixedIntervalCadence(_message.Message):
    __slots__ = ("anchor_ms", "interval_ms", "missed", "overlap")
    ANCHOR_MS_FIELD_NUMBER: _ClassVar[int]
    INTERVAL_MS_FIELD_NUMBER: _ClassVar[int]
    MISSED_FIELD_NUMBER: _ClassVar[int]
    OVERLAP_FIELD_NUMBER: _ClassVar[int]
    anchor_ms: int
    interval_ms: int
    missed: MissedPolicy
    overlap: OverlapPolicy
    def __init__(self, anchor_ms: _Optional[int] = ..., interval_ms: _Optional[int] = ..., missed: _Optional[_Union[MissedPolicy, _Mapping]] = ..., overlap: _Optional[_Union[OverlapPolicy, str]] = ...) -> None: ...

class CompletionDrivenCadence(_message.Message):
    __slots__ = ("min_spacing_ms", "carry_progress", "initial_due_ms")
    MIN_SPACING_MS_FIELD_NUMBER: _ClassVar[int]
    CARRY_PROGRESS_FIELD_NUMBER: _ClassVar[int]
    INITIAL_DUE_MS_FIELD_NUMBER: _ClassVar[int]
    min_spacing_ms: int
    carry_progress: bool
    initial_due_ms: int
    def __init__(self, min_spacing_ms: _Optional[int] = ..., carry_progress: _Optional[bool] = ..., initial_due_ms: _Optional[int] = ...) -> None: ...

class PolicyDrivenCadence(_message.Message):
    __slots__ = ("policy_name", "phase_seed", "healthy_class", "initial_due_ms")
    POLICY_NAME_FIELD_NUMBER: _ClassVar[int]
    PHASE_SEED_FIELD_NUMBER: _ClassVar[int]
    HEALTHY_CLASS_FIELD_NUMBER: _ClassVar[int]
    INITIAL_DUE_MS_FIELD_NUMBER: _ClassVar[int]
    policy_name: str
    phase_seed: int
    healthy_class: str
    initial_due_ms: int
    def __init__(self, policy_name: _Optional[str] = ..., phase_seed: _Optional[int] = ..., healthy_class: _Optional[str] = ..., initial_due_ms: _Optional[int] = ...) -> None: ...

class MonitorSpec(_message.Message):
    __slots__ = ("id", "shard_key", "enabled", "work", "execution", "initial_class", "fixed_interval", "completion_driven", "policy_driven", "cursor_mode", "reset_first_window")
    ID_FIELD_NUMBER: _ClassVar[int]
    SHARD_KEY_FIELD_NUMBER: _ClassVar[int]
    ENABLED_FIELD_NUMBER: _ClassVar[int]
    WORK_FIELD_NUMBER: _ClassVar[int]
    EXECUTION_FIELD_NUMBER: _ClassVar[int]
    INITIAL_CLASS_FIELD_NUMBER: _ClassVar[int]
    FIXED_INTERVAL_FIELD_NUMBER: _ClassVar[int]
    COMPLETION_DRIVEN_FIELD_NUMBER: _ClassVar[int]
    POLICY_DRIVEN_FIELD_NUMBER: _ClassVar[int]
    CURSOR_MODE_FIELD_NUMBER: _ClassVar[int]
    RESET_FIRST_WINDOW_FIELD_NUMBER: _ClassVar[int]
    id: str
    shard_key: str
    enabled: bool
    work: WorkPayload
    execution: ExecutionSpec
    initial_class: str
    fixed_interval: FixedIntervalCadence
    completion_driven: CompletionDrivenCadence
    policy_driven: PolicyDrivenCadence
    cursor_mode: CursorUpdateMode
    reset_first_window: int
    def __init__(self, id: _Optional[str] = ..., shard_key: _Optional[str] = ..., enabled: _Optional[bool] = ..., work: _Optional[_Union[WorkPayload, _Mapping]] = ..., execution: _Optional[_Union[ExecutionSpec, _Mapping]] = ..., initial_class: _Optional[str] = ..., fixed_interval: _Optional[_Union[FixedIntervalCadence, _Mapping]] = ..., completion_driven: _Optional[_Union[CompletionDrivenCadence, _Mapping]] = ..., policy_driven: _Optional[_Union[PolicyDrivenCadence, _Mapping]] = ..., cursor_mode: _Optional[_Union[CursorUpdateMode, str]] = ..., reset_first_window: _Optional[int] = ...) -> None: ...

class MonitorSummary(_message.Message):
    __slots__ = ("id", "revision", "status", "kind", "current_class", "next_window", "next_due_ms", "condition", "streak_0", "streak_1", "in_flight", "last_attempt")
    ID_FIELD_NUMBER: _ClassVar[int]
    REVISION_FIELD_NUMBER: _ClassVar[int]
    STATUS_FIELD_NUMBER: _ClassVar[int]
    KIND_FIELD_NUMBER: _ClassVar[int]
    CURRENT_CLASS_FIELD_NUMBER: _ClassVar[int]
    NEXT_WINDOW_FIELD_NUMBER: _ClassVar[int]
    NEXT_DUE_MS_FIELD_NUMBER: _ClassVar[int]
    CONDITION_FIELD_NUMBER: _ClassVar[int]
    STREAK_0_FIELD_NUMBER: _ClassVar[int]
    STREAK_1_FIELD_NUMBER: _ClassVar[int]
    IN_FLIGHT_FIELD_NUMBER: _ClassVar[int]
    LAST_ATTEMPT_FIELD_NUMBER: _ClassVar[int]
    id: str
    revision: int
    status: MonitorStatus
    kind: str
    current_class: str
    next_window: int
    next_due_ms: int
    condition: int
    streak_0: int
    streak_1: int
    in_flight: bool
    last_attempt: int
    def __init__(self, id: _Optional[str] = ..., revision: _Optional[int] = ..., status: _Optional[_Union[MonitorStatus, str]] = ..., kind: _Optional[str] = ..., current_class: _Optional[str] = ..., next_window: _Optional[int] = ..., next_due_ms: _Optional[int] = ..., condition: _Optional[int] = ..., streak_0: _Optional[int] = ..., streak_1: _Optional[int] = ..., in_flight: _Optional[bool] = ..., last_attempt: _Optional[int] = ...) -> None: ...

class MonitorDetail(_message.Message):
    __slots__ = ("spec", "summary")
    SPEC_FIELD_NUMBER: _ClassVar[int]
    SUMMARY_FIELD_NUMBER: _ClassVar[int]
    spec: MonitorSpec
    summary: MonitorSummary
    def __init__(self, spec: _Optional[_Union[MonitorSpec, _Mapping]] = ..., summary: _Optional[_Union[MonitorSummary, _Mapping]] = ...) -> None: ...

class QuotaGuard(_message.Message):
    __slots__ = ("pool", "window", "lane", "units", "pool_limit", "lane_limit")
    POOL_FIELD_NUMBER: _ClassVar[int]
    WINDOW_FIELD_NUMBER: _ClassVar[int]
    LANE_FIELD_NUMBER: _ClassVar[int]
    UNITS_FIELD_NUMBER: _ClassVar[int]
    POOL_LIMIT_FIELD_NUMBER: _ClassVar[int]
    LANE_LIMIT_FIELD_NUMBER: _ClassVar[int]
    pool: str
    window: int
    lane: str
    units: int
    pool_limit: int
    lane_limit: int
    def __init__(self, pool: _Optional[str] = ..., window: _Optional[int] = ..., lane: _Optional[str] = ..., units: _Optional[int] = ..., pool_limit: _Optional[int] = ..., lane_limit: _Optional[int] = ...) -> None: ...

class RequestReceiptSpec(_message.Message):
    __slots__ = ("fingerprint", "subject", "actor", "parameters", "submitted_at_ms")
    FINGERPRINT_FIELD_NUMBER: _ClassVar[int]
    SUBJECT_FIELD_NUMBER: _ClassVar[int]
    ACTOR_FIELD_NUMBER: _ClassVar[int]
    PARAMETERS_FIELD_NUMBER: _ClassVar[int]
    SUBMITTED_AT_MS_FIELD_NUMBER: _ClassVar[int]
    fingerprint: bytes
    subject: str
    actor: str
    parameters: str
    submitted_at_ms: int
    def __init__(self, fingerprint: _Optional[bytes] = ..., subject: _Optional[str] = ..., actor: _Optional[str] = ..., parameters: _Optional[str] = ..., submitted_at_ms: _Optional[int] = ...) -> None: ...

class JobSpec(_message.Message):
    __slots__ = ("id", "shard_key", "namespace", "idempotency_key", "work", "execution", "due_at_ms", "admission_class", "retention_hold", "quota", "exclusive_key", "receipt")
    ID_FIELD_NUMBER: _ClassVar[int]
    SHARD_KEY_FIELD_NUMBER: _ClassVar[int]
    NAMESPACE_FIELD_NUMBER: _ClassVar[int]
    IDEMPOTENCY_KEY_FIELD_NUMBER: _ClassVar[int]
    WORK_FIELD_NUMBER: _ClassVar[int]
    EXECUTION_FIELD_NUMBER: _ClassVar[int]
    DUE_AT_MS_FIELD_NUMBER: _ClassVar[int]
    ADMISSION_CLASS_FIELD_NUMBER: _ClassVar[int]
    RETENTION_HOLD_FIELD_NUMBER: _ClassVar[int]
    QUOTA_FIELD_NUMBER: _ClassVar[int]
    EXCLUSIVE_KEY_FIELD_NUMBER: _ClassVar[int]
    RECEIPT_FIELD_NUMBER: _ClassVar[int]
    id: str
    shard_key: str
    namespace: str
    idempotency_key: str
    work: WorkPayload
    execution: ExecutionSpec
    due_at_ms: int
    admission_class: str
    retention_hold: RetentionHold
    quota: QuotaGuard
    exclusive_key: str
    receipt: RequestReceiptSpec
    def __init__(self, id: _Optional[str] = ..., shard_key: _Optional[str] = ..., namespace: _Optional[str] = ..., idempotency_key: _Optional[str] = ..., work: _Optional[_Union[WorkPayload, _Mapping]] = ..., execution: _Optional[_Union[ExecutionSpec, _Mapping]] = ..., due_at_ms: _Optional[int] = ..., admission_class: _Optional[str] = ..., retention_hold: _Optional[_Union[RetentionHold, str]] = ..., quota: _Optional[_Union[QuotaGuard, _Mapping]] = ..., exclusive_key: _Optional[str] = ..., receipt: _Optional[_Union[RequestReceiptSpec, _Mapping]] = ...) -> None: ...

class JobSummary(_message.Message):
    __slots__ = ("id", "namespace", "kind", "admission_class", "phase", "retention_hold", "failures", "max_failures", "last_attempt", "accepted_at", "failure_reason")
    ID_FIELD_NUMBER: _ClassVar[int]
    NAMESPACE_FIELD_NUMBER: _ClassVar[int]
    KIND_FIELD_NUMBER: _ClassVar[int]
    ADMISSION_CLASS_FIELD_NUMBER: _ClassVar[int]
    PHASE_FIELD_NUMBER: _ClassVar[int]
    RETENTION_HOLD_FIELD_NUMBER: _ClassVar[int]
    FAILURES_FIELD_NUMBER: _ClassVar[int]
    MAX_FAILURES_FIELD_NUMBER: _ClassVar[int]
    LAST_ATTEMPT_FIELD_NUMBER: _ClassVar[int]
    ACCEPTED_AT_FIELD_NUMBER: _ClassVar[int]
    FAILURE_REASON_FIELD_NUMBER: _ClassVar[int]
    id: str
    namespace: str
    kind: str
    admission_class: str
    phase: JobPhase
    retention_hold: RetentionHold
    failures: int
    max_failures: int
    last_attempt: int
    accepted_at: LogPosition
    failure_reason: str
    def __init__(self, id: _Optional[str] = ..., namespace: _Optional[str] = ..., kind: _Optional[str] = ..., admission_class: _Optional[str] = ..., phase: _Optional[_Union[JobPhase, str]] = ..., retention_hold: _Optional[_Union[RetentionHold, str]] = ..., failures: _Optional[int] = ..., max_failures: _Optional[int] = ..., last_attempt: _Optional[int] = ..., accepted_at: _Optional[_Union[LogPosition, _Mapping]] = ..., failure_reason: _Optional[str] = ...) -> None: ...

class JobInputView(_message.Message):
    __slots__ = ("id", "namespace", "idempotency_key", "work", "execution", "accepted_at", "retention_hold", "exclusive_key")
    ID_FIELD_NUMBER: _ClassVar[int]
    NAMESPACE_FIELD_NUMBER: _ClassVar[int]
    IDEMPOTENCY_KEY_FIELD_NUMBER: _ClassVar[int]
    WORK_FIELD_NUMBER: _ClassVar[int]
    EXECUTION_FIELD_NUMBER: _ClassVar[int]
    ACCEPTED_AT_FIELD_NUMBER: _ClassVar[int]
    RETENTION_HOLD_FIELD_NUMBER: _ClassVar[int]
    EXCLUSIVE_KEY_FIELD_NUMBER: _ClassVar[int]
    id: str
    namespace: str
    idempotency_key: str
    work: WorkPayload
    execution: ExecutionSpec
    accepted_at: LogPosition
    retention_hold: RetentionHold
    exclusive_key: str
    def __init__(self, id: _Optional[str] = ..., namespace: _Optional[str] = ..., idempotency_key: _Optional[str] = ..., work: _Optional[_Union[WorkPayload, _Mapping]] = ..., execution: _Optional[_Union[ExecutionSpec, _Mapping]] = ..., accepted_at: _Optional[_Union[LogPosition, _Mapping]] = ..., retention_hold: _Optional[_Union[RetentionHold, str]] = ..., exclusive_key: _Optional[str] = ...) -> None: ...

class RequestView(_message.Message):
    __slots__ = ("job_id", "namespace", "subject", "actor", "parameters", "submitted_at_ms", "accepted_at", "phase", "last_attempt", "failures")
    JOB_ID_FIELD_NUMBER: _ClassVar[int]
    NAMESPACE_FIELD_NUMBER: _ClassVar[int]
    SUBJECT_FIELD_NUMBER: _ClassVar[int]
    ACTOR_FIELD_NUMBER: _ClassVar[int]
    PARAMETERS_FIELD_NUMBER: _ClassVar[int]
    SUBMITTED_AT_MS_FIELD_NUMBER: _ClassVar[int]
    ACCEPTED_AT_FIELD_NUMBER: _ClassVar[int]
    PHASE_FIELD_NUMBER: _ClassVar[int]
    LAST_ATTEMPT_FIELD_NUMBER: _ClassVar[int]
    FAILURES_FIELD_NUMBER: _ClassVar[int]
    job_id: str
    namespace: str
    subject: str
    actor: str
    parameters: str
    submitted_at_ms: int
    accepted_at: LogPosition
    phase: JobPhase
    last_attempt: int
    failures: int
    def __init__(self, job_id: _Optional[str] = ..., namespace: _Optional[str] = ..., subject: _Optional[str] = ..., actor: _Optional[str] = ..., parameters: _Optional[str] = ..., submitted_at_ms: _Optional[int] = ..., accepted_at: _Optional[_Union[LogPosition, _Mapping]] = ..., phase: _Optional[_Union[JobPhase, str]] = ..., last_attempt: _Optional[int] = ..., failures: _Optional[int] = ...) -> None: ...

class MutationReceipt(_message.Message):
    __slots__ = ("position", "duplicate", "revision")
    POSITION_FIELD_NUMBER: _ClassVar[int]
    DUPLICATE_FIELD_NUMBER: _ClassVar[int]
    REVISION_FIELD_NUMBER: _ClassVar[int]
    position: LogPosition
    duplicate: bool
    revision: int
    def __init__(self, position: _Optional[_Union[LogPosition, _Mapping]] = ..., duplicate: _Optional[bool] = ..., revision: _Optional[int] = ...) -> None: ...

class PutPolicyRequest(_message.Message):
    __slots__ = ("shard_id", "policy")
    SHARD_ID_FIELD_NUMBER: _ClassVar[int]
    POLICY_FIELD_NUMBER: _ClassVar[int]
    shard_id: int
    policy: SchedulePolicy
    def __init__(self, shard_id: _Optional[int] = ..., policy: _Optional[_Union[SchedulePolicy, _Mapping]] = ...) -> None: ...

class ListPoliciesRequest(_message.Message):
    __slots__ = ("shard_id", "consistency")
    SHARD_ID_FIELD_NUMBER: _ClassVar[int]
    CONSISTENCY_FIELD_NUMBER: _ClassVar[int]
    shard_id: int
    consistency: Consistency
    def __init__(self, shard_id: _Optional[int] = ..., consistency: _Optional[_Union[Consistency, str]] = ...) -> None: ...

class ListPoliciesResponse(_message.Message):
    __slots__ = ("position", "policies")
    POSITION_FIELD_NUMBER: _ClassVar[int]
    POLICIES_FIELD_NUMBER: _ClassVar[int]
    position: LogPosition
    policies: _containers.RepeatedCompositeFieldContainer[SchedulePolicy]
    def __init__(self, position: _Optional[_Union[LogPosition, _Mapping]] = ..., policies: _Optional[_Iterable[_Union[SchedulePolicy, _Mapping]]] = ...) -> None: ...

class UpsertMonitorRequest(_message.Message):
    __slots__ = ("expected_revision", "update_mode", "spec")
    EXPECTED_REVISION_FIELD_NUMBER: _ClassVar[int]
    UPDATE_MODE_FIELD_NUMBER: _ClassVar[int]
    SPEC_FIELD_NUMBER: _ClassVar[int]
    expected_revision: int
    update_mode: UpdateMode
    spec: MonitorSpec
    def __init__(self, expected_revision: _Optional[int] = ..., update_mode: _Optional[_Union[UpdateMode, str]] = ..., spec: _Optional[_Union[MonitorSpec, _Mapping]] = ...) -> None: ...

class DeleteMonitorRequest(_message.Message):
    __slots__ = ("id", "shard_key", "expected_revision")
    ID_FIELD_NUMBER: _ClassVar[int]
    SHARD_KEY_FIELD_NUMBER: _ClassVar[int]
    EXPECTED_REVISION_FIELD_NUMBER: _ClassVar[int]
    id: str
    shard_key: str
    expected_revision: int
    def __init__(self, id: _Optional[str] = ..., shard_key: _Optional[str] = ..., expected_revision: _Optional[int] = ...) -> None: ...

class GetMonitorRequest(_message.Message):
    __slots__ = ("id", "shard_key", "consistency")
    ID_FIELD_NUMBER: _ClassVar[int]
    SHARD_KEY_FIELD_NUMBER: _ClassVar[int]
    CONSISTENCY_FIELD_NUMBER: _ClassVar[int]
    id: str
    shard_key: str
    consistency: Consistency
    def __init__(self, id: _Optional[str] = ..., shard_key: _Optional[str] = ..., consistency: _Optional[_Union[Consistency, str]] = ...) -> None: ...

class GetMonitorsRequest(_message.Message):
    __slots__ = ("shard_id", "ids", "consistency", "allow_missing")
    SHARD_ID_FIELD_NUMBER: _ClassVar[int]
    IDS_FIELD_NUMBER: _ClassVar[int]
    CONSISTENCY_FIELD_NUMBER: _ClassVar[int]
    ALLOW_MISSING_FIELD_NUMBER: _ClassVar[int]
    shard_id: int
    ids: _containers.RepeatedScalarFieldContainer[str]
    consistency: Consistency
    allow_missing: bool
    def __init__(self, shard_id: _Optional[int] = ..., ids: _Optional[_Iterable[str]] = ..., consistency: _Optional[_Union[Consistency, str]] = ..., allow_missing: _Optional[bool] = ...) -> None: ...

class GetMonitorsResponse(_message.Message):
    __slots__ = ("position", "monitors")
    POSITION_FIELD_NUMBER: _ClassVar[int]
    MONITORS_FIELD_NUMBER: _ClassVar[int]
    position: LogPosition
    monitors: _containers.RepeatedCompositeFieldContainer[MonitorDetail]
    def __init__(self, position: _Optional[_Union[LogPosition, _Mapping]] = ..., monitors: _Optional[_Iterable[_Union[MonitorDetail, _Mapping]]] = ...) -> None: ...

class ListMonitorsRequest(_message.Message):
    __slots__ = ("shard_id", "kind", "condition", "after_id", "limit", "consistency")
    SHARD_ID_FIELD_NUMBER: _ClassVar[int]
    KIND_FIELD_NUMBER: _ClassVar[int]
    CONDITION_FIELD_NUMBER: _ClassVar[int]
    AFTER_ID_FIELD_NUMBER: _ClassVar[int]
    LIMIT_FIELD_NUMBER: _ClassVar[int]
    CONSISTENCY_FIELD_NUMBER: _ClassVar[int]
    shard_id: int
    kind: str
    condition: int
    after_id: str
    limit: int
    consistency: Consistency
    def __init__(self, shard_id: _Optional[int] = ..., kind: _Optional[str] = ..., condition: _Optional[int] = ..., after_id: _Optional[str] = ..., limit: _Optional[int] = ..., consistency: _Optional[_Union[Consistency, str]] = ...) -> None: ...

class ListMonitorsResponse(_message.Message):
    __slots__ = ("position", "monitors", "next_after_id")
    POSITION_FIELD_NUMBER: _ClassVar[int]
    MONITORS_FIELD_NUMBER: _ClassVar[int]
    NEXT_AFTER_ID_FIELD_NUMBER: _ClassVar[int]
    position: LogPosition
    monitors: _containers.RepeatedCompositeFieldContainer[MonitorSummary]
    next_after_id: str
    def __init__(self, position: _Optional[_Union[LogPosition, _Mapping]] = ..., monitors: _Optional[_Iterable[_Union[MonitorSummary, _Mapping]]] = ..., next_after_id: _Optional[str] = ...) -> None: ...

class SubmitJobRequest(_message.Message):
    __slots__ = ("spec",)
    SPEC_FIELD_NUMBER: _ClassVar[int]
    spec: JobSpec
    def __init__(self, spec: _Optional[_Union[JobSpec, _Mapping]] = ...) -> None: ...

class CancelJobRequest(_message.Message):
    __slots__ = ("id", "shard_key")
    ID_FIELD_NUMBER: _ClassVar[int]
    SHARD_KEY_FIELD_NUMBER: _ClassVar[int]
    id: str
    shard_key: str
    def __init__(self, id: _Optional[str] = ..., shard_key: _Optional[str] = ...) -> None: ...

class AcknowledgeJobRequest(_message.Message):
    __slots__ = ("id", "shard_key")
    ID_FIELD_NUMBER: _ClassVar[int]
    SHARD_KEY_FIELD_NUMBER: _ClassVar[int]
    id: str
    shard_key: str
    def __init__(self, id: _Optional[str] = ..., shard_key: _Optional[str] = ...) -> None: ...

class ReclaimJobsRequest(_message.Message):
    __slots__ = ("shard_id", "limit")
    SHARD_ID_FIELD_NUMBER: _ClassVar[int]
    LIMIT_FIELD_NUMBER: _ClassVar[int]
    shard_id: int
    limit: int
    def __init__(self, shard_id: _Optional[int] = ..., limit: _Optional[int] = ...) -> None: ...

class ReclaimJobsResponse(_message.Message):
    __slots__ = ("position", "reclaimed")
    POSITION_FIELD_NUMBER: _ClassVar[int]
    RECLAIMED_FIELD_NUMBER: _ClassVar[int]
    position: LogPosition
    reclaimed: int
    def __init__(self, position: _Optional[_Union[LogPosition, _Mapping]] = ..., reclaimed: _Optional[int] = ...) -> None: ...

class GetJobRequest(_message.Message):
    __slots__ = ("id", "shard_key", "consistency")
    ID_FIELD_NUMBER: _ClassVar[int]
    SHARD_KEY_FIELD_NUMBER: _ClassVar[int]
    CONSISTENCY_FIELD_NUMBER: _ClassVar[int]
    id: str
    shard_key: str
    consistency: Consistency
    def __init__(self, id: _Optional[str] = ..., shard_key: _Optional[str] = ..., consistency: _Optional[_Union[Consistency, str]] = ...) -> None: ...

class JobView(_message.Message):
    __slots__ = ("summary", "checkpoint")
    SUMMARY_FIELD_NUMBER: _ClassVar[int]
    CHECKPOINT_FIELD_NUMBER: _ClassVar[int]
    summary: JobSummary
    checkpoint: bytes
    def __init__(self, summary: _Optional[_Union[JobSummary, _Mapping]] = ..., checkpoint: _Optional[bytes] = ...) -> None: ...

class GetFailedExclusiveRequest(_message.Message):
    __slots__ = ("shard_id", "shard_key", "exclusive_key", "consistency")
    SHARD_ID_FIELD_NUMBER: _ClassVar[int]
    SHARD_KEY_FIELD_NUMBER: _ClassVar[int]
    EXCLUSIVE_KEY_FIELD_NUMBER: _ClassVar[int]
    CONSISTENCY_FIELD_NUMBER: _ClassVar[int]
    shard_id: int
    shard_key: str
    exclusive_key: str
    consistency: Consistency
    def __init__(self, shard_id: _Optional[int] = ..., shard_key: _Optional[str] = ..., exclusive_key: _Optional[str] = ..., consistency: _Optional[_Union[Consistency, str]] = ...) -> None: ...

class ListJobsRequest(_message.Message):
    __slots__ = ("shard_id", "kind", "phase", "after_id", "limit", "consistency")
    SHARD_ID_FIELD_NUMBER: _ClassVar[int]
    KIND_FIELD_NUMBER: _ClassVar[int]
    PHASE_FIELD_NUMBER: _ClassVar[int]
    AFTER_ID_FIELD_NUMBER: _ClassVar[int]
    LIMIT_FIELD_NUMBER: _ClassVar[int]
    CONSISTENCY_FIELD_NUMBER: _ClassVar[int]
    shard_id: int
    kind: str
    phase: JobPhase
    after_id: str
    limit: int
    consistency: Consistency
    def __init__(self, shard_id: _Optional[int] = ..., kind: _Optional[str] = ..., phase: _Optional[_Union[JobPhase, str]] = ..., after_id: _Optional[str] = ..., limit: _Optional[int] = ..., consistency: _Optional[_Union[Consistency, str]] = ...) -> None: ...

class ListJobsResponse(_message.Message):
    __slots__ = ("position", "jobs", "next_after_id")
    POSITION_FIELD_NUMBER: _ClassVar[int]
    JOBS_FIELD_NUMBER: _ClassVar[int]
    NEXT_AFTER_ID_FIELD_NUMBER: _ClassVar[int]
    position: LogPosition
    jobs: _containers.RepeatedCompositeFieldContainer[JobSummary]
    next_after_id: str
    def __init__(self, position: _Optional[_Union[LogPosition, _Mapping]] = ..., jobs: _Optional[_Iterable[_Union[JobSummary, _Mapping]]] = ..., next_after_id: _Optional[str] = ...) -> None: ...

class GetRequestInput(_message.Message):
    __slots__ = ("job_id", "shard_key", "fingerprint", "consistency")
    JOB_ID_FIELD_NUMBER: _ClassVar[int]
    SHARD_KEY_FIELD_NUMBER: _ClassVar[int]
    FINGERPRINT_FIELD_NUMBER: _ClassVar[int]
    CONSISTENCY_FIELD_NUMBER: _ClassVar[int]
    job_id: str
    shard_key: str
    fingerprint: bytes
    consistency: Consistency
    def __init__(self, job_id: _Optional[str] = ..., shard_key: _Optional[str] = ..., fingerprint: _Optional[bytes] = ..., consistency: _Optional[_Union[Consistency, str]] = ...) -> None: ...

class ListRequestsInput(_message.Message):
    __slots__ = ("shard_id", "before_log_index", "before_job_id", "namespace", "subject", "limit", "consistency")
    SHARD_ID_FIELD_NUMBER: _ClassVar[int]
    BEFORE_LOG_INDEX_FIELD_NUMBER: _ClassVar[int]
    BEFORE_JOB_ID_FIELD_NUMBER: _ClassVar[int]
    NAMESPACE_FIELD_NUMBER: _ClassVar[int]
    SUBJECT_FIELD_NUMBER: _ClassVar[int]
    LIMIT_FIELD_NUMBER: _ClassVar[int]
    CONSISTENCY_FIELD_NUMBER: _ClassVar[int]
    shard_id: int
    before_log_index: int
    before_job_id: str
    namespace: str
    subject: str
    limit: int
    consistency: Consistency
    def __init__(self, shard_id: _Optional[int] = ..., before_log_index: _Optional[int] = ..., before_job_id: _Optional[str] = ..., namespace: _Optional[str] = ..., subject: _Optional[str] = ..., limit: _Optional[int] = ..., consistency: _Optional[_Union[Consistency, str]] = ...) -> None: ...

class ListRequestsResponse(_message.Message):
    __slots__ = ("position", "requests", "next_before_log_index", "next_before_job_id")
    POSITION_FIELD_NUMBER: _ClassVar[int]
    REQUESTS_FIELD_NUMBER: _ClassVar[int]
    NEXT_BEFORE_LOG_INDEX_FIELD_NUMBER: _ClassVar[int]
    NEXT_BEFORE_JOB_ID_FIELD_NUMBER: _ClassVar[int]
    position: LogPosition
    requests: _containers.RepeatedCompositeFieldContainer[RequestView]
    next_before_log_index: int
    next_before_job_id: str
    def __init__(self, position: _Optional[_Union[LogPosition, _Mapping]] = ..., requests: _Optional[_Iterable[_Union[RequestView, _Mapping]]] = ..., next_before_log_index: _Optional[int] = ..., next_before_job_id: _Optional[str] = ...) -> None: ...

class GetQuotaUsageRequest(_message.Message):
    __slots__ = ("shard_id", "pools", "consistency")
    SHARD_ID_FIELD_NUMBER: _ClassVar[int]
    POOLS_FIELD_NUMBER: _ClassVar[int]
    CONSISTENCY_FIELD_NUMBER: _ClassVar[int]
    shard_id: int
    pools: _containers.RepeatedScalarFieldContainer[str]
    consistency: Consistency
    def __init__(self, shard_id: _Optional[int] = ..., pools: _Optional[_Iterable[str]] = ..., consistency: _Optional[_Union[Consistency, str]] = ...) -> None: ...

class QuotaPoolUsage(_message.Message):
    __slots__ = ("pool", "window", "lanes")
    class LanesEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: int
        def __init__(self, key: _Optional[str] = ..., value: _Optional[int] = ...) -> None: ...
    POOL_FIELD_NUMBER: _ClassVar[int]
    WINDOW_FIELD_NUMBER: _ClassVar[int]
    LANES_FIELD_NUMBER: _ClassVar[int]
    pool: str
    window: int
    lanes: _containers.ScalarMap[str, int]
    def __init__(self, pool: _Optional[str] = ..., window: _Optional[int] = ..., lanes: _Optional[_Mapping[str, int]] = ...) -> None: ...

class GetQuotaUsageResponse(_message.Message):
    __slots__ = ("position", "pools")
    POSITION_FIELD_NUMBER: _ClassVar[int]
    POOLS_FIELD_NUMBER: _ClassVar[int]
    position: LogPosition
    pools: _containers.RepeatedCompositeFieldContainer[QuotaPoolUsage]
    def __init__(self, position: _Optional[_Union[LogPosition, _Mapping]] = ..., pools: _Optional[_Iterable[_Union[QuotaPoolUsage, _Mapping]]] = ...) -> None: ...

class GetAdmissionBudgetsRequest(_message.Message):
    __slots__ = ("shard_id",)
    SHARD_ID_FIELD_NUMBER: _ClassVar[int]
    shard_id: int
    def __init__(self, shard_id: _Optional[int] = ...) -> None: ...

class AdmissionBudgetView(_message.Message):
    __slots__ = ("name", "kinds", "classes", "max_unfinished", "reserved_slots", "unfinished")
    NAME_FIELD_NUMBER: _ClassVar[int]
    KINDS_FIELD_NUMBER: _ClassVar[int]
    CLASSES_FIELD_NUMBER: _ClassVar[int]
    MAX_UNFINISHED_FIELD_NUMBER: _ClassVar[int]
    RESERVED_SLOTS_FIELD_NUMBER: _ClassVar[int]
    UNFINISHED_FIELD_NUMBER: _ClassVar[int]
    name: str
    kinds: _containers.RepeatedScalarFieldContainer[str]
    classes: _containers.RepeatedScalarFieldContainer[str]
    max_unfinished: int
    reserved_slots: int
    unfinished: int
    def __init__(self, name: _Optional[str] = ..., kinds: _Optional[_Iterable[str]] = ..., classes: _Optional[_Iterable[str]] = ..., max_unfinished: _Optional[int] = ..., reserved_slots: _Optional[int] = ..., unfinished: _Optional[int] = ...) -> None: ...

class GetAdmissionBudgetsResponse(_message.Message):
    __slots__ = ("position", "job_capacity", "job_retained", "reserved_unfilled", "budgets", "unfinished")
    POSITION_FIELD_NUMBER: _ClassVar[int]
    JOB_CAPACITY_FIELD_NUMBER: _ClassVar[int]
    JOB_RETAINED_FIELD_NUMBER: _ClassVar[int]
    RESERVED_UNFILLED_FIELD_NUMBER: _ClassVar[int]
    BUDGETS_FIELD_NUMBER: _ClassVar[int]
    UNFINISHED_FIELD_NUMBER: _ClassVar[int]
    position: LogPosition
    job_capacity: int
    job_retained: int
    reserved_unfilled: int
    budgets: _containers.RepeatedCompositeFieldContainer[AdmissionBudgetView]
    unfinished: int
    def __init__(self, position: _Optional[_Union[LogPosition, _Mapping]] = ..., job_capacity: _Optional[int] = ..., job_retained: _Optional[int] = ..., reserved_unfilled: _Optional[int] = ..., budgets: _Optional[_Iterable[_Union[AdmissionBudgetView, _Mapping]]] = ..., unfinished: _Optional[int] = ...) -> None: ...

class SetDispatchRequest(_message.Message):
    __slots__ = ("shard_id", "enabled")
    SHARD_ID_FIELD_NUMBER: _ClassVar[int]
    ENABLED_FIELD_NUMBER: _ClassVar[int]
    shard_id: int
    enabled: bool
    def __init__(self, shard_id: _Optional[int] = ..., enabled: _Optional[bool] = ...) -> None: ...

class SetDispatchResponse(_message.Message):
    __slots__ = ("position", "dispatch_enabled")
    POSITION_FIELD_NUMBER: _ClassVar[int]
    DISPATCH_ENABLED_FIELD_NUMBER: _ClassVar[int]
    position: LogPosition
    dispatch_enabled: bool
    def __init__(self, position: _Optional[_Union[LogPosition, _Mapping]] = ..., dispatch_enabled: _Optional[bool] = ...) -> None: ...

class TriggerSnapshotRequest(_message.Message):
    __slots__ = ("shard_id",)
    SHARD_ID_FIELD_NUMBER: _ClassVar[int]
    shard_id: int
    def __init__(self, shard_id: _Optional[int] = ...) -> None: ...

class TriggerSnapshotResponse(_message.Message):
    __slots__ = ("snapshot_position",)
    SNAPSHOT_POSITION_FIELD_NUMBER: _ClassVar[int]
    snapshot_position: LogPosition
    def __init__(self, snapshot_position: _Optional[_Union[LogPosition, _Mapping]] = ...) -> None: ...

class WorkerFrame(_message.Message):
    __slots__ = ("register", "heartbeat", "grant_credits", "complete", "drain")
    REGISTER_FIELD_NUMBER: _ClassVar[int]
    HEARTBEAT_FIELD_NUMBER: _ClassVar[int]
    GRANT_CREDITS_FIELD_NUMBER: _ClassVar[int]
    COMPLETE_FIELD_NUMBER: _ClassVar[int]
    DRAIN_FIELD_NUMBER: _ClassVar[int]
    register: WorkerRegister
    heartbeat: WorkerHeartbeat
    grant_credits: WorkerGrantCredits
    complete: WorkerComplete
    drain: WorkerDrain
    def __init__(self, register: _Optional[_Union[WorkerRegister, _Mapping]] = ..., heartbeat: _Optional[_Union[WorkerHeartbeat, _Mapping]] = ..., grant_credits: _Optional[_Union[WorkerGrantCredits, _Mapping]] = ..., complete: _Optional[_Union[WorkerComplete, _Mapping]] = ..., drain: _Optional[_Union[WorkerDrain, _Mapping]] = ...) -> None: ...

class EngineFrame(_message.Message):
    __slots__ = ("registered", "dispatch", "cancel", "complete_ack", "heartbeat_ack")
    REGISTERED_FIELD_NUMBER: _ClassVar[int]
    DISPATCH_FIELD_NUMBER: _ClassVar[int]
    CANCEL_FIELD_NUMBER: _ClassVar[int]
    COMPLETE_ACK_FIELD_NUMBER: _ClassVar[int]
    HEARTBEAT_ACK_FIELD_NUMBER: _ClassVar[int]
    registered: EngineRegistered
    dispatch: EngineDispatch
    cancel: EngineCancel
    complete_ack: EngineCompleteAck
    heartbeat_ack: EngineHeartbeatAck
    def __init__(self, registered: _Optional[_Union[EngineRegistered, _Mapping]] = ..., dispatch: _Optional[_Union[EngineDispatch, _Mapping]] = ..., cancel: _Optional[_Union[EngineCancel, _Mapping]] = ..., complete_ack: _Optional[_Union[EngineCompleteAck, _Mapping]] = ..., heartbeat_ack: _Optional[_Union[EngineHeartbeatAck, _Mapping]] = ...) -> None: ...

class WorkerRegister(_message.Message):
    __slots__ = ("worker_id", "shard_id", "kinds", "max_credits", "labels")
    class LabelsEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: str
        def __init__(self, key: _Optional[str] = ..., value: _Optional[str] = ...) -> None: ...
    WORKER_ID_FIELD_NUMBER: _ClassVar[int]
    SHARD_ID_FIELD_NUMBER: _ClassVar[int]
    KINDS_FIELD_NUMBER: _ClassVar[int]
    MAX_CREDITS_FIELD_NUMBER: _ClassVar[int]
    LABELS_FIELD_NUMBER: _ClassVar[int]
    worker_id: str
    shard_id: int
    kinds: _containers.RepeatedScalarFieldContainer[str]
    max_credits: int
    labels: _containers.ScalarMap[str, str]
    def __init__(self, worker_id: _Optional[str] = ..., shard_id: _Optional[int] = ..., kinds: _Optional[_Iterable[str]] = ..., max_credits: _Optional[int] = ..., labels: _Optional[_Mapping[str, str]] = ...) -> None: ...

class EngineRegistered(_message.Message):
    __slots__ = ("session_id", "shard_id", "term", "heartbeat_interval_ms")
    SESSION_ID_FIELD_NUMBER: _ClassVar[int]
    SHARD_ID_FIELD_NUMBER: _ClassVar[int]
    TERM_FIELD_NUMBER: _ClassVar[int]
    HEARTBEAT_INTERVAL_MS_FIELD_NUMBER: _ClassVar[int]
    session_id: str
    shard_id: int
    term: int
    heartbeat_interval_ms: int
    def __init__(self, session_id: _Optional[str] = ..., shard_id: _Optional[int] = ..., term: _Optional[int] = ..., heartbeat_interval_ms: _Optional[int] = ...) -> None: ...

class WorkerHeartbeat(_message.Message):
    __slots__ = ("inflight_lease_ids",)
    INFLIGHT_LEASE_IDS_FIELD_NUMBER: _ClassVar[int]
    inflight_lease_ids: _containers.RepeatedScalarFieldContainer[int]
    def __init__(self, inflight_lease_ids: _Optional[_Iterable[int]] = ...) -> None: ...

class EngineHeartbeatAck(_message.Message):
    __slots__ = ("server_time_ms",)
    SERVER_TIME_MS_FIELD_NUMBER: _ClassVar[int]
    server_time_ms: int
    def __init__(self, server_time_ms: _Optional[int] = ...) -> None: ...

class WorkerGrantCredits(_message.Message):
    __slots__ = ("additional_credits",)
    ADDITIONAL_CREDITS_FIELD_NUMBER: _ClassVar[int]
    additional_credits: int
    def __init__(self, additional_credits: _Optional[int] = ...) -> None: ...

class WorkerDrain(_message.Message):
    __slots__ = ("reason",)
    REASON_FIELD_NUMBER: _ClassVar[int]
    reason: str
    def __init__(self, reason: _Optional[str] = ...) -> None: ...

class EngineDispatch(_message.Message):
    __slots__ = ("lease_id", "fencing_token", "entity_kind", "entity_id", "namespace", "kind", "payload_version", "payload", "checkpoint", "deadline_ms", "monitor_revision", "monitor_window")
    LEASE_ID_FIELD_NUMBER: _ClassVar[int]
    FENCING_TOKEN_FIELD_NUMBER: _ClassVar[int]
    ENTITY_KIND_FIELD_NUMBER: _ClassVar[int]
    ENTITY_ID_FIELD_NUMBER: _ClassVar[int]
    NAMESPACE_FIELD_NUMBER: _ClassVar[int]
    KIND_FIELD_NUMBER: _ClassVar[int]
    PAYLOAD_VERSION_FIELD_NUMBER: _ClassVar[int]
    PAYLOAD_FIELD_NUMBER: _ClassVar[int]
    CHECKPOINT_FIELD_NUMBER: _ClassVar[int]
    DEADLINE_MS_FIELD_NUMBER: _ClassVar[int]
    MONITOR_REVISION_FIELD_NUMBER: _ClassVar[int]
    MONITOR_WINDOW_FIELD_NUMBER: _ClassVar[int]
    lease_id: int
    fencing_token: FencingToken
    entity_kind: EntityKind
    entity_id: str
    namespace: str
    kind: str
    payload_version: int
    payload: bytes
    checkpoint: bytes
    deadline_ms: int
    monitor_revision: int
    monitor_window: int
    def __init__(self, lease_id: _Optional[int] = ..., fencing_token: _Optional[_Union[FencingToken, _Mapping]] = ..., entity_kind: _Optional[_Union[EntityKind, str]] = ..., entity_id: _Optional[str] = ..., namespace: _Optional[str] = ..., kind: _Optional[str] = ..., payload_version: _Optional[int] = ..., payload: _Optional[bytes] = ..., checkpoint: _Optional[bytes] = ..., deadline_ms: _Optional[int] = ..., monitor_revision: _Optional[int] = ..., monitor_window: _Optional[int] = ...) -> None: ...

class EngineCancel(_message.Message):
    __slots__ = ("lease_id", "reason")
    LEASE_ID_FIELD_NUMBER: _ClassVar[int]
    REASON_FIELD_NUMBER: _ClassVar[int]
    lease_id: int
    reason: str
    def __init__(self, lease_id: _Optional[int] = ..., reason: _Optional[str] = ...) -> None: ...

class WorkerComplete(_message.Message):
    __slots__ = ("lease_id", "fencing_token", "outcome", "credit_replenish")
    LEASE_ID_FIELD_NUMBER: _ClassVar[int]
    FENCING_TOKEN_FIELD_NUMBER: _ClassVar[int]
    OUTCOME_FIELD_NUMBER: _ClassVar[int]
    CREDIT_REPLENISH_FIELD_NUMBER: _ClassVar[int]
    lease_id: int
    fencing_token: FencingToken
    outcome: Outcome
    credit_replenish: int
    def __init__(self, lease_id: _Optional[int] = ..., fencing_token: _Optional[_Union[FencingToken, _Mapping]] = ..., outcome: _Optional[_Union[Outcome, _Mapping]] = ..., credit_replenish: _Optional[int] = ...) -> None: ...

class EngineCompleteAck(_message.Message):
    __slots__ = ("lease_id", "position")
    LEASE_ID_FIELD_NUMBER: _ClassVar[int]
    POSITION_FIELD_NUMBER: _ClassVar[int]
    lease_id: int
    position: LogPosition
    def __init__(self, lease_id: _Optional[int] = ..., position: _Optional[_Union[LogPosition, _Mapping]] = ...) -> None: ...

class OutcomeCompleted(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class OutcomeSkipped(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class OutcomeDeferred(_message.Message):
    __slots__ = ("until_ms",)
    UNTIL_MS_FIELD_NUMBER: _ClassVar[int]
    until_ms: int
    def __init__(self, until_ms: _Optional[int] = ...) -> None: ...

class OutcomeRetryable(_message.Message):
    __slots__ = ("until_ms", "reason")
    UNTIL_MS_FIELD_NUMBER: _ClassVar[int]
    REASON_FIELD_NUMBER: _ClassVar[int]
    until_ms: int
    reason: str
    def __init__(self, until_ms: _Optional[int] = ..., reason: _Optional[str] = ...) -> None: ...

class OutcomePermanentFailure(_message.Message):
    __slots__ = ("reason",)
    REASON_FIELD_NUMBER: _ClassVar[int]
    reason: str
    def __init__(self, reason: _Optional[str] = ...) -> None: ...

class OutcomeYield(_message.Message):
    __slots__ = ("until_ms", "checkpoint", "rebuildable", "admission_class")
    UNTIL_MS_FIELD_NUMBER: _ClassVar[int]
    CHECKPOINT_FIELD_NUMBER: _ClassVar[int]
    REBUILDABLE_FIELD_NUMBER: _ClassVar[int]
    ADMISSION_CLASS_FIELD_NUMBER: _ClassVar[int]
    until_ms: int
    checkpoint: bytes
    rebuildable: bool
    admission_class: str
    def __init__(self, until_ms: _Optional[int] = ..., checkpoint: _Optional[bytes] = ..., rebuildable: _Optional[bool] = ..., admission_class: _Optional[str] = ...) -> None: ...

class OutcomeCompletionNext(_message.Message):
    __slots__ = ("next_due_ms", "skipped", "next_progress_checkpoint", "next_admission_class")
    NEXT_DUE_MS_FIELD_NUMBER: _ClassVar[int]
    SKIPPED_FIELD_NUMBER: _ClassVar[int]
    NEXT_PROGRESS_CHECKPOINT_FIELD_NUMBER: _ClassVar[int]
    NEXT_ADMISSION_CLASS_FIELD_NUMBER: _ClassVar[int]
    next_due_ms: int
    skipped: bool
    next_progress_checkpoint: bytes
    next_admission_class: str
    def __init__(self, next_due_ms: _Optional[int] = ..., skipped: _Optional[bool] = ..., next_progress_checkpoint: _Optional[bytes] = ..., next_admission_class: _Optional[str] = ...) -> None: ...

class OutcomePolicyResult(_message.Message):
    __slots__ = ("outcome_tag", "variant")
    OUTCOME_TAG_FIELD_NUMBER: _ClassVar[int]
    VARIANT_FIELD_NUMBER: _ClassVar[int]
    outcome_tag: int
    variant: int
    def __init__(self, outcome_tag: _Optional[int] = ..., variant: _Optional[int] = ...) -> None: ...

class OutcomeEmitBatch(_message.Message):
    __slots__ = ("next_due_ms", "checkpoint", "children", "ack_failure_job_ids")
    NEXT_DUE_MS_FIELD_NUMBER: _ClassVar[int]
    CHECKPOINT_FIELD_NUMBER: _ClassVar[int]
    CHILDREN_FIELD_NUMBER: _ClassVar[int]
    ACK_FAILURE_JOB_IDS_FIELD_NUMBER: _ClassVar[int]
    next_due_ms: int
    checkpoint: bytes
    children: _containers.RepeatedCompositeFieldContainer[JobSpec]
    ack_failure_job_ids: _containers.RepeatedScalarFieldContainer[str]
    def __init__(self, next_due_ms: _Optional[int] = ..., checkpoint: _Optional[bytes] = ..., children: _Optional[_Iterable[_Union[JobSpec, _Mapping]]] = ..., ack_failure_job_ids: _Optional[_Iterable[str]] = ...) -> None: ...

class Outcome(_message.Message):
    __slots__ = ("completed", "skipped", "deferred", "retryable", "permanent_failure", "completion_next", "policy_result", "emit_batch")
    COMPLETED_FIELD_NUMBER: _ClassVar[int]
    SKIPPED_FIELD_NUMBER: _ClassVar[int]
    DEFERRED_FIELD_NUMBER: _ClassVar[int]
    RETRYABLE_FIELD_NUMBER: _ClassVar[int]
    PERMANENT_FAILURE_FIELD_NUMBER: _ClassVar[int]
    YIELD_FIELD_NUMBER: _ClassVar[int]
    COMPLETION_NEXT_FIELD_NUMBER: _ClassVar[int]
    POLICY_RESULT_FIELD_NUMBER: _ClassVar[int]
    EMIT_BATCH_FIELD_NUMBER: _ClassVar[int]
    completed: OutcomeCompleted
    skipped: OutcomeSkipped
    deferred: OutcomeDeferred
    retryable: OutcomeRetryable
    permanent_failure: OutcomePermanentFailure
    completion_next: OutcomeCompletionNext
    policy_result: OutcomePolicyResult
    emit_batch: OutcomeEmitBatch
    def __init__(self, completed: _Optional[_Union[OutcomeCompleted, _Mapping]] = ..., skipped: _Optional[_Union[OutcomeSkipped, _Mapping]] = ..., deferred: _Optional[_Union[OutcomeDeferred, _Mapping]] = ..., retryable: _Optional[_Union[OutcomeRetryable, _Mapping]] = ..., permanent_failure: _Optional[_Union[OutcomePermanentFailure, _Mapping]] = ..., completion_next: _Optional[_Union[OutcomeCompletionNext, _Mapping]] = ..., policy_result: _Optional[_Union[OutcomePolicyResult, _Mapping]] = ..., emit_batch: _Optional[_Union[OutcomeEmitBatch, _Mapping]] = ..., **kwargs) -> None: ...

class AcquireDemand(_message.Message):
    __slots__ = ("pool", "tokens", "units", "scoped")
    POOL_FIELD_NUMBER: _ClassVar[int]
    TOKENS_FIELD_NUMBER: _ClassVar[int]
    UNITS_FIELD_NUMBER: _ClassVar[int]
    SCOPED_FIELD_NUMBER: _ClassVar[int]
    pool: str
    tokens: int
    units: int
    scoped: bool
    def __init__(self, pool: _Optional[str] = ..., tokens: _Optional[int] = ..., units: _Optional[int] = ..., scoped: _Optional[bool] = ...) -> None: ...

class AcquireBatchRequest(_message.Message):
    __slots__ = ("lease_id", "fencing_token", "demands", "wait_mode")
    LEASE_ID_FIELD_NUMBER: _ClassVar[int]
    FENCING_TOKEN_FIELD_NUMBER: _ClassVar[int]
    DEMANDS_FIELD_NUMBER: _ClassVar[int]
    WAIT_MODE_FIELD_NUMBER: _ClassVar[int]
    lease_id: int
    fencing_token: FencingToken
    demands: _containers.RepeatedCompositeFieldContainer[AcquireDemand]
    wait_mode: AcquireWaitMode
    def __init__(self, lease_id: _Optional[int] = ..., fencing_token: _Optional[_Union[FencingToken, _Mapping]] = ..., demands: _Optional[_Iterable[_Union[AcquireDemand, _Mapping]]] = ..., wait_mode: _Optional[_Union[AcquireWaitMode, str]] = ...) -> None: ...

class AcquireGrant(_message.Message):
    __slots__ = ("pool", "ticket")
    POOL_FIELD_NUMBER: _ClassVar[int]
    TICKET_FIELD_NUMBER: _ClassVar[int]
    pool: str
    ticket: int
    def __init__(self, pool: _Optional[str] = ..., ticket: _Optional[int] = ...) -> None: ...

class AcquireBatchResponse(_message.Message):
    __slots__ = ("grants",)
    GRANTS_FIELD_NUMBER: _ClassVar[int]
    grants: _containers.RepeatedCompositeFieldContainer[AcquireGrant]
    def __init__(self, grants: _Optional[_Iterable[_Union[AcquireGrant, _Mapping]]] = ...) -> None: ...

class ReleaseResourceRequest(_message.Message):
    __slots__ = ("lease_id", "fencing_token", "pool")
    LEASE_ID_FIELD_NUMBER: _ClassVar[int]
    FENCING_TOKEN_FIELD_NUMBER: _ClassVar[int]
    POOL_FIELD_NUMBER: _ClassVar[int]
    lease_id: int
    fencing_token: FencingToken
    pool: str
    def __init__(self, lease_id: _Optional[int] = ..., fencing_token: _Optional[_Union[FencingToken, _Mapping]] = ..., pool: _Optional[str] = ...) -> None: ...

class ReportCallRequest(_message.Message):
    __slots__ = ("lease_id", "fencing_token", "pool", "ticket", "outcome")
    LEASE_ID_FIELD_NUMBER: _ClassVar[int]
    FENCING_TOKEN_FIELD_NUMBER: _ClassVar[int]
    POOL_FIELD_NUMBER: _ClassVar[int]
    TICKET_FIELD_NUMBER: _ClassVar[int]
    OUTCOME_FIELD_NUMBER: _ClassVar[int]
    lease_id: int
    fencing_token: FencingToken
    pool: str
    ticket: int
    outcome: CallOutcome
    def __init__(self, lease_id: _Optional[int] = ..., fencing_token: _Optional[_Union[FencingToken, _Mapping]] = ..., pool: _Optional[str] = ..., ticket: _Optional[int] = ..., outcome: _Optional[_Union[CallOutcome, str]] = ...) -> None: ...

class CircuitPolicy(_message.Message):
    __slots__ = ("failure_threshold", "initial_delay_ms", "max_delay_ms")
    FAILURE_THRESHOLD_FIELD_NUMBER: _ClassVar[int]
    INITIAL_DELAY_MS_FIELD_NUMBER: _ClassVar[int]
    MAX_DELAY_MS_FIELD_NUMBER: _ClassVar[int]
    failure_threshold: int
    initial_delay_ms: int
    max_delay_ms: int
    def __init__(self, failure_threshold: _Optional[int] = ..., initial_delay_ms: _Optional[int] = ..., max_delay_ms: _Optional[int] = ...) -> None: ...

class ResourcePoolPolicy(_message.Message):
    __slots__ = ("pool", "affinity_group", "concurrency", "per_second", "burst", "acquire_on_charge", "circuit")
    POOL_FIELD_NUMBER: _ClassVar[int]
    AFFINITY_GROUP_FIELD_NUMBER: _ClassVar[int]
    CONCURRENCY_FIELD_NUMBER: _ClassVar[int]
    PER_SECOND_FIELD_NUMBER: _ClassVar[int]
    BURST_FIELD_NUMBER: _ClassVar[int]
    ACQUIRE_ON_CHARGE_FIELD_NUMBER: _ClassVar[int]
    CIRCUIT_FIELD_NUMBER: _ClassVar[int]
    pool: str
    affinity_group: str
    concurrency: int
    per_second: int
    burst: int
    acquire_on_charge: bool
    circuit: CircuitPolicy
    def __init__(self, pool: _Optional[str] = ..., affinity_group: _Optional[str] = ..., concurrency: _Optional[int] = ..., per_second: _Optional[int] = ..., burst: _Optional[int] = ..., acquire_on_charge: _Optional[bool] = ..., circuit: _Optional[_Union[CircuitPolicy, _Mapping]] = ...) -> None: ...

class GetPoolPoliciesResponse(_message.Message):
    __slots__ = ("policies",)
    POLICIES_FIELD_NUMBER: _ClassVar[int]
    policies: _containers.RepeatedCompositeFieldContainer[ResourcePoolPolicy]
    def __init__(self, policies: _Optional[_Iterable[_Union[ResourcePoolPolicy, _Mapping]]] = ...) -> None: ...

class CircuitUsage(_message.Message):
    __slots__ = ("state", "consecutive_failures", "retry_after_ms")
    STATE_FIELD_NUMBER: _ClassVar[int]
    CONSECUTIVE_FAILURES_FIELD_NUMBER: _ClassVar[int]
    RETRY_AFTER_MS_FIELD_NUMBER: _ClassVar[int]
    state: CircuitState
    consecutive_failures: int
    retry_after_ms: int
    def __init__(self, state: _Optional[_Union[CircuitState, str]] = ..., consecutive_failures: _Optional[int] = ..., retry_after_ms: _Optional[int] = ...) -> None: ...

class ResourcePoolUsage(_message.Message):
    __slots__ = ("pool", "available", "capacity", "waiting", "circuit")
    POOL_FIELD_NUMBER: _ClassVar[int]
    AVAILABLE_FIELD_NUMBER: _ClassVar[int]
    CAPACITY_FIELD_NUMBER: _ClassVar[int]
    WAITING_FIELD_NUMBER: _ClassVar[int]
    CIRCUIT_FIELD_NUMBER: _ClassVar[int]
    pool: str
    available: int
    capacity: int
    waiting: int
    circuit: CircuitUsage
    def __init__(self, pool: _Optional[str] = ..., available: _Optional[int] = ..., capacity: _Optional[int] = ..., waiting: _Optional[int] = ..., circuit: _Optional[_Union[CircuitUsage, _Mapping]] = ...) -> None: ...

class GetPoolUsageResponse(_message.Message):
    __slots__ = ("pools",)
    POOLS_FIELD_NUMBER: _ClassVar[int]
    pools: _containers.RepeatedCompositeFieldContainer[ResourcePoolUsage]
    def __init__(self, pools: _Optional[_Iterable[_Union[ResourcePoolUsage, _Mapping]]] = ...) -> None: ...

class WatchTopologyRequest(_message.Message):
    __slots__ = ("since_epoch",)
    SINCE_EPOCH_FIELD_NUMBER: _ClassVar[int]
    since_epoch: int
    def __init__(self, since_epoch: _Optional[int] = ...) -> None: ...

class NodeInfo(_message.Message):
    __slots__ = ("node_id", "client_addr", "raft_addr", "zone", "draining", "unavailable")
    NODE_ID_FIELD_NUMBER: _ClassVar[int]
    CLIENT_ADDR_FIELD_NUMBER: _ClassVar[int]
    RAFT_ADDR_FIELD_NUMBER: _ClassVar[int]
    ZONE_FIELD_NUMBER: _ClassVar[int]
    DRAINING_FIELD_NUMBER: _ClassVar[int]
    UNAVAILABLE_FIELD_NUMBER: _ClassVar[int]
    node_id: int
    client_addr: str
    raft_addr: str
    zone: str
    draining: bool
    unavailable: bool
    def __init__(self, node_id: _Optional[int] = ..., client_addr: _Optional[str] = ..., raft_addr: _Optional[str] = ..., zone: _Optional[str] = ..., draining: _Optional[bool] = ..., unavailable: _Optional[bool] = ...) -> None: ...

class ShardRoute(_message.Message):
    __slots__ = ("shard_id", "voters", "learners", "leader_node_id", "term")
    SHARD_ID_FIELD_NUMBER: _ClassVar[int]
    VOTERS_FIELD_NUMBER: _ClassVar[int]
    LEARNERS_FIELD_NUMBER: _ClassVar[int]
    LEADER_NODE_ID_FIELD_NUMBER: _ClassVar[int]
    TERM_FIELD_NUMBER: _ClassVar[int]
    shard_id: int
    voters: _containers.RepeatedScalarFieldContainer[int]
    learners: _containers.RepeatedScalarFieldContainer[int]
    leader_node_id: int
    term: int
    def __init__(self, shard_id: _Optional[int] = ..., voters: _Optional[_Iterable[int]] = ..., learners: _Optional[_Iterable[int]] = ..., leader_node_id: _Optional[int] = ..., term: _Optional[int] = ...) -> None: ...

class ClusterTopology(_message.Message):
    __slots__ = ("epoch", "cluster_id", "total_shards", "nodes", "shards", "pool_owners")
    class PoolOwnersEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: int
        def __init__(self, key: _Optional[str] = ..., value: _Optional[int] = ...) -> None: ...
    EPOCH_FIELD_NUMBER: _ClassVar[int]
    CLUSTER_ID_FIELD_NUMBER: _ClassVar[int]
    TOTAL_SHARDS_FIELD_NUMBER: _ClassVar[int]
    NODES_FIELD_NUMBER: _ClassVar[int]
    SHARDS_FIELD_NUMBER: _ClassVar[int]
    POOL_OWNERS_FIELD_NUMBER: _ClassVar[int]
    epoch: int
    cluster_id: str
    total_shards: int
    nodes: _containers.RepeatedCompositeFieldContainer[NodeInfo]
    shards: _containers.RepeatedCompositeFieldContainer[ShardRoute]
    pool_owners: _containers.ScalarMap[str, int]
    def __init__(self, epoch: _Optional[int] = ..., cluster_id: _Optional[str] = ..., total_shards: _Optional[int] = ..., nodes: _Optional[_Iterable[_Union[NodeInfo, _Mapping]]] = ..., shards: _Optional[_Iterable[_Union[ShardRoute, _Mapping]]] = ..., pool_owners: _Optional[_Mapping[str, int]] = ...) -> None: ...

class TransferLeadershipRequest(_message.Message):
    __slots__ = ("shard_id", "target_node_id")
    SHARD_ID_FIELD_NUMBER: _ClassVar[int]
    TARGET_NODE_ID_FIELD_NUMBER: _ClassVar[int]
    shard_id: int
    target_node_id: int
    def __init__(self, shard_id: _Optional[int] = ..., target_node_id: _Optional[int] = ...) -> None: ...

class AddNodeRequest(_message.Message):
    __slots__ = ("node", "as_voter")
    NODE_FIELD_NUMBER: _ClassVar[int]
    AS_VOTER_FIELD_NUMBER: _ClassVar[int]
    node: NodeInfo
    as_voter: bool
    def __init__(self, node: _Optional[_Union[NodeInfo, _Mapping]] = ..., as_voter: _Optional[bool] = ...) -> None: ...

class DrainNodeRequest(_message.Message):
    __slots__ = ("node_id",)
    NODE_ID_FIELD_NUMBER: _ClassVar[int]
    node_id: int
    def __init__(self, node_id: _Optional[int] = ...) -> None: ...

class RemoveNodeRequest(_message.Message):
    __slots__ = ("node_id",)
    NODE_ID_FIELD_NUMBER: _ClassVar[int]
    node_id: int
    def __init__(self, node_id: _Optional[int] = ...) -> None: ...

class RaftEnvelope(_message.Message):
    __slots__ = ("cluster_id", "shard_id", "message", "offset", "chunk")
    CLUSTER_ID_FIELD_NUMBER: _ClassVar[int]
    SHARD_ID_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    OFFSET_FIELD_NUMBER: _ClassVar[int]
    CHUNK_FIELD_NUMBER: _ClassVar[int]
    cluster_id: str
    shard_id: int
    message: bytes
    offset: int
    chunk: bytes
    def __init__(self, cluster_id: _Optional[str] = ..., shard_id: _Optional[int] = ..., message: _Optional[bytes] = ..., offset: _Optional[int] = ..., chunk: _Optional[bytes] = ...) -> None: ...
