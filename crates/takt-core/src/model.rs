pub use bytes::Bytes;
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;
use std::num::{NonZeroU32, NonZeroU64};
pub use uuid::Uuid;
#[derive(Clone, Copy, PartialEq, Eq, Debug, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ShardId(pub u32);

#[derive(Clone, Copy, PartialEq, Eq, Debug, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Timestamp(pub u64); // UTC milliseconds, always caller-injected

#[derive(Clone, Copy, PartialEq, Eq, Debug, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct AttemptId(pub u64); // Strictly monotonic per entity, starts at 1

#[derive(Clone, Copy, PartialEq, Eq, Debug, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Revision(pub u64); // CAS revision for mutable definitions, starts at 1

/// Monotonic cluster-wide execution fencing token.
#[derive(Clone, Copy, PartialEq, Eq, Debug, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct FencingToken {
    pub shard: ShardId,
    pub term: u64, // Raft term (always >= 1; standalone uses incarnation/generation >= 1)
    pub log_index: u64, // Committed log index that started this attempt
    pub attempt: AttemptId,
}

/// Stable external identity of a Monitor.
#[derive(Clone, Copy, PartialEq, Eq, Debug, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct MonitorId(pub uuid::Uuid);

/// Stable external identity of a Job (128-bit UUIDv4/v5/v7, never truncated).
#[derive(Clone, Copy, PartialEq, Eq, Debug, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct JobId(pub uuid::Uuid);

/// Compact interned string symbols inside a Shard (max 65,535 distinct symbols per table).
#[derive(Clone, Copy, PartialEq, Eq, Debug, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct KindId(pub u16);

#[derive(Clone, Copy, PartialEq, Eq, Debug, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ClassId(pub u16); // ClassId(0) is always the empty/default class ""

#[derive(Clone, Copy, PartialEq, Eq, Debug, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct PolicyId(pub u16);

#[derive(Clone, Copy, PartialEq, Eq, Debug, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct PoolNameId(pub u16);

#[derive(Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum RetryBackoff {
    Fixed,
    Exponential { max_delay_ms: u64 },
}

#[derive(Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ResourceDemand {
    pub resource: String,    // Interned at shard boundary for hot-path usage
    pub units: u32,          // Concurrency units (1..=1_000_000)
    pub tokens: u32,         // Initial rate tokens charged at dispatch (0 allowed)
    pub release_early: bool, // Allow invocation to release before final ACK
}

#[derive(Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ExecutionSpec {
    pub timeout_ms: u64,     // 1..=3_600_000
    pub retry_delay_ms: u64, // 0..=86_400_000
    pub retry_backoff: RetryBackoff,
    pub max_failures: u32, // >= 1
    pub resources: SmallVec<[ResourceDemand; 4]>,
}

/// Named declarative transition policy shared by many Monitors.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchedulePolicy {
    pub name: String,
    pub default_cadence_ms: NonZeroU64,
    /// Ordered rules keyed by caller-defined `outcome_tag: u16` (0..=31).
    pub rules: Vec<OutcomeRule>,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OutcomeRule {
    pub outcome_tag: u16,
    /// Optional flag discriminator (e.g. primary vs secondary path).
    pub variant: u8,
    pub next_schedule: NextScheduleAction,
    pub counter_op: CounterOp,
    /// Optional class transition (e.g. switch to healthy vs recovery class).
    pub set_class: ClassTransition,
    /// Optional state label for observability (0=Active, 1=Cooling, 2=Backoff, 3=Parked, 4..15 custom).
    pub set_condition: Option<u8>,
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum NextScheduleAction {
    /// Align to UTC phase: `phase = (period * phase_seed) >> 32`.
    PhaseAligned { period_ms: NonZeroU64 },
    /// Fixed delay from completion time.
    FixedDelay { delay_ms: NonZeroU64 },
    /// Exponential backoff driven by the monitor's streak counter.
    StreakBackoff {
        counter_slot: u8, // 0 or 1 (two u16 streak counters per monitor)
        base_ms: NonZeroU64,
        max_ms: NonZeroU64,
        park_at: Option<NonZeroU32>, // Park monitor (next_due = None) when streak >= park_at
    },
    /// Immediately park until an explicit Update/Resume.
    Park,
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CounterOp {
    Preserve,
    ResetAll,
    IncrementSlot {
        slot: u8,
        reset_other: bool,
        cap: u16,
    },
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ClassTransition {
    Keep,
    ToInitial,
    ToHealthy,
    ToFixed(ClassId),
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum MissedPolicy {
    Skip,
    Coalesce,
    CatchUp(NonZeroU32), // 1..=1024
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum OverlapPolicy {
    Serial,
    Parallel,
    Coalesce,
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Cadence {
    FixedInterval {
        anchor: Timestamp,
        interval_ms: NonZeroU64,
        missed: MissedPolicy,
        overlap: OverlapPolicy,
    },
    CompletionDriven {
        min_spacing_ms: NonZeroU64,
        carry_progress: bool,
    },
    PolicyDriven {
        policy: PolicyId,
        phase_seed: u32,
        healthy_class: ClassId,
    },
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Debug, Hash)]
pub enum MonitorStatus {
    Enabled,
    Paused,
    Deleted, // Permanent identity tombstone preventing silent ID reuse
}

/// Active execution state held directly on the Monitor (no synthetic Job created).
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MonitorInFlight {
    pub attempt: AttemptId,
    pub started_at: Timestamp,
    pub started_token: FencingToken,
    pub cancel_requested: bool,
    pub parallel: Vec<Lease>,
    pub failures: u32,
}

/// A round may outlive its lease. Suspended rounds own their window until
/// completion, but consume no admission slots between attempts.
///
/// Postcard tags 0 and 1 must match the original optional boxed lease in
/// both full monitor records and compact advances.
#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum MonitorRound {
    #[default]
    Idle,
    InFlight(Box<MonitorInFlight>),
    Suspended,
}

impl MonitorRound {
    pub(crate) fn flight(&self) -> Option<&MonitorInFlight> {
        match self {
            Self::InFlight(flight) => Some(flight),
            Self::Idle | Self::Suspended => None,
        }
    }
}

/// Runtime slot with boxed optional progress and leases.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MonitorSlot {
    pub id: MonitorId,
    pub revision: Revision,
    pub status: MonitorStatus,
    pub kind: KindId,
    pub initial_class: ClassId,
    pub current_class: ClassId,
    pub exec_spec: ExecutionSpecId,
    pub payload_version: u32,
    pub payload: Bytes, // Arc-backed zero-copy slice
    pub cadence: Cadence,
    pub next_window: u64,
    pub next_due: Option<Timestamp>, // None when parked, paused, deleted, or serial-in-flight
    pub condition: u8,               // Policy-driven condition code (0=Active)
    pub streak_counters: [u16; 2],   // Compact streak counters for StreakBackoff
    pub failures: u32,
    pub checkpoint: Option<Box<Checkpoint>>, // Protected or Rebuildable
    pub round: MonitorRound,
    pub last_attempt: AttemptId,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Checkpoint {
    pub data: Bytes,
    pub rebuildable: bool, // Protected checkpoints cannot be overwritten by rebuildable/skipped
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Debug, Hash)]
pub enum RetentionHold {
    /// Eligible for automatic O(1) FIFO reclamation upon reaching terminal state.
    Reclaimable,
    /// Failed jobs remain pinned until explicit `AcknowledgeFailure`.
    UntilFailureAck,
    /// Any terminal state remains pinned until explicit `AcknowledgeTerminal`.
    UntilTerminalAck,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum TerminalOutcome {
    Succeeded,
    Skipped,
    Failed { reason: String },
    Cancelled,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum JobState {
    Scheduled {
        due_at: Timestamp,
    },
    Running {
        attempt: AttemptId,
        started_token: FencingToken,
    },
    Cancelling {
        attempt: AttemptId,
        started_token: FencingToken,
    },
    Terminal {
        outcome: TerminalOutcome,
        hold: RetentionHold,
    },
}

/// Optional operator-visible receipt retained even after Job reclamation.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestReceipt {
    pub key: RequestKey,
    pub fingerprint: [u8; 32],
    pub subject: String,
    pub actor: String,
    pub parameters: String,
    pub submitted_at: Timestamp,
    pub accepted_at_index: u64,
    pub terminal_summary: Option<JobSummarySnapshot>,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ExecutionSpecId(pub u32);

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Lease {
    pub token: FencingToken,
    pub started_at: Timestamp,
}

#[derive(Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct RequestKey {
    pub namespace: String,
    pub idempotency_key: String,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReceiptSpec {
    pub fingerprint: [u8; 32],
    pub subject: String,
    pub actor: String,
    pub parameters: String,
    pub submitted_at: Timestamp,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobSummarySnapshot {
    pub outcome: TerminalOutcome,
    pub failures: u32,
    pub last_attempt: AttemptId,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Work {
    pub kind: KindId,
    pub class: ClassId,
    pub exec_spec: ExecutionSpecId,
    pub payload_version: u32,
    pub payload: Bytes,
}

#[derive(Clone)]
pub struct MonitorSpec {
    pub id: MonitorId,
    pub work: Work,
    pub enabled: bool,
    pub cadence: Cadence,
    pub initial_due: Timestamp,
    pub reset_first_window: Option<u64>,
}

#[derive(Clone)]
pub struct JobSpec {
    pub id: JobId,
    pub key: RequestKey,
    pub work: Work,
    pub due_at: Timestamp,
    pub hold: RetentionHold,
    pub exclusive_key: Option<String>,
    pub quota: Option<QuotaCharge>,
    pub receipt: Option<ReceiptSpec>,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Job {
    pub id: JobId,
    pub key: RequestKey,
    pub work: Work,
    pub hold: RetentionHold,
    pub exclusive_key: Option<String>,
    pub state: JobState,
    pub last_attempt: AttemptId,
    pub failures: u32,
    pub accepted_at_index: u64,
    pub checkpoint: Option<Checkpoint>,
    pub started_at: Option<Timestamp>,
    pub reclaim_order: Option<(u64, u32)>,
}

pub type Monitor = MonitorSlot;
pub type JobSlot = Job;

#[derive(Clone)]
pub struct QuotaCharge {
    pub pool: String,
    pub window: u64,
    pub lane: String,
    pub units: u64,
    pub pool_limit: u64,
    pub lane_limit: u64,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum UpdateMode {
    ImmediateCancelInFlight,
    ApplyWhenIdle,
    KeepInFlightContinue,
}

#[derive(Clone)]
pub enum Outcome {
    Completed,
    Skipped,
    Deferred(Timestamp),
    Retryable {
        until: Option<Timestamp>,
        reason: String,
    },
    PermanentFailure {
        reason: String,
    },
    Yield {
        until: Timestamp,
        checkpoint: Checkpoint,
        class: Option<ClassId>,
    },
    CompletionNext {
        next_due: Timestamp,
        skipped: bool,
        progress: Option<Checkpoint>,
        class: Option<ClassId>,
    },
    PolicyResult {
        outcome_tag: u16,
        variant: u8,
    },
    EmitBatch {
        next_due: Timestamp,
        checkpoint: Checkpoint,
        children: Vec<JobSpec>,
        ack_failures: Vec<JobId>,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Entity {
    Monitor(MonitorId),
    Job(JobId),
}

#[derive(Clone)]
pub enum Command {
    InternKind(String),
    InternClass(String),
    InternExecution(ExecutionSpec),
    PutPolicy(SchedulePolicy),
    UpsertMonitor {
        spec: MonitorSpec,
        expected: Revision,
        mode: UpdateMode,
    },
    DeleteMonitor {
        id: MonitorId,
        expected: Revision,
    },
    SubmitJob(JobSpec),
    Dispatch(Entity),
    Complete {
        entity: Entity,
        token: FencingToken,
        outcome: Outcome,
    },
    CancelJob(JobId),
    AcknowledgeFailure(JobId),
    AcknowledgeTerminal(JobId),
    ReclaimJobs(u16),
    RecoverInFlight {
        entity: Entity,
        retry_at: Timestamp,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StageResult {
    Applied,
    Duplicate(JobId),
    Kind(KindId),
    Class(ClassId),
    Execution(ExecutionSpecId),
    Policy(PolicyId),
    Revision(Revision),
    Dispatched(FencingToken),
    Reclaimed(usize),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum CoreError {
    #[error("invalid or oversized input")]
    Invalid,
    #[error("entity not found")]
    Missing,
    #[error("revision conflict")]
    RevisionConflict,
    #[error("stale lease")]
    StaleLease,
    #[error("execution not eligible")]
    NotReady,
    #[error("quota exhausted")]
    QuotaExhausted,
    #[error("exclusive admission occupied")]
    AdmissionOccupied,
    #[error("admission capacity exhausted")]
    Capacity,
    #[error("conflicting identity")]
    Conflict,
    #[error("batch limit reached")]
    BatchFull,
}
impl CoreError {
    pub fn retryable(self) -> bool {
        matches!(
            self,
            Self::NotReady
                | Self::Capacity
                | Self::AdmissionOccupied
                | Self::QuotaExhausted
                | Self::BatchFull
        )
    }
}

pub(crate) fn valid(ok: bool) -> Result<(), CoreError> {
    ok.then_some(()).ok_or(CoreError::Invalid)
}
pub fn symbol(s: &str) -> Result<(), CoreError> {
    valid(
        (1..=64).contains(&s.len())
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"_.:-".contains(&b)),
    )
}
impl ExecutionSpec {
    pub fn validate(&self) -> Result<(), CoreError> {
        valid(
            (1..=3_600_000).contains(&self.timeout_ms)
                && self.retry_delay_ms <= 86_400_000
                && self.max_failures > 0
                && self.resources.len() <= 16,
        )?;
        if let RetryBackoff::Exponential { max_delay_ms } = self.retry_backoff {
            valid(max_delay_ms >= self.retry_delay_ms)?;
        }
        let mut names = rustc_hash::FxHashSet::default();
        for r in &self.resources {
            symbol(&r.resource)?;
            valid((1..=1_000_000).contains(&r.units) && names.insert(&r.resource))?;
        }
        Ok(())
    }
    pub fn retry_at(&self, now: Timestamp, failures: u32) -> Timestamp {
        let delay = match self.retry_backoff {
            RetryBackoff::Fixed => self.retry_delay_ms,
            RetryBackoff::Exponential { max_delay_ms } => {
                backoff(self.retry_delay_ms, max_delay_ms, failures)
            }
        };
        Timestamp(now.0.saturating_add(delay))
    }
}
fn backoff(base: u64, max: u64, n: u32) -> u64 {
    base.saturating_mul(1u64.checked_shl(n.saturating_sub(1)).unwrap_or(u64::MAX))
        .min(max)
}
impl Timestamp {
    pub(crate) fn after(self, delay: u64) -> Result<Self, CoreError> {
        self.0
            .checked_add(delay)
            .map(Self)
            .ok_or(CoreError::Invalid)
    }
}
impl SchedulePolicy {
    pub fn validate(&self) -> Result<(), CoreError> {
        symbol(&self.name)?;
        valid(self.rules.len() <= 32)?;
        let mut seen = rustc_hash::FxHashSet::default();
        for r in &self.rules {
            valid(
                r.outcome_tag < 32
                    && seen.insert((r.outcome_tag, r.variant))
                    && r.set_condition.is_none_or(|v| v < 16),
            )?;
            if let CounterOp::IncrementSlot { slot, cap, .. } = r.counter_op {
                valid(slot < 2 && cap > 0)?;
            }
            if let NextScheduleAction::StreakBackoff {
                counter_slot,
                base_ms,
                max_ms,
                park_at,
            } = r.next_schedule
            {
                valid(
                    counter_slot < 2
                        && base_ms <= max_ms
                        && park_at.is_none_or(|n| n.get() <= u16::MAX.into()),
                )?;
            }
        }
        Ok(())
    }
    pub fn advance(
        &self,
        m: &mut Monitor,
        now: Timestamp,
        tag: u16,
        variant: u8,
    ) -> Result<(), CoreError> {
        valid(tag < 32)?;
        let Cadence::PolicyDriven {
            phase_seed,
            healthy_class,
            ..
        } = m.cadence
        else {
            return Err(CoreError::Invalid);
        };
        let Some(rule) = self
            .rules
            .iter()
            .find(|r| (r.outcome_tag, r.variant) == (tag, variant))
        else {
            m.next_due = Some(now.after(self.default_cadence_ms.get())?);
            return Ok(());
        };
        // Streak backoff uses the updated counters. Keep them local until
        // the deadline calculation succeeds, even for direct policy callers.
        let mut streaks = m.streak_counters;
        match rule.counter_op {
            CounterOp::Preserve => (),
            CounterOp::ResetAll => streaks = [0; 2],
            CounterOp::IncrementSlot {
                slot,
                reset_other,
                cap,
            } => {
                let value = streaks
                    .get_mut(usize::from(slot))
                    .ok_or(CoreError::Invalid)?;
                *value = value.saturating_add(1).min(cap);
                if reset_other && let Some(other) = streaks.get_mut(usize::from(slot ^ 1)) {
                    *other = 0;
                }
            }
        }
        let delay = match rule.next_schedule {
            NextScheduleAction::Park => None,
            NextScheduleAction::FixedDelay { delay_ms } => Some(delay_ms.get()),
            NextScheduleAction::PhaseAligned { period_ms } => {
                let p = period_ms.get();
                let phase = ((u128::from(p) * u128::from(phase_seed)) >> 32) as u64;
                let rem = now.0 % p;
                Some(if phase > rem {
                    phase - rem
                } else {
                    p - (rem - phase)
                })
            }
            NextScheduleAction::StreakBackoff {
                counter_slot,
                base_ms,
                max_ms,
                park_at,
            } => {
                let n = u32::from(
                    *streaks
                        .get(usize::from(counter_slot))
                        .ok_or(CoreError::Invalid)?,
                );
                if park_at.is_some_and(|limit| n >= limit.get()) {
                    None
                } else {
                    Some(backoff(base_ms.get(), max_ms.get(), n))
                }
            }
        };
        m.next_due = delay.map(|d| now.after(d)).transpose()?;
        m.streak_counters = streaks;
        m.current_class = match rule.set_class {
            ClassTransition::Keep => m.current_class,
            ClassTransition::ToInitial => m.initial_class,
            ClassTransition::ToHealthy => healthy_class,
            ClassTransition::ToFixed(c) => c,
        };
        if let Some(c) = rule.set_condition {
            m.condition = c;
        }
        Ok(())
    }
}
pub(crate) const PARKED: u8 = 3;
impl Cadence {
    pub(crate) fn parallel(self) -> bool {
        matches!(
            self,
            Self::FixedInterval {
                overlap: OverlapPolicy::Parallel,
                ..
            }
        )
    }
}
impl Monitor {
    /// Active lease details. Suspended rounds have no active lease.
    pub fn in_flight(&self) -> Option<&MonitorInFlight> {
        self.round.flight()
    }

    pub fn leases(&self) -> usize {
        self.in_flight().map_or(0, |f| 1 + f.parallel.len())
    }

    pub(crate) fn suspend_until(&mut self, due: Timestamp) {
        // Parallel dispatch already advanced the periodic cursor. Finishing
        // or recovering a lease must leave other windows' deadlines alone.
        if !self.cadence.parallel() {
            self.round = MonitorRound::Suspended;
            self.next_due = Some(due);
        }
    }

    /// True when the monitor currently holds a non-rebuildable checkpoint.
    pub fn has_protected_checkpoint(&self) -> bool {
        self.checkpoint.as_ref().is_some_and(|cp| !cp.rebuildable)
    }

    /// True when `UpdateMode::ApplyWhenIdle` must refuse `spec` because a
    /// round is unfinished or protected progress would be discarded.
    pub fn blocks_idle_update(&self, spec: &MonitorSpec) -> bool {
        if !matches!(self.round, MonitorRound::Idle) {
            return true;
        }
        if !self.has_protected_checkpoint() {
            return false;
        }
        if spec.reset_first_window.is_some() {
            return true;
        }
        !matches!(
            (self.cadence, spec.cadence),
            (
                Cadence::CompletionDriven {
                    carry_progress: true,
                    ..
                },
                Cadence::CompletionDriven {
                    carry_progress: true,
                    ..
                },
            )
        )
    }

    pub(crate) fn fixed_next(&mut self, now: Timestamp) {
        let Cadence::FixedInterval {
            anchor,
            interval_ms,
            missed,
            overlap,
        } = self.cadence
        else {
            return;
        };
        let step = interval_ms.get();
        let current = now.0.saturating_sub(anchor.0) / step;
        let floor = match (overlap, missed) {
            (OverlapPolicy::Coalesce, _) | (_, MissedPolicy::Coalesce) => current,
            (_, MissedPolicy::Skip) => current.saturating_add(1),
            (_, MissedPolicy::CatchUp(n)) => {
                current.saturating_add(1).saturating_sub(u64::from(n.get()))
            }
        };
        self.next_window = self.next_window.saturating_add(1).max(floor);
        self.next_due = self
            .next_window
            .checked_mul(step)
            .and_then(|d| anchor.0.checked_add(d))
            .map(Timestamp);
    }
}
