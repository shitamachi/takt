# RFC-0002: `takt-core` Domain Model, Arena Memory Layout, and Delta Transactions

- **Status**: Draft-Authoritative
- **Crate**: `crates/takt-core`
- **Dependencies**: `uuid`, `bytes`, `serde`, `thiserror`, `slotmap`, `rustc-hash`, `smallvec` (ZERO async, ZERO I/O, ZERO wall clock, ZERO `imbl`).

---

## 1. Core Identity & Primitive Newtypes

Every identifier is strongly typed. No bare `u64` or `String` is passed interchangeably across API boundaries.

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ShardId(pub u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Timestamp(pub u64); // UTC milliseconds, always caller-injected

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct AttemptId(pub u64); // Strictly monotonic per entity, starts at 1

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Revision(pub u64); // CAS revision for mutable definitions, starts at 1

/// Monotonic cluster-wide execution fencing token.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct FencingToken {
    pub shard: ShardId,
    pub term: u64,       // Raft term (always >= 1; standalone uses incarnation/generation >= 1)
    pub log_index: u64,  // Committed log index that started this attempt
    pub attempt: AttemptId,
}

/// Stable external identity of a Monitor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct MonitorId(pub uuid::Uuid);

/// Stable external identity of a Job (128-bit UUIDv4/v5/v7, never truncated).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct JobId(pub uuid::Uuid);

/// Compact interned string symbols inside a Shard (max 65,535 distinct symbols per table).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct KindId(pub u16);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ClassId(pub u16); // ClassId(0) is always the empty/default class ""

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct PolicyId(pub u16);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct PoolNameId(pub u16);
```

### Bounded Validation Constants

| Field | Bound |
| --- | --- |
| Symbol names (`kind`, `class`, `policy`, `resource`, `pool`, `lane`) | `1..=64` ASCII `[A-Za-z0-9_.:-]` (empty allowed only for default `class`) |
| `namespace`, `idempotency_key`, `exclusive_key` | `1..=128` UTF-8 bytes |
| `payload` | `<= 65_536` bytes (`64 KiB`) |
| `checkpoint` | `<= 4_096` bytes (`4 KiB`) |
| `failure_reason` | `<= 256` UTF-8 bytes |
| `EmitBatch` children count / total payload bytes | `<= 64` children / `<= 128 KiB` aggregate payload |
| `ExecutionSpec.resources` | `<= 16` distinct resources |
| `PolicyTable` entries per shard | `<= 128` policies, each with `<= 32` outcome rules |
| `AdmissionBudget` groups per shard | `<= 64` groups |

---

## 2. First-Class Entity Models

### 2.1 `ExecutionSpec` (Shared & Interned)

Because 300k+ monitors typically share only 2–10 distinct `ExecutionSpec` configurations, `Shard` interns unique `ExecutionSpec` values into an `ExecutionSpecId(u32)` table (`Arc<ExecutionSpec>`), eliminating 300k redundant `Vec<ResourceDemand>` heap allocations.

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum RetryBackoff {
    Fixed,
    Exponential { max_delay_ms: u64 },
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ResourceDemand {
    pub resource: String,      // Interned at shard boundary for hot-path usage
    pub units: u32,            // Concurrency units (1..=1_000_000)
    pub tokens: u32,           // Initial rate tokens charged at dispatch (0 allowed)
    pub release_early: bool,   // Allow invocation to release before final ACK
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ExecutionSpec {
    pub timeout_ms: u64,               // 1..=3_600_000
    pub retry_delay_ms: u64,           // 0..=86_400_000
    pub retry_backoff: RetryBackoff,
    pub max_failures: u32,             // >= 1
    pub resources: SmallVec<[ResourceDemand; 4]>,
}
```

### 2.2 Declarative `PolicyTable` (Generic Outcome-Driven State Machine)

A `PolicyTable` lets controllers define arbitrary adaptive state machines purely as data.

```rust
/// Named declarative transition policy shared by many Monitors.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchedulePolicy {
    pub name: String,
    pub default_cadence_ms: NonZeroU64,
    /// Ordered rules keyed by caller-defined `outcome_tag: u16` (0..=31).
    pub rules: Vec<OutcomeRule>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CounterOp {
    Preserve,
    ResetAll,
    IncrementSlot { slot: u8, reset_other: bool, cap: u16 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ClassTransition {
    Keep,
    ToInitial,
    ToHealthy,
    ToFixed(ClassId),
}
```

> **Expressiveness Check**: A classic 5-outcome polling source (`Sample`, `Empty`, `TargetFailure`, `ResourceFailure`, `Unclassified`) with primary/secondary path fallback, `Active/Cooling/Backoff/Parked` conditions, and `healthy_class`/`recovery_class` admission transitions maps 1-to-1 into a 5-rule `SchedulePolicy` with ZERO domain-specific identifiers in `takt-core`.

### 2.3 `Monitor` (High-Density Periodic Source)

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum MissedPolicy {
    Skip,
    Coalesce,
    CatchUp(NonZeroU32), // 1..=1024
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum OverlapPolicy {
    Serial,
    Parallel,
    Coalesce,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum MonitorStatus {
    Enabled,
    Paused,
    Deleted, // Permanent identity tombstone preventing silent ID reuse
}

/// Active execution state held directly on the Monitor (no synthetic Job created).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MonitorInFlight {
    pub attempt: AttemptId,
    pub started_at: Timestamp,
    pub started_token: FencingToken,
    pub cancel_requested: bool,
    pub failures: u32,
}

/// Postcard tags 0 and 1 preserve the former optional lease encoding.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MonitorRound {
    Idle,
    InFlight(Box<MonitorInFlight>),
    Suspended,
}

/// Compact runtime state of a Monitor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MonitorSlot {
    pub id: MonitorId,
    pub revision: Revision,
    pub status: MonitorStatus,
    pub kind: KindId,
    pub initial_class: ClassId,
    pub current_class: ClassId,
    pub exec_spec: ExecutionSpecId,
    pub payload_version: u32,
    pub payload: Bytes,                  // Arc-backed zero-copy slice
    pub cadence: Cadence,
    pub next_window: u64,
    pub next_due: Option<Timestamp>,     // None when parked, paused, deleted, or serial-in-flight
    pub condition: u8,                   // Policy-driven condition code (0=Active)
    pub streak_counters: [u16; 2],       // Compact streak counters for StreakBackoff
    pub failures: u32,
    pub checkpoint: Option<Box<Checkpoint>>,
    pub round: MonitorRound,
    pub last_attempt: AttemptId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Checkpoint {
    pub data: Bytes,
    pub rebuildable: bool, // Protected checkpoints cannot be overwritten by rebuildable/skipped
}
```

**Memory Math Check (333,673 Online Monitors)**:
- `MonitorSlot` takes approximately 168 bytes inline on 64-bit platforms. Leases and checkpoints use separate allocations only when present.
- Index overhead:
  - `HashMap<MonitorId, MonitorIdx>`: ~32B/entry
  - `TimingWheel` / `MonitorIndex` entry: ~24B/entry
- Total per monitor: **~240–280 bytes** → **333,673 monitors ≈ ~85–95 MiB RAM** (vs 853 MiB in v0.2 — an **~8–9× reduction**!).

### 2.4 `Job` (Transactional One-Off / Fan-Out / Request Work)

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RetentionHold {
    /// Eligible for automatic O(1) FIFO reclamation upon reaching terminal state.
    Reclaimable,
    /// Failed jobs remain pinned until explicit `AcknowledgeFailure`.
    UntilFailureAck,
    /// Any terminal state remains pinned until explicit `AcknowledgeTerminal`.
    UntilTerminalAck,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum TerminalOutcome {
    Succeeded,
    Skipped,
    Failed { reason: String },
    Cancelled,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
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
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestReceipt {
    pub fingerprint: [u8; 32],
    pub subject: String,
    pub actor: String,
    pub parameters: String,
    pub submitted_at: Timestamp,
    pub accepted_at_index: u64,
    pub terminal_summary: Option<JobSummarySnapshot>,
}
```

### 2.5 Orthogonal Admission Guards (`QuotaLedger`, `ExclusiveGuard`, `AdmissionBudget`)

1. **`QuotaLedger`**: Maps `pool: String -> QuotaWindow { window: u64, total: u64, lanes: BTreeMap<String, u64> }`.
   - Charging a `QuotaCharge { pool, window, lane, units, pool_limit, lane_limit }` checks:
     - Reject zero windows, zero units, zero pool limits and lane limits above the pool limit as invalid.
     - `window < current.window` → `Err(CoreError::QuotaExhausted)`
     - `window > current.window` → start the new window with zero pool and lane usage
     - `total + units <= pool_limit` AND `lane_used + units <= lane_limit`
2. **`ExclusiveGuard`**: Maps `exclusive_key: String -> JobId`.
   - Active while the referenced `Job` is non-terminal OR in `Terminal { outcome: Failed { .. }, hold: UntilFailureAck }`.
   - On `SubmitJob` with a non-terminal owner → `Err(CoreError::AdmissionOccupied)`.
   - On `EmitBatch` (page expansion) with a non-terminal owner → skips that child silently without charging quota (matches source scanner idempotent skip semantics).
   - For both `SubmitJob` and `EmitBatch`, if the predecessor is held by `UntilFailureAck` after failure, accepting the replacement atomically transitions the predecessor's hold to `Reclaimable` and replaces the exclusive owner.
3. **`AdmissionBudget`**: Up to 64 configured deployment groups (`kinds`, optional `classes`, `max_unfinished`, `reserved_slots`).
   - Maintained incrementally in O(1) inside `apply_delta` using `[usize; 64]` keyed by `KindId` / `ClassId` lookup tables — zero string hashing on the hot path!

---

## 3. Single-Pass Transaction Model: `TxOverlay` + Infallible `CommittedDelta`

**Hard Rule**: `Shard` does NOT implement `Clone` in production builds (or only under `#[cfg(test)]`). Batch planning NEVER clones `Shard`.

### Lifecycle of a Batch

```rust
pub struct TxOverlay<'a> {
    base: &'a ShardState,
    // Only keys mutated within the current batch (size <= 64)
    monitors: FxHashMap<MonitorId, MonitorSlot>,
    jobs: FxHashMap<JobId, JobSlot>,
    quotas: FxHashMap<String, QuotaWindow>,
    exclusive: FxHashMap<String, Option<JobId>>,
    policies: FxHashMap<String, SchedulePolicy>,
    budget_delta: [isize; 64],
    job_count_delta: isize,
    monitor_count_delta: isize,
    deltas: Vec<StateDelta>,
}
```

1. **Plan (`TxOverlay::stage(&mut self, cmd: Command) -> Result<StageResult, CoreError>`)**:
   - Reads check overlay first, falling back to `&self.base`.
   - Validates all invariants **once** and appends compact `StateDelta` items to `self.deltas`.
   - If a command within a batch fails (e.g., `QuotaExhausted` or `RevisionConflict`), the staging for that single command rolls back cleanly (using a small per-command scratch patch before merging into the overlay) without affecting valid siblings in the same batch!
2. **Commit**: `TxOverlay::into_delta_batch()` yields `CommittedBatch { deltas: Vec<StateDelta> }`. This compact binary batch is appended to WAL / replicated via Raft.
3. **Apply (`ShardState::apply_batch(&mut self, log_index: u64, term: u64, batch: &CommittedBatch)`)**:
   - **Returns `()` (strictly infallible!)** because every `StateDelta` is already validated and self-contained (e.g., `Delta::AdvanceMonitor { id, next_due, condition, streaks, class, checkpoint }`, `Delta::InsertJob(...)`, `Delta::SetJobState(...)`, `Delta::DeleteJobs(Vec<JobId>)`).
   - Updates in-memory Arena, `TimingWheel`, `MonitorIndex`, `FairQueue`, `ReclaimQueue` (FIFO `VecDeque` of reclaimable `JobId`s — O(1) reclaim!), and `ShardMetrics` (O(1) atomic/incremental counters).

### Why `StateDelta` Beats Replaying Raw `Command`s

| Aspect | Old `Command` Replay | New `StateDelta` Log |
| --- | --- | --- |
| Validation passes per commit | 2× (`plan` + `apply`) | **1× (`TxOverlay` only)** |
| Batch speculation memory | `Shard::clone()` (clones `BTreeMap`s) | **O(batch_size) overlay (~few KiB)** |
| Snapshot / Replay determinism | Depends on 120-line version gate | **Self-contained versioned delta enum** |
| Online round WAL footprint | 4 records (~1,522 B with field names) | **2 binary deltas (~100–140 B total)** |

---

## 4. O(1) Scheduling & Observability Indexes

1. **Hierarchical Timing Wheel (`TimingWheel`)**:
   - 4-level wheel: Level 0 (10ms ticks × 256 = 2.56s), Level 1 (2.56s × 64 = 163s), Level 2 (163s × 64 = 2.9h), Level 3 (2.9h × 64 = 7.7d), plus overflow min-heap for >7.7d.
   - Tracks `next_wake_at() -> Option<Timestamp>` so the runtime sleeps accurately until the exact next due entry (zero 55ms polling loops!).
2. **Grouped `MonitorIndex`**:
   - Groups armed monitors by `(KindId, ClassId)` with per-group head heap and `blocked_until` cooldown.
   - Saturated `(KindId, ClassId)` groups are skipped in **O(1)** without scanning 300k targets.
3. **Indexed `FairQueue`**:
   - Weighted round-robin across `KindId` groups.
   - Uses an intrusive/indexed `SlotMap` doubly-linked list per group (or index-tracked ring) so **`remove(id)` on cancellation is O(1)** (eliminating the old O(N) `VecDeque::retain`).
4. **O(1) `ReclaimQueue`**:
   - When a `Job` transitions to `Terminal { hold: Reclaimable, .. }` or its hold is cleared by `AcknowledgeFailure`/`AcknowledgeTerminal`, its `JobId` is pushed to a bounded `VecDeque<JobId>`.
   - Automatic/explicit reclamation pops from the front in **O(1)** per reclaimed job (zero full scan of all jobs).
5. **O(1) Incremental `ShardMetricsSnapshot`**:
   - Every `apply_batch` updates exact counters (`monitors_by_status`, `monitors_by_kind_condition`, `jobs_by_phase`, `held_failures`, `held_terminals`, `due_count`, `oldest_due_ms`, `budget_occupancy`) in O(1) and publishes an immutable `Arc<ShardMetricsSnapshot>` via `ArcSwap` after each batch.
   - `/readyz`, `/metrics`, and `Observe` read directly from `ArcSwap::load()` with **zero actor hop, zero locks, and zero scans**.

### Phase 0 implementation clarifications

- A single optional lease cannot represent Parallel fixed intervals. Keep the first
  lease inline behind the box and store additional attempts in that allocation.
  Parallel advances the window at dispatch. Serial advances at completion,
  Coalesce retains at most one missed tick. Skip jumps to the next future tick,
  Coalesce keeps the latest missed tick and CatchUp bounds the outstanding tail.
  A continued update preserves existing leases and uses the new definition for
  subsequent scheduling. A parallel window cannot reschedule or park the
  periodic cursor on failure or backoff. Policy timestamp overflow is invalid
  because only an explicit park decision should remove the next deadline.
- A serial round spans all its attempts. `Yield`, `EmitBatch`, `Deferred`,
  recovery of a lost lease and a retry with remaining attempts suspend the
  round. They release its lease, preserve the window and schedule a continuation.
  Each page commits the checkpoint and child effects atomically. Only the
  final result advances the cursor, applying the missed-window policy once.
  Parallel intervals already advance at dispatch and cannot accept `EmitBatch`
  or `Yield`. A shared checkpoint or admission class cannot identify an
  individual parallel window. Reject either outcome atomically, leaving
  the lease available for correction.
- `ApplyWhenIdle` rejects both leased and suspended rounds with `NotReady`,
  even when progress is absent or rebuildable. Terminal failure and exhausted
  retries release the round. Protected checkpoints continue to block resets.
  Completed progress carried between completion-driven rounds may survive
  compatible edits without a reset. `KeepInFlightContinue` preserves the
  current round and refuses a reset or a switch between parallel and serial
  advancement until the round ends. An explicit cancellation may abandon it.
- The WAL and snapshot store the same round state. Existing idle and leased
  encodings remain readable. Legacy records with no lease cannot distinguish
  a deferred attempt from a completed round. Their checkpoint protections
  remain in effect. Readers must understand the suspended tag before writers
  persist it.
- A configuration edit with the same cadence variant and no cursor reset keeps
  the runtime class, condition, streaks, failures and deadline. Pausing disarms
  the monitor. Resuming uses the supplied initial due time unless the monitor
  is Parked (condition 3). This prevents an edit from bypassing backoff or
  silently restarting a parked monitor.
- Reject a rebuildable replacement of protected progress and a skipped
  `CompletionNext` over protected progress with `CoreError::Invalid` so the
  caller can correct the result using the same lease.
- Admission counts unfinished jobs and active monitor leases. Group limits
  intersect. Reserved slots protect each group's unused reservation inside
  a shared capacity. A failed owner's hold protects the key until an explicit
  acknowledgement or an accepted replacement. Both submission paths stage
  acknowledgement and replacement together so a rejected debit leaves the
  previous hold and ownership intact.
- Due metrics count scheduled jobs and armed monitors due at or before the
  monotone injected clock. Oldest due is an absolute timestamp. Time advance
  is event-driven. Expiration work belongs to the clock, never a metrics read.
  Queue tie breaks use stable identities or arena positions. Reclaim FIFO order
  is durable. Symbols and specs are append-only, shard-local and zero-based.
- A batch binds shard, next log position, term and clock at planning time so
  leases have their final token before serialization. Apply takes the bound
  batch. Recovery uses the recorded values without re-planning.

### Phase 1 adapter notes

A wire operation can introduce symbols for all 64 children of one EmitBatch. Intern operations use their own bounded allowance in the overlay, separate from the 64 command limit. An immediate cancellation removing the only serial lease must rearm its absent deadline when enabled, otherwise the monitor can never run again. Existing parked or delayed deadlines remain unchanged.

Shard zero accepts an opaque topology value of at most 1 MiB. It is a
single catalog record with first-write undo. The cluster layer supplies
the encoded value and validates membership. Core performs no networking.
