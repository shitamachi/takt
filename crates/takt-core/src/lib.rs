//! Deterministic single-owner scheduling state. Plan against a borrowed shard
//! with [TxOverlay], persist its [CommittedDelta], then call [ShardState::apply_batch].
//! All timestamps, terms and identities come from the caller.
#![forbid(unsafe_code)]
mod cut;
mod deadlines;
mod guards;
mod indexes;
mod model;
mod overflow;
mod seed;
mod state;
mod tx;

use cut::Catalog;
pub use cut::{CutHeader, Restore, SnapshotChunk, SnapshotCut};
pub use guards::{
    AdmissionBudget, AdmissionGroup, BudgetConfig, ExclusiveGuard, JobPhase, PolicyTable,
    QuotaLedger, QuotaWindow,
};
use guards::{QuotaDebit, Usage};
pub use indexes::{FairQueue, MonitorIndex, ReclaimQueue, TimingWheel};
pub use model::symbol as validate_symbol;
pub use model::{
    AttemptId, Bytes, Cadence, Checkpoint, ClassId, ClassTransition, Command, CoreError, CounterOp,
    Entity, ExecutionSpec, ExecutionSpecId, FencingToken, Job, JobId, JobSlot, JobSpec, JobState,
    JobSummarySnapshot, KindId, Lease, MissedPolicy, Monitor, MonitorId, MonitorInFlight,
    MonitorRound, MonitorSlot, MonitorSpec, MonitorStatus, NextScheduleAction, Outcome,
    OutcomeRule, OverlapPolicy, PolicyId, PoolNameId, QuotaCharge, ReceiptSpec, RequestKey,
    RequestReceipt, ResourceDemand, RetentionHold, RetryBackoff, Revision, SchedulePolicy, ShardId,
    StageResult, TerminalOutcome, Timestamp, UpdateMode, Uuid, Work,
};
use model::{PARKED, symbol, valid};
pub use seed::SeedBuilder;
use state::{Advance, Change};
pub use state::{
    CommittedBatch, CommittedDelta, Conditions, Definition, METRIC_KINDS, MetricsReader,
    MonitorBacklog, ShardMetricsSnapshot, ShardState,
};
pub use tx::TxOverlay;
