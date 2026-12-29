//! Portable offline snapshot import and verification for standalone and Raft shards.
use crate::{LocalDisk, Result, StorageError, WalIo, raft, snapshot};
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
use openraft::{BasicNode, Membership, StoredMembership};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    num::{NonZeroU32, NonZeroU64},
    path::{Path, PathBuf},
};
use takt_core::{
    AttemptId, BudgetConfig, Bytes, Cadence, Checkpoint, ClassTransition, CounterOp, Definition,
    ExecutionSpec, Job, JobId, JobState, JobSummarySnapshot, MissedPolicy, Monitor, MonitorId,
    MonitorStatus, NextScheduleAction, OutcomeRule, OverlapPolicy, QuotaWindow, RequestKey,
    RequestReceipt, ResourceDemand, RetentionHold, RetryBackoff, Revision, SchedulePolicy,
    SeedBuilder, ShardId, ShardState, TerminalOutcome, Timestamp, Uuid, Work,
};

/// Summary returned after importing or verifying a shard snapshot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ImportReport {
    pub shard: u32,
    pub term: u64,
    pub index: u64,
    pub policies: usize,
    pub monitors: usize,
    pub jobs: usize,
    pub quotas: usize,
    pub receipts: usize,
    pub sha256: String,
}

/// Destination layout for offline snapshot creation.
#[derive(Clone, Debug)]
pub enum ImportTarget {
    Standalone {
        root: PathBuf,
        node_id: [u8; 16],
        budget: BudgetConfig,
    },
    Raft {
        root: PathBuf,
        total_shards: u32,
        cluster_id: String,
        node_id: u64,
        bootstrap_node: u64,
        members: Vec<RaftMember>,
        budget: BudgetConfig,
    },
}

/// Voter description matching `taktd`'s cluster configuration.
#[derive(Clone, Debug)]
pub struct RaftMember {
    pub id: u64,
    pub client_addr: String,
    pub raft_addr: String,
}

/// Portable JSON v1 seed describing a quiescent shard state.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SeedDocument {
    pub schema_version: u32,
    #[serde(default = "default_shard")]
    pub shard_id: u32,
    pub now_ms: u64,
    #[serde(default)]
    pub policies: Vec<SeedPolicy>,
    #[serde(default)]
    pub monitors: Vec<SeedMonitor>,
    #[serde(default)]
    pub jobs: Vec<SeedJob>,
    #[serde(default)]
    pub quotas: Vec<SeedQuota>,
    #[serde(default)]
    pub receipts: Vec<SeedReceipt>,
}

fn default_shard() -> u32 {
    1
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SeedPolicy {
    pub name: String,
    pub default_cadence_ms: u64,
    #[serde(default)]
    pub rules: Vec<SeedOutcomeRule>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SeedOutcomeRule {
    pub outcome_tag: u16,
    #[serde(default)]
    pub variant: u8,
    pub next_schedule: SeedNextSchedule,
    pub counter_op: SeedCounterOp,
    pub set_class: SeedClassTransition,
    #[serde(default)]
    pub set_condition: Option<u8>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SeedNextSchedule {
    PhaseAligned {
        period_ms: u64,
    },
    FixedDelay {
        delay_ms: u64,
    },
    StreakBackoff {
        counter_slot: u8,
        base_ms: u64,
        max_ms: u64,
        #[serde(default)]
        park_at: Option<u32>,
    },
    Park,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SeedCounterOp {
    Preserve,
    ResetAll,
    IncrementSlot {
        slot: u8,
        #[serde(default)]
        reset_other: bool,
        cap: u16,
    },
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SeedClassTransition {
    Keep,
    ToInitial,
    ToHealthy,
    ToFixed { class: String },
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SeedExecutionSpec {
    pub timeout_ms: u64,
    #[serde(default)]
    pub retry_delay_ms: u64,
    pub retry_backoff: SeedRetryBackoff,
    pub max_failures: u32,
    #[serde(default)]
    pub resources: Vec<SeedResourceDemand>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SeedRetryBackoff {
    Fixed,
    Exponential { max_delay_ms: u64 },
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SeedResourceDemand {
    pub resource: String,
    pub units: u32,
    #[serde(default)]
    pub tokens: u32,
    #[serde(default)]
    pub release_early: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SeedCheckpoint {
    pub data_base64: String,
    #[serde(default)]
    pub rebuildable: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SeedMonitorStatus {
    Enabled,
    Paused,
    Deleted,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SeedMissedPolicy {
    Skip,
    Coalesce,
    CatchUp { limit: u32 },
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SeedOverlapPolicy {
    Serial,
    Parallel,
    Coalesce,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SeedCadence {
    FixedInterval {
        anchor_ms: u64,
        interval_ms: u64,
        missed: SeedMissedPolicy,
        overlap: SeedOverlapPolicy,
    },
    CompletionDriven {
        min_spacing_ms: u64,
        #[serde(default)]
        carry_progress: bool,
    },
    PolicyDriven {
        policy_name: String,
        #[serde(default)]
        phase_seed: u32,
        #[serde(default)]
        healthy_class: String,
    },
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SeedMonitor {
    pub id: String,
    #[serde(default)]
    pub shard_key: String,
    #[serde(default = "default_revision")]
    pub revision: u64,
    pub status: SeedMonitorStatus,
    pub kind: String,
    #[serde(default)]
    pub initial_class: String,
    #[serde(default)]
    pub current_class: String,
    pub execution: SeedExecutionSpec,
    #[serde(default)]
    pub payload_version: u32,
    #[serde(default)]
    pub payload_base64: String,
    pub cadence: SeedCadence,
    #[serde(default)]
    pub initial_due_ms: u64,
    #[serde(default)]
    pub reset_first_window: Option<u64>,
    #[serde(default)]
    pub next_window: u64,
    #[serde(default)]
    pub next_due_ms: Option<u64>,
    #[serde(default)]
    pub condition: u8,
    #[serde(default)]
    pub streak_counters: [u16; 2],
    #[serde(default)]
    pub failures: u32,
    #[serde(default)]
    pub last_attempt: u64,
    #[serde(default)]
    pub checkpoint: Option<SeedCheckpoint>,
}

fn default_revision() -> u64 {
    1
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SeedRetentionHold {
    Reclaimable,
    UntilFailureAck,
    UntilTerminalAck,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SeedTerminalOutcome {
    Succeeded,
    Skipped,
    Failed { reason: String },
    Cancelled,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SeedJobState {
    Scheduled {
        due_at_ms: u64,
    },
    Terminal {
        outcome: SeedTerminalOutcome,
        hold: SeedRetentionHold,
    },
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SeedJob {
    pub id: String,
    pub namespace: String,
    pub idempotency_key: String,
    pub kind: String,
    #[serde(default)]
    pub class: String,
    pub execution: SeedExecutionSpec,
    #[serde(default)]
    pub payload_version: u32,
    #[serde(default)]
    pub payload_base64: String,
    pub retention_hold: SeedRetentionHold,
    #[serde(default)]
    pub exclusive_key: Option<String>,
    pub state: SeedJobState,
    #[serde(default)]
    pub last_attempt: u64,
    #[serde(default)]
    pub failures: u32,
    #[serde(default = "default_one")]
    pub accepted_at_index: u64,
    #[serde(default = "default_one")]
    pub accepted_term: u64,
    #[serde(default)]
    pub checkpoint: Option<SeedCheckpoint>,
    #[serde(default)]
    pub reclaim_order: Option<(u64, u32)>,
}

fn default_one() -> u64 {
    1
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SeedQuota {
    pub pool: String,
    pub window: u64,
    pub total: u64,
    #[serde(default)]
    pub lanes: BTreeMap<String, u64>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SeedSummary {
    pub outcome: SeedTerminalOutcome,
    #[serde(default)]
    pub failures: u32,
    #[serde(default)]
    pub last_attempt: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SeedReceipt {
    pub job_id: String,
    pub namespace: String,
    pub idempotency_key: String,
    pub fingerprint_hex: String,
    #[serde(default)]
    pub subject: String,
    #[serde(default)]
    pub actor: String,
    #[serde(default)]
    pub parameters: String,
    #[serde(default)]
    pub submitted_at_ms: u64,
    #[serde(default = "default_one")]
    pub accepted_at_index: u64,
    #[serde(default = "default_one")]
    pub accepted_term: u64,
    #[serde(default)]
    pub terminal_summary: Option<SeedSummary>,
}

fn invalid() -> StorageError {
    StorageError::Invalid
}

fn parse_uuid(raw: &str) -> Result<Uuid> {
    let id = Uuid::parse_str(raw).map_err(|_| invalid())?;
    if id.to_string() != raw {
        return Err(invalid());
    }
    Ok(id)
}

fn parse_b64(raw: &str) -> Result<Bytes> {
    if raw.is_empty() {
        return Ok(Bytes::new());
    }
    BASE64.decode(raw).map(Bytes::from).map_err(|_| invalid())
}

fn parse_hex32(raw: &str) -> Result<[u8; 32]> {
    let (pairs, rem) = raw.as_bytes().as_chunks::<2>();
    if pairs.len() != 32 || !rem.is_empty() {
        return Err(invalid());
    }
    let mut out = [0u8; 32];
    for (slot, pair) in out.iter_mut().zip(pairs) {
        let s = std::str::from_utf8(pair).map_err(|_| invalid())?;
        *slot = u8::from_str_radix(s, 16).map_err(|_| invalid())?;
    }
    Ok(out)
}

fn to_hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        use std::fmt::Write;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

fn nz64(v: u64) -> Result<NonZeroU64> {
    NonZeroU64::new(v).ok_or_else(invalid)
}

fn parse_checkpoint(cp: SeedCheckpoint) -> Result<Checkpoint> {
    Ok(Checkpoint {
        data: parse_b64(&cp.data_base64)?,
        rebuildable: cp.rebuildable,
    })
}

fn parse_execution(spec: SeedExecutionSpec) -> ExecutionSpec {
    ExecutionSpec {
        timeout_ms: spec.timeout_ms,
        retry_delay_ms: spec.retry_delay_ms,
        retry_backoff: match spec.retry_backoff {
            SeedRetryBackoff::Fixed => RetryBackoff::Fixed,
            SeedRetryBackoff::Exponential { max_delay_ms } => {
                RetryBackoff::Exponential { max_delay_ms }
            }
        },
        max_failures: spec.max_failures,
        resources: spec
            .resources
            .into_iter()
            .map(|r| ResourceDemand {
                resource: r.resource,
                units: r.units,
                tokens: r.tokens,
                release_early: r.release_early,
            })
            .collect(),
    }
}

fn parse_hold(h: SeedRetentionHold) -> RetentionHold {
    match h {
        SeedRetentionHold::Reclaimable => RetentionHold::Reclaimable,
        SeedRetentionHold::UntilFailureAck => RetentionHold::UntilFailureAck,
        SeedRetentionHold::UntilTerminalAck => RetentionHold::UntilTerminalAck,
    }
}

fn parse_outcome(o: SeedTerminalOutcome) -> TerminalOutcome {
    match o {
        SeedTerminalOutcome::Succeeded => TerminalOutcome::Succeeded,
        SeedTerminalOutcome::Skipped => TerminalOutcome::Skipped,
        SeedTerminalOutcome::Failed { reason } => TerminalOutcome::Failed { reason },
        SeedTerminalOutcome::Cancelled => TerminalOutcome::Cancelled,
    }
}

/// Build and validate an in-memory [`ShardState`] from a portable [`SeedDocument`].
pub fn build_state(seed: SeedDocument, budget: BudgetConfig) -> Result<ShardState> {
    if seed.schema_version != 1 || seed.shard_id == 0 {
        return Err(invalid());
    }
    let mut builder =
        SeedBuilder::new(ShardId(seed.shard_id), 1, 1, Timestamp(seed.now_ms), budget)
            .map_err(|_| invalid())?;
    builder.reserve_monitors(seed.monitors.len());

    for policy in seed.policies {
        let mut rules = Vec::with_capacity(policy.rules.len());
        for r in policy.rules {
            let next_schedule = match r.next_schedule {
                SeedNextSchedule::PhaseAligned { period_ms } => NextScheduleAction::PhaseAligned {
                    period_ms: nz64(period_ms)?,
                },
                SeedNextSchedule::FixedDelay { delay_ms } => NextScheduleAction::FixedDelay {
                    delay_ms: nz64(delay_ms)?,
                },
                SeedNextSchedule::StreakBackoff {
                    counter_slot,
                    base_ms,
                    max_ms,
                    park_at,
                } => NextScheduleAction::StreakBackoff {
                    counter_slot,
                    base_ms: nz64(base_ms)?,
                    max_ms: nz64(max_ms)?,
                    park_at: match park_at {
                        None => None,
                        Some(v) => Some(NonZeroU32::new(v).ok_or_else(invalid)?),
                    },
                },
                SeedNextSchedule::Park => NextScheduleAction::Park,
            };
            let counter_op = match r.counter_op {
                SeedCounterOp::Preserve => CounterOp::Preserve,
                SeedCounterOp::ResetAll => CounterOp::ResetAll,
                SeedCounterOp::IncrementSlot {
                    slot,
                    reset_other,
                    cap,
                } => CounterOp::IncrementSlot {
                    slot,
                    reset_other,
                    cap,
                },
            };
            let set_class = match r.set_class {
                SeedClassTransition::Keep => ClassTransition::Keep,
                SeedClassTransition::ToInitial => ClassTransition::ToInitial,
                SeedClassTransition::ToHealthy => ClassTransition::ToHealthy,
                SeedClassTransition::ToFixed { class } => {
                    ClassTransition::ToFixed(builder.intern_class(class).map_err(|_| invalid())?)
                }
            };
            rules.push(OutcomeRule {
                outcome_tag: r.outcome_tag,
                variant: r.variant,
                next_schedule,
                counter_op,
                set_class,
                set_condition: r.set_condition,
            });
        }
        builder
            .put_policy(SchedulePolicy {
                name: policy.name,
                default_cadence_ms: nz64(policy.default_cadence_ms)?,
                rules,
            })
            .map_err(|_| invalid())?;
    }

    for q in seed.quotas {
        builder
            .insert_quota(
                q.pool,
                QuotaWindow {
                    window: q.window,
                    total: q.total,
                    lanes: q.lanes,
                },
            )
            .map_err(|_| invalid())?;
    }

    for m in seed.monitors {
        let id = MonitorId(parse_uuid(&m.id)?);
        let kind = builder.intern_kind(m.kind).map_err(|_| invalid())?;
        let initial_class = builder
            .intern_class(m.initial_class)
            .map_err(|_| invalid())?;
        let current_class = builder
            .intern_class(m.current_class)
            .map_err(|_| invalid())?;
        let exec_spec = builder
            .intern_execution(parse_execution(m.execution))
            .map_err(|_| invalid())?;
        let cadence = match m.cadence {
            SeedCadence::FixedInterval {
                anchor_ms,
                interval_ms,
                missed,
                overlap,
            } => Cadence::FixedInterval {
                anchor: Timestamp(anchor_ms),
                interval_ms: nz64(interval_ms)?,
                missed: match missed {
                    SeedMissedPolicy::Skip => MissedPolicy::Skip,
                    SeedMissedPolicy::Coalesce => MissedPolicy::Coalesce,
                    SeedMissedPolicy::CatchUp { limit } => {
                        MissedPolicy::CatchUp(NonZeroU32::new(limit).ok_or_else(invalid)?)
                    }
                },
                overlap: match overlap {
                    SeedOverlapPolicy::Serial => OverlapPolicy::Serial,
                    SeedOverlapPolicy::Parallel => OverlapPolicy::Parallel,
                    SeedOverlapPolicy::Coalesce => OverlapPolicy::Coalesce,
                },
            },
            SeedCadence::CompletionDriven {
                min_spacing_ms,
                carry_progress,
            } => Cadence::CompletionDriven {
                min_spacing_ms: nz64(min_spacing_ms)?,
                carry_progress,
            },
            SeedCadence::PolicyDriven {
                policy_name,
                phase_seed,
                healthy_class,
            } => Cadence::PolicyDriven {
                policy: builder.policy_id(&policy_name).ok_or_else(invalid)?,
                phase_seed,
                healthy_class: builder.intern_class(healthy_class).map_err(|_| invalid())?,
            },
        };
        let status = match m.status {
            SeedMonitorStatus::Enabled => MonitorStatus::Enabled,
            SeedMonitorStatus::Paused => MonitorStatus::Paused,
            SeedMonitorStatus::Deleted => MonitorStatus::Deleted,
        };
        let monitor = Monitor {
            id,
            revision: Revision(m.revision),
            status,
            kind,
            initial_class,
            current_class,
            exec_spec,
            payload_version: m.payload_version,
            payload: parse_b64(&m.payload_base64)?,
            cadence,
            next_window: m.next_window,
            next_due: m.next_due_ms.map(Timestamp),
            condition: m.condition,
            streak_counters: m.streak_counters,
            failures: m.failures,
            checkpoint: m
                .checkpoint
                .map(parse_checkpoint)
                .transpose()?
                .map(Box::new),
            in_flight: None,
            last_attempt: AttemptId(m.last_attempt),
        };
        let def = Definition {
            shard_key: m.shard_key,
            initial_due: Timestamp(m.initial_due_ms),
            reset_first_window: m.reset_first_window,
        };
        builder
            .insert_monitor(monitor, Some(def))
            .map_err(|_| invalid())?;
    }

    for j in seed.jobs {
        let id = JobId(parse_uuid(&j.id)?);
        let kind = builder.intern_kind(j.kind).map_err(|_| invalid())?;
        let class = builder.intern_class(j.class).map_err(|_| invalid())?;
        let exec_spec = builder
            .intern_execution(parse_execution(j.execution))
            .map_err(|_| invalid())?;
        let state = match j.state {
            SeedJobState::Scheduled { due_at_ms } => JobState::Scheduled {
                due_at: Timestamp(due_at_ms),
            },
            SeedJobState::Terminal { outcome, hold } => JobState::Terminal {
                outcome: parse_outcome(outcome),
                hold: parse_hold(hold),
            },
        };
        let job = Job {
            id,
            key: RequestKey {
                namespace: j.namespace,
                idempotency_key: j.idempotency_key,
            },
            work: Work {
                kind,
                class,
                exec_spec,
                payload_version: j.payload_version,
                payload: parse_b64(&j.payload_base64)?,
            },
            hold: parse_hold(j.retention_hold),
            exclusive_key: j.exclusive_key,
            state,
            last_attempt: AttemptId(j.last_attempt),
            failures: j.failures,
            accepted_at_index: j.accepted_at_index,
            checkpoint: j.checkpoint.map(parse_checkpoint).transpose()?,
            started_at: None,
            reclaim_order: j.reclaim_order,
        };
        builder
            .insert_job(job, j.accepted_term)
            .map_err(|_| invalid())?;
    }

    for r in seed.receipts {
        let job_id = JobId(parse_uuid(&r.job_id)?);
        let receipt = RequestReceipt {
            key: RequestKey {
                namespace: r.namespace,
                idempotency_key: r.idempotency_key,
            },
            fingerprint: parse_hex32(&r.fingerprint_hex)?,
            subject: r.subject,
            actor: r.actor,
            parameters: r.parameters,
            submitted_at: Timestamp(r.submitted_at_ms),
            accepted_at_index: r.accepted_at_index,
            terminal_summary: r.terminal_summary.map(|s| JobSummarySnapshot {
                outcome: parse_outcome(s.outcome),
                failures: s.failures,
                last_attempt: AttemptId(s.last_attempt),
            }),
        };
        builder
            .insert_receipt(job_id, receipt, r.accepted_term)
            .map_err(|_| invalid())?;
    }

    Ok(builder.finish())
}

fn hash_encoded<T: Serialize>(hasher: &mut Sha256, value: &T) -> Result<()> {
    let bytes = postcard::to_stdvec(value).map_err(|_| StorageError::TooLarge)?;
    hasher.update((bytes.len() as u64).to_le_bytes());
    hasher.update(&bytes);
    Ok(())
}

/// Canonical deterministic SHA-256 digest of logical shard state, independent of
/// symbol interning order and map iteration order.
pub fn state_digest(state: &ShardState) -> Result<[u8; 32]> {
    let mut h = Sha256::new();
    h.update(b"takt-state-v1");
    hash_encoded(
        &mut h,
        &(
            state.shard(),
            state.term(),
            state.index(),
            state.committed_now(),
        ),
    )?;

    let mut policies: Vec<_> = state
        .policies()
        .map(|p| {
            let rules: Vec<_> = p
                .rules
                .iter()
                .map(|r| {
                    let class = match r.set_class {
                        ClassTransition::Keep => (0u8, ""),
                        ClassTransition::ToInitial => (1, ""),
                        ClassTransition::ToHealthy => (2, ""),
                        ClassTransition::ToFixed(c) => (3, state.class_name(c).unwrap_or_default()),
                    };
                    (
                        r.outcome_tag,
                        r.variant,
                        r.next_schedule,
                        r.counter_op,
                        class,
                        r.set_condition,
                    )
                })
                .collect();
            (p.name.as_str(), p.default_cadence_ms.get(), rules)
        })
        .collect();
    policies.sort_unstable_by(|a, b| a.0.cmp(b.0));
    hash_encoded(&mut h, &policies)?;

    let mut monitors: Vec<_> = state.monitors().collect();
    monitors.sort_unstable_by_key(|m| m.id);
    hash_encoded(&mut h, &monitors.len())?;
    for m in monitors {
        let cadence = match m.cadence {
            Cadence::FixedInterval {
                anchor,
                interval_ms,
                missed,
                overlap,
            } => (
                0u8,
                Some((anchor, interval_ms.get(), missed, overlap)),
                None,
                None,
            ),
            Cadence::CompletionDriven {
                min_spacing_ms,
                carry_progress,
            } => (
                1u8,
                None,
                Some((min_spacing_ms.get(), carry_progress)),
                None,
            ),
            Cadence::PolicyDriven {
                policy,
                phase_seed,
                healthy_class,
            } => (
                2u8,
                None,
                None,
                Some((
                    phase_seed,
                    state
                        .policy(policy)
                        .map(|p| p.name.as_str())
                        .unwrap_or_default(),
                    state.class_name(healthy_class).unwrap_or_default(),
                )),
            ),
        };
        hash_encoded(
            &mut h,
            &(
                (
                    m.id,
                    m.revision,
                    m.status,
                    state.kind_name(m.kind).unwrap_or_default(),
                    state.class_name(m.initial_class).unwrap_or_default(),
                    state.class_name(m.current_class).unwrap_or_default(),
                    state.execution(m.exec_spec),
                    m.payload_version,
                    m.payload.as_ref(),
                ),
                (
                    cadence,
                    m.next_window,
                    m.next_due,
                    m.condition,
                    m.streak_counters,
                    m.failures,
                    m.checkpoint.as_deref(),
                    m.in_flight.as_deref(),
                    m.last_attempt,
                    state.definition(m.id),
                ),
            ),
        )?;
    }

    let mut jobs: Vec<_> = state.jobs().collect();
    jobs.sort_unstable_by_key(|j| j.id);
    hash_encoded(&mut h, &jobs.len())?;
    for j in jobs {
        hash_encoded(
            &mut h,
            &(
                (
                    j.id,
                    &j.key,
                    state.kind_name(j.work.kind).unwrap_or_default(),
                    state.class_name(j.work.class).unwrap_or_default(),
                    state.execution(j.work.exec_spec),
                    j.work.payload_version,
                    j.work.payload.as_ref(),
                    j.hold,
                    &j.exclusive_key,
                ),
                (
                    &j.state,
                    j.last_attempt,
                    j.failures,
                    j.accepted_at_index,
                    state.accepted_term(j.id),
                    &j.checkpoint,
                    j.started_at,
                    j.reclaim_order,
                ),
            ),
        )?;
    }

    let mut quotas: Vec<_> = state.quota_windows().collect();
    quotas.sort_unstable_by(|a, b| a.0.cmp(b.0));
    hash_encoded(&mut h, &quotas)?;

    let mut receipts: Vec<_> = state.receipts().collect();
    receipts.sort_unstable_by_key(|(id, _)| *id);
    hash_encoded(&mut h, &receipts.len())?;
    for (id, r) in receipts {
        hash_encoded(&mut h, &(id, r, state.accepted_term(id)))?;
    }

    Ok(h.finalize().into())
}

fn report(state: &ShardState) -> Result<ImportReport> {
    Ok(ImportReport {
        shard: state.shard().0,
        term: state.term(),
        index: state.index(),
        policies: state.policies().count(),
        monitors: state.monitors().len(),
        jobs: state.jobs().len(),
        quotas: state.quota_count(),
        receipts: state.receipts().count(),
        sha256: to_hex(&state_digest(state)?),
    })
}

/// Validate `seed`, write a canonical initial snapshot into an empty target shard
/// directory, and verify bit-for-bit read-back before returning.
pub fn import_seed(seed: SeedDocument, target: ImportTarget) -> Result<ImportReport> {
    let shard = ShardId(seed.shard_id);
    match target {
        ImportTarget::Standalone {
            root,
            node_id,
            budget,
        } => {
            let mut state = build_state(seed, budget)?;
            let expected = state_digest(&state)?;
            snapshot::seed_standalone(&root, node_id, shard, &mut state)?;
            let recovered =
                snapshot::verify_standalone(&root, shard)?.ok_or(StorageError::Corrupted)?;
            if state_digest(&recovered)? != expected {
                return Err(StorageError::Corrupted);
            }
            report(&recovered)
        }
        ImportTarget::Raft {
            root,
            total_shards,
            cluster_id,
            node_id,
            bootstrap_node,
            members,
            budget,
        } => {
            if !(1..=128).contains(&total_shards)
                || !(1..=128).contains(&cluster_id.len())
                || shard.0 > total_shards
                || members.is_empty()
            {
                return Err(invalid());
            }
            let mut nodes = BTreeMap::new();
            let mut voters = BTreeSet::new();
            let mut member_refs = Vec::with_capacity(members.len());
            for m in &members {
                if m.id == 0 || !voters.insert(m.id) {
                    return Err(invalid());
                }
                nodes.insert(m.id, BasicNode::new(m.raft_addr.clone()));
                member_refs.push((m.id, m.client_addr.as_str(), m.raft_addr.as_str()));
            }
            if !voters.contains(&node_id) || !voters.contains(&bootstrap_node) {
                return Err(invalid());
            }
            let identity = raft::ha_identity(
                &cluster_id,
                node_id,
                total_shards,
                shard.0,
                bootstrap_node,
                &member_refs,
                &budget,
            )?;
            let mut state = build_state(seed, budget)?;
            let expected = state_digest(&state)?;
            let log_id = raft::Id::new(
                openraft::alias::CommittedLeaderIdOf::<raft::Types>::new(1),
                1,
            );
            let membership = Membership::new(vec![voters], nodes).map_err(|_| invalid())?;
            let meta = raft::Meta {
                last_log_id: Some(log_id),
                last_membership: StoredMembership::new(Some(log_id), membership),
            };
            raft::seed_raft_log(&root, &identity, shard, log_id, bootstrap_node)
                .map_err(map_io_conflict)?;
            raft::seed_raft_snapshot(&root, shard, &mut state, meta).map_err(map_io_conflict)?;
            let recovered =
                raft::verify_raft_snapshot(&root, shard)?.ok_or(StorageError::Corrupted)?;
            if state_digest(&recovered)? != expected {
                return Err(StorageError::Corrupted);
            }
            report(&recovered)
        }
    }
}

fn map_io_conflict(err: std::io::Error) -> StorageError {
    if err.kind() == std::io::ErrorKind::AlreadyExists {
        StorageError::Busy
    } else {
        StorageError::from(err)
    }
}

/// Verify an existing standalone or Raft snapshot on disk and report its counts
/// and canonical SHA-256 state digest.
pub fn verify_snapshot(root: &Path, shard: ShardId) -> Result<ImportReport> {
    if shard.0 == 0 {
        return Err(invalid());
    }
    let standalone_manifest = root
        .join("shards")
        .join(format!("shard-{:08x}", shard.0))
        .join("snapshots")
        .join("manifest.bin");
    if standalone_manifest.is_file() {
        let f = LocalDisk.open(&standalone_manifest)?;
        let prefix = crate::io::read_file(&f, 65536)?;
        if prefix.starts_with(b"TKMF\x01\x00") {
            let state = snapshot::verify_standalone(root, shard)?.ok_or(StorageError::Corrupted)?;
            return report(&state);
        }
    }
    if let Some(state) = raft::verify_raft_snapshot(root, shard)? {
        return report(&state);
    }
    Err(StorageError::Invalid)
}
