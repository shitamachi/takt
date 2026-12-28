//! Wire values are narrowed before staging. Drop the entire overlay on error,
//! including any new symbols introduced while decoding children.
use crate::v1::*;
use std::num::{NonZeroU32, NonZeroU64};
use takt_core::{
    self as c, Command,
    CoreError::{self, Invalid},
    StageResult, Timestamp as T, TxOverlay,
};
type Result<V> = std::result::Result<V, CoreError>;
fn nz(v: u64) -> Result<NonZeroU64> {
    NonZeroU64::new(v).ok_or(Invalid)
}
fn narrow<N: TryFrom<u32>>(v: u32) -> Result<N> {
    v.try_into().map_err(|_| Invalid)
}
pub fn uuid(s: &str) -> Result<c::Uuid> {
    let id = c::Uuid::parse_str(s).map_err(|_| Invalid)?;
    if id.to_string() != s {
        return Err(Invalid);
    }
    Ok(id)
}
pub fn token(t: Option<FencingToken>) -> Result<c::FencingToken> {
    let t = t.ok_or(Invalid)?;
    Ok(c::FencingToken {
        shard: c::ShardId(t.shard_id),
        term: t.term,
        log_index: t.log_index,
        attempt: c::AttemptId(t.attempt),
    })
}
fn class(tx: &mut TxOverlay<'_>, s: String) -> Result<c::ClassId> {
    let StageResult::Class(id) = tx.intern(Command::InternClass(s))? else {
        return Err(Invalid);
    };
    Ok(id)
}
fn work(
    tx: &mut TxOverlay<'_>,
    w: Option<WorkPayload>,
    e: Option<ExecutionSpec>,
    name: String,
) -> Result<c::Work> {
    let w = w.ok_or(Invalid)?;
    let e = e.ok_or(Invalid)?;
    let StageResult::Kind(kind) = tx.intern(Command::InternKind(w.kind))? else {
        return Err(Invalid);
    };
    let spec = c::ExecutionSpec {
        timeout_ms: e.timeout_ms,
        retry_delay_ms: e.retry_delay_ms,
        max_failures: e.max_failures,
        retry_backoff: match e.backoff.ok_or(Invalid)? {
            execution_spec::Backoff::Fixed(_) => c::RetryBackoff::Fixed,
            execution_spec::Backoff::Exponential(b) => c::RetryBackoff::Exponential {
                max_delay_ms: b.max_delay_ms,
            },
        },
        resources: e
            .resources
            .into_iter()
            .map(|r| c::ResourceDemand {
                resource: r.resource,
                units: r.units,
                tokens: r.tokens,
                release_early: r.release_early,
            })
            .collect(),
    };
    let StageResult::Execution(exec_spec) = tx.intern(Command::InternExecution(spec))? else {
        return Err(Invalid);
    };
    Ok(c::Work {
        kind,
        exec_spec,
        class: class(tx, name)?,
        payload: w.payload.into(),
        payload_version: w.payload_version,
    })
}
pub fn policy(tx: &mut TxOverlay<'_>, p: SchedulePolicy) -> Result<c::SchedulePolicy> {
    use c::NextScheduleAction as A;
    use outcome_rule::NextSchedule as N;
    let mut rules = Vec::new();
    for r in p.rules {
        let op = r.counter_op.ok_or(Invalid)?;
        let tr = r.class_transition.ok_or(Invalid)?;
        rules.push(c::OutcomeRule {
            outcome_tag: narrow(r.outcome_tag)?,
            variant: narrow(r.variant)?,
            set_condition: r.set_condition.map(narrow).transpose()?,
            next_schedule: match r.next_schedule.ok_or(Invalid)? {
                N::PhaseAligned(a) => A::PhaseAligned {
                    period_ms: nz(a.period_ms)?,
                },
                N::FixedDelay(a) => A::FixedDelay {
                    delay_ms: nz(a.delay_ms)?,
                },
                N::StreakBackoff(a) => A::StreakBackoff {
                    counter_slot: narrow(a.counter_slot)?,
                    base_ms: nz(a.base_ms)?,
                    max_ms: nz(a.max_ms)?,
                    park_at: NonZeroU32::new(a.park_at),
                },
                N::Park(_) => A::Park,
            },
            counter_op: match op.kind() {
                CounterOpKind::Preserve => c::CounterOp::Preserve,
                CounterOpKind::ResetAll => c::CounterOp::ResetAll,
                CounterOpKind::IncrementSlot => c::CounterOp::IncrementSlot {
                    slot: narrow(op.slot)?,
                    cap: narrow(op.cap)?,
                    reset_other: op.reset_other,
                },
                _ => return Err(Invalid),
            },
            set_class: match tr.kind() {
                ClassTransitionKind::Keep => c::ClassTransition::Keep,
                ClassTransitionKind::ToInitial => c::ClassTransition::ToInitial,
                ClassTransitionKind::ToHealthy => c::ClassTransition::ToHealthy,
                ClassTransitionKind::ToFixed => {
                    c::ClassTransition::ToFixed(class(tx, tr.fixed_class)?)
                }
                _ => return Err(Invalid),
            },
        });
    }
    Ok(c::SchedulePolicy {
        name: p.name,
        default_cadence_ms: nz(p.default_cadence_ms)?,
        rules,
    })
}
pub fn upsert(tx: &mut TxOverlay<'_>, r: UpsertMonitorRequest) -> Result<StageResult> {
    use monitor_spec::Cadence as C;
    let mode = match r.update_mode() {
        UpdateMode::ImmediateCancelInFlight => c::UpdateMode::ImmediateCancelInFlight,
        UpdateMode::ApplyWhenIdle => c::UpdateMode::ApplyWhenIdle,
        UpdateMode::KeepInFlightContinue => c::UpdateMode::KeepInFlightContinue,
        _ => return Err(Invalid),
    };
    let m = r.spec.ok_or(Invalid)?;
    let reset_first_window = match m.cursor_mode() {
        CursorUpdateMode::Reset => Some(m.reset_first_window),
        CursorUpdateMode::Continue if m.reset_first_window == 0 => None,
        _ => return Err(Invalid),
    };
    let (cadence, due) = match m.cadence.ok_or(Invalid)? {
        C::CompletionDriven(v) => (
            c::Cadence::CompletionDriven {
                min_spacing_ms: nz(v.min_spacing_ms)?,
                carry_progress: v.carry_progress,
            },
            v.initial_due_ms,
        ),
        C::PolicyDriven(v) => (
            c::Cadence::PolicyDriven {
                policy: tx.policy_id(&v.policy_name).ok_or(CoreError::Missing)?,
                phase_seed: v.phase_seed,
                healthy_class: class(tx, v.healthy_class)?,
            },
            v.initial_due_ms,
        ),
        C::FixedInterval(v) => {
            let m = v.missed.ok_or(Invalid)?;
            let missed = match m.kind() {
                MissedPolicyKind::Skip => c::MissedPolicy::Skip,
                MissedPolicyKind::Coalesce => c::MissedPolicy::Coalesce,
                MissedPolicyKind::CatchUp => {
                    c::MissedPolicy::CatchUp(NonZeroU32::new(m.catch_up_limit).ok_or(Invalid)?)
                }
                _ => return Err(Invalid),
            };
            let overlap = match v.overlap() {
                OverlapPolicy::Serial => c::OverlapPolicy::Serial,
                OverlapPolicy::Parallel => c::OverlapPolicy::Parallel,
                OverlapPolicy::Coalesce => c::OverlapPolicy::Coalesce,
                _ => return Err(Invalid),
            };
            (
                c::Cadence::FixedInterval {
                    anchor: T(v.anchor_ms),
                    interval_ms: nz(v.interval_ms)?,
                    missed,
                    overlap,
                },
                v.anchor_ms,
            )
        }
    };
    let spec = c::MonitorSpec {
        id: c::MonitorId(uuid(&m.id)?),
        work: work(tx, m.work, m.execution, m.initial_class)?,
        enabled: m.enabled,
        cadence,
        initial_due: T(due),
        reset_first_window,
    };
    tx.define(spec, c::Revision(r.expected_revision), mode, m.shard_key)
}
pub fn job(tx: &mut TxOverlay<'_>, s: JobSpec) -> Result<c::JobSpec> {
    let hold = match s.retention_hold() {
        RetentionHold::Reclaimable => c::RetentionHold::Reclaimable,
        RetentionHold::UntilFailureAck => c::RetentionHold::UntilFailureAck,
        RetentionHold::UntilTerminalAck => c::RetentionHold::UntilTerminalAck,
        _ => return Err(Invalid),
    };
    let receipt = if let Some(r) = s.receipt {
        Some(c::ReceiptSpec {
            fingerprint: r.fingerprint.try_into().map_err(|_| Invalid)?,
            actor: r.actor,
            subject: r.subject,
            parameters: r.parameters,
            submitted_at: T(r.submitted_at_ms),
        })
    } else {
        None
    };
    Ok(c::JobSpec {
        id: c::JobId(uuid(&s.id)?),
        key: c::RequestKey {
            namespace: s.namespace,
            idempotency_key: s.idempotency_key,
        },
        work: work(tx, s.work, s.execution, s.admission_class)?,
        due_at: T(s.due_at_ms),
        hold,
        exclusive_key: (!s.exclusive_key.is_empty()).then_some(s.exclusive_key),
        receipt,
        quota: s.quota.map(|q| c::QuotaCharge {
            pool: q.pool,
            window: q.window,
            lane: q.lane,
            units: q.units,
            pool_limit: q.pool_limit,
            lane_limit: q.lane_limit,
        }),
    })
}
pub fn outcome(tx: &mut TxOverlay<'_>, o: Outcome) -> Result<c::Outcome> {
    use c::Outcome as O;
    use outcome::Kind as K;
    let protected = |data: Vec<u8>| c::Checkpoint {
        data: data.into(),
        rebuildable: false,
    };
    Ok(match o.kind.ok_or(Invalid)? {
        K::Completed(_) => O::Completed,
        K::Skipped(_) => O::Skipped,
        K::Deferred(v) => O::Deferred(T(v.until_ms)),
        K::Retryable(v) => O::Retryable {
            until: v.until_ms.map(T),
            reason: v.reason,
        },
        K::PermanentFailure(v) => O::PermanentFailure { reason: v.reason },
        K::Yield(v) => O::Yield {
            until: T(v.until_ms),
            checkpoint: c::Checkpoint {
                data: v.checkpoint.into(),
                rebuildable: v.rebuildable,
            },
            class: v.admission_class.map(|s| class(tx, s)).transpose()?,
        },
        K::CompletionNext(v) => O::CompletionNext {
            next_due: T(v.next_due_ms),
            skipped: v.skipped,
            progress: v.next_progress_checkpoint.map(protected),
            class: v.next_admission_class.map(|s| class(tx, s)).transpose()?,
        },
        K::PolicyResult(v) => O::PolicyResult {
            outcome_tag: narrow(v.outcome_tag)?,
            variant: narrow(v.variant)?,
        },
        K::EmitBatch(v) => O::EmitBatch {
            next_due: T(v.next_due_ms),
            checkpoint: protected(v.checkpoint),
            children: v
                .children
                .into_iter()
                .map(|s| job(tx, s))
                .collect::<Result<_>>()?,
            ack_failures: v
                .ack_failure_job_ids
                .iter()
                .map(|s| uuid(s).map(c::JobId))
                .collect::<Result<_>>()?,
        },
    })
}
pub fn demands(ds: Vec<AcquireDemand>) -> Vec<takt_governor::AcquireDemand> {
    ds.into_iter()
        .map(|d| takt_governor::AcquireDemand {
            pool: d.pool,
            units: d.units,
            tokens: d.tokens,
            scoped: d.scoped,
        })
        .collect()
}
