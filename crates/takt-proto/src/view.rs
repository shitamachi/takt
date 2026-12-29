use crate::v1::*;
use takt_core::{self as c, CoreError, ShardState};
type Result<T> = std::result::Result<T, CoreError>;
pub fn token(t: c::FencingToken) -> FencingToken {
    FencingToken {
        shard_id: t.shard.0,
        term: t.term,
        log_index: t.log_index,
        attempt: t.attempt.0,
    }
}
pub fn position(s: &ShardState) -> LogPosition {
    LogPosition {
        shard_id: s.shard().0,
        term: s.term(),
        log_index: s.index(),
    }
}
pub fn accepted(s: &ShardState, id: c::JobId, index: u64) -> LogPosition {
    LogPosition {
        term: s.accepted_term(id),
        log_index: index,
        ..position(s)
    }
}
pub fn kind(s: &ShardState, k: c::KindId) -> Result<String> {
    s.kind_name(k).map(String::from).ok_or(CoreError::Missing)
}
pub fn class(s: &ShardState, k: c::ClassId) -> Result<String> {
    s.class_name(k).map(String::from).ok_or(CoreError::Missing)
}
pub fn execution(s: &ShardState, id: c::ExecutionSpecId) -> Result<ExecutionSpec> {
    let e = s.execution(id).ok_or(CoreError::Missing)?;
    use execution_spec::Backoff;
    Ok(ExecutionSpec {
        timeout_ms: e.timeout_ms,
        retry_delay_ms: e.retry_delay_ms,
        max_failures: e.max_failures,
        backoff: Some(match e.retry_backoff {
            c::RetryBackoff::Fixed => Backoff::Fixed(FixedBackoff {}),
            c::RetryBackoff::Exponential { max_delay_ms } => {
                Backoff::Exponential(ExponentialBackoff { max_delay_ms })
            }
        }),
        resources: e
            .resources
            .iter()
            .map(|r| ResourceDemand {
                resource: r.resource.clone(),
                units: r.units,
                tokens: r.tokens,
                release_early: r.release_early,
            })
            .collect(),
    })
}
pub fn policy(s: &ShardState, p: &c::SchedulePolicy) -> Result<SchedulePolicy> {
    use outcome_rule::NextSchedule as N;
    let mut rules = Vec::new();
    for r in &p.rules {
        let mut op = CounterOp::default();
        op.kind = match r.counter_op {
            c::CounterOp::Preserve => CounterOpKind::Preserve,
            c::CounterOp::ResetAll => CounterOpKind::ResetAll,
            c::CounterOp::IncrementSlot {
                slot,
                cap,
                reset_other,
            } => {
                op.slot = slot.into();
                op.cap = cap.into();
                op.reset_other = reset_other;
                CounterOpKind::IncrementSlot
            }
        } as i32;
        let mut tr = ClassTransition::default();
        tr.kind = match r.set_class {
            c::ClassTransition::Keep => ClassTransitionKind::Keep,
            c::ClassTransition::ToInitial => ClassTransitionKind::ToInitial,
            c::ClassTransition::ToHealthy => ClassTransitionKind::ToHealthy,
            c::ClassTransition::ToFixed(id) => {
                tr.fixed_class = class(s, id)?;
                ClassTransitionKind::ToFixed
            }
        } as i32;
        rules.push(OutcomeRule {
            outcome_tag: r.outcome_tag.into(),
            variant: r.variant.into(),
            set_condition: r.set_condition.map(Into::into),
            counter_op: Some(op),
            class_transition: Some(tr),
            next_schedule: Some(match r.next_schedule {
                c::NextScheduleAction::PhaseAligned { period_ms } => {
                    N::PhaseAligned(PhaseAlignedAction {
                        period_ms: period_ms.get(),
                    })
                }
                c::NextScheduleAction::FixedDelay { delay_ms } => N::FixedDelay(FixedDelayAction {
                    delay_ms: delay_ms.get(),
                }),
                c::NextScheduleAction::StreakBackoff {
                    counter_slot,
                    base_ms,
                    max_ms,
                    park_at,
                } => N::StreakBackoff(StreakBackoffAction {
                    counter_slot: counter_slot.into(),
                    base_ms: base_ms.get(),
                    max_ms: max_ms.get(),
                    park_at: park_at.map_or(0, |n| n.get()),
                }),
                c::NextScheduleAction::Park => N::Park(ParkAction {}),
            }),
        });
    }
    Ok(SchedulePolicy {
        name: p.name.clone(),
        default_cadence_ms: p.default_cadence_ms.get(),
        rules,
    })
}
pub fn monitor(s: &ShardState, m: &c::Monitor) -> Result<MonitorSummary> {
    let [a, b] = m.streak_counters;
    Ok(MonitorSummary {
        id: m.id.0.to_string(),
        revision: m.revision.0,
        status: match m.status {
            c::MonitorStatus::Enabled => MonitorStatus::Enabled,
            c::MonitorStatus::Paused => MonitorStatus::Paused,
            c::MonitorStatus::Deleted => MonitorStatus::Deleted,
        } as i32,
        kind: kind(s, m.kind)?,
        current_class: class(s, m.current_class)?,
        next_window: m.next_window,
        next_due_ms: m.next_due.map(|t| t.0),
        condition: m.condition.into(),
        streak_0: a.into(),
        streak_1: b.into(),
        in_flight: m.in_flight().is_some(),
        last_attempt: m.last_attempt.0,
    })
}
pub fn detail(s: &ShardState, id: c::MonitorId) -> Result<MonitorDetail> {
    use monitor_spec::Cadence as C;
    let m = s.monitor(id).ok_or(CoreError::Missing)?;
    let d = s.definition(id);
    let initial_due_ms = d.map_or_else(|| m.next_due.map_or(0, |t| t.0), |d| d.initial_due.0);
    let reset = d.and_then(|d| d.reset_first_window);
    let cadence = match m.cadence {
        c::Cadence::PolicyDriven {
            policy,
            phase_seed,
            healthy_class,
        } => C::PolicyDriven(PolicyDrivenCadence {
            policy_name: s.policy(policy).ok_or(CoreError::Missing)?.name.clone(),
            phase_seed,
            healthy_class: class(s, healthy_class)?,
            initial_due_ms,
        }),
        c::Cadence::CompletionDriven {
            min_spacing_ms,
            carry_progress,
        } => C::CompletionDriven(CompletionDrivenCadence {
            min_spacing_ms: min_spacing_ms.get(),
            carry_progress,
            initial_due_ms,
        }),
        c::Cadence::FixedInterval {
            anchor,
            interval_ms,
            missed,
            overlap,
        } => {
            let (mode, limit) = match missed {
                c::MissedPolicy::Skip => (MissedPolicyKind::Skip, 0),
                c::MissedPolicy::Coalesce => (MissedPolicyKind::Coalesce, 0),
                c::MissedPolicy::CatchUp(n) => (MissedPolicyKind::CatchUp, n.get()),
            };
            C::FixedInterval(FixedIntervalCadence {
                anchor_ms: anchor.0,
                interval_ms: interval_ms.get(),
                missed: Some(MissedPolicy {
                    kind: mode as i32,
                    catch_up_limit: limit,
                }),
                overlap: match overlap {
                    c::OverlapPolicy::Serial => OverlapPolicy::Serial,
                    c::OverlapPolicy::Parallel => OverlapPolicy::Parallel,
                    c::OverlapPolicy::Coalesce => OverlapPolicy::Coalesce,
                } as i32,
            })
        }
    };
    let summary = monitor(s, m)?;
    Ok(MonitorDetail {
        spec: Some(MonitorSpec {
            id: summary.id.clone(),
            shard_key: d.map(|v| v.shard_key.clone()).unwrap_or_default(),
            enabled: m.status == c::MonitorStatus::Enabled,
            initial_class: class(s, m.initial_class)?,
            execution: Some(execution(s, m.exec_spec)?),
            work: Some(WorkPayload {
                kind: summary.kind.clone(),
                payload_version: m.payload_version,
                payload: m.payload.to_vec(),
            }),
            cadence: Some(cadence),
            cursor_mode: if reset.is_some() {
                CursorUpdateMode::Reset
            } else {
                CursorUpdateMode::Continue
            } as i32,
            reset_first_window: reset.unwrap_or_default(),
        }),
        summary: Some(summary),
    })
}
pub fn phase(p: c::JobPhase) -> JobPhase {
    match p {
        c::JobPhase::Scheduled => JobPhase::Scheduled,
        c::JobPhase::Running => JobPhase::Running,
        c::JobPhase::Cancelling => JobPhase::Cancelling,
        c::JobPhase::Succeeded => JobPhase::Succeeded,
        c::JobPhase::Skipped => JobPhase::Skipped,
        c::JobPhase::Failed => JobPhase::Failed,
        c::JobPhase::Cancelled => JobPhase::Cancelled,
    }
}
fn hold(j: &c::Job) -> i32 {
    let h = if let c::JobState::Terminal { hold, .. } = j.state {
        hold
    } else {
        j.hold
    };
    (match h {
        c::RetentionHold::Reclaimable => RetentionHold::Reclaimable,
        c::RetentionHold::UntilFailureAck => RetentionHold::UntilFailureAck,
        c::RetentionHold::UntilTerminalAck => RetentionHold::UntilTerminalAck,
    }) as i32
}
pub fn job(s: &ShardState, j: &c::Job) -> Result<JobSummary> {
    Ok(JobSummary {
        id: j.id.0.to_string(),
        namespace: j.key.namespace.clone(),
        kind: kind(s, j.work.kind)?,
        admission_class: class(s, j.work.class)?,
        phase: phase(j.phase()) as i32,
        retention_hold: hold(j),
        failures: j.failures,
        max_failures: s
            .execution(j.work.exec_spec)
            .ok_or(CoreError::Missing)?
            .max_failures,
        last_attempt: j.last_attempt.0,
        accepted_at: Some(accepted(s, j.id, j.accepted_at_index)),
        failure_reason: match &j.state {
            c::JobState::Terminal {
                outcome: c::TerminalOutcome::Failed { reason },
                ..
            } => Some(reason.clone()),
            _ => None,
        },
    })
}
pub fn input(s: &ShardState, j: &c::Job) -> Result<JobInputView> {
    Ok(JobInputView {
        id: j.id.0.to_string(),
        namespace: j.key.namespace.clone(),
        idempotency_key: j.key.idempotency_key.clone(),
        work: Some(WorkPayload {
            kind: kind(s, j.work.kind)?,
            payload_version: j.work.payload_version,
            payload: j.work.payload.to_vec(),
        }),
        execution: Some(execution(s, j.work.exec_spec)?),
        accepted_at: Some(accepted(s, j.id, j.accepted_at_index)),
        retention_hold: hold(j),
        exclusive_key: j.exclusive_key.clone().unwrap_or_default(),
    })
}
pub fn request(s: &ShardState, id: c::JobId, r: &c::RequestReceipt) -> Result<RequestView> {
    let (p, a, f) = if let Some(j) = s.job(id) {
        (phase(j.phase()), j.last_attempt, j.failures)
    } else {
        let v = r.terminal_summary.as_ref().ok_or(CoreError::Missing)?;
        (
            match v.outcome {
                c::TerminalOutcome::Succeeded => JobPhase::Succeeded,
                c::TerminalOutcome::Failed { .. } => JobPhase::Failed,
                c::TerminalOutcome::Skipped => JobPhase::Skipped,
                c::TerminalOutcome::Cancelled => JobPhase::Cancelled,
            },
            v.last_attempt,
            v.failures,
        )
    };
    Ok(RequestView {
        job_id: id.0.to_string(),
        namespace: r.key.namespace.clone(),
        subject: r.subject.clone(),
        actor: r.actor.clone(),
        parameters: r.parameters.clone(),
        submitted_at_ms: r.submitted_at.0,
        accepted_at: Some(accepted(s, id, r.accepted_at_index)),
        phase: p as i32,
        last_attempt: a.0,
        failures: f,
    })
}
