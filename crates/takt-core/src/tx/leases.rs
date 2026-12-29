//! Start attempts and route completions to the owning state machine.
use super::*;

impl Scratch<'_, '_> {
    pub(super) fn dispatch(&mut self, entity: Entity) -> Result<StageResult, CoreError> {
        let now = self.tx.batch.now;
        let token = match entity {
            Entity::Job(id) => {
                let mut job = self.job(id)?.clone();
                if !matches!(job.state, JobState::Scheduled { due_at } if due_at <= now) {
                    return Err(CoreError::NotReady);
                }
                let token = self.tx.token(job.last_attempt)?;
                job.last_attempt = token.attempt;
                job.started_at = Some(now);
                job.state = JobState::Running {
                    attempt: token.attempt,
                    started_token: token,
                };
                self.put_job(job)?;
                token
            }
            Entity::Monitor(id) => {
                let mut monitor = self.tx.monitor(id).ok_or(CoreError::Missing)?.clone();
                if monitor.status != MonitorStatus::Enabled
                    || monitor.next_due.is_none_or(|t| t > now)
                {
                    return Err(CoreError::NotReady);
                }
                let token = self.tx.token(monitor.last_attempt)?;
                let parallel = monitor.cadence.parallel();
                if let MonitorRound::InFlight(flight) = &mut monitor.round {
                    if !parallel {
                        return Err(CoreError::NotReady);
                    }
                    flight.parallel.push(Lease {
                        token,
                        started_at: now,
                    });
                } else {
                    monitor.round = MonitorRound::InFlight(Box::new(MonitorInFlight {
                        attempt: token.attempt,
                        started_token: token,
                        started_at: now,
                        failures: monitor.failures,
                        cancel_requested: false,
                        parallel: Vec::new(),
                    }));
                }
                monitor.last_attempt = token.attempt;
                if parallel {
                    monitor.fixed_next(now);
                } else {
                    monitor.next_due = None;
                }
                self.put_monitor(monitor, false)?;
                token
            }
        };
        Ok(StageResult::Dispatched(token))
    }

    pub(super) fn complete(
        &mut self,
        entity: Entity,
        token: Option<FencingToken>,
        outcome: Outcome,
    ) -> Result<StageResult, CoreError> {
        if let Outcome::Retryable { reason, .. } | Outcome::PermanentFailure { reason } = &outcome {
            valid(reason.len() <= 256)?;
        }
        match entity {
            Entity::Monitor(id) => self.complete_monitor(id, token, outcome)?,
            Entity::Job(id) => self.complete_job(id, token, outcome)?,
        }
        Ok(StageResult::Applied)
    }
}
