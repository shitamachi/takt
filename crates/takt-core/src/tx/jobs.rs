//! Job admission, exclusive ownership, receipts and terminal transitions.
use super::*;

impl Scratch<'_, '_> {
    pub(super) fn job(&self, id: JobId) -> Result<&Job, CoreError> {
        self.changes
            .iter()
            .rev()
            .find_map(|c| match c {
                Change::Job(job) if job.id == id => Some(job.as_ref()),
                _ => None,
            })
            .or_else(|| self.tx.job(id))
            .ok_or(CoreError::Missing)
    }

    pub(super) fn put_job(&mut self, mut job: Job) -> Result<(), CoreError> {
        let budget = &self.tx.base.budget;
        if let Ok(o) = self.job(job.id)
            && o.unfinished()
        {
            let mask = budget.mask(o.work.kind, o.work.class);
            self.usage.adjust(mask, -1);
        }
        if job.unfinished() {
            self.usage
                .adjust(budget.mask(job.work.kind, job.work.class), 1);
            budget.check(&self.usage)?;
        }
        if matches!(
            job.state,
            JobState::Terminal {
                hold: RetentionHold::Reclaimable,
                ..
            }
        ) {
            job.reclaim_order = Some((
                self.tx.batch.index,
                (self.tx.batch.changes.len() + self.changes.len()) as u32,
            ));
        }
        self.changes.push(Change::Job(Box::new(job)));
        Ok(())
    }

    pub(super) fn ack(
        &mut self,
        id: JobId,
        required: RetentionHold,
    ) -> Result<StageResult, CoreError> {
        let mut job = self.job(id)?.clone();
        let JobState::Terminal { hold, .. } = &mut job.state else {
            return Err(CoreError::NotReady);
        };
        if *hold != required {
            return Err(CoreError::NotReady);
        }
        *hold = RetentionHold::Reclaimable;
        self.put_job(job)?;
        Ok(StageResult::Applied)
    }

    pub(super) fn submit(&mut self, spec: JobSpec, page: bool) -> Result<StageResult, CoreError> {
        self.admission = true;
        let tx = self.tx;
        tx.work(&spec.work)?;
        valid(
            [&spec.key.namespace, &spec.key.idempotency_key]
                .iter()
                .all(|k| (1..=128).contains(&k.len())),
        )?;
        let duplicate = self
            .changes
            .iter()
            .find_map(|c| match c {
                Change::Job(job) if job.key == spec.key => Some(job.id),
                _ => None,
            })
            .or_else(|| {
                tx.keys
                    .get(&spec.key)
                    .copied()
                    .unwrap_or_else(|| tx.base.identities.get(&spec.key).copied())
            });
        if let Some(id) = duplicate {
            let receipt = self
                .changes
                .iter()
                .find_map(|c| match c {
                    Change::Receipt(i, r) if *i == id => Some(r.as_ref()),
                    _ => None,
                })
                .or_else(|| tx.receipt(id));
            if receipt.map(|r| r.fingerprint) != spec.receipt.as_ref().map(|r| r.fingerprint) {
                return Err(CoreError::Conflict);
            }
            return Ok(StageResult::Duplicate(id));
        }
        if self.job(spec.id).is_ok()
            || tx.receipt(spec.id).is_some()
            || tx.jobs.contains_key(&spec.id)
        {
            return Err(CoreError::Conflict);
        }
        if let Some(key) = &spec.exclusive_key {
            valid((1..=128).contains(&key.len()))?;
            let owner = self
                .changes
                .iter()
                .rev()
                .find_map(|c| match c {
                    Change::Job(job) if job.exclusive_key.as_ref() == Some(key) => {
                        Some(job.owns_key().then_some(job.id))
                    }
                    _ => None,
                })
                .or_else(|| tx.owners.get(key).copied())
                .unwrap_or_else(|| tx.base.owner(key));
            if let Some(id) = owner {
                if self.job(id)?.held_failure() {
                    // Scratch keeps the acknowledgement tentative until all
                    // quota and capacity checks for the replacement succeed.
                    self.ack(id, RetentionHold::UntilFailureAck)?;
                } else if page {
                    return Ok(StageResult::Duplicate(id));
                } else {
                    return Err(CoreError::AdmissionOccupied);
                }
            }
        }
        if let Some(c) = spec.quota {
            let current = tx.quotas.get(&c.pool).or_else(|| tx.base.quota(&c.pool));
            let mut window = current.map_or(0, |w| w.window);
            let mut total = current.map_or(0, |w| w.total);
            let mut lane = current
                .and_then(|w| w.lanes.get(&c.lane))
                .copied()
                .unwrap_or_default();
            for change in &self.changes {
                if let Change::Charge(pool, d) = change
                    && *pool == c.pool
                {
                    if window != d.window {
                        lane = 0;
                    }
                    window = d.window;
                    total = d.total;
                    if d.lane == c.lane {
                        lane = d.used;
                    }
                }
            }
            let debit = QuotaDebit::plan(&c, window, total, lane)?;
            self.changes.push(Change::Charge(c.pool, debit));
        }
        if let Some(r) = spec.receipt {
            valid(r.parameters.len() <= 65536 && r.actor.len() <= 128 && r.subject.len() <= 128)?;
            self.changes.push(Change::Receipt(
                spec.id,
                Box::new(RequestReceipt {
                    key: spec.key.clone(),
                    fingerprint: r.fingerprint,
                    subject: r.subject,
                    actor: r.actor,
                    parameters: r.parameters,
                    submitted_at: r.submitted_at,
                    accepted_at_index: tx.batch.index,
                    terminal_summary: None,
                }),
            ));
        }
        self.put_job(Job {
            id: spec.id,
            key: spec.key,
            work: spec.work,
            hold: spec.hold,
            exclusive_key: spec.exclusive_key,
            state: JobState::Scheduled {
                due_at: spec.due_at,
            },
            last_attempt: AttemptId(0),
            failures: 0,
            accepted_at_index: tx.batch.index,
            checkpoint: None,
            started_at: None,
            reclaim_order: None,
        })?;
        Ok(StageResult::Applied)
    }

    pub(super) fn terminal(
        &mut self,
        mut job: Job,
        outcome: TerminalOutcome,
    ) -> Result<(), CoreError> {
        if self.tx.receipt(job.id).is_some() {
            self.changes.push(Change::Summary(
                job.id,
                JobSummarySnapshot {
                    outcome: outcome.clone(),
                    failures: job.failures,
                    last_attempt: job.last_attempt,
                },
            ));
        }
        let hold = if job.hold == RetentionHold::UntilFailureAck
            && !matches!(outcome, TerminalOutcome::Failed { .. })
        {
            RetentionHold::Reclaimable
        } else {
            job.hold
        };
        job.state = JobState::Terminal { outcome, hold };
        job.started_at = None;
        self.put_job(job)
    }

    pub(super) fn complete_job(
        &mut self,
        id: JobId,
        token: Option<FencingToken>,
        outcome: Outcome,
    ) -> Result<(), CoreError> {
        let mut job = self.job(id)?.clone();
        let (active, cancel) = match job.state {
            JobState::Running { started_token, .. } => (started_token, false),
            JobState::Cancelling { started_token, .. } => (started_token, true),
            _ => return Err(CoreError::StaleLease),
        };
        if token.is_some_and(|t| t != active)
            || token.is_none() && active.term >= self.tx.batch.term
        {
            return Err(CoreError::StaleLease);
        }
        if cancel {
            return self.terminal(job, TerminalOutcome::Cancelled);
        }
        let spec = self.tx.spec(job.work.exec_spec)?;
        let due_at = match outcome {
            Outcome::Completed => return self.terminal(job, TerminalOutcome::Succeeded),
            Outcome::Skipped => return self.terminal(job, TerminalOutcome::Skipped),
            Outcome::PermanentFailure { reason } => {
                job.failures = job.failures.saturating_add(1);
                return self.terminal(job, TerminalOutcome::Failed { reason });
            }
            Outcome::Retryable { until, reason } => {
                job.failures = job.failures.saturating_add(1);
                if job.failures >= spec.max_failures {
                    return self.terminal(job, TerminalOutcome::Failed { reason });
                }
                until.unwrap_or_else(|| spec.retry_at(self.tx.batch.now, job.failures))
            }
            Outcome::Deferred(t) => t,
            Outcome::Yield {
                until,
                checkpoint,
                class,
            } => {
                if let Some(c) = class {
                    self.tx.class(c)?;
                    job.work.class = c;
                }
                job.checkpoint = Some(replace(job.checkpoint.as_ref(), checkpoint)?);
                until
            }
            _ => return Err(CoreError::Invalid),
        };
        job.state = JobState::Scheduled { due_at };
        job.started_at = None;
        self.put_job(job)
    }
}
