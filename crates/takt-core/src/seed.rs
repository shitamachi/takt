//! Validated offline state construction for importing portable shard snapshots.
use crate::*;
use std::sync::Arc;

/// Incrementally builds a validated, quiescent [`ShardState`] at a fixed log position.
///
/// All runtime invariants (symbol bounds, execution specs, schedule policies,
/// budget limits, exclusive ownership, identity uniqueness, and drained leases)
/// are enforced identically to live transactions.
pub struct SeedBuilder {
    state: ShardState,
}

impl SeedBuilder {
    /// Start an empty shard state at `(term, index, now)`.
    pub fn new(
        shard: ShardId,
        term: u64,
        index: u64,
        now: Timestamp,
        budget: BudgetConfig,
    ) -> Result<Self, CoreError> {
        valid(shard.0 >= 1 && term >= 1 && index >= 1)?;
        let mut state = ShardState::new(shard, budget)?;
        state.term = term;
        state.index = index;
        state.now = now;
        state.committed_now = now;
        Ok(Self { state })
    }

    /// Pre-allocate monitor storage when the expected count is known.
    pub fn reserve_monitors(&mut self, count: usize) {
        self.state.reserve_monitors(count.min(1_000_000));
    }

    /// Intern a work kind name, returning its shard-local identifier.
    pub fn intern_kind(&mut self, name: String) -> Result<KindId, CoreError> {
        symbol(&name)?;
        if let Some(id) = self.state.kinds.get(&name).copied() {
            return Ok(id);
        }
        let n = self.state.kinds.len();
        valid(n < 65535)?;
        let id = KindId(n as u16);
        self.state.apply_change(&Change::Kind(id, name));
        Ok(id)
    }

    /// Intern an admission class name (`""` always maps to `ClassId(0)`).
    pub fn intern_class(&mut self, name: String) -> Result<ClassId, CoreError> {
        if let Some(id) = self.state.classes.get(&name).copied() {
            return Ok(id);
        }
        symbol(&name)?;
        let n = self.state.classes.len();
        valid(n < 65535)?;
        let id = ClassId(n as u16);
        self.state.apply_change(&Change::Class(id, name));
        Ok(id)
    }

    /// Intern a validated execution specification.
    pub fn intern_execution(&mut self, spec: ExecutionSpec) -> Result<ExecutionSpecId, CoreError> {
        spec.validate()?;
        if let Some(id) = self.state.executions.get(&spec).copied() {
            return Ok(id);
        }
        let id =
            ExecutionSpecId(u32::try_from(self.state.specs.len()).map_err(|_| CoreError::Invalid)?);
        self.state
            .apply_change(&Change::Execution(id, Arc::new(spec)));
        Ok(id)
    }

    /// Register a unique named [`SchedulePolicy`].
    pub fn put_policy(&mut self, policy: SchedulePolicy) -> Result<PolicyId, CoreError> {
        policy.validate()?;
        for rule in &policy.rules {
            if let ClassTransition::ToFixed(c) = rule.set_class {
                valid(usize::from(c.0) < self.state.classes.len())?;
            }
        }
        if self.state.policy_names.contains_key(&policy.name) {
            return Err(CoreError::Conflict);
        }
        let n = self.state.policies.len();
        valid(n < 128)?;
        let id = PolicyId(n as u16);
        self.state
            .apply_change(&Change::Policy(id, Arc::new(policy)));
        Ok(id)
    }

    /// Look up a previously inserted policy identifier by name.
    pub fn policy_id(&self, name: &str) -> Option<PolicyId> {
        self.state.policy_id(name)
    }

    /// Insert a quota window snapshot for `pool`.
    pub fn insert_quota(&mut self, pool: String, quota: QuotaWindow) -> Result<(), CoreError> {
        symbol(&pool)?;
        valid(quota.window > 0)?;
        if self.state.quotas.contains_key(&pool) {
            return Err(CoreError::Conflict);
        }
        let mut lane_sum: u64 = 0;
        for (lane, &used) in &quota.lanes {
            symbol(lane)?;
            lane_sum = lane_sum.checked_add(used).ok_or(CoreError::Invalid)?;
        }
        valid(lane_sum <= quota.total)?;
        self.state.apply_change(&Change::Quota(pool, quota));
        Ok(())
    }

    /// Insert a quiescent (non-in-flight) monitor and its optional definition metadata.
    pub fn insert_monitor(
        &mut self,
        monitor: Monitor,
        definition: Option<Definition>,
    ) -> Result<(), CoreError> {
        if self.state.ids.contains_key(&monitor.id) {
            return Err(CoreError::Conflict);
        }
        valid(
            monitor.revision.0 >= 1
                && monitor.in_flight().is_none()
                && (!monitor.cadence.parallel() || monitor.checkpoint.is_none())
                && usize::from(monitor.kind.0) < self.state.kinds.len()
                && usize::from(monitor.initial_class.0) < self.state.classes.len()
                && usize::from(monitor.current_class.0) < self.state.classes.len()
                && (monitor.exec_spec.0 as usize) < self.state.specs.len()
                && monitor.payload.len() <= 65536
                && monitor.condition < 16
                && monitor
                    .checkpoint
                    .as_ref()
                    .is_none_or(|cp| cp.data.len() <= 4096)
                && (monitor.status == MonitorStatus::Enabled || monitor.next_due.is_none()),
        )?;
        if matches!(monitor.round, MonitorRound::Suspended) {
            valid(
                !monitor.cadence.parallel()
                    && monitor.last_attempt.0 != 0
                    && match monitor.status {
                        MonitorStatus::Enabled => monitor.next_due.is_some(),
                        MonitorStatus::Paused => true,
                        MonitorStatus::Deleted => false,
                    },
            )?;
        }
        match monitor.cadence {
            Cadence::FixedInterval { missed, .. } => {
                valid(!matches!(missed, MissedPolicy::CatchUp(n) if n.get() > 1024))?;
            }
            Cadence::PolicyDriven {
                policy,
                healthy_class,
                ..
            } => {
                valid(
                    self.state.policies.contains_key(&policy)
                        && usize::from(healthy_class.0) < self.state.classes.len(),
                )?;
            }
            Cadence::CompletionDriven { .. } => (),
        }
        if let Some(def) = definition {
            valid(def.shard_key.len() <= 256)?;
            self.state
                .apply_change(&Change::Definition(monitor, Box::new(def)));
        } else {
            self.state.apply_change(&Change::Monitor(monitor));
        }
        Ok(())
    }

    /// Insert a quiescent (non-running) job at `accepted_term`.
    pub fn insert_job(&mut self, job: Job, accepted_term: u64) -> Result<(), CoreError> {
        if self.state.jobs.contains_key(&job.id)
            || self.state.identities.contains_key(&job.key)
            || self.state.requests.contains_key(&job.id)
        {
            return Err(CoreError::Conflict);
        }
        valid(
            accepted_term >= 1
                && job.accepted_at_index >= 1
                && (1..=128).contains(&job.key.namespace.len())
                && (1..=128).contains(&job.key.idempotency_key.len())
                && usize::from(job.work.kind.0) < self.state.kinds.len()
                && usize::from(job.work.class.0) < self.state.classes.len()
                && (job.work.exec_spec.0 as usize) < self.state.specs.len()
                && job.work.payload.len() <= 65536
                && job.started_at.is_none()
                && job
                    .checkpoint
                    .as_ref()
                    .is_none_or(|cp| cp.data.len() <= 4096)
                && job
                    .exclusive_key
                    .as_deref()
                    .is_none_or(|k| (1..=128).contains(&k.len())),
        )?;
        match &job.state {
            JobState::Scheduled { .. } => valid(job.reclaim_order.is_none())?,
            JobState::Running { .. } | JobState::Cancelling { .. } => {
                return Err(CoreError::Invalid);
            }
            JobState::Terminal { outcome, hold } => {
                if let TerminalOutcome::Failed { reason } = outcome {
                    valid(reason.len() <= 256)?;
                }
                valid(job.reclaim_order.is_some() == (*hold == RetentionHold::Reclaimable))?;
            }
        }
        if job.owns_key()
            && let Some(key) = &job.exclusive_key
            && self.state.owner(key).is_some()
        {
            return Err(CoreError::AdmissionOccupied);
        }
        if job.unfinished() {
            let mut usage = self.state.budget.usage.clone();
            usage.adjust(self.state.budget.mask(job.work.kind, job.work.class), 1);
            self.state.budget.check(&usage)?;
        }
        self.state
            .apply_change(&Change::AcceptedJob(Box::new(job), accepted_term));
        Ok(())
    }

    /// Insert a request receipt (either attached to an already-inserted job or retained post-reclaim).
    pub fn insert_receipt(
        &mut self,
        job_id: JobId,
        receipt: RequestReceipt,
        accepted_term: u64,
    ) -> Result<(), CoreError> {
        if self.state.requests.contains_key(&job_id) {
            return Err(CoreError::Conflict);
        }
        valid(
            accepted_term >= 1
                && receipt.accepted_at_index >= 1
                && (1..=128).contains(&receipt.key.namespace.len())
                && (1..=128).contains(&receipt.key.idempotency_key.len())
                && receipt.subject.len() <= 128
                && receipt.actor.len() <= 128
                && receipt.parameters.len() <= 65536,
        )?;
        if let Some(summary) = &receipt.terminal_summary
            && let TerminalOutcome::Failed { reason } = &summary.outcome
        {
            valid(reason.len() <= 256)?;
        }
        if let Some(job) = self.state.job(job_id) {
            valid(
                job.key == receipt.key
                    && job.accepted_at_index == receipt.accepted_at_index
                    && self.state.accepted_term(job_id) == accepted_term,
            )?;
            match (&job.state, &receipt.terminal_summary) {
                (JobState::Scheduled { .. }, None) => {}
                (JobState::Terminal { outcome, .. }, Some(summary)) => valid(
                    outcome == &summary.outcome
                        && job.failures == summary.failures
                        && job.last_attempt == summary.last_attempt,
                )?,
                _ => return Err(CoreError::Invalid),
            }
        } else {
            // After reclamation this is the only surviving response to a retry.
            valid(receipt.terminal_summary.is_some())?;
            if self.state.identities.contains_key(&receipt.key) {
                return Err(CoreError::Conflict);
            }
        }
        self.state.apply_change(&Change::AcceptedReceipt(
            job_id,
            Box::new(receipt),
            accepted_term,
        ));
        Ok(())
    }

    /// Finalize reclamation ordering and publish initial O(1) metrics.
    pub fn finish(mut self) -> ShardState {
        let mut ids = std::mem::take(&mut self.state.reclaim.0);
        ids.make_contiguous()
            .sort_unstable_by_key(|id| self.state.job(*id).and_then(|j| j.reclaim_order));
        self.state.reclaim = ReclaimQueue(ids);
        self.state.publish();
        self.state
    }
}

impl ShardState {
    /// Construct a log-index-zero shard with a deployment-defined symbol prefix.
    /// The caller must bind the same prefix to the log on every replica.
    pub fn with_symbols<'a>(
        shard: ShardId,
        budget: BudgetConfig,
        kinds: impl IntoIterator<Item = &'a str>,
        classes: impl IntoIterator<Item = &'a str>,
    ) -> Result<Self, CoreError> {
        let mut builder = SeedBuilder {
            state: Self::new(shard, budget)?,
        };
        for name in kinds {
            builder.intern_kind(name.into())?;
        }
        for name in classes {
            builder.intern_class(name.into())?;
        }
        Ok(builder.finish())
    }
}
