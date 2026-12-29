use crate::*;
use rustc_hash::FxHashMap as Map;
use std::sync::Arc;

/// Uncommitted writes are isolated from the shard. Each stage uses a private
/// write set; only a successful command merges its changes into the overlay.
pub struct TxOverlay<'a> {
    base: &'a ShardState,
    batch: CommittedDelta,
    count: usize,
    interns: usize,
    monitors: Map<MonitorId, Monitor>,
    jobs: Map<JobId, Option<Job>>,
    keys: Map<RequestKey, Option<JobId>>,
    owners: Map<String, Option<JobId>>,
    receipts: Map<JobId, RequestReceipt>,
    quotas: QuotaLedger,
    kinds: Map<String, KindId>,
    classes: Map<String, ClassId>,
    specs: Vec<Arc<ExecutionSpec>>,
    policies: PolicyTable,
    usage: Usage,
    fifo: Vec<JobId>,
    removed: usize,
}
struct Scratch<'a, 'b> {
    tx: &'a TxOverlay<'b>,
    changes: Vec<Change>,
    usage: Usage,
    admission: bool,
}
impl<'a> TxOverlay<'a> {
    pub fn new(base: &'a ShardState, term: u64, now: Timestamp) -> Result<Self, CoreError> {
        valid(term > 0 && term >= base.term)?;
        let index = base.index.checked_add(1).ok_or(CoreError::Invalid)?;
        Ok(Self {
            base,
            batch: CommittedDelta {
                shard: base.shard,
                index,
                term,
                now: now.max(base.now),
                admission: false,
                changes: Vec::new(),
            },
            count: 0,
            interns: 0,
            monitors: Map::default(),
            jobs: Map::default(),
            keys: Map::default(),
            owners: Map::default(),
            receipts: Map::default(),
            quotas: Map::default(),
            kinds: Map::default(),
            classes: Map::default(),
            specs: Vec::new(),
            policies: Map::default(),
            usage: base.budget.usage.clone(),
            fifo: Vec::new(),
            removed: 0,
        })
    }
    fn monitor(&self, id: MonitorId) -> Option<&Monitor> {
        self.monitors.get(&id).or_else(|| self.base.monitor(id))
    }
    fn job(&self, id: JobId) -> Option<&Job> {
        self.jobs
            .get(&id)
            .map_or_else(|| self.base.job(id), Option::as_ref)
    }
    fn receipt(&self, id: JobId) -> Option<&RequestReceipt> {
        self.receipts.get(&id).or_else(|| self.base.receipt(id))
    }
    fn spec(&self, id: ExecutionSpecId) -> Result<&ExecutionSpec, CoreError> {
        self.base
            .execution(id)
            .or_else(|| {
                self.specs
                    .get((id.0 as usize).checked_sub(self.base.specs.len())?)
                    .map(AsRef::as_ref)
            })
            .ok_or(CoreError::Invalid)
    }
    fn policy(&self, id: PolicyId) -> Result<&SchedulePolicy, CoreError> {
        self.policies
            .get(&id)
            .map(AsRef::as_ref)
            .or_else(|| self.base.policy(id))
            .ok_or(CoreError::Missing)
    }
    fn class(&self, c: ClassId) -> Result<(), CoreError> {
        valid(usize::from(c.0) < self.base.classes.len() + self.classes.len())
    }
    fn work(&self, w: &Work) -> Result<(), CoreError> {
        self.class(w.class)?;
        self.spec(w.exec_spec)?;
        valid(
            usize::from(w.kind.0) < self.base.kinds.len() + self.kinds.len()
                && w.payload.len() <= 65536,
        )
    }
    fn token(&self, last: AttemptId) -> Result<FencingToken, CoreError> {
        Ok(FencingToken {
            shard: self.base.shard,
            term: self.batch.term,
            log_index: self.batch.index,
            attempt: AttemptId(last.0.checked_add(1).ok_or(CoreError::Invalid)?),
        })
    }
    pub fn set_topology(&mut self, bytes: Bytes) -> Result<StageResult, CoreError> {
        valid(
            self.base.shard.0 == 0
                && (1..=1048576).contains(&bytes.len())
                && self.batch.changes.is_empty(),
        )?;
        self.batch.changes.push(Change::Topology(bytes));
        Ok(StageResult::Applied)
    }
    pub fn policy_id(&self, name: &str) -> Option<PolicyId> {
        self.base.policy_id(name)
    }
    pub fn define(
        &mut self,
        spec: MonitorSpec,
        expected: Revision,
        mode: UpdateMode,
        shard_key: String,
    ) -> Result<StageResult, CoreError> {
        valid(shard_key.len() <= 256)?;
        let def = Definition {
            shard_key,
            initial_due: spec.initial_due,
            reset_first_window: spec.reset_first_window,
        };
        let result = self.stage(Command::UpsertMonitor {
            spec,
            expected,
            mode,
        })?;
        if let Some(c @ Change::Monitor(_)) = self.batch.changes.last_mut()
            && let Change::Monitor(m) = c
        {
            *c = Change::Definition(m.clone(), Box::new(def));
        }
        Ok(result)
    }
    pub fn stage(&mut self, cmd: Command) -> Result<StageResult, CoreError> {
        self.plan_stage(cmd, false)
    }
    /// Symbol allocation within one decoded command, independent of the batch size.
    pub fn intern(&mut self, cmd: Command) -> Result<StageResult, CoreError> {
        valid(matches!(
            cmd,
            Command::InternKind(_) | Command::InternClass(_) | Command::InternExecution(_)
        ))?;
        self.plan_stage(cmd, true)
    }
    fn plan_stage(&mut self, cmd: Command, intern: bool) -> Result<StageResult, CoreError> {
        if (intern && self.interns >= 256) || (!intern && self.count >= 64) {
            return Err(CoreError::BatchFull);
        }
        let mut patch = Scratch {
            tx: self,
            changes: Vec::new(),
            usage: self.usage.clone(),
            admission: false,
        };
        let result = patch.plan(cmd)?;
        let Scratch {
            usage,
            changes,
            admission,
            ..
        } = patch;
        self.usage = usage;
        if intern {
            self.interns += 1;
        } else {
            self.count += 1;
        }
        self.batch.admission |= admission;
        for mut c in changes {
            match &c {
                Change::Kind(id, n) => {
                    self.kinds.insert(n.clone(), *id);
                }
                Change::Class(id, n) => {
                    self.classes.insert(n.clone(), *id);
                }
                Change::Execution(_, v) => self.specs.push(v.clone()),
                Change::Policy(id, p) => {
                    self.policies.insert(*id, p.clone());
                }
                Change::Charge(pool, debit) => {
                    let window = self.quotas.entry(pool.clone()).or_insert_with(|| {
                        self.base
                            .quota(pool)
                            .filter(|w| w.window == debit.window)
                            .cloned()
                            .unwrap_or_default()
                    });
                    debit.apply(window);
                }
                Change::Summary(id, summary) => {
                    if let Some(mut r) = self.receipt(*id).cloned() {
                        r.terminal_summary = Some(summary.clone());
                        self.receipts.insert(*id, r);
                    }
                }
                Change::Topology(_)
                | Change::Definition(..)
                | Change::AcceptedReceipt(..)
                | Change::AcceptedJob(..)
                | Change::UpdateJob(..) => (), // Only produced during the merge below.
                Change::Quota(k, q) => {
                    self.quotas.insert(k.clone(), q.clone());
                }
                Change::Receipt(id, r) => {
                    self.receipts.insert(*id, r.as_ref().clone());
                }
                Change::Job(j) => {
                    if let Some(k) = &j.exclusive_key
                        && (j.owns_key() || self.job(j.id).is_some_and(Job::owns_key))
                    {
                        self.owners.insert(k.clone(), j.owns_key().then_some(j.id));
                    }
                    self.keys.insert(j.key.clone(), Some(j.id));
                    if j.reclaim_order.is_some() {
                        self.fifo.push(j.id);
                    }
                    let update = self.job(j.id).is_some();
                    self.jobs.insert(j.id, Some(j.as_ref().clone()));
                    if update {
                        c = Change::UpdateJob(j.id, j.as_ref().into());
                    }
                }
                Change::Delete(id) => {
                    if self.receipt(*id).is_none()
                        && let Some(j) = self.job(*id)
                    {
                        self.keys.insert(j.key.clone(), None);
                    }
                    self.jobs.insert(*id, None);
                    self.removed += 1;
                }
                Change::Monitor(m) => {
                    self.monitors.insert(m.id, m.clone());
                }
                Change::Advance(id, a) => {
                    if let Some(mut m) = self.monitor(*id).cloned() {
                        a.apply(&mut m);
                        self.monitors.insert(*id, m);
                    }
                }
            }
            self.batch.changes.push(c);
        }
        Ok(result)
    }
    pub fn into_delta_batch(self) -> CommittedDelta {
        self.batch
    }
}
impl Scratch<'_, '_> {
    fn plan(&mut self, cmd: Command) -> Result<StageResult, CoreError> {
        let tx = self.tx;
        let base = tx.base;
        match cmd {
            Command::InternKind(s) => {
                symbol(&s)?;
                if let Some(id) = tx.kinds.get(&s).or_else(|| base.kinds.get(&s)) {
                    return Ok(StageResult::Kind(*id));
                }
                let n = base.kinds.len() + tx.kinds.len();
                valid(n < 65535)?;
                let id = KindId(n as u16);
                self.changes.push(Change::Kind(id, s));
                Ok(StageResult::Kind(id))
            }
            Command::InternClass(s) => {
                if let Some(id) = tx.classes.get(&s).or_else(|| base.classes.get(&s)) {
                    return Ok(StageResult::Class(*id));
                }
                symbol(&s)?;
                let n = base.classes.len() + tx.classes.len();
                valid(n < 65535)?;
                let id = ClassId(n as u16);
                self.changes.push(Change::Class(id, s));
                Ok(StageResult::Class(id))
            }
            Command::InternExecution(e) => {
                e.validate()?;
                if let Some(id) = base.executions.get(&e) {
                    return Ok(StageResult::Execution(*id));
                }
                let offset = tx
                    .specs
                    .iter()
                    .position(|v| v.as_ref() == &e)
                    .unwrap_or(tx.specs.len());
                let id = ExecutionSpecId(
                    u32::try_from(base.specs.len() + offset).map_err(|_| CoreError::Invalid)?,
                );
                if offset == tx.specs.len() {
                    self.changes.push(Change::Execution(id, Arc::new(e)));
                }
                Ok(StageResult::Execution(id))
            }
            Command::PutPolicy(p) => {
                p.validate()?;
                for r in &p.rules {
                    if let ClassTransition::ToFixed(c) = r.set_class {
                        tx.class(c)?;
                    }
                }
                let id = base
                    .policy_names
                    .get(&p.name)
                    .copied()
                    .or_else(|| {
                        tx.policies
                            .iter()
                            .find(|(_, v)| v.name == p.name)
                            .map(|(id, _)| *id)
                    })
                    .unwrap_or_else(|| {
                        PolicyId(
                            (base.policies.len()
                                + tx.policies
                                    .keys()
                                    .filter(|id| !base.policies.contains_key(id))
                                    .count()) as u16,
                        )
                    });
                valid(id.0 < 128)?;
                self.changes.push(Change::Policy(id, Arc::new(p)));
                Ok(StageResult::Policy(id))
            }
            Command::UpsertMonitor {
                spec,
                expected,
                mode,
            } => self.upsert(spec, expected, mode),
            Command::DeleteMonitor { id, expected } => {
                let old = tx.monitor(id).ok_or(CoreError::Missing)?;
                if old.revision != expected || old.status == MonitorStatus::Deleted {
                    return Err(CoreError::RevisionConflict);
                }
                let mut m = old.clone();
                m.revision = Revision(expected.0.checked_add(1).ok_or(CoreError::Invalid)?);
                m.status = MonitorStatus::Deleted;
                m.in_flight = None;
                m.next_due = None;
                m.payload = Bytes::new();
                m.checkpoint = None;
                let revision = m.revision;
                self.put_monitor(m, true)?;
                Ok(StageResult::Revision(revision))
            }
            Command::SubmitJob(j) => self.submit(j, false),
            Command::Dispatch(entity) => self.dispatch(entity),
            Command::Complete {
                entity,
                token,
                outcome,
            } => {
                if token.term != tx.batch.term {
                    return Err(CoreError::StaleLease);
                }
                self.complete(entity, Some(token), outcome)
            }
            Command::RecoverInFlight { entity, retry_at } => {
                self.complete(entity, None, Outcome::Deferred(retry_at))
            }
            Command::CancelJob(id) => {
                let mut j = self.job(id)?.clone();
                match j.state {
                    JobState::Scheduled { .. } => self.terminal(j, TerminalOutcome::Cancelled)?,
                    JobState::Running {
                        attempt,
                        started_token,
                    } => {
                        j.state = JobState::Cancelling {
                            attempt,
                            started_token,
                        };
                        self.put_job(j)?;
                    }
                    JobState::Cancelling { .. } => (),
                    _ => return Err(CoreError::NotReady),
                }
                Ok(StageResult::Applied)
            }
            Command::AcknowledgeFailure(id) => self.ack(id, RetentionHold::UntilFailureAck),
            Command::AcknowledgeTerminal(id) => self.ack(id, RetentionHold::UntilTerminalAck),
            Command::ReclaimJobs(n) => {
                valid((1..=4096).contains(&n))?;
                let queue = &base.reclaim.0;
                for i in tx.removed..tx.removed + usize::from(n) {
                    let Some(&id) = queue
                        .get(i)
                        .or_else(|| tx.fifo.get(i.checked_sub(queue.len())?))
                    else {
                        break;
                    };
                    self.changes.push(Change::Delete(id));
                }
                Ok(StageResult::Reclaimed(self.changes.len()))
            }
        }
    }
    fn put_monitor(&mut self, m: Monitor, full: bool) -> Result<(), CoreError> {
        let b = &self.tx.base.budget;
        let old = self.tx.monitor(m.id);
        if let Some(o) = old {
            self.usage
                .adjust(b.mask(o.kind, o.current_class), -(o.leases() as isize));
        }
        self.usage
            .adjust(b.mask(m.kind, m.current_class), m.leases() as isize);
        b.check(&self.usage)?;
        if let Some(o) = old
            && !full
        {
            self.changes
                .push(Change::Advance(m.id, Advance::between(o, &m)));
        } else {
            self.changes.push(Change::Monitor(m));
        }
        Ok(())
    }
    fn upsert(
        &mut self,
        s: MonitorSpec,
        expected: Revision,
        mode: UpdateMode,
    ) -> Result<StageResult, CoreError> {
        self.admission = true;
        self.tx.work(&s.work)?;
        let old = self.tx.monitor(s.id);
        if old.map_or(Revision(0), |m| m.revision) != expected
            || old.is_some_and(|m| m.status == MonitorStatus::Deleted)
        {
            return Err(CoreError::RevisionConflict);
        }
        if old.is_some_and(|m| m.in_flight.is_some()) && mode == UpdateMode::ApplyWhenIdle {
            return Err(CoreError::NotReady);
        }
        let revision = Revision(expected.0.checked_add(1).ok_or(CoreError::Invalid)?);
        let window = s
            .reset_first_window
            .unwrap_or_else(|| old.map_or(0, |m| m.next_window));
        let flight = if mode == UpdateMode::KeepInFlightContinue {
            old.and_then(|m| m.in_flight.clone())
        } else {
            None
        };
        let continued = old.filter(|m| {
            s.reset_first_window.is_none()
                && std::mem::discriminant(&m.cadence) == std::mem::discriminant(&s.cadence)
        });
        match s.cadence {
            Cadence::FixedInterval { missed, .. } => {
                valid(!matches!(missed, MissedPolicy::CatchUp(n) if n.get()>1024))?;
            }
            Cadence::PolicyDriven {
                policy,
                healthy_class,
                ..
            } => {
                self.tx.policy(policy)?;
                self.tx.class(healthy_class)?;
            }
            Cadence::CompletionDriven { .. } => (),
        }
        let next_due = if !s.enabled || (flight.is_some() && !s.cadence.parallel()) {
            None
        } else if let Some(m) = continued {
            if (m.status == MonitorStatus::Paused
                || (m.in_flight.is_some() && flight.is_none() && m.next_due.is_none()))
                && m.condition != PARKED
            {
                Some(s.initial_due)
            } else {
                m.next_due
            }
        } else if let Cadence::FixedInterval {
            anchor,
            interval_ms,
            ..
        } = s.cadence
        {
            Some(
                anchor.after(
                    window
                        .checked_mul(interval_ms.get())
                        .ok_or(CoreError::Invalid)?,
                )?,
            )
        } else {
            Some(s.initial_due)
        };
        let m = Monitor {
            id: s.id,
            revision,
            status: if s.enabled {
                MonitorStatus::Enabled
            } else {
                MonitorStatus::Paused
            },
            kind: s.work.kind,
            initial_class: s.work.class,
            current_class: continued.map_or(s.work.class, |m| m.current_class),
            exec_spec: s.work.exec_spec,
            payload_version: s.work.payload_version,
            payload: s.work.payload,
            cadence: s.cadence,
            next_window: window,
            next_due,
            condition: continued.map_or(0, |m| m.condition),
            streak_counters: continued.map_or([0; 2], |m| m.streak_counters),
            failures: continued.map_or(0, |m| m.failures),
            checkpoint: old
                .filter(|_| s.reset_first_window.is_none())
                .and_then(|m| m.checkpoint.clone()),
            in_flight: flight,
            last_attempt: old.map_or(AttemptId(0), |m| m.last_attempt),
        };
        self.put_monitor(m, true)?;
        Ok(StageResult::Revision(revision))
    }
    fn job(&self, id: JobId) -> Result<&Job, CoreError> {
        self.changes
            .iter()
            .rev()
            .find_map(|c| match c {
                Change::Job(j) if j.id == id => Some(j.as_ref()),
                _ => None,
            })
            .or_else(|| self.tx.job(id))
            .ok_or(CoreError::Missing)
    }
    fn put_job(&mut self, mut j: Job) -> Result<(), CoreError> {
        let b = &self.tx.base.budget;
        if let Ok(o) = self.job(j.id)
            && o.unfinished()
        {
            let mask = b.mask(o.work.kind, o.work.class);
            self.usage.adjust(mask, -1);
        }
        if j.unfinished() {
            self.usage.adjust(b.mask(j.work.kind, j.work.class), 1);
            b.check(&self.usage)?;
        }
        if matches!(
            j.state,
            JobState::Terminal {
                hold: RetentionHold::Reclaimable,
                ..
            }
        ) {
            j.reclaim_order = Some((
                self.tx.batch.index,
                (self.tx.batch.changes.len() + self.changes.len()) as u32,
            ));
        }
        self.changes.push(Change::Job(Box::new(j)));
        Ok(())
    }
    fn ack(&mut self, id: JobId, required: RetentionHold) -> Result<StageResult, CoreError> {
        let mut j = self.job(id)?.clone();
        let JobState::Terminal { hold, .. } = &mut j.state else {
            return Err(CoreError::NotReady);
        };
        if *hold != required {
            return Err(CoreError::NotReady);
        }
        *hold = RetentionHold::Reclaimable;
        self.put_job(j)?;
        Ok(StageResult::Applied)
    }
    fn submit(&mut self, s: JobSpec, page: bool) -> Result<StageResult, CoreError> {
        self.admission = true;
        let tx = self.tx;
        tx.work(&s.work)?;
        valid(
            [&s.key.namespace, &s.key.idempotency_key]
                .iter()
                .all(|k| (1..=128).contains(&k.len())),
        )?;
        let duplicate = self
            .changes
            .iter()
            .find_map(|c| match c {
                Change::Job(j) if j.key == s.key => Some(j.id),
                _ => None,
            })
            .or_else(|| {
                tx.keys
                    .get(&s.key)
                    .copied()
                    .unwrap_or_else(|| tx.base.identities.get(&s.key).copied())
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
            if receipt.map(|r| r.fingerprint) != s.receipt.as_ref().map(|r| r.fingerprint) {
                return Err(CoreError::Conflict);
            }
            return Ok(StageResult::Duplicate(id));
        }
        if self.job(s.id).is_ok() || tx.receipt(s.id).is_some() || tx.jobs.contains_key(&s.id) {
            return Err(CoreError::Conflict);
        }
        if let Some(key) = &s.exclusive_key {
            valid((1..=128).contains(&key.len()))?;
            let owner = self
                .changes
                .iter()
                .rev()
                .find_map(|c| match c {
                    Change::Job(j) if j.exclusive_key.as_ref() == Some(key) => {
                        Some(j.owns_key().then_some(j.id))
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
        if let Some(c) = s.quota {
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
        if let Some(r) = s.receipt {
            valid(r.parameters.len() <= 65536 && r.actor.len() <= 128 && r.subject.len() <= 128)?;
            self.changes.push(Change::Receipt(
                s.id,
                Box::new(RequestReceipt {
                    key: s.key.clone(),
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
            id: s.id,
            key: s.key,
            work: s.work,
            hold: s.hold,
            exclusive_key: s.exclusive_key,
            state: JobState::Scheduled { due_at: s.due_at },
            last_attempt: AttemptId(0),
            failures: 0,
            accepted_at_index: tx.batch.index,
            checkpoint: None,
            started_at: None,
            reclaim_order: None,
        })?;
        Ok(StageResult::Applied)
    }
    fn terminal(&mut self, mut j: Job, outcome: TerminalOutcome) -> Result<(), CoreError> {
        if self.tx.receipt(j.id).is_some() {
            self.changes.push(Change::Summary(
                j.id,
                JobSummarySnapshot {
                    outcome: outcome.clone(),
                    failures: j.failures,
                    last_attempt: j.last_attempt,
                },
            ));
        }
        let hold = if j.hold == RetentionHold::UntilFailureAck
            && !matches!(outcome, TerminalOutcome::Failed { .. })
        {
            RetentionHold::Reclaimable
        } else {
            j.hold
        };
        j.state = JobState::Terminal { outcome, hold };
        j.started_at = None;
        self.put_job(j)
    }
    fn dispatch(&mut self, e: Entity) -> Result<StageResult, CoreError> {
        let now = self.tx.batch.now;
        let token = match e {
            Entity::Job(id) => {
                let mut j = self.job(id)?.clone();
                if !matches!(j.state,JobState::Scheduled{due_at} if due_at<=now) {
                    return Err(CoreError::NotReady);
                }
                let token = self.tx.token(j.last_attempt)?;
                j.last_attempt = token.attempt;
                j.started_at = Some(now);
                j.state = JobState::Running {
                    attempt: token.attempt,
                    started_token: token,
                };
                self.put_job(j)?;
                token
            }
            Entity::Monitor(id) => {
                let mut m = self.tx.monitor(id).ok_or(CoreError::Missing)?.clone();
                if m.status != MonitorStatus::Enabled || m.next_due.is_none_or(|t| t > now) {
                    return Err(CoreError::NotReady);
                }
                let token = self.tx.token(m.last_attempt)?;
                let parallel = m.cadence.parallel();
                if let Some(f) = &mut m.in_flight {
                    if !parallel {
                        return Err(CoreError::NotReady);
                    }
                    f.parallel.push(Lease {
                        token,
                        started_at: now,
                    });
                } else {
                    m.in_flight = Some(Box::new(MonitorInFlight {
                        attempt: token.attempt,
                        started_token: token,
                        started_at: now,
                        failures: m.failures,
                        cancel_requested: false,
                        parallel: Vec::new(),
                    }));
                }
                m.last_attempt = token.attempt;
                if parallel {
                    m.fixed_next(now);
                } else {
                    m.next_due = None;
                }
                self.put_monitor(m, false)?;
                token
            }
        };
        Ok(StageResult::Dispatched(token))
    }
    fn complete(
        &mut self,
        e: Entity,
        token: Option<FencingToken>,
        out: Outcome,
    ) -> Result<StageResult, CoreError> {
        if let Outcome::Retryable { reason, .. } | Outcome::PermanentFailure { reason } = &out {
            valid(reason.len() <= 256)?;
        }
        match e {
            Entity::Monitor(id) => self.complete_monitor(id, token, out)?,
            Entity::Job(id) => self.complete_job(id, token, out)?,
        }
        Ok(StageResult::Applied)
    }
    fn complete_job(
        &mut self,
        id: JobId,
        token: Option<FencingToken>,
        out: Outcome,
    ) -> Result<(), CoreError> {
        let mut j = self.job(id)?.clone();
        let (active, cancel) = match j.state {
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
            return self.terminal(j, TerminalOutcome::Cancelled);
        }
        let spec = self.tx.spec(j.work.exec_spec)?;
        let due_at = match out {
            Outcome::Completed => return self.terminal(j, TerminalOutcome::Succeeded),
            Outcome::Skipped => return self.terminal(j, TerminalOutcome::Skipped),
            Outcome::PermanentFailure { reason } => {
                j.failures = j.failures.saturating_add(1);
                return self.terminal(j, TerminalOutcome::Failed { reason });
            }
            Outcome::Retryable { until, reason } => {
                j.failures = j.failures.saturating_add(1);
                if j.failures >= spec.max_failures {
                    return self.terminal(j, TerminalOutcome::Failed { reason });
                }
                until.unwrap_or_else(|| spec.retry_at(self.tx.batch.now, j.failures))
            }
            Outcome::Deferred(t) => t,
            Outcome::Yield {
                until,
                checkpoint,
                class,
            } => {
                if let Some(c) = class {
                    self.tx.class(c)?;
                    j.work.class = c;
                }
                j.checkpoint = Some(replace(j.checkpoint.as_ref(), checkpoint)?);
                until
            }
            _ => return Err(CoreError::Invalid),
        };
        j.state = JobState::Scheduled { due_at };
        j.started_at = None;
        self.put_job(j)
    }
    fn complete_monitor(
        &mut self,
        id: MonitorId,
        token: Option<FencingToken>,
        out: Outcome,
    ) -> Result<(), CoreError> {
        let mut m = self.tx.monitor(id).ok_or(CoreError::Missing)?.clone();
        let now = self.tx.batch.now;
        let f = m.in_flight.as_mut().ok_or(CoreError::StaleLease)?;
        if let Some(t) = token {
            if f.started_token == t {
                if let Some(l) = f.parallel.pop() {
                    f.attempt = l.token.attempt;
                    f.started_token = l.token;
                    f.started_at = l.started_at;
                } else {
                    m.in_flight = None;
                }
            } else if let Some(i) = f.parallel.iter().position(|l| l.token == t) {
                f.parallel.swap_remove(i);
            } else {
                return Err(CoreError::StaleLease);
            }
        } else {
            if f.started_token.term >= self.tx.batch.term
                || f.parallel
                    .iter()
                    .any(|l| l.token.term >= self.tx.batch.term)
            {
                return Err(CoreError::StaleLease);
            }
            m.in_flight = None;
        }
        let spec = self.tx.spec(m.exec_spec)?;
        // Parallel dispatch already advanced the periodic cursor. A result
        // for one window has no authority to move another window's deadline.
        let parallel_window = token.is_some() && m.cadence.parallel();
        let previous = m.failures;
        m.failures = 0;
        let mut emit = None;
        match out {
            Outcome::PolicyResult {
                outcome_tag,
                variant,
            } => {
                let Cadence::PolicyDriven { policy, .. } = m.cadence else {
                    return Err(CoreError::Invalid);
                };
                self.tx
                    .policy(policy)?
                    .advance(&mut m, now, outcome_tag, variant)?;
            }
            Outcome::Completed | Outcome::Skipped => match m.cadence {
                Cadence::FixedInterval {
                    overlap: OverlapPolicy::Parallel,
                    ..
                } => (),
                Cadence::FixedInterval { .. } => m.fixed_next(now),
                Cadence::CompletionDriven {
                    min_spacing_ms,
                    carry_progress,
                } => {
                    m.next_due = Some(now.after(min_spacing_ms.get())?);
                    if !carry_progress && matches!(out, Outcome::Completed) {
                        m.checkpoint = None;
                    }
                }
                Cadence::PolicyDriven { policy, .. } => {
                    m.next_due = Some(now.after(self.tx.policy(policy)?.default_cadence_ms.get())?)
                }
            },
            Outcome::Deferred(t) => {
                m.failures = previous;
                if !parallel_window {
                    m.next_due = Some(t);
                }
            }
            Outcome::Retryable { until, .. } => {
                m.failures = previous.saturating_add(1);
                if !parallel_window {
                    m.next_due = (m.failures < spec.max_failures)
                        .then(|| until.unwrap_or_else(|| spec.retry_at(now, m.failures)));
                }
            }
            Outcome::PermanentFailure { .. } => {
                m.failures = previous.saturating_add(1);
                if !parallel_window {
                    m.next_due = None;
                }
            }
            Outcome::Yield {
                until,
                checkpoint,
                class,
            } => {
                m.failures = previous;
                if let Some(c) = class {
                    self.tx.class(c)?;
                    m.current_class = c;
                }
                m.checkpoint = Some(Box::new(replace(m.checkpoint.as_deref(), checkpoint)?));
                if !parallel_window {
                    m.next_due = Some(until);
                }
            }
            Outcome::CompletionNext {
                next_due,
                skipped,
                progress,
                class,
            } => {
                let Cadence::CompletionDriven {
                    min_spacing_ms,
                    carry_progress,
                } = m.cadence
                else {
                    return Err(CoreError::Invalid);
                };
                if let Some(c) = class {
                    self.tx.class(c)?;
                    m.current_class = c;
                }
                valid(!skipped || m.checkpoint.as_ref().is_none_or(|cp| cp.rebuildable))?;
                if let Some(cp) = progress {
                    let cp = replace(m.checkpoint.as_deref(), cp)?;
                    if !skipped {
                        m.checkpoint = Some(Box::new(cp));
                    }
                } else if !carry_progress && !skipped {
                    m.checkpoint = None;
                }
                m.next_due = Some(next_due.max(now.after(min_spacing_ms.get())?));
            }
            Outcome::EmitBatch {
                next_due,
                checkpoint,
                children,
                ack_failures,
            } => {
                self.admission = true;
                valid(
                    children.len() <= 64
                        && ack_failures.len() <= 64
                        && children.iter().map(|j| j.work.payload.len()).sum::<usize>() <= 131072,
                )?;
                m.checkpoint = Some(Box::new(replace(m.checkpoint.as_deref(), checkpoint)?));
                m.next_due = Some(next_due);
                emit = Some((children, ack_failures));
            }
        }
        if m.status != MonitorStatus::Enabled || (m.in_flight.is_some() && !m.cadence.parallel()) {
            m.next_due = None;
        }
        self.put_monitor(m, false)?;
        if let Some((children, acks)) = emit {
            for id in acks {
                self.ack(id, RetentionHold::UntilFailureAck)?;
            }
            for child in children {
                self.submit(child, true)?;
            }
        }
        Ok(())
    }
}

fn replace(old: Option<&Checkpoint>, new: Checkpoint) -> Result<Checkpoint, CoreError> {
    valid(new.data.len() <= 4096 && (!new.rebuildable || old.is_none_or(|c| c.rebuildable)))?;
    Ok(new)
}
