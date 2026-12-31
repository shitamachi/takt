//! Validate commands against the base state and the already staged prefix.
mod jobs;
mod leases;
mod monitors;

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

    /// Validate one command in isolation. On failure the overlay still
    /// contains exactly the previously accepted prefix.
    pub fn stage(&mut self, cmd: Command) -> Result<StageResult, CoreError> {
        self.plan_stage(cmd, false, |_| Ok(()))
    }

    /// Symbol allocation within one decoded command, independent of the batch size.
    pub fn intern(&mut self, cmd: Command) -> Result<StageResult, CoreError> {
        valid(matches!(
            cmd,
            Command::InternKind(_) | Command::InternClass(_) | Command::InternExecution(_)
        ))?;
        self.plan_stage(cmd, true, |_| Ok(()))
    }

    /// Offer a fully validated dispatch token before merging its changes.
    /// A refused reservation leaves the previously staged prefix untouched.
    /// The caller owns accepted reservations until commit or abort.
    pub fn try_dispatch(
        &mut self,
        entity: Entity,
        reserve: impl FnOnce(FencingToken) -> bool,
    ) -> Result<FencingToken, CoreError> {
        match self.plan_stage(Command::Dispatch(entity), false, |result| {
            let StageResult::Dispatched(token) = result else {
                return Err(CoreError::Invalid);
            };
            reserve(*token).then_some(()).ok_or(CoreError::Capacity)
        })? {
            StageResult::Dispatched(token) => Ok(token),
            _ => Err(CoreError::Invalid),
        }
    }

    fn plan_stage(
        &mut self,
        cmd: Command,
        intern: bool,
        accept: impl FnOnce(&StageResult) -> Result<(), CoreError>,
    ) -> Result<StageResult, CoreError> {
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
        accept(&result)?;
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

    /// Seal this overlay for persistence. Apply only after a durability ACK.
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
                m.round = MonitorRound::Idle;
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
}

fn replace(old: Option<&Checkpoint>, new: Checkpoint) -> Result<Checkpoint, CoreError> {
    valid(new.data.len() <= 4096 && (!new.rebuildable || old.is_none_or(|c| c.rebuildable)))?;
    Ok(new)
}
