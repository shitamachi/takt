//! Infallible replay of already validated changes and incremental indexes.
use super::*;

impl ShardState {
    fn put_monitor(&mut self, monitor: Monitor) {
        if monitor.in_flight().is_some() {
            self.active.insert(Entity::Monitor(monitor.id));
        } else if !self.active.is_empty() {
            self.active.remove(&Entity::Monitor(monitor.id));
        }
        let i = *self.ids.entry(monitor.id).or_insert(self.monitors.len());
        if let Some(old) = self.monitors.get(i).cloned() {
            self.save_monitor(i, &old);
            self.monitor_stats(i, &old, -1);
        }
        self.monitor_stats(i, &monitor, 1);
        if let Some(slot) = self.monitors.get_mut(i) {
            *slot = monitor;
        } else {
            self.monitors.push(monitor);
            self.definitions.push(None);
        }
    }

    fn job_stats(&mut self, job: &Job, n: isize, dispatch: bool) {
        if job.started_at.is_some() {
            if n > 0 {
                self.active.insert(Entity::Job(job.id));
            } else {
                self.active.remove(&Entity::Job(job.id));
            }
        }
        adjust(&mut self.counters.jobs_by_phase, job.phase(), n);
        if job.held_failure() {
            self.counters.held_failures = self.counters.held_failures.saturating_add_signed(n);
        }
        if matches!(
            job.state,
            JobState::Terminal {
                hold: RetentionHold::UntilTerminalAck,
                ..
            }
        ) {
            self.counters.held_terminals = self.counters.held_terminals.saturating_add_signed(n);
        }
        if job.unfinished() {
            self.budget
                .usage
                .adjust(self.budget.mask(job.work.kind, job.work.class), n);
        }
        if job.owns_key()
            && let Some(k) = &job.exclusive_key
        {
            if n > 0 {
                self.exclusive.insert(k.clone(), job.id);
            } else {
                self.exclusive.remove(k);
            }
        }
        if let JobState::Scheduled { due_at } = job.state {
            self.job_deadlines.adjust(due_at, n);
            self.deadline(due_at, n);
            if n < 0 {
                if dispatch && self.ready.peek() == Some(job.id) {
                    self.ready.pop();
                } else {
                    self.ready.remove(job.id);
                }
                self.job_wheel.remove(job.id);
            } else if due_at <= self.now {
                self.ready.push(job.work.kind, job.id);
            } else {
                self.job_wheel.arm(job.id, due_at);
            }
        }
    }

    pub(crate) fn apply_change(&mut self, change: &Change) {
        self.track(change);
        match change {
            Change::Topology(b) => self.topology = Some(b.clone()),
            Change::Kind(id, s) => {
                self.kind_names.push(s.clone());
                self.kinds.insert(s.clone(), *id);
            }
            Change::Class(id, s) => {
                self.class_names.push(s.clone());
                self.classes.insert(s.clone(), *id);
            }
            Change::Execution(id, e) => {
                self.executions.insert(e.clone(), *id);
                self.specs.push(e.clone());
            }
            Change::Policy(id, p) => {
                self.policy_names.insert(p.name.clone(), *id);
                self.policies.insert(*id, p.clone());
            }
            Change::Quota(k, q) => {
                self.quotas.insert(k.clone(), q.clone());
            }
            Change::Charge(pool, debit) => {
                debit.apply(self.quotas.entry(pool.clone()).or_default())
            }
            Change::Summary(id, summary) => {
                if let Some(r) = self.requests.get_mut(id) {
                    r.terminal_summary = Some(summary.clone());
                }
            }
            Change::UpdateJob(id, p) => {
                if let Some(mut job) = self.jobs.remove(id) {
                    self.job_stats(&job, -1, matches!(p.state, JobState::Running { .. }));
                    job.work.class = p.class;
                    job.state = p.state.clone();
                    job.last_attempt = p.attempt;
                    job.failures = p.failures;
                    job.started_at = p.started_at;
                    job.checkpoint = p.checkpoint.clone();
                    job.reclaim_order = p.reclaim_order;
                    self.job_stats(&job, 1, false);
                    if job.reclaim_order.is_some() {
                        self.reclaim.push(*id);
                    }
                    self.jobs.insert(*id, job);
                }
            }
            Change::Monitor(monitor) => self.put_monitor(monitor.clone()),
            Change::Definition(monitor, d) => {
                self.put_monitor(monitor.clone());
                if let Some(slot) = self
                    .ids
                    .get(&monitor.id)
                    .and_then(|i| self.definitions.get_mut(*i))
                {
                    *slot = Some(d.clone());
                }
            }
            Change::Advance(id, a) => {
                if let Some(mut monitor) = self.monitor(*id).cloned() {
                    a.apply(&mut monitor);
                    self.put_monitor(monitor);
                }
            }
            Change::Job(job) | Change::AcceptedJob(job, _) => {
                self.terms.insert(
                    job.id,
                    if let Change::AcceptedJob(_, t) = change {
                        *t
                    } else {
                        self.term
                    },
                );
                if let Some(old) = self.jobs.remove(&job.id) {
                    self.job_stats(&old, -1, matches!(job.state, JobState::Running { .. }));
                }
                self.job_stats(job, 1, false);
                if job.reclaim_order.is_some() {
                    self.reclaim.push(job.id);
                }
                self.identities.insert(job.key.clone(), job.id);
                self.jobs.insert(job.id, job.as_ref().clone());
            }
            Change::Receipt(id, r) | Change::AcceptedReceipt(id, r, _) => {
                self.terms.insert(
                    *id,
                    if let Change::AcceptedReceipt(_, _, t) = change {
                        *t
                    } else {
                        self.term
                    },
                );
                self.identities.insert(r.key.clone(), *id);
                self.requests.insert(*id, r.as_ref().clone());
            }
            Change::Delete(id) => {
                self.reclaim.pop();
                if let Some(job) = self.jobs.remove(id) {
                    self.job_stats(&job, -1, false);
                    if !self.requests.contains_key(id) {
                        self.terms.remove(id);
                        self.identities.remove(&job.key);
                    }
                }
            }
        }
    }

    /// Single-owner protocol: apply the next bound batch only after its durable ACK.
    pub fn apply_batch(&mut self, b: &CommittedDelta) {
        self.committed_now = b.now;
        self.term = b.term;
        self.tick(b.now);
        for c in &b.changes {
            self.apply_change(c);
        }
        self.index = b.index;

        self.publish();
    }
}
