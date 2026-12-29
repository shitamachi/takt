use crate::deadlines::Deadlines;
use crate::*;
use arc_swap::ArcSwap;
use rustc_hash::FxHashMap as Map;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Advance {
    pub due: Option<Timestamp>,
    pub window: u64,
    pub class: ClassId,
    pub condition: u8,
    pub streaks: [u16; 2],
    pub failures: u32,
    pub last_attempt: AttemptId,
    pub flight: Option<Box<MonitorInFlight>>,
    pub checkpoint: Option<Option<Box<Checkpoint>>>,
}
impl Advance {
    pub fn between(old: &Monitor, m: &Monitor) -> Self {
        Self {
            due: m.next_due,
            window: m.next_window,
            class: m.current_class,
            condition: m.condition,
            streaks: m.streak_counters,
            failures: m.failures,
            last_attempt: m.last_attempt,
            flight: m.in_flight.clone(),
            checkpoint: (old.checkpoint != m.checkpoint).then(|| m.checkpoint.clone()),
        }
    }
    pub(crate) fn apply(&self, m: &mut Monitor) {
        m.next_due = self.due;
        m.next_window = self.window;
        m.current_class = self.class;
        m.condition = self.condition;
        m.streak_counters = self.streaks;
        m.failures = self.failures;
        m.last_attempt = self.last_attempt;
        m.in_flight = self.flight.clone();
        if let Some(cp) = &self.checkpoint {
            m.checkpoint = cp.clone();
        }
    }
}

/// Immutable job input and receipt parameters are logged only at admission.
#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct JobProgress {
    class: ClassId,
    state: JobState,
    attempt: AttemptId,
    failures: u32,
    checkpoint: Option<Checkpoint>,
    started_at: Option<Timestamp>,
    reclaim_order: Option<(u64, u32)>,
}
impl From<&Job> for JobProgress {
    fn from(j: &Job) -> Self {
        Self {
            class: j.work.class,
            state: j.state.clone(),
            attempt: j.last_attempt,
            failures: j.failures,
            checkpoint: j.checkpoint.clone(),
            started_at: j.started_at,
            reclaim_order: j.reclaim_order,
        }
    }
}
#[derive(Clone, Serialize, Deserialize)]
pub(crate) enum Change {
    Kind(KindId, String),
    Class(ClassId, String),
    Execution(ExecutionSpecId, Arc<ExecutionSpec>),
    Policy(PolicyId, Arc<SchedulePolicy>),
    Quota(String, QuotaWindow),
    Monitor(Monitor),
    Advance(MonitorId, Advance),
    Job(Box<Job>),
    Receipt(JobId, Box<RequestReceipt>),
    Delete(JobId),
    UpdateJob(JobId, JobProgress),
    Summary(JobId, JobSummarySnapshot),
    Charge(String, QuotaDebit),
    Definition(Monitor, Box<Definition>),
    AcceptedJob(Box<Job>, u64),
    AcceptedReceipt(JobId, Box<RequestReceipt>, u64),
    Topology(Bytes),
}
#[derive(Serialize, Deserialize)]
pub struct CommittedDelta {
    pub(crate) shard: ShardId,
    pub(crate) index: u64,
    pub(crate) term: u64,
    pub(crate) now: Timestamp,
    pub(crate) admission: bool,
    pub(crate) changes: Vec<Change>,
}
pub type CommittedBatch = CommittedDelta;
impl CommittedDelta {
    pub fn shard(&self) -> ShardId {
        self.shard
    }
    pub fn index(&self) -> u64 {
        self.index
    }
    pub fn term(&self) -> u64 {
        self.term
    }
    pub fn admits(&self) -> bool {
        self.admission
    }
    pub fn is_empty(&self) -> bool {
        self.changes.is_empty()
    }
}

// Two-level sparse array. Only the touched kind page is copied on publication.
type Page = Map<(KindId, u8), usize>;
#[derive(Default, Clone, PartialEq, Eq, Debug)]
pub struct Conditions(Map<u8, Arc<Page>>);
impl Conditions {
    pub fn get(&self, k: KindId, c: u8) -> usize {
        self.0
            .get(&((k.0 >> 8) as u8))
            .and_then(|p| p.get(&(k, c)))
            .copied()
            .unwrap_or(0)
    }
    fn adjust(&mut self, k: KindId, c: u8, n: isize) {
        let key = (k.0 >> 8) as u8;
        let page = Arc::make_mut(self.0.entry(key).or_default());
        adjust(page, (k, c), n);
        if page.is_empty() {
            self.0.remove(&key);
        }
    }
}
fn adjust<K: Eq + std::hash::Hash + Copy>(map: &mut Map<K, usize>, k: K, n: isize) {
    let v = map.entry(k).or_default();
    *v = v.saturating_add_signed(n);
    if *v == 0 {
        map.remove(&k);
    }
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct ShardMetricsSnapshot {
    pub monitors_by_status: Map<MonitorStatus, usize>,
    pub monitors_by_kind_condition: Conditions,
    pub jobs_by_phase: Map<JobPhase, usize>,
    pub held_failures: usize,
    pub held_terminals: usize,
    pub due_count: usize,
    pub oldest_due_ms: Option<Timestamp>,
    pub budget_occupancy: [usize; 64],
    pub unfinished: usize,
    pub index: u64,
}
impl Default for ShardMetricsSnapshot {
    fn default() -> Self {
        Self {
            monitors_by_status: Map::default(),
            monitors_by_kind_condition: Conditions::default(),
            jobs_by_phase: Map::default(),
            held_failures: 0,
            held_terminals: 0,
            due_count: 0,
            oldest_due_ms: None,
            budget_occupancy: [0; 64],
            unfinished: 0,
            index: 0,
        }
    }
}
#[derive(Clone)]
pub struct MetricsReader(Arc<ArcSwap<ShardMetricsSnapshot>>);
impl MetricsReader {
    pub fn load(&self) -> Arc<ShardMetricsSnapshot> {
        self.0.load_full()
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Definition {
    pub shard_key: String,
    pub initial_due: Timestamp,
    pub reset_first_window: Option<u64>,
}
pub const METRIC_KINDS: u16 = 64;
#[derive(Default)]
struct MonitorCounts {
    counts: [usize; 16],
    visible: [usize; 18],
    deadlines: Deadlines,
}
pub struct ShardState {
    active: std::collections::BTreeSet<Entity>,
    pub(crate) committed_now: Timestamp,
    pub(crate) definitions: Vec<Option<Box<Definition>>>,
    kind_names: Vec<String>,
    class_names: Vec<String>,
    terms: Map<JobId, u64>,
    pub(crate) shard: ShardId,
    pub(crate) index: u64,
    pub(crate) term: u64,
    pub(crate) now: Timestamp,
    pub(crate) kinds: Map<String, KindId>,
    pub(crate) classes: Map<String, ClassId>,
    pub(crate) executions: Map<Arc<ExecutionSpec>, ExecutionSpecId>,
    pub(crate) specs: Vec<Arc<ExecutionSpec>>,
    pub(crate) policies: PolicyTable,
    pub(crate) policy_names: Map<String, PolicyId>,
    pub(crate) monitors: Vec<Monitor>,
    pub(crate) ids: Map<MonitorId, usize>,
    pub(crate) jobs: Map<JobId, Job>,
    pub(crate) requests: Map<JobId, RequestReceipt>,
    pub(crate) identities: Map<RequestKey, JobId>,
    pub(crate) quotas: QuotaLedger,
    pub(crate) exclusive: ExclusiveGuard,
    pub(crate) budget: AdmissionBudget,
    monitor_index: MonitorIndex,
    job_wheel: TimingWheel<JobId>,
    ready: FairQueue,
    pub(crate) reclaim: ReclaimQueue,
    job_deadlines: Deadlines,
    monitor_counts: Map<KindId, MonitorCounts>,
    counters: ShardMetricsSnapshot,
    published: MetricsReader,
    pub(crate) topology: Option<Bytes>,
    pub(crate) catalog: Catalog,
    pub(crate) cut: Option<SnapshotCut>,
}
impl ShardState {
    pub fn topology(&self) -> Option<&Bytes> {
        self.topology.as_ref()
    }
    pub fn new(shard: ShardId, config: BudgetConfig) -> Result<Self, CoreError> {
        let mut classes = Map::default();
        classes.insert(String::new(), ClassId(0));
        Ok(Self {
            active: Default::default(),
            committed_now: Timestamp(0),
            definitions: Vec::new(),
            kind_names: Vec::new(),
            class_names: vec![String::new()],
            terms: Map::default(),
            shard,
            index: 0,
            term: 0,
            now: Timestamp(0),
            classes,
            kinds: Map::default(),
            executions: Map::default(),
            specs: Vec::new(),
            policies: Map::default(),
            policy_names: Map::default(),
            monitors: Vec::new(),
            ids: Map::default(),
            jobs: Map::default(),
            requests: Map::default(),
            identities: Map::default(),
            quotas: Map::default(),
            exclusive: Map::default(),
            budget: AdmissionBudget::new(config)?,
            monitor_index: MonitorIndex::default(),
            job_wheel: TimingWheel::default(),
            ready: FairQueue::default(),
            reclaim: ReclaimQueue::default(),
            job_deadlines: Deadlines::default(),
            monitor_counts: Map::default(),
            counters: ShardMetricsSnapshot::default(),
            published: MetricsReader(Arc::new(ArcSwap::from_pointee(
                ShardMetricsSnapshot::default(),
            ))),
            topology: None,
            catalog: Catalog::default(),
            cut: None,
        })
    }
    pub fn kind_name(&self, id: KindId) -> Option<&str> {
        self.kind_names.get(usize::from(id.0)).map(String::as_str)
    }
    pub fn class_name(&self, id: ClassId) -> Option<&str> {
        self.class_names.get(usize::from(id.0)).map(String::as_str)
    }
    pub fn definition(&self, id: MonitorId) -> Option<&Definition> {
        self.definitions.get(*self.ids.get(&id)?)?.as_deref()
    }
    pub fn accepted_term(&self, id: JobId) -> u64 {
        self.terms.get(&id).copied().unwrap_or(self.term)
    }
    pub fn policy_id(&self, name: &str) -> Option<PolicyId> {
        self.policy_names.get(name).copied()
    }
    pub fn policies(&self) -> impl Iterator<Item = &SchedulePolicy> {
        self.policies.values().map(AsRef::as_ref)
    }
    pub fn receipts(&self) -> impl Iterator<Item = (JobId, &RequestReceipt)> {
        self.requests.iter().map(|(id, r)| (*id, r))
    }
    pub fn budget(&self) -> &BudgetConfig {
        &self.budget.config
    }
    pub fn suspend_jobs(&mut self, k: KindId) {
        self.ready.suspend(k)
    }
    pub fn resume_jobs(&mut self, k: KindId) {
        self.ready.resume(k)
    }
    pub fn reserve_monitors(&mut self, count: usize) {
        self.ids.reserve(count);
        self.monitors.reserve_exact(count);
    }
    pub fn shard(&self) -> ShardId {
        self.shard
    }
    pub fn index(&self) -> u64 {
        self.index
    }
    pub fn term(&self) -> u64 {
        self.term
    }
    pub fn now(&self) -> Timestamp {
        self.now
    }
    pub fn metrics(&self) -> MetricsReader {
        self.published.clone()
    }
    pub fn monitor(&self, id: MonitorId) -> Option<&Monitor> {
        self.monitors.get(*self.ids.get(&id)?)
    }
    pub fn monitors(&self) -> impl ExactSizeIterator<Item = &Monitor> {
        self.monitors.iter()
    }
    pub fn jobs(&self) -> impl ExactSizeIterator<Item = &Job> {
        self.jobs.values()
    }
    pub fn job(&self, id: JobId) -> Option<&Job> {
        self.jobs.get(&id)
    }
    pub fn receipt(&self, id: JobId) -> Option<&RequestReceipt> {
        self.requests.get(&id)
    }
    pub fn quota(&self, name: &str) -> Option<&QuotaWindow> {
        self.quotas.get(name)
    }
    pub fn owner(&self, key: &str) -> Option<JobId> {
        self.exclusive.get(key).copied()
    }
    pub fn policy(&self, id: PolicyId) -> Option<&SchedulePolicy> {
        self.policies.get(&id).map(AsRef::as_ref)
    }
    pub fn execution(&self, id: ExecutionSpecId) -> Option<&ExecutionSpec> {
        self.specs.get(id.0 as usize).map(AsRef::as_ref)
    }
    pub fn kind(&self, name: &str) -> Option<KindId> {
        self.kinds.get(name).copied()
    }
    pub fn class(&self, name: &str) -> Option<ClassId> {
        self.classes.get(name).copied()
    }
    pub fn next_monitor(&self, now: Timestamp) -> Option<&Monitor> {
        self.monitors.get(self.monitor_index.peek(now)?)
    }
    pub fn block_group(&mut self, k: KindId, c: ClassId, until: Timestamp) {
        self.monitor_index.block((k, c), until);
    }
    pub fn next_job(&self) -> Option<JobId> {
        self.ready.peek()
    }
    pub fn set_weight(&mut self, k: KindId, w: u16) {
        self.ready.weight(k, w);
    }
    pub fn next_wake_at(&self) -> Option<Timestamp> {
        if self.ready.peek().is_some() {
            return Some(self.now);
        }
        self.monitor_index
            .next_wake_at()
            .into_iter()
            .chain(self.job_wheel.next_wake_at())
            .min()
    }
    fn deadline(&mut self, t: Timestamp, n: isize) {
        if t <= self.now {
            self.counters.due_count = self.counters.due_count.saturating_add_signed(n);
        }
    }
    fn tick(&mut self, now: Timestamp) {
        if now > self.now {
            // Each deadline lives in exactly one radix tree. Kind buckets
            // are capped, so the clock jump cost does not depend on entity count.
            self.counters.due_count = self.job_deadlines.through(now)
                + self
                    .monitor_counts
                    .values()
                    .map(|b| b.deadlines.through(now))
                    .sum::<usize>();
            self.now = now;
            self.monitor_index.advance(now);
        }
        // Promote a bounded slice even if the clock leaps across the whole wheel.
        for _ in 0..128 {
            let Some(id) = self.job_wheel.pop_due(self.now) else {
                break;
            };
            if let Some(j) = self.jobs.get(&id) {
                self.ready.push(j.work.kind, id);
            }
        }
    }
    pub fn advance_clock(&mut self, now: Timestamp) {
        self.tick(now);
        self.publish();
    }
    pub(crate) fn publish(&mut self) {
        self.counters.oldest_due_ms = self
            .job_deadlines
            .first()
            .into_iter()
            .chain(
                self.monitor_counts
                    .values()
                    .filter_map(|b| b.deadlines.first()),
            )
            .min()
            .filter(|t| *t <= self.now);
        self.counters.budget_occupancy = self.budget.usage.counts;
        self.counters.unfinished = self.budget.usage.total;
        self.counters.index = self.index;
        self.published.0.store(Arc::new(self.counters.clone()));
    }
    pub fn metric_kind(&self, k: KindId) -> &str {
        if k.0 < METRIC_KINDS {
            self.kind_name(k).unwrap_or_default()
        } else {
            "<other>"
        }
    }
    pub fn metric_kinds(&self) -> impl Iterator<Item = &str> {
        self.kind_names
            .iter()
            .take(usize::from(METRIC_KINDS))
            .map(String::as_str)
    }
    /// The number of buckets is capped independently of the symbol table.
    pub fn monitor_totals(
        &self,
    ) -> impl Iterator<Item = (&str, [usize; 16], usize, Option<Timestamp>)> {
        self.monitor_counts.iter().map(|(k, b)| {
            (
                self.metric_kind(*k),
                b.counts,
                b.deadlines.through(self.now),
                b.deadlines.first().filter(|t| *t <= self.now),
            )
        })
    }
    pub fn monitor_distribution(&self) -> impl Iterator<Item = (&str, [usize; 18])> {
        self.monitor_counts
            .iter()
            .map(|(k, b)| (self.metric_kind(*k), b.visible))
    }
    pub fn quota_count(&self) -> usize {
        self.quotas.len()
    }
    fn monitor_stats(&mut self, i: usize, m: &Monitor, n: isize) {
        let bucket = self
            .monitor_counts
            .entry(KindId(m.kind.0.min(METRIC_KINDS)))
            .or_default();
        if let Some(count) = bucket.counts.get_mut(m.condition as usize) {
            *count = count.saturating_add_signed(n);
        }
        let visible = match m.status {
            MonitorStatus::Enabled => m.condition as usize,
            MonitorStatus::Paused => 16,
            MonitorStatus::Deleted => 17,
        };
        if let Some(count) = bucket.visible.get_mut(visible) {
            *count = count.saturating_add_signed(n);
        }
        adjust(&mut self.counters.monitors_by_status, m.status, n);
        self.counters
            .monitors_by_kind_condition
            .adjust(m.kind, m.condition, n);
        self.budget.usage.adjust(
            self.budget.mask(m.kind, m.current_class),
            n * m.leases() as isize,
        );
        if let Some(t) = m.next_due {
            bucket.deadlines.adjust(t, n);
            self.monitor_index
                .update((m.kind, m.current_class), t, i, n > 0);
            self.deadline(t, n);
        }
    }
    pub fn active(&self) -> impl ExactSizeIterator<Item = Entity> + '_ {
        self.active.iter().copied()
    }
    pub fn committed_now(&self) -> Timestamp {
        self.committed_now
    }
    pub fn apply_marker(&mut self, term: u64, index: u64) {
        self.term = term;
        self.index = index;
        self.publish();
    }
    fn put_monitor(&mut self, m: Monitor) {
        if m.in_flight.is_some() {
            self.active.insert(Entity::Monitor(m.id));
        } else if !self.active.is_empty() {
            self.active.remove(&Entity::Monitor(m.id));
        }
        let i = *self.ids.entry(m.id).or_insert(self.monitors.len());
        if let Some(old) = self.monitors.get(i).cloned() {
            self.save_monitor(i, &old);
            self.monitor_stats(i, &old, -1);
        }
        self.monitor_stats(i, &m, 1);
        if let Some(slot) = self.monitors.get_mut(i) {
            *slot = m;
        } else {
            self.monitors.push(m);
            self.definitions.push(None);
        }
    }
    fn job_stats(&mut self, j: &Job, n: isize, dispatch: bool) {
        if j.started_at.is_some() {
            if n > 0 {
                self.active.insert(Entity::Job(j.id));
            } else {
                self.active.remove(&Entity::Job(j.id));
            }
        }
        adjust(&mut self.counters.jobs_by_phase, j.phase(), n);
        if j.held_failure() {
            self.counters.held_failures = self.counters.held_failures.saturating_add_signed(n);
        }
        if matches!(
            j.state,
            JobState::Terminal {
                hold: RetentionHold::UntilTerminalAck,
                ..
            }
        ) {
            self.counters.held_terminals = self.counters.held_terminals.saturating_add_signed(n);
        }
        if j.unfinished() {
            self.budget
                .usage
                .adjust(self.budget.mask(j.work.kind, j.work.class), n);
        }
        if j.owns_key()
            && let Some(k) = &j.exclusive_key
        {
            if n > 0 {
                self.exclusive.insert(k.clone(), j.id);
            } else {
                self.exclusive.remove(k);
            }
        }
        if let JobState::Scheduled { due_at } = j.state {
            self.job_deadlines.adjust(due_at, n);
            self.deadline(due_at, n);
            if n < 0 {
                if dispatch && self.ready.peek() == Some(j.id) {
                    self.ready.pop();
                } else {
                    self.ready.remove(j.id);
                }
                self.job_wheel.remove(j.id);
            } else if due_at <= self.now {
                self.ready.push(j.work.kind, j.id);
            } else {
                self.job_wheel.arm(j.id, due_at);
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
                if let Some(mut j) = self.jobs.remove(id) {
                    self.job_stats(&j, -1, matches!(p.state, JobState::Running { .. }));
                    j.work.class = p.class;
                    j.state = p.state.clone();
                    j.last_attempt = p.attempt;
                    j.failures = p.failures;
                    j.started_at = p.started_at;
                    j.checkpoint = p.checkpoint.clone();
                    j.reclaim_order = p.reclaim_order;
                    self.job_stats(&j, 1, false);
                    if j.reclaim_order.is_some() {
                        self.reclaim.push(*id);
                    }
                    self.jobs.insert(*id, j);
                }
            }
            Change::Monitor(m) => self.put_monitor(m.clone()),
            Change::Definition(m, d) => {
                self.put_monitor(m.clone());
                if let Some(slot) = self
                    .ids
                    .get(&m.id)
                    .and_then(|i| self.definitions.get_mut(*i))
                {
                    *slot = Some(d.clone());
                }
            }
            Change::Advance(id, a) => {
                if let Some(mut m) = self.monitor(*id).cloned() {
                    a.apply(&mut m);
                    self.put_monitor(m);
                }
            }
            Change::Job(j) | Change::AcceptedJob(j, _) => {
                self.terms.insert(
                    j.id,
                    if let Change::AcceptedJob(_, t) = change {
                        *t
                    } else {
                        self.term
                    },
                );
                if let Some(old) = self.jobs.remove(&j.id) {
                    self.job_stats(&old, -1, matches!(j.state, JobState::Running { .. }));
                }
                self.job_stats(j, 1, false);
                if j.reclaim_order.is_some() {
                    self.reclaim.push(j.id);
                }
                self.identities.insert(j.key.clone(), j.id);
                self.jobs.insert(j.id, j.as_ref().clone());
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
                if let Some(j) = self.jobs.remove(id) {
                    self.job_stats(&j, -1, false);
                    if !self.requests.contains_key(id) {
                        self.terms.remove(id);
                        self.identities.remove(&j.key);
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
impl ShardState {
    pub fn due_group(
        &self,
        k: KindId,
        c: ClassId,
        now: Timestamp,
    ) -> impl Iterator<Item = &Monitor> {
        self.monitor_index
            .due((k, c), now)
            .filter_map(|i| self.monitors.get(i))
    }
}
