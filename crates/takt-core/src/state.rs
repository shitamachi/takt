mod apply;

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
    pub round: MonitorRound,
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
            round: m.round.clone(),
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
        m.round = self.round.clone();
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

/// A borrowed, per-kind view of armed deadlines at one shard clock tick.
pub struct MonitorBacklog<'a> {
    pub kind: &'a str,
    pub conditions: [usize; 16],
    pub due: usize,
    immediate: usize,
    pub oldest_timed: Option<Timestamp>,
    now: Timestamp,
    deadlines: &'a Deadlines,
}

impl MonitorBacklog<'_> {
    /// Zero-time deadlines included in the total due count.
    pub fn immediate(&self) -> usize {
        self.immediate
    }

    /// Count dated deadlines whose age is at least `millis`. Immediate
    /// continuations have no wall-clock origin and cannot be aged.
    pub fn overdue_by(&self, millis: u64) -> usize {
        self.deadlines
            .through(Timestamp(self.now.0.saturating_sub(millis)))
            - self.immediate
    }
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

    /// All kind bindings in ascending ID order, including currently unused kinds.
    pub fn kind_names(&self) -> impl ExactSizeIterator<Item = &str> {
        self.kind_names.iter().map(String::as_str)
    }

    /// All class bindings in ascending ID order, starting with the default class.
    pub fn class_names(&self) -> impl ExactSizeIterator<Item = &str> {
        self.class_names.iter().map(String::as_str)
    }

    /// All execution specifications in ascending ID order.
    pub fn executions(&self) -> impl ExactSizeIterator<Item = &ExecutionSpec> {
        self.specs.iter().map(AsRef::as_ref)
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
        self.monitor_backlogs()
            .map(|b| (b.kind, b.conditions, b.due, b.oldest_timed))
    }

    pub fn monitor_backlogs(&self) -> impl Iterator<Item = MonitorBacklog<'_>> {
        self.monitor_counts.iter().map(|(k, b)| MonitorBacklog {
            kind: self.metric_kind(*k),
            conditions: b.counts,
            due: b.deadlines.through(self.now),
            immediate: b.deadlines.through(Timestamp(0)),
            oldest_timed: b.deadlines.first_positive().filter(|t| *t <= self.now),
            now: self.now,
            deadlines: &b.deadlines,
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
