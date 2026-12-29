//! Only positions below the high water marks at cut creation can belong to
//! the cut. Reused slots (including previously vacant ones) use first-write undo.
use crate::*;
use rustc_hash::FxHashMap as Map;
use serde::{Deserialize, Serialize};

#[derive(Clone, Hash, PartialEq, Eq)]
enum Key {
    Topology,
    Kind(KindId, String),
    Class(ClassId, String),
    Execution(ExecutionSpecId),
    Policy(PolicyId),
    Quota(String),
    Job(JobId),
    Receipt(JobId),
}
#[derive(Default)]
struct Slots {
    keys: Vec<Option<Key>>,
    positions: Map<Key, usize>,
    free: Vec<usize>,
}
#[derive(Default)]
pub(crate) struct Catalog([Slots; 6]);
#[derive(Clone, Serialize, Deserialize)]
pub struct CutHeader {
    pub shard: ShardId,
    pub term: u64,
    pub index: u64,
    pub now: Timestamp,
    pub monitors: usize,
    pub records: usize,
    pub budget: BudgetConfig,
}
pub struct SnapshotCut {
    lengths: [usize; 6],
    section: usize,
    cursor: usize,
    undo: Map<(usize, usize), Option<Change>>,
}
#[derive(Serialize, Deserialize)]
pub struct SnapshotChunk(Vec<Change>);
impl SnapshotChunk {
    pub fn len(&self) -> usize {
        self.0.len()
    }
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}
impl SnapshotCut {
    fn pending(&self, s: usize, i: usize) -> bool {
        (s, i) >= (self.section, self.cursor)
            && self.lengths.get(s).is_some_and(|n| i < *n)
            && !self.undo.contains_key(&(s, i))
    }
}
impl ShardState {
    pub fn begin_cut(&mut self) -> Result<CutHeader, CoreError> {
        if self.cut.is_some() {
            return Err(CoreError::Conflict);
        }
        let lengths = std::array::from_fn(|s| {
            if s == 3 {
                self.monitors.len()
            } else {
                self.catalog.0.get(s).map_or(0, |a| a.keys.len())
            }
        });
        self.cut = Some(SnapshotCut {
            lengths,
            section: 0,
            cursor: 0,
            undo: Map::default(),
        });
        Ok(CutHeader {
            shard: self.shard,
            term: self.term,
            index: self.index,
            now: self.now,
            monitors: self.monitors.len(),
            records: self.monitors.len()
                + self
                    .catalog
                    .0
                    .iter()
                    .map(|s| s.positions.len())
                    .sum::<usize>(),
            budget: self.budget.config.clone(),
        })
    }
    pub fn abort_cut(&mut self) {
        self.cut = None;
    }
    fn record(&self, s: usize, i: usize) -> Option<Change> {
        if s == 3 {
            return self.monitors.get(i).map(|m| self.monitor_record(i, m));
        }
        Some(match self.catalog.0.get(s)?.keys.get(i)?.as_ref()? {
            Key::Kind(id, v) => Change::Kind(*id, v.clone()),
            Key::Topology => Change::Topology(self.topology.clone()?),
            Key::Class(id, v) => Change::Class(*id, v.clone()),
            Key::Execution(id) => Change::Execution(*id, self.specs.get(id.0 as usize)?.clone()),
            Key::Policy(id) => Change::Policy(*id, self.policies.get(id)?.clone()),
            Key::Quota(k) => Change::Quota(k.clone(), self.quotas.get(k)?.clone()),
            Key::Job(id) => {
                Change::AcceptedJob(Box::new(self.job(*id)?.clone()), self.accepted_term(*id))
            }
            Key::Receipt(id) => Change::AcceptedReceipt(
                *id,
                Box::new(self.receipt(*id)?.clone()),
                self.accepted_term(*id),
            ),
        })
    }
    fn monitor_record(&self, i: usize, m: &Monitor) -> Change {
        match self.definitions.get(i).and_then(Option::as_ref) {
            Some(d) => Change::Definition(m.clone(), d.clone()),
            None => Change::Monitor(m.clone()),
        }
    }
    pub(crate) fn save_monitor(&mut self, i: usize, m: &Monitor) {
        if self.cut.as_ref().is_some_and(|c| c.pending(3, i)) {
            let record = self.monitor_record(i, m);
            if let Some(c) = &mut self.cut {
                c.undo.insert((3, i), Some(record));
            }
        }
    }
    pub(crate) fn track(&mut self, c: &Change) {
        let (s, key) = match c {
            Change::Topology(_) => (0, Key::Topology),
            Change::Definition(..) | Change::Monitor(_) | Change::Advance(..) => return,
            Change::Kind(id, v) => (0, Key::Kind(*id, v.clone())),
            Change::Class(id, v) => (0, Key::Class(*id, v.clone())),
            Change::Execution(id, _) => (0, Key::Execution(*id)),
            Change::Policy(id, _) => (1, Key::Policy(*id)),
            Change::Quota(k, _) | Change::Charge(k, _) => (2, Key::Quota(k.clone())),
            Change::AcceptedJob(j, _) | Change::Job(j) => (4, Key::Job(j.id)),
            Change::Delete(id) | Change::UpdateJob(id, _) => (4, Key::Job(*id)),
            Change::AcceptedReceipt(id, ..) | Change::Receipt(id, _) | Change::Summary(id, _) => {
                (5, Key::Receipt(*id))
            }
        };
        let Some(a) = self.catalog.0.get(s) else {
            return;
        };
        let i = a
            .positions
            .get(&key)
            .copied()
            .or_else(|| a.free.last().copied())
            .unwrap_or(a.keys.len());
        if self.cut.as_ref().is_some_and(|cut| cut.pending(s, i)) {
            let old = self.record(s, i);
            if let Some(cut) = &mut self.cut {
                cut.undo.insert((s, i), old);
            }
        }
        let Some(a) = self.catalog.0.get_mut(s) else {
            return;
        };
        if matches!(c, Change::Delete(_)) {
            a.positions.remove(&key);
            if let Some(slot) = a.keys.get_mut(i) {
                *slot = None;
                a.free.push(i);
            }
        } else if a.positions.insert(key.clone(), i).is_none() {
            if let Some(slot) = a.keys.get_mut(i) {
                a.free.pop();
                *slot = Some(key);
            } else {
                a.keys.push(Some(key));
            }
        }
    }
    pub fn capture(&mut self, limit: usize) -> Option<SnapshotChunk> {
        let mut cut = self.cut.take()?;
        let mut out = Vec::with_capacity(limit.clamp(1, 4096));
        let mut left = limit.clamp(1, 4096);
        while let Some(&n) = cut.lengths.get(cut.section) {
            if cut.cursor >= n {
                cut.section += 1;
                cut.cursor = 0;
                continue;
            }
            if left == 0 {
                self.cut = Some(cut);
                return Some(SnapshotChunk(out));
            }
            let pos = (cut.section, cut.cursor);
            if let Some(c) = cut
                .undo
                .remove(&pos)
                .unwrap_or_else(|| self.record(pos.0, pos.1))
            {
                out.push(c);
            }
            cut.cursor += 1;
            left -= 1;
        }
        (!out.is_empty()).then_some(SnapshotChunk(out))
    }
}

pub struct Restore(ShardState);
impl Restore {
    pub fn new(header: CutHeader) -> Result<Self, CoreError> {
        let mut s = ShardState::new(header.shard, header.budget)?;
        s.term = header.term;
        s.index = header.index;
        s.now = header.now;
        s.committed_now = header.now;
        s.reserve_monitors(header.monitors.min(1_000_000));
        Ok(Self(s))
    }
    pub fn extend(&mut self, chunk: SnapshotChunk) {
        for c in chunk.0 {
            self.0.apply_change(&c);
        }
    }
    pub fn finish(mut self) -> ShardState {
        let mut ids = std::mem::take(&mut self.0.reclaim.0);
        ids.make_contiguous()
            .sort_unstable_by_key(|id| self.0.job(*id).and_then(|j| j.reclaim_order));
        self.0.reclaim = ReclaimQueue(ids);
        self.0.publish();
        self.0
    }
}

// Iterate slots including holes. A caller can bound the work of a selective
// query even when almost every entry has been reclaimed. No cut is opened.
impl ShardState {
    pub fn monitor_slots(&self, start: usize) -> impl ExactSizeIterator<Item = &Monitor> {
        self.monitors.get(start..).unwrap_or_default().iter()
    }
    fn slots(&self, section: usize, start: usize) -> &[Option<Key>] {
        self.catalog
            .0
            .get(section)
            .and_then(|s| s.keys.get(start..))
            .unwrap_or_default()
    }
    pub fn job_slots(&self, start: usize) -> impl ExactSizeIterator<Item = Option<&Job>> {
        self.slots(4, start).iter().map(|key| match key {
            Some(Key::Job(id)) => self.job(*id),
            _ => None,
        })
    }
    pub fn receipt_slots(
        &self,
        start: usize,
    ) -> impl ExactSizeIterator<Item = Option<(JobId, &RequestReceipt)>> {
        self.slots(5, start).iter().map(|key| match key {
            Some(Key::Receipt(id)) => Some((*id, self.receipt(*id)?)),
            _ => None,
        })
    }
    pub fn quota_windows(&self) -> impl Iterator<Item = (&str, &QuotaWindow)> {
        self.slots(2, 0).iter().filter_map(|key| match key {
            Some(Key::Quota(name)) => self.quota(name).map(|q| (name.as_str(), q)),
            _ => None,
        })
    }
}
