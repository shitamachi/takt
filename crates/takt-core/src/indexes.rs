use crate::*;
use rustc_hash::FxHashMap as Map;
use std::{
    collections::{BTreeSet, VecDeque},
    hash::Hash,
};

type Group = (KindId, ClassId);
type Bucket = (u8, u8);

/// Sparse 10 ms hierarchical wheel. Each bucket retains the exact deadlines;
/// only bucket minima compete for wakeup, including the overflow priority queue.
/// Consequently a clock jump never iterates empty ticks.
pub struct TimingWheel<K> {
    now: Timestamp,
    overflow: crate::overflow::Overflow<K>,
    slots: Map<Bucket, BTreeSet<(Timestamp, K)>>,
    heads: BTreeSet<(Timestamp, K, Bucket)>,
    positions: Map<K, (Timestamp, Bucket)>,
}
impl<K> Default for TimingWheel<K> {
    fn default() -> Self {
        Self {
            now: Timestamp(0),
            overflow: Default::default(),
            slots: Map::default(),
            heads: BTreeSet::new(),
            positions: Map::default(),
        }
    }
}
impl<K: Copy + Ord + Hash> TimingWheel<K> {
    fn bucket(&self, t: Timestamp) -> Bucket {
        let tick = t.0 / 10;
        let delta = tick.saturating_sub(self.now.0 / 10);
        match delta {
            0..256 => (0, tick as u8),
            256..16384 => (1, ((tick >> 8) & 63) as u8),
            16384..1048576 => (2, ((tick >> 14) & 63) as u8),
            1048576..67108864 => (3, ((tick >> 20) & 63) as u8),
            _ => (4, 0),
        }
    }
    fn edit(&mut self, b: Bucket, item: (Timestamp, K), add: bool) {
        if b.0 == 4 {
            if let Some((t, k)) = self.overflow.head() {
                self.heads.remove(&(t, k, b));
            }
            if add {
                self.overflow.insert(item);
            } else {
                self.overflow.remove(item.1);
            }
            if let Some((t, k)) = self.overflow.head() {
                self.heads.insert((t, k, b));
            }
            return;
        }
        let q = self.slots.entry(b).or_default();
        if let Some(&(t, k)) = q.first() {
            self.heads.remove(&(t, k, b));
        }
        if add {
            q.insert(item);
        } else {
            q.remove(&item);
        }
        if let Some(&(t, k)) = q.first() {
            self.heads.insert((t, k, b));
        }
    }
    pub fn arm(&mut self, k: K, t: Timestamp) {
        self.remove(k);
        let b = self.bucket(t);
        self.positions.insert(k, (t, b));
        self.edit(b, (t, k), true);
    }
    pub fn remove(&mut self, k: K) {
        if let Some((t, b)) = self.positions.remove(&k) {
            self.edit(b, (t, k), false);
        }
    }
    pub fn next_wake_at(&self) -> Option<Timestamp> {
        self.heads.first().map(|v| v.0)
    }
    pub fn peek(&self, now: Timestamp) -> Option<K> {
        self.heads.first().filter(|v| v.0 <= now).map(|v| v.1)
    }
    pub fn pop_due(&mut self, now: Timestamp) -> Option<K> {
        self.now = self.now.max(now);
        let k = self.peek(self.now)?;
        self.remove(k);
        Some(k)
    }
}

#[derive(Default)]
struct GroupQueue {
    entries: BTreeSet<(Timestamp, usize)>,
    blocked_until: Option<Timestamp>,
}

#[derive(Default)]
pub struct MonitorIndex {
    groups: Map<Group, GroupQueue>,
    heads: TimingWheel<Group>,
}
impl MonitorIndex {
    fn refresh(&mut self, g: Group) {
        if let Some(q) = self.groups.get(&g)
            && let Some(&(t, _)) = q.entries.first()
        {
            self.heads.arm(g, t.max(q.blocked_until.unwrap_or(t)));
        } else {
            self.heads.remove(g);
        }
    }
    pub fn block(&mut self, g: Group, until: Timestamp) {
        self.groups.entry(g).or_default().blocked_until = Some(until);
        self.refresh(g);
    }
    pub fn update(&mut self, g: Group, t: Timestamp, index: usize, insert: bool) {
        let q = &mut self.groups.entry(g).or_default().entries;
        let old = q.first().copied();
        if insert {
            q.insert((t, index));
        } else {
            q.remove(&(t, index));
        }
        if q.first().copied() != old {
            self.refresh(g);
        }
    }
    pub fn next_wake_at(&self) -> Option<Timestamp> {
        self.heads.next_wake_at()
    }
    pub fn peek(&self, now: Timestamp) -> Option<usize> {
        self.groups
            .get(&self.heads.peek(now)?)?
            .entries
            .first()
            .map(|e| e.1)
    }
}

/// Keyed doubly linked list. Keys are stable even when the map grows.
struct Links<K> {
    ends: Option<(K, K)>,
    nodes: Map<K, (Option<K>, Option<K>)>,
}
impl<K> Default for Links<K> {
    fn default() -> Self {
        Self {
            ends: None,
            nodes: Map::default(),
        }
    }
}
impl<K: Copy + Eq + Hash> Links<K> {
    fn front(&self) -> Option<K> {
        self.ends.map(|p| p.0)
    }
    fn append(&mut self, k: K) {
        if self.nodes.contains_key(&k) {
            return;
        }
        let prev = self.ends.map(|p| p.1);
        if let Some(node) = prev.and_then(|id| self.nodes.get_mut(&id)) {
            node.1 = Some(k);
        }
        self.ends = Some((self.front().unwrap_or(k), k));
        self.nodes.insert(k, (prev, None));
    }
    fn remove(&mut self, k: K) {
        if let Some((prev, next)) = self.nodes.remove(&k)
            && let Some((first, last)) = self.ends
        {
            if let Some(n) = prev.and_then(|id| self.nodes.get_mut(&id)) {
                n.1 = next;
            }
            if let Some(n) = next.and_then(|id| self.nodes.get_mut(&id)) {
                n.0 = prev;
            }
            self.ends = if first == last {
                None
            } else {
                Some((
                    if first == k {
                        next.unwrap_or(last)
                    } else {
                        first
                    },
                    if last == k {
                        prev.unwrap_or(first)
                    } else {
                        last
                    },
                ))
            };
        }
    }
}
#[derive(Default)]
pub struct FairQueue {
    active: Links<KindId>,
    queues: Map<KindId, Links<JobId>>,
    owners: Map<JobId, KindId>,
    weights: Map<KindId, u16>,
    served: u16,
    suspended: rustc_hash::FxHashSet<KindId>,
}
impl FairQueue {
    pub fn suspend(&mut self, k: KindId) {
        self.suspended.insert(k);
        if self.active.front() == Some(k) {
            self.served = 0;
        }
        self.active.remove(k);
    }
    pub fn resume(&mut self, k: KindId) {
        if self.suspended.remove(&k) && self.queues.get(&k).is_some_and(|q| q.ends.is_some()) {
            self.active.append(k);
        }
    }
    pub fn weight(&mut self, k: KindId, w: u16) {
        self.weights.insert(k, w.max(1));
    }
    pub fn push(&mut self, k: KindId, j: JobId) {
        if self.owners.contains_key(&j) {
            return;
        }
        self.owners.insert(j, k);
        if !self.suspended.contains(&k) {
            self.active.append(k);
        }
        self.queues.entry(k).or_default().append(j);
    }
    pub fn remove(&mut self, j: JobId) {
        if let Some(k) = self.owners.remove(&j)
            && let Some(q) = self.queues.get_mut(&k)
        {
            q.remove(j);
            if q.ends.is_none() {
                if self.active.front() == Some(k) {
                    self.served = 0;
                }
                self.active.remove(k);
            }
        }
    }
    pub fn peek(&self) -> Option<JobId> {
        self.queues.get(&self.active.front()?)?.front()
    }
    pub fn pop(&mut self) -> Option<JobId> {
        let k = self.active.front()?;
        let j = self.peek()?;
        self.served = self.served.saturating_add(1);
        if self.served >= self.weights.get(&k).copied().unwrap_or(1) {
            self.served = 0;
            self.active.remove(k);
            self.active.append(k);
        }
        self.remove(j);
        Some(j)
    }
}

#[derive(Default)]
pub struct ReclaimQueue(pub(crate) VecDeque<JobId>);
impl ReclaimQueue {
    pub fn push(&mut self, j: JobId) {
        self.0.push_back(j);
    }
    pub fn pop(&mut self) -> Option<JobId> {
        self.0.pop_front()
    }
    pub fn peek(&self) -> Option<JobId> {
        self.0.front().copied()
    }
}
impl MonitorIndex {
    pub(crate) fn due(&self, g: Group, now: Timestamp) -> impl Iterator<Item = usize> + '_ {
        self.groups
            .get(&g)
            .filter(move |q| q.blocked_until.is_none_or(|t| t <= now))
            .into_iter()
            .flat_map(move |q| q.entries.range(..=(now, usize::MAX)).map(|v| v.1))
    }
}
impl MonitorIndex {
    pub(crate) fn advance(&mut self, now: Timestamp) {
        self.heads.now = now;
    }
}
