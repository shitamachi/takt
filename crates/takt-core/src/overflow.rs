//! Indexed min-heap for deadlines beyond the four wheel levels. Cancellation
//! repairs one heap path and leaves no stale entries for later dispatch.
use crate::Timestamp;
use rustc_hash::FxHashMap;
use std::hash::Hash;

pub(crate) struct Overflow<K> {
    items: Vec<(Timestamp, K)>,
    positions: FxHashMap<K, usize>,
}
impl<K> Default for Overflow<K> {
    fn default() -> Self {
        Self {
            items: Vec::new(),
            positions: FxHashMap::default(),
        }
    }
}
impl<K: Copy + Ord + Hash> Overflow<K> {
    pub fn head(&self) -> Option<(Timestamp, K)> {
        self.items.first().copied()
    }
    pub fn insert(&mut self, value: (Timestamp, K)) {
        let i = self.items.len();
        self.items.push(value);
        self.positions.insert(value.1, i);
        self.repair(i);
    }
    pub fn remove(&mut self, key: K) {
        if let Some(i) = self.positions.remove(&key)
            && let Some(last) = self.items.pop()
            && let Some(slot) = self.items.get_mut(i)
        {
            *slot = last;
            self.positions.insert(last.1, i);
            self.repair(i);
        }
    }
    fn repair(&mut self, mut i: usize) {
        while let Some(&value) = self.items.get(i) {
            let parent = i.checked_sub(1).map(|n| n / 2);
            let left = i * 2 + 1;
            let next = if let Some(p) = parent
                && self.items.get(p).is_some_and(|v| *v > value)
            {
                p
            } else if let Some(l) = self.items.get(left) {
                if self
                    .items
                    .get(left + 1)
                    .is_some_and(|r| r < l && *r < value)
                {
                    left + 1
                } else if *l < value {
                    left
                } else {
                    break;
                }
            } else {
                break;
            };
            let Some(&other) = self.items.get(next) else {
                break;
            };
            if let Ok([a, b]) = self.items.get_disjoint_mut([i, next]) {
                std::mem::swap(a, b);
                self.positions.insert(value.1, next);
                self.positions.insert(other.1, i);
            }
            i = next;
        }
    }
}
