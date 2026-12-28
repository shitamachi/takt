#![forbid(unsafe_code)]
//! Simulation primitives. Time jumps affect wall time only. The monotone
//! event clock orders equal-time events by insertion order.
use std::collections::BTreeMap;
use takt_core::Timestamp;
pub use takt_storage::SimDisk;
#[derive(Default)]
pub struct SimClock {
    pub tick: u64,
    pub wall: u64,
}
impl SimClock {
    pub fn jump(&mut self, delta: i64) {
        self.wall = self.wall.saturating_add_signed(delta);
    }
    pub fn advance(&mut self, ms: u64) {
        self.tick = self.tick.saturating_add(ms);
        self.wall = self.wall.saturating_add(ms);
    }
    pub fn now(&self) -> Timestamp {
        Timestamp(self.wall)
    }
}
pub struct Events<T> {
    serial: u64,
    queue: BTreeMap<(u64, u64), T>,
}
impl<T> Default for Events<T> {
    fn default() -> Self {
        Self {
            serial: 0,
            queue: BTreeMap::new(),
        }
    }
}
impl<T> Events<T> {
    pub fn schedule(&mut self, at: u64, event: T) {
        self.serial = self.serial.saturating_add(1);
        self.queue.insert((at, self.serial), event);
    }
    pub fn next(&mut self, clock: &mut SimClock) -> Option<T> {
        let ((at, _), e) = self.queue.pop_first()?;
        clock.advance(at.saturating_sub(clock.tick));
        Some(e)
    }
}

use rand::{Rng, SeedableRng, rngs::StdRng};
use std::collections::BTreeSet;
/// Virtual link ticks. Independent directed links have independent random
/// streams, so scheduling order on another link cannot change this trace.
pub struct SimNetwork {
    seed: u64,
    links: BTreeMap<(u64, u64), StdRng>,
    blocked: BTreeSet<(u64, u64)>,
    pub delay: u64,
    pub jitter: u64,
    pub loss_per_mille: u16,
    pub duplicates_per_mille: u16,
}
impl SimNetwork {
    pub fn new(seed: u64) -> Self {
        Self {
            seed,
            links: Default::default(),
            blocked: Default::default(),
            delay: 1,
            jitter: 5,
            loss_per_mille: 0,
            duplicates_per_mille: 0,
        }
    }
    pub fn cut(&mut self, from: u64, to: u64) {
        self.blocked.insert((from, to));
    }
    pub fn partition(&mut self, a: u64, b: u64) {
        self.cut(a, b);
        self.cut(b, a);
    }
    pub fn isolate(&mut self, id: u64, peers: impl IntoIterator<Item = u64>) {
        for p in peers {
            if p != id {
                self.partition(id, p)
            }
        }
    }
    pub fn heal(&mut self) {
        self.blocked.clear();
        self.loss_per_mille = 0;
        self.duplicates_per_mille = 0;
    }
    /// Schedule each copy independently. A later packet can arrive first.
    pub fn delays(&mut self, src: u64, dst: u64) -> Vec<u64> {
        if self.blocked.contains(&(src, dst)) {
            return Vec::new();
        }
        let r = self.links.entry((src, dst)).or_insert_with(|| {
            StdRng::seed_from_u64(self.seed ^ src.rotate_left(37) ^ dst.rotate_left(19))
        });
        if r.random_range(0..1000) < self.loss_per_mille {
            return Vec::new();
        }
        let copies = 1 + usize::from(r.random_range(0..1000) < self.duplicates_per_mille);
        (0..copies)
            .map(|_| self.delay.saturating_add(r.random_range(0..=self.jitter)))
            .collect()
    }
}
