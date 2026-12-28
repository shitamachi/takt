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
