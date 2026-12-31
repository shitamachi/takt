//! Actor-local session, credit and lease indexes.
mod dispatch;
mod stream;

use super::{
    runtime::{Actor, ConsensusPort, now},
    *,
};
use engine_frame::Payload as E;
use std::{
    collections::{BTreeSet, HashMap, HashSet, VecDeque},
    time::Duration,
};
use takt_core::{self as c, ClassId, Command, Entity, KindId, StageResult, Timestamp, TxOverlay};
use takt_governor::LeaseKey;
use takt_proto::{decode, view};
use tokio::{sync::mpsc, time::Instant};
use tokio_stream::{Stream, StreamExt, wrappers::ReceiverStream};
use worker_frame::Payload as W;

// Bound immediately available completions by both count and variable
// progress bytes. A single large checkpoint still goes to the writer alone.
fn batch_cost(w: &WorkerComplete) -> Option<usize> {
    use outcome::Kind as K;
    match w.outcome.as_ref()?.kind.as_ref()? {
        K::Completed(_) | K::Skipped(_) | K::PolicyResult(_) | K::Deferred(_) => Some(256),
        K::Yield(y) if y.checkpoint.len() <= 4096 => Some(512 + y.checkpoint.len()),
        _ => None,
    }
}

pub(crate) type Output = std::result::Result<EngineFrame, Status>;
const HEARTBEAT: u64 = 5000;
fn expiry() -> Instant {
    Instant::now() + Duration::from_millis(3 * HEARTBEAT)
}

struct Session {
    _stop: tokio::sync::oneshot::Sender<()>,
    // The actor must be able to signal replacement even if dispatches and
    // heartbeat replies have exhausted normal channel capacity.
    terminal: mpsc::OwnedPermit<Output>,
    worker: String,
    kinds: HashSet<String>,
    max: u32,
    credit: u32,
    active: HashSet<u64>,
    draining: bool,
    until: Instant,
    out: mpsc::Sender<Output>,
}

impl Session {
    fn send(&self, p: E) -> Result<()> {
        self.out
            .try_send(Ok(EngineFrame { payload: Some(p) }))
            .map_err(|_| Error::Closed)
    }
}

#[derive(Clone, Copy)]
struct Flight {
    session_id: u64,
    entity: Entity,
    kind: KindId,
    key: LeaseKey,
    until: Instant,
    retired: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Blocked {
    Jobs(KindId),
    Group(KindId, ClassId),
}

#[derive(Default)]
pub struct WorkerSessionHub {
    serial: u64,
    workers: HashMap<String, u64>,
    sessions: HashMap<u64, Session>,
    available: HashMap<String, BTreeSet<u64>>,
    last: HashMap<String, u64>,
    owners: HashMap<u64, Flight>,
    by_entity: HashMap<Entity, HashSet<u64>>,
    heartbeat: BTreeSet<(Instant, u64)>,
    deadlines: BTreeSet<(Instant, u64)>,
    parked: HashMap<KindId, HashSet<Blocked>>,
    pending: HashMap<Entity, (Blocked, tokio::task::AbortHandle)>,
    invalid: HashMap<Entity, Blocked>,
    interrupted: VecDeque<Flight>,
    budget: HashSet<Blocked>,
    credits: u64,
    capacity: u64,
    slots: HashMap<String, (u64, u64)>,
    jobs_first: bool,
}

impl WorkerSessionHub {
    pub(crate) fn ids(&self) -> Vec<u64> {
        self.sessions.keys().copied().collect()
    }

    pub(crate) fn slots(&self, kind: &str) -> (u64, u64) {
        self.slots.get(kind).copied().unwrap_or_default()
    }

    pub(crate) fn stats(&self) -> (usize, usize, u64) {
        (self.sessions.len(), self.owners.len(), self.capacity)
    }

    pub(crate) fn has_credit(&self) -> bool {
        self.credits > 0
    }

    pub(crate) fn next_timer(&self) -> Option<Instant> {
        self.heartbeat
            .first()
            .into_iter()
            .chain(self.deadlines.first())
            .map(|v| v.0)
            .min()
    }

    fn next(&mut self) -> Result<u64> {
        self.serial = self.serial.checked_add(1).ok_or(CoreError::Invalid)?;
        Ok(self.serial)
    }

    fn choose(&mut self, kind: &str) -> Option<u64> {
        let ids = self.available.get(kind)?;
        let last = self.last.entry(kind.to_owned()).or_default();
        let session_id = *ids
            .range(last.saturating_add(1)..)
            .next()
            .or_else(|| ids.first())?;
        *last = session_id;
        Some(session_id)
    }

    fn remove_entity(&mut self, flight: Flight) {
        if let Some(ids) = self.by_entity.get_mut(&flight.entity) {
            ids.remove(&flight.key.id);
            if ids.is_empty() {
                self.by_entity.remove(&flight.entity);
            }
        }
        self.deadlines.remove(&(flight.until, flight.key.id));
    }

    fn pop(&mut self, id: u64) -> Option<Flight> {
        let flight = self.owners.remove(&id)?;
        self.remove_entity(flight);
        if let Some(s) = self.sessions.get_mut(&flight.session_id) {
            for k in &s.kinds {
                if let Some(count) = self.slots.get_mut(k) {
                    count.0 -= 1;
                }
            }
            s.active.remove(&id);
        }
        Some(flight)
    }
}

impl Actor {
    fn close_lease(&mut self, key: LeaseKey) {
        self.gov.close(key);
        if let Some(r) = &mut self.port.raft {
            r.release_peers(key);
        }
    }

    pub(crate) fn fence_sessions(&mut self) {
        self.waits.abort_all();
        let mut old = std::mem::take(&mut self.hub);
        self.hub.serial = old.serial;
        for flight in old.owners.values() {
            self.close_lease(flight.key);
        }
        for (_, b) in old.invalid.drain() {
            self.unblock(b)
        }
        for (_, (b, _)) in old.pending.drain() {
            self.unblock(b)
        }
        for (_, groups) in old.parked.drain() {
            for b in groups {
                self.unblock(b)
            }
        }
        for b in old.budget.drain() {
            self.unblock(b)
        }
    }

    pub(crate) fn resume_waiter(&mut self, id: tokio::task::Id, entity: Entity) {
        // A queued result can outlive its subscription and an entirely new
        // wait for the same entity. Only its own generation may resume work.
        if self
            .hub
            .pending
            .get(&entity)
            .is_some_and(|(_, handle)| handle.id() == id)
            && let Some((blocked, _)) = self.hub.pending.remove(&entity)
        {
            self.unblock(blocked);
        }
    }

    pub(crate) fn wake_entity(&mut self, entity: Entity) {
        if let Some(b) = self.hub.invalid.remove(&entity) {
            self.unblock(b);
        }
        if let Some((b, handle)) = self.hub.pending.remove(&entity) {
            handle.abort();
            self.unblock(b);
        }
    }

    pub(crate) fn unblock(&mut self, b: Blocked) {
        match b {
            Blocked::Jobs(k) => self.port.state.resume_jobs(k),
            Blocked::Group(k, c) => self.port.state.block_group(k, c, Timestamp(0)),
        }
    }

    fn block(&mut self, b: Blocked) {
        match b {
            Blocked::Jobs(k) => self.port.state.suspend_jobs(k),
            Blocked::Group(k, c) => self.port.state.block_group(k, c, Timestamp(u64::MAX)),
        }
    }

    pub(crate) fn budget_changed(&mut self) {
        for b in std::mem::take(&mut self.hub.budget) {
            self.unblock(b);
        }
    }

    fn credit(&mut self, session_id: u64, delta: i64) {
        let h = &mut self.hub;
        let Some(s) = h.sessions.get_mut(&session_id) else {
            return;
        };
        let before = s.credit;
        s.credit = if s.draining {
            0
        } else {
            (i64::from(s.credit) + delta)
                .clamp(0, (i64::from(s.max) - s.active.len() as i64).max(0)) as u32
        };
        h.credits = h.credits - u64::from(before) + u64::from(s.credit);
        if (before == 0) == (s.credit == 0) {
            return;
        }
        let mut wake = Vec::new();
        for name in &s.kinds {
            if s.credit == 0 {
                if let Some(ids) = h.available.get_mut(name) {
                    ids.remove(&session_id);
                    if ids.is_empty() {
                        h.available.remove(name);
                        h.last.remove(name);
                    }
                }
            } else {
                h.available
                    .entry(name.clone())
                    .or_default()
                    .insert(session_id);
                if let Some(k) = self.port.state.kind(name)
                    && let Some(set) = h.parked.remove(&k)
                {
                    wake.extend(set);
                }
            }
        }
        for b in wake {
            self.unblock(b);
        }
    }

    pub(crate) async fn register(
        &mut self,
        r: WorkerRegister,
        out: mpsc::Sender<Output>,
        stop: tokio::sync::oneshot::Sender<()>,
    ) -> Result<u64> {
        if r.shard_id.max(1) != self.port.state.shard().0 {
            return Err(Error::CrossShard);
        }
        if self.quiescing || self.port.raft.as_ref().is_some_and(|r| !r.shared.serving()) {
            return Err(Error::Closed);
        }
        if !(1..=4096).contains(&r.max_credits)
            || !(1..=128).contains(&r.worker_id.len())
            || !(1..=256).contains(&r.kinds.len())
            || r.kinds.iter().any(|s| s.is_empty() || s.len() > 64)
        {
            return Err(CoreError::Invalid.into());
        }
        let terminal = out.clone().try_reserve_owned().map_err(|_| Error::Closed)?;
        if let Some(&old) = self.hub.workers.get(&r.worker_id) {
            let mut status = Status::already_exists("worker session replaced");
            // ALREADY_EXISTS alone can also mean a conflicting EmitBatch child.
            status.metadata_mut().insert_bin(
                "takt-superseded-bin",
                tonic::metadata::MetadataValue::from_bytes(&[]),
            );
            self.end_session(old, Some(status)).await?;
        }
        let session_id = self.hub.next()?;
        let s = Session {
            _stop: stop,
            terminal,
            worker: r.worker_id,
            kinds: r.kinds.into_iter().collect(),
            credit: 0,
            max: r.max_credits,
            active: HashSet::new(),
            draining: false,
            until: expiry(),
            out,
        };
        s.send(E::Registered(EngineRegistered {
            session_id: format!("{}-{session_id}", self.port.term),
            shard_id: self.port.state.shard().0,
            term: self.port.term,
            heartbeat_interval_ms: HEARTBEAT,
        }))?;
        self.hub.workers.insert(s.worker.clone(), session_id);
        self.hub.heartbeat.insert((s.until, session_id));
        for k in &s.kinds {
            self.hub.slots.entry(k.clone()).or_default().1 += u64::from(s.max);
        }
        self.hub.capacity += u64::from(s.max);
        self.hub.sessions.insert(session_id, s);
        self.credit(session_id, r.max_credits.into());
        Ok(session_id)
    }

    async fn timeout(&mut self, flight: Flight) -> Result<()> {
        self.close_lease(flight.key);
        if !flight.retired {
            let outcome = c::Outcome::Retryable {
                until: None,
                reason: "deadline".into(),
            };
            self.port
                .command(Command::Complete {
                    entity: flight.entity,
                    token: flight.key.token,
                    outcome,
                })
                .await?;
            self.budget_changed();
        }
        Ok(())
    }

    pub(crate) async fn disconnect(&mut self, session_id: u64) -> Result<()> {
        self.end_session(session_id, None).await
    }

    async fn end_session(&mut self, session_id: u64, reason: Option<Status>) -> Result<()> {
        let Some(s) = self.hub.sessions.get_mut(&session_id) else {
            return Ok(());
        };
        s.draining = true;
        self.credit(session_id, 0);
        let s = self.hub.sessions.remove(&session_id).ok_or(Error::Closed)?;
        if let Some(status) = reason {
            s.terminal.send(Err(status));
        }
        self.hub.workers.remove(&s.worker);
        for k in &s.kinds {
            if let Some(count) = self.hub.slots.get_mut(k) {
                count.0 -= s.active.len() as u64;
                count.1 -= u64::from(s.max);
                if count.1 == 0 {
                    self.hub.slots.remove(k);
                }
            }
        }
        self.hub.capacity -= u64::from(s.max);
        self.hub.heartbeat.remove(&(s.until, session_id));
        // Close every resource lease before the first disk barrier.
        for id in s.active {
            if let Some(flight) = self.hub.pop(id) {
                self.close_lease(flight.key);
                if !flight.retired {
                    self.hub.interrupted.push_back(flight);
                }
            }
        }
        self.flush_interrupted().await
    }

    // The stream is gone, but the durable leases still need a transition.
    // Retain the uncommitted suffix under WAL pressure for the next turn.
    async fn flush_interrupted(&mut self) -> Result<()> {
        let mut limit = self.port.batch_limit;
        while !self.hub.interrupted.is_empty() {
            let n = limit.min(self.hub.interrupted.len());
            let at = now();
            let result = self
                .port
                .transact(|tx| {
                    for flight in self.hub.interrupted.iter().take(n) {
                        match tx.stage(Command::Complete {
                            entity: flight.entity,
                            token: flight.key.token,
                            outcome: c::Outcome::Deferred(at),
                        }) {
                            // A control mutation may have retired this attempt during backoff.
                            Ok(_) | Err(CoreError::StaleLease) => (),
                            Err(e) => return Err(e.into()),
                        }
                    }
                    Ok(StageResult::Applied)
                })
                .await;
            if matches!(result, Err(Error::Storage(StorageError::TooLarge))) && n > 1 {
                limit = n / 2;
                continue;
            }
            result?;
            self.hub.interrupted.drain(..n);
            self.budget_changed();
        }
        Ok(())
    }

    async fn cancel_one(&mut self, id: u64, retire: bool) -> Result<()> {
        let Some(flight) = self.hub.owners.get(&id).copied() else {
            return Ok(());
        };
        if retire {
            self.hub.remove_entity(flight);
            self.close_lease(flight.key);
            if let Some(slot) = self.hub.owners.get_mut(&id) {
                slot.retired = true;
            }
        }
        if let Some(s) = self.hub.sessions.get(&flight.session_id)
            && s.send(E::Cancel(EngineCancel {
                lease_id: id,
                reason: "cancelled".into(),
            }))
            .is_err()
        {
            self.disconnect(flight.session_id).await?;
        }
        Ok(())
    }

    pub(crate) async fn cancel(&mut self, e: Entity, retire: bool) -> Result<()> {
        self.wake_entity(e);
        if let Some(ids) = self.hub.by_entity.get(&e).cloned() {
            for id in ids {
                self.cancel_one(id, retire).await?;
            }
        }
        self.budget_changed();
        Ok(())
    }

    pub(crate) async fn expire(&mut self) -> Result<()> {
        self.flush_interrupted().await?;
        let at = Instant::now();
        while let Some(&(until, session_id)) = self.hub.heartbeat.first()
            && until <= at
        {
            self.disconnect(session_id).await?;
        }
        while let Some(&(until, id)) = self.hub.deadlines.first()
            && until <= at
        {
            let flight = *self.hub.owners.get(&id).ok_or(Error::Closed)?;
            self.timeout(flight).await?;
            self.cancel_one(id, true).await?;
        }
        Ok(())
    }
}

impl WorkerSessionHub {
    pub(crate) fn roster(&self, shard: u32) -> Vec<crate::admin::Worker> {
        let now = Instant::now();
        self.sessions
            .values()
            .filter(|s| s.until > now)
            .map(|s| {
                let mut kinds: Vec<_> = s.kinds.iter().cloned().collect();
                kinds.sort();
                crate::admin::Worker {
                    shard,
                    id: s.worker.clone(),
                    kinds,
                    active: s.active.len(),
                    max_credits: s.max,
                    draining: s.draining,
                    heartbeat_ms: (3 * HEARTBEAT)
                        .saturating_sub(s.until.saturating_duration_since(now).as_millis() as u64),
                }
            })
            .collect()
    }
}

#[cfg(test)]
mod tests;
