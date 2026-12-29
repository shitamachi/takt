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
fn simple(w: &WorkerComplete) -> bool {
    use outcome::Kind as K;
    matches!(
        w.outcome.as_ref().and_then(|o| o.kind.as_ref()),
        Some(K::Completed(_) | K::Skipped(_) | K::PolicyResult(_) | K::Deferred(_))
    )
}
fn monitor_frame(m: &c::Monitor) -> EngineDispatch {
    EngineDispatch {
        entity_kind: EntityKind::Monitor as i32,
        entity_id: m.id.0.to_string(),
        monitor_window: m.next_window,
        monitor_revision: m.revision.0,
        payload_version: m.payload_version,
        payload: m.payload.to_vec(),
        checkpoint: m.checkpoint.as_ref().map(|v| v.data.to_vec()),
        ..Default::default()
    }
}
type Output = std::result::Result<EngineFrame, Status>;
const HEARTBEAT: u64 = 5000;
fn expiry() -> Instant {
    Instant::now() + Duration::from_millis(3 * HEARTBEAT)
}
struct Session {
    _stop: tokio::sync::oneshot::Sender<()>,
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
    sid: u64,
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
        let sid = *ids
            .range(last.saturating_add(1)..)
            .next()
            .or_else(|| ids.first())?;
        *last = sid;
        Some(sid)
    }
    fn remove_entity(&mut self, f: Flight) {
        if let Some(ids) = self.by_entity.get_mut(&f.entity) {
            ids.remove(&f.key.id);
            if ids.is_empty() {
                self.by_entity.remove(&f.entity);
            }
        }
        self.deadlines.remove(&(f.until, f.key.id));
    }
    fn pop(&mut self, id: u64) -> Option<Flight> {
        let f = self.owners.remove(&id)?;
        self.remove_entity(f);
        if let Some(s) = self.sessions.get_mut(&f.sid) {
            for k in &s.kinds {
                if let Some(count) = self.slots.get_mut(k) {
                    count.0 -= 1;
                }
            }
            s.active.remove(&id);
        }
        Some(f)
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
        for f in old.owners.values() {
            self.close_lease(f.key);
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
    fn credit(&mut self, sid: u64, delta: i64) {
        let h = &mut self.hub;
        let Some(s) = h.sessions.get_mut(&sid) else {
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
                    ids.remove(&sid);
                    if ids.is_empty() {
                        h.available.remove(name);
                        h.last.remove(name);
                    }
                }
            } else {
                h.available.entry(name.clone()).or_default().insert(sid);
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
    async fn register(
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
        if let Some(&old) = self.hub.workers.get(&r.worker_id) {
            self.disconnect(old).await?;
        }
        let sid = self.hub.next()?;
        let s = Session {
            _stop: stop,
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
            session_id: format!("{}-{sid}", self.port.term),
            shard_id: self.port.state.shard().0,
            term: self.port.term,
            heartbeat_interval_ms: HEARTBEAT,
        }))?;
        self.hub.workers.insert(s.worker.clone(), sid);
        self.hub.heartbeat.insert((s.until, sid));
        for k in &s.kinds {
            self.hub.slots.entry(k.clone()).or_default().1 += u64::from(s.max);
        }
        self.hub.capacity += u64::from(s.max);
        self.hub.sessions.insert(sid, s);
        self.credit(sid, r.max_credits.into());
        Ok(sid)
    }
    async fn timeout(&mut self, f: Flight) -> Result<()> {
        self.close_lease(f.key);
        if !f.retired {
            let outcome = c::Outcome::Retryable {
                until: None,
                reason: "deadline".into(),
            };
            self.port
                .command(Command::Complete {
                    entity: f.entity,
                    token: f.key.token,
                    outcome,
                })
                .await?;
            self.budget_changed();
        }
        Ok(())
    }
    pub(crate) async fn disconnect(&mut self, sid: u64) -> Result<()> {
        let Some(s) = self.hub.sessions.get_mut(&sid) else {
            return Ok(());
        };
        s.draining = true;
        self.credit(sid, 0);
        let s = self.hub.sessions.remove(&sid).ok_or(Error::Closed)?;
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
        self.hub.heartbeat.remove(&(s.until, sid));
        // Close every resource lease before the first disk barrier.
        for id in s.active {
            if let Some(f) = self.hub.pop(id) {
                self.close_lease(f.key);
                if !f.retired {
                    self.hub.interrupted.push_back(f);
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
                    for f in self.hub.interrupted.iter().take(n) {
                        match tx.stage(Command::Complete {
                            entity: f.entity,
                            token: f.key.token,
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
        let Some(f) = self.hub.owners.get(&id).copied() else {
            return Ok(());
        };
        if retire {
            self.hub.remove_entity(f);
            self.close_lease(f.key);
            if let Some(slot) = self.hub.owners.get_mut(&id) {
                slot.retired = true;
            }
        }
        if let Some(s) = self.hub.sessions.get(&f.sid)
            && s.send(E::Cancel(EngineCancel {
                lease_id: id,
                reason: "cancelled".into(),
            }))
            .is_err()
        {
            self.disconnect(f.sid).await?;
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
        while let Some(&(until, sid)) = self.hub.heartbeat.first()
            && until <= at
        {
            self.disconnect(sid).await?;
        }
        while let Some(&(until, id)) = self.hub.deadlines.first()
            && until <= at
        {
            let f = *self.hub.owners.get(&id).ok_or(Error::Closed)?;
            self.timeout(f).await?;
            self.cancel_one(id, true).await?;
        }
        Ok(())
    }
    async fn complete_batch(&mut self, sid: u64, batch: Vec<WorkerComplete>) -> Result<()> {
        use outcome::Kind as K;
        let mut seen = HashSet::new();
        let mut commits = Vec::with_capacity(batch.len());
        let mut tx = TxOverlay::new(&self.port.state, self.port.term, now())?;
        for w in batch {
            let id = w.lease_id;
            let f = *self.hub.owners.get(&id).ok_or(CoreError::StaleLease)?;
            if !seen.insert(id) || f.sid != sid || decode::token(w.fencing_token)? != f.key.token {
                return Err(CoreError::StaleLease.into());
            }
            let label = if f.retired {
                None
            } else {
                let o = w.outcome.ok_or(CoreError::Invalid)?;
                let label = match o.kind.as_ref().ok_or(CoreError::Invalid)? {
                    K::Completed(_) => "completed",
                    K::Skipped(_) => "skipped",
                    K::Retryable(_) => "retryable",
                    K::PermanentFailure(_) => "failed",
                    K::Yield(_) => "yield",
                    K::Deferred(_) => "deferred",
                    K::CompletionNext(_) => "completion_next",
                    K::PolicyResult(_) => "policy_result",
                    K::EmitBatch(page) => {
                        if self
                            .port
                            .raft
                            .as_ref()
                            .is_some_and(|r| r.shared.total() > 1)
                        {
                            for id in &page.ack_failure_job_ids {
                                if self.port.state.job(c::JobId(decode::uuid(id)?)).is_none() {
                                    return Err(Error::CrossShard);
                                }
                            }
                        }
                        for j in &page.children {
                            if let Some(raft) = &self.port.raft
                                && takt_proto::route::shard(
                                    &j.shard_key,
                                    &j.id,
                                    raft.shared.total(),
                                ) != self.port.state.shard().0
                            {
                                return Err(Error::CrossShard);
                            }
                            self.validate(j.execution.as_ref())?;
                        }
                        "emit_batch"
                    }
                };
                let outcome = decode::outcome(&mut tx, o)?;
                tx.stage(Command::Complete {
                    entity: f.entity,
                    token: f.key.token,
                    outcome,
                })?;
                Some(label)
            };
            commits.push((f, label, w.credit_replenish));
        }
        let pos = self.port.commit(tx.into_delta_batch()).await?;
        // Nothing fallible between the durability barrier and retiring the
        // entire batch. A closed output must not strand a committed suffix.
        for &(f, label, replenish) in &commits {
            self.close_lease(f.key);
            self.hub.pop(f.key.id);
            self.credit(sid, replenish.into());
            if let Some(label) = label {
                self.port
                    .probes
                    .completed(self.port.state.metric_kind(f.kind), label);
            }
        }
        self.budget_changed();
        let session = self.hub.sessions.get(&sid).ok_or(Error::Closed)?;
        for (f, label, _) in commits {
            if session
                .send(E::CompleteAck(EngineCompleteAck {
                    lease_id: f.key.id,
                    position: label.map(|_| pos),
                }))
                .is_err()
            {
                self.disconnect(sid).await?;
                return Err(Error::Closed);
            }
        }
        Ok(())
    }
    async fn receive(&mut self, sid: u64, frames: Vec<W>) -> Result<bool> {
        let mut frames = frames.into_iter().peekable();
        while let Some(p) = frames.next() {
            self.expire().await?;
            let s = self
                .hub
                .sessions
                .get_mut(&sid)
                .ok_or(CoreError::StaleLease)?;
            match p {
                W::Register(_) => return Err(CoreError::Invalid.into()),
                W::Heartbeat(_) => {
                    self.hub.heartbeat.remove(&(s.until, sid));
                    s.until = expiry();
                    self.hub.heartbeat.insert((s.until, sid));
                    s.send(E::HeartbeatAck(EngineHeartbeatAck {
                        server_time_ms: now().0,
                    }))?;
                }
                W::GrantCredits(g) => self.credit(sid, g.additional_credits.into()),
                W::Drain(_) => {
                    s.draining = true;
                    self.credit(sid, 0);
                }
                W::Complete(w) => {
                    let mut batch = vec![w];
                    if batch.first().is_some_and(simple) {
                        while batch.len() < self.port.batch_limit
                            && let Some(W::Complete(w)) =
                                frames.next_if(|p| matches!(p,W::Complete(w) if simple(w)))
                        {
                            batch.push(w);
                        }
                    }
                    self.complete_batch(sid, batch).await?;
                }
            }
        }
        Ok(self
            .hub
            .sessions
            .get(&sid)
            .is_some_and(|s| !s.draining || !s.active.is_empty()))
    }
    pub(crate) fn validate(&self, s: Option<&ExecutionSpec>) -> Result<()> {
        let resources: Vec<_> = s
            .ok_or(CoreError::Invalid)?
            .resources
            .iter()
            .map(|r| c::ResourceDemand {
                resource: r.resource.clone(),
                units: r.units,
                tokens: r.tokens,
                release_early: r.release_early,
            })
            .collect();
        self.gov.validate(&resources)?;
        if let Some(r) = &self.port.raft
            && r.shared.total() > 1
            && resources.len() > 1
        {
            r.shared
                .batch_owner(resources.iter().map(|d| d.resource.as_str()))
                .map_err(|_| GovError::Invalid)?;
        }
        Ok(())
    }
    pub(crate) async fn dispatch_batch(&mut self, time: Timestamp) -> Result<bool> {
        let state = &self.port.state;
        let job = state.next_job().and_then(|id| state.job(id));
        let monitor = state.next_monitor(time);
        self.hub.jobs_first = !self.hub.jobs_first;
        let mut d = EngineDispatch::default();
        let (entity, k, b, exec) =
            if let Some(j) = job.filter(|_| monitor.is_none() || self.hub.jobs_first) {
                d.entity_kind = EntityKind::Job as i32;
                d.entity_id = j.id.0.to_string();
                d.namespace = j.key.namespace.clone();
                d.payload_version = j.work.payload_version;
                d.payload = j.work.payload.to_vec();
                d.checkpoint = j.checkpoint.as_ref().map(|v| v.data.to_vec());
                (
                    Entity::Job(j.id),
                    j.work.kind,
                    Blocked::Jobs(j.work.kind),
                    j.work.exec_spec,
                )
            } else if let Some(m) = monitor {
                d = monitor_frame(m);
                (
                    Entity::Monitor(m.id),
                    m.kind,
                    Blocked::Group(m.kind, m.current_class),
                    m.exec_spec,
                )
            } else {
                return Ok(false);
            };
        d.kind = view::kind(state, k)?;
        let Some(sid) = self.hub.choose(&d.kind) else {
            self.block(b);
            self.hub.parked.entry(k).or_default().insert(b);
            return Ok(true);
        };
        let mut tx = TxOverlay::new(state, self.port.term, time)?;
        let token = match tx.stage(Command::Dispatch(entity)) {
            Ok(StageResult::Dispatched(t)) => t,
            Err(CoreError::Capacity) => {
                self.block(b);
                self.hub.budget.insert(b);
                return Ok(true);
            }
            _ => return Err(CoreError::Invalid.into()),
        };
        let spec = state.execution(exec).ok_or(CoreError::Missing)?;
        let until = Instant::now() + Duration::from_millis(spec.timeout_ms);
        d.deadline_ms = time.0.saturating_add(spec.timeout_ms);
        let id = self.hub.next()?;
        let key = LeaseKey { id, token };
        let remote = match &self.port.raft {
            Some(r) => r.reservations(&spec.resources)?,
            None => None,
        };
        let local = remote.as_ref().map(|plan| plan.local.as_slice());
        let reservation = match self
            .gov
            .reserve(key, until, local.unwrap_or(&spec.resources))
        {
            Err(GovError::Invalid) => {
                // Persisted work may refer to a removed or downsized pool.
                // Editing/removing the head or restarting re-evaluates this group.
                self.block(b);
                self.hub.invalid.insert(entity, b);
                return Ok(true);
            }
            other => other?,
        };
        if let Some(w) = reservation {
            self.block(b);
            let handle = self.waits.spawn(async move {
                w.wait().await;
                entity
            });
            self.hub.pending.insert(entity, (b, handle));
            return Ok(true);
        }
        let deadline = d.deadline_ms;
        let mut batch = vec![(
            Flight {
                entity,
                kind: k,
                key,
                sid,
                until,
                retired: false,
            },
            d,
        )];
        if remote.is_none()
            && spec.resources.is_empty()
            && let Blocked::Group(k, class) = b
        {
            let free = self.hub.sessions.get(&sid).map_or(0, |s| s.credit);
            for m in state
                .due_group(k, class, time)
                .take((free as usize).min(self.port.batch_limit))
                .skip(1)
            {
                if m.exec_spec != exec || Instant::now() >= until {
                    break;
                }
                let entity = Entity::Monitor(m.id);
                let Ok(StageResult::Dispatched(token)) = tx.stage(Command::Dispatch(entity)) else {
                    break;
                };
                let id = self.hub.next()?;
                let key = LeaseKey { id, token };
                if let Err(e) = self.gov.reserve(key, until, &[]) {
                    // The suffix is already staged. Discard the overlay and
                    // retry with a fresh deadline, never commit an unowned lease.
                    for (f, _) in batch {
                        self.gov.close(f.key);
                    }
                    return Err(e.into());
                }
                let mut d = monitor_frame(m);
                d.kind = view::kind(state, k)?;
                d.deadline_ms = time.0.saturating_add(spec.timeout_ms);
                batch.push((
                    Flight {
                        entity,
                        kind: k,
                        key,
                        sid,
                        until,
                        retired: false,
                    },
                    d,
                ));
            }
        }
        // Finish the overlay before pumping machine events. The delta
        // remains uncommitted until all required owners have confirmed.
        let delta = tx.into_delta_batch();
        if let Some(plan) = remote
            && let Some(r) = &mut self.port.raft
            && !r.prepare(&mut self.port.state, key, deadline, plan).await
        {
            self.close_lease(key);
            self.block(b);
            let handle = self.waits.spawn(async move {
                tokio::time::sleep(Duration::from_millis(30)).await;
                entity
            });
            self.hub.pending.insert(entity, (b, handle));
            return Ok(true);
        }
        if let Err(e) = self.port.commit(delta).await {
            for (f, _) in batch {
                self.close_lease(f.key);
            }
            return Err(e);
        }
        // Index the entire committed batch before attempting any send. A
        // broken stream can then interrupt even its unsent suffix.
        let width = batch.len();
        let session = self.hub.sessions.get_mut(&sid).ok_or(Error::Closed)?;
        for (f, d) in &mut batch {
            let id = f.key.id;
            d.lease_id = id;
            d.fencing_token = Some(view::token(f.key.token));
            self.hub.deadlines.insert((f.until, id));
            self.hub.by_entity.entry(f.entity).or_default().insert(id);
            self.hub.owners.insert(id, *f);
            session.active.insert(id);
        }
        for k in &session.kinds {
            if let Some(count) = self.hub.slots.get_mut(k) {
                count.0 += width as u64;
            }
        }
        self.credit(sid, -(width as i64));
        for (_, d) in batch {
            if self
                .hub
                .sessions
                .get(&sid)
                .ok_or(Error::Closed)?
                .send(E::Dispatch(d))
                .is_err()
            {
                self.disconnect(sid).await?;
                break;
            }
        }
        Ok(true)
    }
}
impl Engine {
    pub async fn session_stream(
        &self,
        mut input: impl Stream<Item = std::result::Result<WorkerFrame, Status>> + Send + Unpin + 'static,
    ) -> std::result::Result<ReceiverStream<Output>, Status> {
        let Some(W::Register(r)) = input.next().await.transpose()?.and_then(|f| f.payload) else {
            return Err(Status::invalid_argument("registration required"));
        };
        let (out, rx) = mpsc::channel((r.max_credits.min(4096) as usize) * 3 + 8);
        let engine = match &self.fleet {
            Some(groups) => groups
                .get(&r.shard_id.max(1))
                .ok_or_else(crate::cross_shard)?
                .clone(),
            None => self.clone(),
        };
        if let Some(c) = &engine.cluster
            && !c.serving()
        {
            return Err(c.redirect());
        }
        let (stop, mut closed) = tokio::sync::oneshot::channel();
        let sid = engine
            .mutate({
                let out = out.clone();
                move |a| Box::pin(a.register(r, out, stop))
            })
            .await?;
        let mut engine = engine;
        engine.owner = None;
        self.scope.background(async move {
            loop {
                let frame = tokio::select! {
                    _ = &mut closed => break,
                    _ = out.closed() => break,
                    v = input.next() => v,
                };
                let Some(Ok(WorkerFrame { payload: Some(p) })) = frame else {
                    break;
                };
                let mut frames = vec![p];
                // Drain only immediately ready frames. Never delay a single ACK
                // waiting for another worker message.
                let eof = std::future::poll_fn(|cx| {
                    use std::task::Poll;
                    while frames.len() < 64
                        && matches!(frames.last(),Some(W::Complete(w)) if simple(w))
                    {
                        match std::pin::Pin::new(&mut input).poll_next(cx) {
                            Poll::Ready(Some(Ok(WorkerFrame { payload: Some(p) }))) => {
                                frames.push(p)
                            }
                            Poll::Pending => break,
                            _ => return Poll::Ready(true),
                        }
                    }
                    Poll::Ready(false)
                })
                .await;
                match engine
                    .mutate(move |a| Box::pin(a.receive(sid, frames)))
                    .await
                {
                    Ok(true) if eof => break,
                    Ok(true) => (),
                    Ok(false) => break,
                    Err(e) => {
                        let _ = out.try_send(Err(e.into()));
                        break;
                    }
                }
            }
            let _ = engine.mutate(move |a| Box::pin(a.disconnect(sid))).await;
        });
        Ok(ReceiverStream::new(rx))
    }
}

#[cfg(test)]
mod tests;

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
