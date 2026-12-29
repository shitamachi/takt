use super::{metrics::Probes, *};
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use takt_core::{self as c, Command, Entity, ShardState, StageResult, Timestamp, TxOverlay};
use takt_governor::{Governor, ResourcePoolPolicy};
use takt_proto::view;
use takt_storage::{LocalDisk, SnapshotProgress, Storage};
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinSet,
    time::{Instant, sleep_until},
};
#[derive(Clone)]
pub struct Config {
    pub data_dir: PathBuf,
    pub storage: takt_storage::Config,
    pub pools: BTreeMap<String, ResourcePoolPolicy>,
    pub dispatch: bool,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            data_dir: ".data".into(),
            storage: Default::default(),
            pools: Default::default(),
            dispatch: true,
        }
    }
}
pub trait ConsensusPort {
    fn state(&self) -> &ShardState;
    fn term(&self) -> u64;
    fn commit(&mut self, batch: c::CommittedDelta) -> Result<LogPosition>;
}
pub struct LocalConsensus {
    pub(crate) state: ShardState,
    pub(crate) term: u64,
    store: Option<Storage<LocalDisk>>,
    pub(crate) raft: Option<ha::RaftConsensus>,
    pub(crate) probes: Probes,
    pub(crate) batch_limit: usize,
}
impl ConsensusPort for LocalConsensus {
    fn state(&self) -> &ShardState {
        &self.state
    }
    fn term(&self) -> u64 {
        self.term
    }
    fn commit(&mut self, batch: c::CommittedDelta) -> Result<LogPosition> {
        if batch.term() != self.term
            || batch.shard() != self.state.shard()
            || self.state.index().checked_add(1) != Some(batch.index())
        {
            return Err(CoreError::Conflict.into());
        }
        if !batch.is_empty() {
            if let Some(raft) = &mut self.raft {
                raft.commit(&mut self.state, batch)?;
                return Ok(view::position(&self.state));
            }
            let store = self.store.as_ref().ok_or(Error::Closed)?;
            let delta = Arc::new(batch);
            let result = store
                .writer
                .submit(delta.clone())
                .and_then(|ack| ack.wait());
            if let Err(e) = result {
                if e.requires_recovery() {
                    self.probes.ready(false);
                }
                return Err(e.into());
            }
            self.state.apply_batch(&delta);
            self.probes.committed(&self.state, store);
        }
        Ok(view::position(&self.state))
    }
}
pub fn now() -> Timestamp {
    Timestamp(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64,
    )
}
impl LocalConsensus {
    pub(crate) fn transact(
        &mut self,
        f: impl FnOnce(&mut TxOverlay<'_>) -> Result<StageResult>,
    ) -> Result<MutationReceipt> {
        let mut tx = TxOverlay::new(&self.state, self.term, now())?;
        let r = f(&mut tx)?;
        let mut receipt = MutationReceipt::default();
        if let StageResult::Duplicate(id) = r {
            let index = self
                .state
                .receipt(id)
                .map(|r| r.accepted_at_index)
                .or_else(|| self.state.job(id).map(|j| j.accepted_at_index))
                .ok_or(CoreError::Missing)?;
            receipt.position = Some(view::accepted(&self.state, id, index));
            receipt.duplicate = true;
        } else {
            receipt.position = Some(self.commit(tx.into_delta_batch())?);
            if let StageResult::Revision(v) = r {
                receipt.revision = v.0;
            }
        }
        Ok(receipt)
    }
    pub(crate) fn command(&mut self, cmd: Command) -> Result<MutationReceipt> {
        self.transact(|tx| Ok(tx.stage(cmd)?))
    }
    fn open(cfg: &Config, probes: Probes) -> Result<Self> {
        let (store, state) = Storage::open(
            LocalDisk,
            &cfg.data_dir,
            [1; 16],
            c::ShardId(1),
            cfg.storage.clone(),
        )?;
        let term = state.term().checked_add(1).ok_or(CoreError::Invalid)?;
        let mut port = Self {
            store: Some(store),
            raft: None,
            state,
            term,
            probes,
            // Reserve frame/header headroom on small WALs. The writer still
            // checks the exact encoded length, including variable progress.
            batch_limit: (cfg.storage.segment_bytes.saturating_sub(128) / 256).clamp(1, 64)
                as usize,
        };
        // Cold start is the only time the hub has no in-memory lease index.
        let lost: Vec<_> = port.state.active().collect();
        let retry_at = now();
        for chunk in lost.chunks(port.batch_limit) {
            // Recovery runs before the actor can pump snapshots. If a crash
            // interrupted compaction at the hard limit, make room here first.
            let store = port.store.as_mut().ok_or(Error::Closed)?;
            if store.snapshot_due() {
                loop {
                    match store.pump(&mut port.state)? {
                        SnapshotProgress::Idle | SnapshotProgress::Published(_) => break,
                        SnapshotProgress::Capturing => (),
                        _ => std::thread::sleep(Duration::from_millis(1)),
                    }
                }
            }
            port.transact(|tx| {
                for &entity in chunk {
                    tx.stage(Command::RecoverInFlight { entity, retry_at })?;
                }
                Ok(StageResult::Applied)
            })?;
        }
        port.probes
            .committed(&port.state, port.store.as_ref().ok_or(Error::Closed)?);
        Ok(port)
    }
}
type Task = Box<dyn FnOnce(&mut Actor) + Send>;
#[derive(Clone)]
pub struct Engine {
    pub(crate) fleet: Option<Arc<ha::Fleet>>,
    tx: mpsc::Sender<Task>,
    pub governor: Governor,
    pub(crate) cluster: Option<Arc<ha::Cluster>>,
    pub probes: Probes,
}
impl Engine {
    pub async fn open(cfg: Config) -> Result<Self> {
        let governor = Governor::new(cfg.pools.clone())?;
        let probes = Probes::new(&governor, false);
        Self::start(cfg, None, governor, probes).await
    }
    pub(crate) async fn start(
        cfg: Config,
        replica: Option<(ShardState, ha::RaftConsensus)>,
        governor: Governor,
        probes: Probes,
    ) -> Result<Self> {
        if replica.is_none() {
            probes.configure(cfg.storage.max_wal_bytes);
        }
        let (tx, rx) = mpsc::channel(1024);
        let (start, ready) = oneshot::channel();
        let engine = Self {
            fleet: None,
            tx,
            cluster: replica.as_ref().map(|(_, r)| r.shared.clone()),
            governor: governor.clone(),
            probes: probes.clone(),
        };
        std::thread::Builder::new()
            .name("takt-shard".into())
            .spawn(move || {
                let result = tokio::runtime::Builder::new_current_thread()
                    .enable_time()
                    .build()
                    .map_err(|_| Error::Closed)
                    .and_then(|rt| {
                        let port = if let Some((state, raft)) = replica {
                            LocalConsensus {
                                state,
                                raft: Some(raft),
                                term: 0,
                                store: None,
                                probes: probes.clone(),
                                batch_limit: 64,
                            }
                        } else {
                            LocalConsensus::open(&cfg, probes.clone())?
                        };
                        Ok((rt, port))
                    });
                let (rt, port) = match result {
                    Ok(v) => v,
                    Err(e) => {
                        let _ = start.send(Err(e));
                        return;
                    }
                };
                let mut a = Actor {
                    port,
                    gov: governor,
                    hub: WorkerSessionHub::default(),
                    dispatch: cfg.dispatch,
                    snapshot: None,
                    waits: JoinSet::new(),
                    stopping: None,
                    drain: None,
                    quiescing: false,
                    snap_start: None,
                };
                probes.ready(true);
                let _ = start.send(Ok(()));
                rt.block_on(a.run(rx));
                probes.ready(false);
                let done = a.stopping.take();
                drop(a);
                if let Some(done) = done {
                    let _ = done.send(());
                }
            })
            .map_err(|_| Error::Closed)?;
        ready.await.map_err(|_| Error::Closed)??;
        Ok(engine)
    }
    pub(crate) async fn call<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Actor) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(Box::new(move |a| {
                let _ = tx.send(f(a));
            }))
            .await
            .map_err(|_| Error::Closed)?;
        rx.await.map_err(|_| Error::Closed)?
    }
    /// Stop granting leases, allow existing streams to finish, then signal
    /// the caller. The caller sets the grace interval before forced shutdown.
    pub async fn drain(&self) -> Result<()> {
        if let Some(groups) = &self.fleet {
            let results =
                futures_util::future::join_all(groups.values().map(Self::drain_one)).await;
            return results.into_iter().collect();
        }
        self.drain_one().await
    }
    async fn drain_one(&self) -> Result<()> {
        let (send, done) = oneshot::channel();
        self.call(move |a| {
            if a.quiescing {
                return Err(CoreError::Conflict.into());
            }
            a.quiescing = true;
            a.drain = Some(send);
            Ok(())
        })
        .await?;
        done.await.map_err(|_| Error::Closed)
    }
    pub async fn shutdown(&self) -> Result<()> {
        if let Some(groups) = &self.fleet {
            let results =
                futures_util::future::join_all(groups.values().map(Self::shutdown_one)).await;
            return results.into_iter().collect();
        }
        self.shutdown_one().await
    }
    async fn shutdown_one(&self) -> Result<()> {
        if let Some(c) = &self.cluster {
            c.shutdown().await;
        }
        let (tx, rx) = oneshot::channel();
        self.call(move |a| {
            a.stop(tx);
            Ok(())
        })
        .await?;
        rx.await.map_err(|_| Error::Closed)
    }
    pub async fn snapshot(&self) -> Result<LogPosition> {
        if let Some(c) = &self.cluster {
            return c.snapshot().await;
        }
        let (send, rx) = oneshot::channel();
        self.call(move |a| {
            if a.snapshot.is_some() {
                return Err(StorageError::Busy.into());
            }
            let pos = view::position(&a.port.state);
            let store = a.port.store.as_mut().ok_or(Error::Closed)?;
            if a.snap_start.is_none() {
                if pos.log_index == 0 || store.snapshot_index() == pos.log_index {
                    let _ = send.send(Ok(pos));
                    return Ok(());
                }
                store.start_snapshot(&mut a.port.state)?;
                a.snap_start = Some(Instant::now());
                a.port.probes.snapshot_running(true);
            }
            a.snapshot = Some(send);
            Ok(())
        })
        .await?;
        rx.await.map_err(|_| Error::Closed)?
    }
}
pub(crate) struct Actor {
    pub port: LocalConsensus,
    pub gov: Governor,
    pub hub: WorkerSessionHub,
    pub dispatch: bool,
    pub waits: JoinSet<Entity>,
    snapshot: Option<oneshot::Sender<Result<LogPosition>>>,
    snap_start: Option<Instant>,
    stopping: Option<oneshot::Sender<()>>,
    drain: Option<oneshot::Sender<()>>,
    pub quiescing: bool,
}
impl Actor {
    pub(crate) fn stop(&mut self, done: oneshot::Sender<()>) {
        self.stopping = Some(done);
    }
    fn pump(&mut self) -> Option<Instant> {
        let store = self.port.store.as_mut()?;
        if self.snap_start.is_none() && store.snapshot_due() {
            self.snap_start = Some(Instant::now());
            self.port.probes.snapshot_running(true);
        }
        match store.pump(&mut self.port.state) {
            Ok(SnapshotProgress::Idle) => return None,
            Ok(SnapshotProgress::Published(index)) => {
                self.port.probes.snapshot_running(false);
                if let Some(start) = self.snap_start.take() {
                    self.port.probes.snapshot("total", start.elapsed());
                    for (stage, time) in ["capture", "compress", "publish"]
                        .into_iter()
                        .zip(store.snapshot_timings())
                    {
                        self.port.probes.snapshot(stage, time);
                    }
                }
                self.port.probes.committed(&self.port.state, store);
                if let Some(tx) = self.snapshot.take() {
                    let _ = tx.send(Ok(LogPosition {
                        log_index: index,
                        ..view::position(&self.port.state)
                    }));
                }
            }
            Ok(SnapshotProgress::Capturing) => return Some(Instant::now()),
            Ok(_) => return Some(Instant::now() + Duration::from_millis(1)),
            Err(e) => {
                self.port.probes.snapshot_running(false);
                self.port.probes.snapshot_error();
                self.snap_start = None;
                if let Some(tx) = self.snapshot.take() {
                    let _ = tx.send(Err(e.into()));
                }
                if e.requires_recovery() {
                    self.port.probes.ready(false);
                }
            }
        }
        None
    }
    fn leadership(&mut self) -> Result<bool> {
        let Some(raft) = &self.port.raft else {
            return Ok(true);
        };
        let cluster = raft.shared.clone();
        let term = cluster.term();
        if term.unwrap_or_default() != self.port.term {
            cluster.served(0);
            self.fence_sessions();
            self.port.term = term.unwrap_or_default();
        }
        let Some(term) = term else { return Ok(false) };
        if !cluster.serving() {
            if self.port.state.term() != term || !cluster.caught_up(self.port.state.index()) {
                return Ok(false);
            }
            // Only the initial blank's applied prefix is eligible. No new
            // attempts are admitted until every inherited lease is resolved.
            let retry_at = now();
            loop {
                let state = &self.port.state;
                let lost = state
                    .active()
                    .take(64)
                    .map(|entity| {
                        // A brief quorum loss can disconnect every stream without
                        // changing the term. Consume these exact tokens just like
                        // an ordinary disconnect, never weaken RecoverInFlight.
                        let token = match entity {
                            Entity::Job(id) => state.job(id).and_then(|j| match j.state {
                                c::JobState::Running { started_token, .. }
                                | c::JobState::Cancelling { started_token, .. } => {
                                    Some(started_token)
                                }
                                _ => None,
                            }),
                            Entity::Monitor(id) => state
                                .monitor(id)
                                .and_then(|m| m.in_flight.as_ref().map(|f| f.started_token)),
                        };
                        match token {
                            Some(token) if token.term == term => Command::Complete {
                                entity,
                                token,
                                outcome: c::Outcome::Deferred(retry_at),
                            },
                            _ => Command::RecoverInFlight { entity, retry_at },
                        }
                    })
                    .collect::<Vec<_>>();
                if lost.is_empty() {
                    break;
                }
                self.port.transact(|tx| {
                    for command in lost {
                        tx.stage(command)?;
                    }
                    Ok(StageResult::Applied)
                })?;
            }
            if cluster.term() != Some(term) {
                return Ok(false);
            }
            cluster.served(term);
        }
        Ok(true)
    }
    fn schedule(&mut self) -> Result<Option<Instant>> {
        if !self.leadership()? {
            if let Some(done) = self.drain.take() {
                let _ = done.send(());
            }
            return Ok(None);
        }
        self.expire()?;
        let time = now().max(self.port.state.now());
        self.port.state.advance_clock(time);
        if self.hub.stats().1 == 0
            && let Some(done) = self.drain.take()
        {
            let _ = done.send(());
        }
        let mut wake = self.hub.next_timer();
        if !self.quiescing && self.dispatch && self.hub.has_credit() {
            if self.dispatch_batch(time)? {
                return Ok(Some(Instant::now()));
            }
            if let Some(t) = self.port.state.next_wake_at() {
                let deadline = Instant::now()
                    + Duration::from_millis(t.0.saturating_sub(time.0).min(86_400_000));
                wake = Some(wake.map_or(deadline, |w| w.min(deadline)));
            }
        }
        Ok(wake)
    }
    async fn run(&mut self, mut rx: mpsc::Receiver<Task>) {
        let mut gauges = metrics::ActorGauges::new(&self.port.probes, &self.port.state);
        let mut retry = None;
        while self.port.probes.is_ready() && self.stopping.is_none() {
            let snap = self.pump();
            if !self.port.probes.is_ready() {
                break;
            }
            // Keep serving the mailbox and pumping snapshot chunks while the
            // writer is full. An expired deadline must not cause a busy loop.
            let schedule = if retry.is_some_and(|t| Instant::now() < t) {
                retry
            } else {
                retry = None;
                match self.schedule() {
                    Ok(next) => next,
                    Err(_) if !self.port.probes.is_ready() => break,
                    Err(e) => {
                        let delay = match e {
                            Error::Governor(GovError::Fenced) => 1,
                            Error::Storage(e) if e.retryable() => 5,
                            _ => 100,
                        };
                        retry = Some(Instant::now() + Duration::from_millis(delay));
                        retry
                    }
                }
            };
            let role_timer = self
                .port
                .raft
                .as_ref()
                .map(|_| Instant::now() + Duration::from_millis(20));
            let wake = snap.into_iter().chain(schedule).chain(role_timer).min();
            gauges.tick(&self.port.probes, &self.port.state, &self.hub);
            tokio::select! {
                Some(event) = async {
                    if let Some(raft)=&mut self.port.raft {raft.rx.recv().await} else {std::future::pending().await}
                } =>event.apply(&mut self.port.state),
                task = rx.recv() => if let Some(f) = task { f(self) } else { break },
                result = self.waits.join_next(), if !self.waits.is_empty() => {
                    if let Some(Ok(entity))=result{self.wake_entity(entity);}
                },
                _ = async {
                    match wake {
                        Some(t) if t <= Instant::now() => tokio::task::yield_now().await,
                        Some(t) => sleep_until(t).await,
                        None => std::future::pending::<()>().await,
                    }
                } => {}
            }
        }
        self.port.probes.ready(false);
        if self.port.raft.is_some() {
            self.fence_sessions();
            return;
        }
        for id in self.hub.ids() {
            let _ = self.disconnect(id);
        }
    }
}
