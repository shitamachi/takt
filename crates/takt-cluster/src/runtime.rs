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
    store: Storage<LocalDisk>,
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
            let delta = Arc::new(batch);
            let result = self
                .store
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
            self.probes.committed(&self.state, &self.store);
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
            store,
            state,
            term,
            probes,
            // Reserve frame/header headroom on small WALs. The writer still
            // checks the exact encoded length, including variable progress.
            batch_limit: (cfg.storage.segment_bytes.saturating_sub(128) / 256).clamp(1, 64)
                as usize,
        };
        // Cold start is the only time the hub has no in-memory lease index.
        let lost: Vec<_> = port
            .state
            .monitors()
            .filter(|m| m.in_flight.is_some())
            .map(|m| Entity::Monitor(m.id))
            .chain(
                port.state
                    .jobs()
                    .filter(|j| j.started_at.is_some())
                    .map(|j| Entity::Job(j.id)),
            )
            .collect();
        let retry_at = now();
        for chunk in lost.chunks(port.batch_limit) {
            // Recovery runs before the actor can pump snapshots. If a crash
            // interrupted compaction at the hard limit, make room here first.
            if port.store.snapshot_due() {
                loop {
                    match port.store.pump(&mut port.state)? {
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
        port.probes.committed(&port.state, &port.store);
        Ok(port)
    }
}
type Task = Box<dyn FnOnce(&mut Actor) + Send>;
#[derive(Clone)]
pub struct Engine {
    tx: mpsc::Sender<Task>,
    pub governor: Governor,
    pub probes: Probes,
}
impl Engine {
    pub async fn open(cfg: Config) -> Result<Self> {
        let governor = Governor::new(cfg.pools.clone())?;
        let probes = Probes::new(&governor);
        let (tx, rx) = mpsc::channel(1024);
        let (start, ready) = oneshot::channel();
        let engine = Self {
            tx,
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
                    .and_then(|rt| Ok((rt, LocalConsensus::open(&cfg, probes.clone())?)));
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
        let (tx, rx) = oneshot::channel();
        self.call(move |a| {
            a.stop(tx);
            Ok(())
        })
        .await?;
        rx.await.map_err(|_| Error::Closed)
    }
    pub async fn snapshot(&self) -> Result<LogPosition> {
        let (send, rx) = oneshot::channel();
        self.call(move |a| {
            if a.snapshot.is_some() {
                return Err(StorageError::Busy.into());
            }
            let pos = view::position(&a.port.state);
            if a.snap_start.is_none() {
                if pos.log_index == 0 || a.port.store.snapshot_index() == pos.log_index {
                    let _ = send.send(Ok(pos));
                    return Ok(());
                }
                a.port.store.start_snapshot(&mut a.port.state)?;
                a.snap_start = Some(Instant::now());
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
        if self.snap_start.is_none() && self.port.store.snapshot_due() {
            self.snap_start = Some(Instant::now());
        }
        match self.port.store.pump(&mut self.port.state) {
            Ok(SnapshotProgress::Idle) => return None,
            Ok(SnapshotProgress::Published(index)) => {
                if let Some(start) = self.snap_start.take() {
                    self.port.probes.snapshot("total", start.elapsed());
                    for (stage, time) in ["capture", "compress", "publish"]
                        .into_iter()
                        .zip(self.port.store.snapshot_timings())
                    {
                        self.port.probes.snapshot(stage, time);
                    }
                }
                self.port
                    .probes
                    .committed(&self.port.state, &self.port.store);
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
    fn schedule(&mut self) -> Result<Option<Instant>> {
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
            let wake = snap.into_iter().chain(schedule).min();
            gauges.tick(&self.port.probes, &self.port.state, &self.hub);
            tokio::select! {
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
        for id in self.hub.ids() {
            let _ = self.disconnect(id);
        }
    }
}
