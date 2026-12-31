use super::{metrics::Probes, scope::Scope, *};
use futures_util::future::BoxFuture;
use openraft::async_runtime::watch::WatchReceiver;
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
use tokio_util::sync::{CancellationToken, DropGuard};

/// Settings shared by standalone and replicated nodes.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Config {
    pub data_dir: PathBuf,
    pub storage: takt_storage::Config,
    pub pools: BTreeMap<String, ResourcePoolPolicy>,
    pub dispatch: bool,
}

impl Config {
    /// Configure a private durable directory with default scheduling limits.
    pub fn new(data_dir: impl Into<PathBuf>) -> Self {
        Self {
            data_dir: data_dir.into(),
            ..Self::default()
        }
    }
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

/// Single-owner commit boundary. Implementations must apply a nonempty
/// batch only after its durability barrier and return its applied position.
pub trait ConsensusPort {
    fn state(&self) -> &ShardState;
    fn term(&self) -> u64;
    fn commit(
        &mut self,
        batch: c::CommittedDelta,
    ) -> impl Future<Output = Result<LogPosition>> + Send;
}

pub struct LocalConsensus {
    pub(crate) state: ShardState,
    pub(crate) term: u64,
    store: Option<Storage<LocalDisk>>,
    pub(crate) raft: Option<ha::RaftConsensus>,
    pub(crate) probes: Probes,
    pub(crate) batch_limit: usize,
    pub(crate) completion_bytes: usize,
}

impl ConsensusPort for LocalConsensus {
    fn state(&self) -> &ShardState {
        &self.state
    }

    fn term(&self) -> u64 {
        self.term
    }

    async fn commit(&mut self, batch: c::CommittedDelta) -> Result<LogPosition> {
        if batch.term() != self.term
            || batch.shard() != self.state.shard()
            || self.state.index().checked_add(1) != Some(batch.index())
        {
            return Err(CoreError::Conflict.into());
        }
        if !batch.is_empty() {
            if let Some(raft) = &mut self.raft {
                raft.commit(&mut self.state, batch).await?;
                return Ok(view::position(&self.state));
            }
            let store = self.store.as_mut().ok_or(Error::Closed)?;
            let delta = Arc::new(batch);
            let result = store.writer.append(delta.clone()).await;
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
    pub(crate) async fn transact(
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
            receipt.position = Some(self.commit(tx.into_delta_batch()).await?);
            if let StageResult::Revision(v) = r {
                receipt.revision = v.0;
            }
        }
        Ok(receipt)
    }

    pub(crate) async fn command(&mut self, cmd: Command) -> Result<MutationReceipt> {
        self.transact(|tx| Ok(tx.stage(cmd)?)).await
    }

    async fn open(cfg: &Config, probes: Probes) -> Result<Self> {
        let path = cfg.data_dir.clone();
        let storage = cfg.storage.clone();
        let (store, state) = tokio::task::spawn_blocking(move || {
            Storage::open(LocalDisk, &path, [1; 16], c::ShardId(1), storage)
        })
        .await
        .map_err(|_| Error::Closed)??;
        let term = state.term().checked_add(1).ok_or(CoreError::Invalid)?;
        let mut port = Self {
            store: Some(store),
            raft: None,
            state,
            term,
            probes,
            // Reserve frame/header headroom on small WALs. The writer still
            // checks the exact encoded length, including variable progress.
            completion_bytes: cfg.storage.segment_bytes.saturating_sub(128).min(512 << 10) as usize,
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
                        _ => tokio::time::sleep(Duration::from_millis(1)).await,
                    }
                }
            }
            port.transact(|tx| {
                for &entity in chunk {
                    tx.stage(Command::RecoverInFlight { entity, retry_at })?;
                }
                Ok(StageResult::Applied)
            })
            .await?;
        }
        port.probes
            .committed(&port.state, port.store.as_ref().ok_or(Error::Closed)?);
        Ok(port)
    }
}

type Inspection = Box<dyn FnOnce(&mut Actor) + Send>;
type Mutation = Box<dyn for<'a> FnOnce(&'a mut Actor) -> BoxFuture<'a, ()> + Send>;

type Reply<T> = oneshot::Sender<Result<T>>;

pub(crate) enum ActorCmd {
    Register {
        registration: WorkerRegister,
        output: mpsc::Sender<hub::Output>,
        stop: oneshot::Sender<()>,
        reply: Reply<u64>,
    },
    Frames {
        session_id: u64,
        frames: Vec<worker_frame::Payload>,
        reply: Reply<bool>,
    },
    Disconnect {
        session_id: u64,
        reply: Reply<()>,
    },
    Inspect(Inspection),
    Mutate(Mutation),
    Drain(Reply<()>),
}

#[derive(Clone)]
pub struct Engine {
    pub(crate) fleet: Option<Arc<ha::Fleet>>,
    tx: mpsc::Sender<ActorCmd>,
    pub(crate) scope: Scope,
    pub(crate) owner: Option<Arc<DropGuard>>,
    pub governor: Governor,
    pub(crate) cluster: Option<Arc<ha::Cluster>>,
    pub probes: Probes,
}

impl std::fmt::Debug for Engine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Engine")
            .field("shards", &self.total())
            .field("ready", &self.probes.is_ready())
            .finish_non_exhaustive()
    }
}

impl Engine {
    pub async fn open(cfg: Config) -> Result<Self> {
        let scope = Scope::default();
        let guard = scope.cancel.clone().drop_guard();
        let (governor, expiry) = Governor::supervised(cfg.pools.clone())?;
        let probes = Probes::new(&governor, false);
        scope.background(expiry);
        let mut engine = Self::start(cfg, None, governor, probes, scope).await?;
        engine.owner = Some(Arc::new(guard));
        Ok(engine)
    }

    pub(crate) async fn start(
        cfg: Config,
        replica: Option<(ShardState, ha::RaftConsensus)>,
        governor: Governor,
        probes: Probes,
        scope: Scope,
    ) -> Result<Self> {
        if replica.is_none() {
            probes.configure(cfg.storage.max_wal_bytes);
        }
        let (tx, rx) = mpsc::channel(1024);

        let engine = Self {
            fleet: None,
            owner: None,
            scope: scope.clone(),
            tx,
            cluster: replica.as_ref().map(|(_, r)| r.shared.clone()),
            governor: governor.clone(),
            probes: probes.clone(),
        };
        let port = if let Some((state, raft)) = replica {
            LocalConsensus {
                state,
                raft: Some(raft),
                term: 0,
                store: None,
                probes: probes.clone(),
                batch_limit: 64,
                completion_bytes: 512 << 10,
            }
        } else {
            LocalConsensus::open(&cfg, probes.clone()).await?
        };
        let budget_names = if cfg.storage.admission.0.is_empty() {
            (0..port.state.budget().groups.len())
                .map(|n| n.to_string())
                .collect()
        } else {
            cfg.storage.admission.0.into_keys().collect()
        };
        let mut actor = Actor {
            budget_names,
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
        let tasks = scope.tasks.clone();
        tasks.spawn(async move {
            actor.run(rx, &scope.cancel).await;
            if !scope.cancel.is_cancelled() && actor.stopping.is_none() {
                scope.fail();
            }
            actor.waits.shutdown().await;
            if let Some(raft) = actor.port.raft.take() {
                // Snapshot encoders can be waiting in blocking_recv. Release
                // their replies before scheduling any teardown on that pool.
                drop(raft.rx);
                if raft.shared.shutdown().await.is_err() {
                    scope.fail();
                }
            }
            let done = actor.stopping.take();
            // Standalone storage joins its dedicated snapshot and WAL threads on drop.
            if tokio::task::spawn_blocking(move || drop(actor))
                .await
                .is_err()
            {
                scope.fail();
            }
            if let Some(done) = done {
                let _ = done.send(());
            }
        });
        Ok(engine)
    }

    /// A task owned by this engine must never keep the external guard alive.
    pub(crate) fn background_handle(&self) -> Self {
        Self {
            owner: None,
            ..self.clone()
        }
    }

    pub(crate) async fn request<T>(&self, command: impl FnOnce(Reply<T>) -> ActorCmd) -> Result<T> {
        let (reply, result) = oneshot::channel();
        self.tx
            .send(command(reply))
            .await
            .map_err(|_| Error::Closed)?;
        result.await.map_err(|_| Error::Closed)?
    }

    pub(crate) async fn call<T: Send + 'static>(
        &self,
        inspect: impl FnOnce(&mut Actor) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        self.request(|reply| {
            ActorCmd::Inspect(Box::new(move |actor| {
                let _ = reply.send(inspect(actor));
            }))
        })
        .await
    }

    pub(crate) async fn mutate<T: Send + 'static>(
        &self,
        apply: impl for<'a> FnOnce(&'a mut Actor) -> BoxFuture<'a, Result<T>> + Send + 'static,
    ) -> Result<T> {
        self.request(|reply| {
            ActorCmd::Mutate(Box::new(move |actor| {
                Box::pin(async move {
                    let _ = reply.send(apply(actor).await);
                })
            }))
        })
        .await
    }

    /// Stop granting leases, allow existing streams to finish, then signal
    /// the caller. The caller sets the grace interval before forced shutdown.
    pub async fn drain(&self) -> Result<()> {
        self.scope.draining.cancel();
        if let Some(groups) = &self.fleet {
            let results =
                futures_util::future::join_all(groups.values().map(Self::drain_one)).await;
            return results.into_iter().collect();
        }
        self.drain_one().await
    }

    async fn drain_one(&self) -> Result<()> {
        self.request(ActorCmd::Drain).await
    }

    /// Cancel all replicas and wait for background work and disk writers.
    pub async fn shutdown(&self) -> Result<()> {
        self.scope.shutdown().await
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
    pub budget_names: Vec<String>,
    pub port: LocalConsensus,
    pub gov: Governor,
    pub hub: WorkerSessionHub,
    pub dispatch: bool,
    pub waits: JoinSet<Entity>,
    snapshot: Option<oneshot::Sender<Result<LogPosition>>>,
    snap_start: Option<Instant>,
    stopping: Option<oneshot::Sender<()>>,
    drain: Option<oneshot::Sender<Result<()>>>,
    pub quiescing: bool,
}

impl Actor {
    #[cfg(test)]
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
                tracing::error!(shard = self.port.state.shard().0, error = %e, "snapshot failed");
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

    async fn leadership(&mut self) -> Result<bool> {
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
                                .and_then(|m| m.in_flight().map(|f| f.started_token)),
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
                self.port
                    .transact(|tx| {
                        for command in lost {
                            tx.stage(command)?;
                        }
                        Ok(StageResult::Applied)
                    })
                    .await?;
            }
            if cluster.term() != Some(term) {
                return Ok(false);
            }
            cluster.served(term);
        }
        Ok(true)
    }

    async fn schedule(&mut self) -> Result<Option<Instant>> {
        if !self.leadership().await? {
            if let Some(done) = self.drain.take() {
                let _ = done.send(Ok(()));
            }
            return Ok(None);
        }
        self.expire().await?;
        let time = now().max(self.port.state.now());
        self.port.state.advance_clock(time);
        if self.hub.stats().1 == 0
            && let Some(done) = self.drain.take()
        {
            // All final acknowledgements are already in the outbound queues.
            // Drop senders so active and idle streams can drain them to EOF.
            self.fence_sessions();
            let _ = done.send(Ok(()));
        }
        let mut wake = self.hub.next_timer();
        if !self.quiescing && self.dispatch && self.hub.has_credit() {
            if self.dispatch_batch(time).await? {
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

    // Complete every accepted mutation even when its RPC caller goes away.
    // Worker traffic uses typed messages with no per-frame boxed future.
    async fn handle(&mut self, command: ActorCmd) {
        match command {
            ActorCmd::Register {
                registration,
                output,
                stop,
                reply,
            } => {
                // An abandoned reconnect must not evict a healthy session.
                if !output.is_closed() && !reply.is_closed() {
                    let _ = reply.send(self.register(registration, output, stop).await);
                }
            }
            ActorCmd::Frames {
                session_id,
                frames,
                reply,
            } => {
                let _ = reply.send(self.receive(session_id, frames).await);
            }
            ActorCmd::Disconnect { session_id, reply } => {
                let _ = reply.send(self.disconnect(session_id).await);
            }
            ActorCmd::Inspect(inspect) => inspect(self),
            ActorCmd::Mutate(mutate) => mutate(self).await,
            ActorCmd::Drain(done) if self.drain.is_some() => {
                let _ = done.send(Err(CoreError::Conflict.into()));
            }
            ActorCmd::Drain(done) => {
                self.quiescing = true;
                self.drain = Some(done);
            }
        }
    }

    async fn run(&mut self, mut rx: mpsc::Receiver<ActorCmd>, cancel: &CancellationToken) {
        let mut role = self.port.raft.as_ref().map(|raft| raft.shared.metrics());
        let mut gauges = metrics::ActorGauges::new(&self.port.probes, &self.budget_names);
        let mut retry = None;
        while self.port.probes.is_ready() && self.stopping.is_none() && !cancel.is_cancelled() {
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
                match self.schedule().await {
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
            let quorum = self
                .port
                .raft
                .as_ref()
                .and_then(|raft| raft.shared.quorum_deadline());
            let wake = snap.into_iter().chain(schedule).chain(quorum).min();
            gauges.tick(&self.port.probes, &self.port.state, &self.hub);
            tokio::select! {
                _ = cancel.cancelled() => break,
                result = async {
                    match &mut role {
                        Some(metrics) => metrics.changed().await,
                        None => std::future::pending().await,
                    }
                } => if result.is_err() { break; },
                Some(event) = async {
                    match &mut self.port.raft {
                        Some(raft) => raft.rx.recv().await,
                        None => std::future::pending().await,
                    }
                } => event.apply(&mut self.port.state),
                command = rx.recv() => match command {
                    Some(command) => self.handle(command).await,
                    None => break,
                },
                Some(result) = self.waits.join_next_with_id(), if !self.waits.is_empty() => {
                    // A cancelled join must still finish this turn. Disabling
                    // the branch on Err can strand a second, ready waiter.
                    match result {
                        Ok((id, entity)) => self.resume_waiter(id, entity),
                        Err(error) if error.is_cancelled() => {}
                        Err(_) => break,
                    }
                }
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
            let _ = self.disconnect(id).await;
        }
    }
}
