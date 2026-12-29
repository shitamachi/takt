//! The simulator drives the production OpenRaft core, storage callbacks and
//! state machine. Only transport, timers and the WAL filesystem are simulated.
use super::*;
use openraft::{
    BasicNode, EntryPayload, RaftLogReader, RaftNetworkFactory, RaftNetworkV2,
    async_runtime::watch::WatchReceiver,
    errors::{RPCError, ReplicationClosed, StreamingError, Unreachable},
    network::RPCOption,
    raft::{AppendEntriesRequest, AppendResult, SnapshotResponse, VoteRequest, VoteResponse},
};
use std::collections::BTreeMap;
use takt_sim::SimNetwork;
use takt_storage::raft::{Image, Proposal, TaktLogStore, TaktStateMachine, Types, Vote};
use tokio::sync::{Mutex, RwLock, mpsc};
type Raft = openraft::Raft<Types, TaktStateMachine>;
type Rpc<T> = Result<T, RPCError<Types>>;

// SimDisk and the network model their own delays. Snapshot files, in
// contrast, go through the host blocking pool and real filesystem syncs.
// Drive one paused runtime per lab. Host scheduling must not spend virtual
// retry time, and a stuck host operation must still fail the scenario.
#[derive(Clone, Default)]
struct Driver {
    snapshot_io: Arc<RwLock<()>>,
}

impl Driver {
    async fn drive<T>(&self, scenario: impl Future<Output = T>) -> T {
        tokio::select! {
            biased;
            () = self.tick() => unreachable!(),
            result = scenario => result,
        }
    }

    async fn tick(&self) {
        loop {
            // Stay runnable to prevent Tokio's automatic time jumps while a
            // real WAL thread is running independently of the executor.
            for _ in 0..32 {
                tokio::task::yield_now().await;
            }
            let start = std::time::Instant::now();
            while self.snapshot_io.try_write().is_err() {
                assert!(
                    start.elapsed() < Duration::from_secs(5),
                    "snapshot I/O stalled"
                );
                tokio::task::yield_now().await;
            }
            tokio::time::advance(Duration::from_millis(1)).await;
        }
    }
}

struct Fabric {
    links: SimNetwork,
    peers: BTreeMap<u64, Raft>,
    installed: u64,
}
#[derive(Clone)]
struct Transport {
    root: std::path::PathBuf,
    src: u64,
    driver: Driver,
    fabric: Arc<Mutex<Fabric>>,
}
struct Peer {
    dst: u64,
    net: Transport,
}
impl RaftNetworkFactory<Types> for Transport {
    type Network = Peer;
    async fn new_client(&mut self, dst: u64, _: &BasicNode) -> Peer {
        Peer {
            dst,
            net: self.clone(),
        }
    }
}
fn offline<T>(_: T) -> Unreachable<Types> {
    Unreachable::from_string("partition")
}
impl Peer {
    async fn link(&self, reverse: bool) -> Result<(Raft, bool), Unreachable<Types>> {
        let (from, to) = if reverse {
            (self.dst, self.net.src)
        } else {
            (self.net.src, self.dst)
        };
        let delays = self.net.fabric.lock().await.links.delays(from, to);
        for _ in 0..*delays.first().ok_or_else(|| offline(()))? {
            tokio::task::yield_now().await;
        }
        let target = self
            .net
            .fabric
            .lock()
            .await
            .peers
            .get(&self.dst)
            .cloned()
            .ok_or_else(|| offline(()))?;
        Ok((target, delays.len() > 1))
    }
}
impl RaftNetworkV2<Types> for Peer {
    type SnapshotData = Image;
    async fn append_entries(
        &mut self,
        r: AppendEntriesRequest<Types>,
        _: RPCOption,
    ) -> Rpc<AppendResult<Types>> {
        let (peer, twice) = self.link(false).await?;
        if twice {
            peer.append_entries(r.clone()).await.map_err(offline)?.ok();
        }
        let v = peer.append_entries(r).await.map_err(offline)?;
        self.link(true).await?;
        Ok(v)
    }
    async fn vote(&mut self, r: VoteRequest<Types>, _: RPCOption) -> Rpc<VoteResponse<Types>> {
        let v = self.link(false).await?.0.vote(r).await.map_err(offline)?;
        self.link(true).await?;
        Ok(v)
    }
    async fn full_snapshot(
        &mut self,
        v: Vote,
        s: openraft::alias::SnapshotOf<Types, Image>,
        _: impl Future<Output = ReplicationClosed> + Send + 'static,
        _: RPCOption,
    ) -> Result<SnapshotResponse<Types>, StreamingError<Types>> {
        let (peer, _) = self.link(false).await?;
        let root = self.net.root.join(self.dst.to_string());
        // The successful link and reply still run on simulated time. Only
        // host file copy and the receiver's durable install are synchronous
        // from the simulated network's perspective. Neither needs a timer.
        let copying = self.net.driver.snapshot_io.read().await;
        let incoming = tokio::task::spawn_blocking(move || {
            let mut tmp = Image::staging_file(&root)?;
            let mut src = s.snapshot.file;
            std::io::copy(&mut src, tmp.as_file_mut())?;
            Ok::<_, std::io::Error>(Image::received(tmp, s.snapshot.meta))
        })
        .await
        .map_err(offline)?
        .map_err(offline)?;
        let r = peer
            .install_full_snapshot(
                v,
                openraft::Snapshot {
                    meta: s.meta,
                    snapshot: incoming,
                },
            )
            .await
            .map_err(offline)?;
        drop(copying);
        self.net.fabric.lock().await.installed += 1;
        self.link(true).await?;
        Ok(r)
    }
}
type History = Arc<Mutex<BTreeMap<u64, [u8; 32]>>>;
struct Replica {
    id: u64,
    raft: Raft,
    s: Arc<Mutex<ShardState>>,
    disk: SimDisk,
    task: tokio::task::JoinHandle<()>,
}
fn budget() -> BudgetConfig {
    BudgetConfig {
        capacity: 10,
        groups: vec![AdmissionGroup {
            kinds: vec![KindId(0)],
            classes: None,
            max_unfinished: 10,
            reserved_slots: 1,
        }],
    }
}
fn log(d: SimDisk) -> TaktLogStore<SimDisk> {
    TaktLogStore::open(d, Path::new("raft"), b"dst", 4096).unwrap()
}
async fn record(s: &mut ShardState, history: &History) {
    conservation(s, u64::from(s.jobs().len() > 0));
    let actual = digest(s);
    if let Some(prev) = history.lock().await.insert(s.index(), actual) {
        assert_eq!(actual, prev, "prefix {}", s.index());
    }
}
struct Lab {
    driver: Driver,
    net: Arc<Mutex<Fabric>>,
    history: History,
    root: tempfile::TempDir,
    seed: u64,
}
impl Lab {
    async fn start(&self, id: u64, disk: SimDisk) -> Replica {
        let (link, mut rx) = mpsc::unbounded_channel();
        let (machine, state) =
            TaktStateMachine::open(&self.root.path().join(id.to_string()), budget(), link).unwrap();
        let s = Arc::new(Mutex::new(state));
        let owner = s.clone();
        let history = self.history.clone();
        let task = tokio::spawn(async move {
            while let Some(e) = rx.recv().await {
                let mut s = owner.lock().await;
                let before = (s.term(), s.index());
                e.apply(&mut s);
                if before != (s.term(), s.index()) {
                    record(&mut s, &history).await;
                }
            }
        });
        let config = openraft::Config {
            enable_tick: false,
            enable_elect: false,
            enable_heartbeat: false,
            enable_leader_restore: Some(false),
            max_in_snapshot_log_to_keep: 0,
            purge_batch_size: 1,
            ..Default::default()
        };
        let raft = Raft::new(
            id,
            Arc::new(config),
            Transport {
                root: self.root.path().to_path_buf(),
                src: id,
                driver: self.driver.clone(),
                fabric: self.net.clone(),
            },
            log(disk.clone()),
            machine,
        )
        .await
        .unwrap();
        self.net.lock().await.peers.insert(id, raft.clone());
        Replica {
            id,
            raft,
            s,
            disk,
            task,
        }
    }
    async fn stop(&self, r: Replica) -> SimDisk {
        self.net.lock().await.peers.remove(&r.id);
        let _ = r.raft.shutdown().await;
        r.task.await.unwrap();
        r.disk.durable_image()
    }
    async fn barrier(&self, l: &Replica, nodes: &[&Replica], index: u64) {
        let start = Instant::now();
        for i in 0..500 {
            if nodes.iter().all(|r| r.applied() >= index) {
                return;
            }
            if i % 5 == 0 {
                l.raft.trigger().heartbeat().await.unwrap();
            }
            tokio::time::sleep_until(start + Duration::from_millis((i + 1) * 10)).await;
        }
        panic!(
            "seed {} waiting for {index} from {}: {:?}",
            self.seed,
            l.id,
            nodes.iter().map(|r| r.applied()).collect::<Vec<_>>()
        )
    }
    async fn audit(&self, r: &Replica, index: u64) {
        let mut disk = log(r.disk.durable_image());
        let entries = disk.try_get_log_entries(0..=index).await.unwrap();
        let mut state = ShardState::new(ShardId(1), budget()).unwrap();
        assert_eq!(entries.len() as u64, index + 1);
        for e in entries {
            match e.payload {
                EntryPayload::Normal(p) => state.apply_batch(&p.0),
                _ => state.apply_marker(e.log_id.leader_id.term, e.log_id.index),
            }
            record(&mut state, &self.history).await;
        }
        let mut local = r.s.lock().await;
        assert_eq!(local.index(), index);
        assert_eq!(digest(&mut local), digest(&mut state));
        assert_eq!(*local.metrics().load(), *state.metrics().load());
    }
}
impl Replica {
    fn applied(&self) -> u64 {
        self.raft
            .metrics()
            .borrow_watched()
            .last_applied
            .map_or(0, |l| l.index)
    }
    async fn plan(&self, commands: Vec<Command>, now: u64) -> (Proposal, Vec<FencingToken>) {
        let s = self.s.lock().await;
        let mut tx = TxOverlay::new(&s, s.term(), Timestamp(now)).unwrap();
        let mut tokens = vec![];
        for cmd in commands {
            if let StageResult::Dispatched(t) = tx.stage(cmd).unwrap() {
                tokens.push(t)
            }
        }
        (Proposal(Arc::new(tx.into_delta_batch())), tokens)
    }
    async fn write(&self, commands: Vec<Command>, now: u64) -> Vec<FencingToken> {
        let (d, t) = self.plan(commands, now).await;
        let response = self.raft.client_write(d).await.unwrap();
        assert!(response.data);
        t
    }
}
fn complete(entity: Entity, token: FencingToken) -> Command {
    Command::Complete {
        entity,
        token,
        outcome: Outcome::Completed,
    }
}
async fn scenario(seed: u64, driver: Driver) {
    let mut rng = StdRng::seed_from_u64(seed);
    let mut links = SimNetwork::new(seed);
    links.jitter = rng.random_range(1..9);
    let lab = Lab {
        driver,
        net: Arc::new(Mutex::new(Fabric {
            links,
            peers: Default::default(),
            installed: 0,
        })),
        history: Default::default(),
        root: tempfile::tempdir().unwrap(),
        seed,
    };
    let a = lab.start(1, SimDisk::default()).await;
    let b = lab
        .start(
            if seed.is_multiple_of(2) { 2 } else { 3 },
            SimDisk::default(),
        )
        .await;
    let c = lab.start(5 - b.id, SimDisk::default()).await;
    a.raft
        .initialize(
            (1..=3)
                .map(|id| (id, BasicNode::new("sim")))
                .collect::<BTreeMap<_, _>>(),
        )
        .await
        .unwrap();
    lab.barrier(&a, &[&a, &b, &c], 1).await;
    let mid = MonitorId(Uuid::from_u128(u128::from(seed) + 100));
    let m = Entity::Monitor(mid);
    let spec = MonitorSpec {
        id: mid,
        enabled: true,
        work: work(),
        cadence: Cadence::CompletionDriven {
            min_spacing_ms: NonZeroU64::MIN,
            carry_progress: true,
        },
        initial_due: Timestamp(0),
        reset_first_window: None,
    };
    let job_id = rng.random_range(1..10000);
    let j = Entity::Job(job(job_id).id);
    a.write(
        vec![
            Command::InternKind("work".into()),
            Command::InternExecution(ExecutionSpec {
                timeout_ms: 10000,
                retry_delay_ms: 1,
                retry_backoff: RetryBackoff::Fixed,
                max_failures: 4,
                resources: Default::default(),
            }),
            Command::UpsertMonitor {
                spec,
                expected: Revision(0),
                mode: UpdateMode::ApplyWhenIdle,
            },
            Command::SubmitJob(job(job_id)),
        ],
        1,
    )
    .await;
    let entities = if rng.random_bool(0.5) { [j, m] } else { [m, j] };
    {
        let mut f = lab.net.lock().await;
        f.links.duplicates_per_mille = 300;
        f.links.loss_per_mille = 50;
    }
    let old = a.write(entities.map(Command::Dispatch).into(), 2).await;
    lab.barrier(&a, &[&a, &b, &c], 3).await;
    for r in [&a, &b, &c] {
        lab.audit(r, 3).await;
    }
    let gov = Governor::new([("p".into(), ResourcePoolPolicy::scoped(1))].into()).unwrap();
    let key = LeaseKey {
        id: seed,
        token: old[0],
    };
    gov.reserve(key, Instant::now() + Duration::from_secs(10), &[])
        .unwrap();
    gov.acquire_batch(key, &[AcquireDemand::scoped("p", 1)], false)
        .await
        .unwrap();
    assert_eq!(gov.usage()[0].used, 1);
    {
        let mut fabric = lab.net.lock().await;
        fabric.links.isolate(1, 1..=3);
        fabric.links.cut(b.id, c.id);
        fabric.links.loss_per_mille = 100;
    }
    // No quorum for a partitioned leader. Crash the worker with a permit
    // outstanding, then interrupt a real WAL append on the minority.
    gov.close(key);
    assert_eq!(gov.usage()[0].used, 0);
    let (proposal, _) = a.plan(vec![complete(entities[0], old[0])], 3).await;
    let leader = a.raft.clone();
    let lost = proposal.clone();
    let pending = tokio::spawn(async move { leader.client_write(lost).await });
    while a.raft.metrics().borrow_watched().last_log_index != Some(4) {
        tokio::task::yield_now().await;
    }
    assert!(!pending.is_finished());
    assert!(!matches!(
        tokio::time::timeout(
            Duration::from_millis(120),
            a.raft.ensure_linearizable(openraft::ReadPolicy::ReadIndex)
        )
        .await,
        Ok(Ok(_))
    ));
    // The majority can elect, while the old leader can only send to one
    // follower and cannot hear its higher vote. Its suffix is uncommitted.
    {
        let mut f = lab.net.lock().await;
        f.links.heal();
        f.links.cut(b.id, 1);
        f.links.partition(1, c.id);
    }
    tokio::time::advance(Duration::from_secs(3)).await;
    b.raft.trigger().elect(false).await.unwrap();
    lab.barrier(&b, &[&b, &c], 4).await;
    a.raft.trigger().heartbeat().await.unwrap();
    assert_eq!(a.applied(), 3);
    assert!(!pending.is_finished());
    a.disk.power_cut_after(rng.random_range(1..24));
    assert!(a.raft.client_write(proposal).await.is_err());
    pending.abort();
    let disk = lab.stop(a).await;
    let now = rng.random_range(3100..4900);
    let active: Vec<_> =
        b.s.lock()
            .await
            .active()
            .map(|entity| Command::RecoverInFlight {
                entity,
                retry_at: Timestamp(now),
            })
            .collect();
    assert_eq!(active.len(), 2);
    b.write(active, now).await;
    let new = b
        .write(entities.map(Command::Dispatch).into(), now + 1)
        .await;
    let mut completed = HashSet::new();
    for ((e, stale), current) in entities.into_iter().zip(old).zip(new) {
        assert!(current.term > stale.term && current.attempt > stale.attempt);
        {
            let s = b.s.lock().await;
            let mut tx = TxOverlay::new(&s, s.term(), Timestamp(now + 2)).unwrap();
            assert_eq!(tx.stage(complete(e, stale)), Err(CoreError::StaleLease));
        }
        assert!(completed.insert((e, current.attempt)));
        b.write(
            vec![Command::Complete {
                entity: e,
                token: current,
                outcome: if e == m {
                    Outcome::CompletionNext {
                        next_due: Timestamp(now + 500),
                        skipped: false,
                        progress: None,
                        class: None,
                    }
                } else {
                    Outcome::Completed
                },
            }],
            now + 2,
        )
        .await;
        let s = b.s.lock().await;
        let mut tx = TxOverlay::new(&s, s.term(), Timestamp(now + 3)).unwrap();
        assert_eq!(tx.stage(complete(e, current)), Err(CoreError::StaleLease));
    }
    lab.barrier(&b, &[&b, &c], 8).await;
    for r in [&b, &c] {
        lab.audit(r, 8).await;
    }
    let install = seed.is_multiple_of(50);
    if install {
        b.raft.trigger().snapshot().await.unwrap();
        while b.raft.metrics().borrow_watched().purged.is_none() {
            tokio::task::yield_now().await
        }
    }
    let a = lab.start(1, disk).await;
    lab.net.lock().await.links.heal();
    let healed = Instant::now();
    lab.barrier(&b, &[&a], 8).await;
    if install {
        assert!(lab.net.lock().await.installed > 0);
    }
    let id = c.id;
    let c = lab.start(id, lab.stop(c).await).await;
    lab.barrier(&b, &[&c], 8).await;
    // Demand a new committed period after healing, including a quorum
    // response from the restarted replicas.
    let resumed = b.write(vec![Command::Dispatch(m)], now + 500).await;
    assert!(completed.insert((m, resumed[0].attempt)));
    b.write(
        vec![Command::Complete {
            entity: m,
            token: resumed[0],
            outcome: Outcome::CompletionNext {
                next_due: Timestamp(now + 1000),
                skipped: false,
                progress: None,
                class: None,
            },
        }],
        now + 501,
    )
    .await;
    lab.barrier(&b, &[&a, &b, &c], 10).await;
    lab.audit(&c, 10).await;
    if install {
        let a_disk = a.disk.durable_image();
        let (link, _) = mpsc::unbounded_channel();
        let (_, mut replay) =
            TaktStateMachine::open(&lab.root.path().join("1"), budget(), link).unwrap();
        assert_eq!(replay.index(), 8);
        for e in log(a_disk).try_get_log_entries(9..=10).await.unwrap() {
            let EntryPayload::Normal(d) = e.payload else {
                panic!("expected post-install write")
            };
            replay.apply_batch(&d.0);
            record(&mut replay, &lab.history).await;
        }
        assert_eq!(replay.index(), 10);
    }
    for r in [&a, &b, &c] {
        let mut s = r.s.lock().await;
        assert!(s.active().next().is_none());
        assert!(s.jobs().all(|j| j.phase() == JobPhase::Succeeded));
        assert_eq!(
            s.monitor(mid).unwrap().next_due,
            Some(Timestamp(now + 1000))
        );
        record(&mut s, &lab.history).await;
    }
    assert!(healed.elapsed() <= Duration::from_secs(10));
    assert_eq!(lab.history.lock().await.len(), 11);
    lab.stop(a).await;
    lab.stop(c).await;
    lab.stop(b).await;
}
#[test]
fn multi_node_faults() {
    let count = std::env::var("TAKT_HA_SEEDS")
        .map(|s| s.parse::<u64>().unwrap())
        .unwrap_or(2000);
    let start = std::env::var("TAKT_HA_START")
        .map(|s| s.parse::<u64>().unwrap())
        .unwrap_or(0);
    assert!(count > 0);
    let span = count.div_ceil(4);
    std::thread::scope(|scope| {
        for offset in (0..count).step_by(span as usize) {
            scope.spawn(move || run_range(start + offset, span.min(count - offset)));
        }
    });
    eprintln!("passed {count} consecutive HA seeds from {start}");
}

#[tokio::main(flavor = "current_thread", start_paused = true)]
async fn run_range(start: u64, count: u64) {
    for seed in start..start + count {
        if seed % 100 == 0 || count < 100 {
            eprintln!("seed={seed}");
        }
        let driver = Driver::default();
        driver
            .drive(tokio::time::timeout(
                Duration::from_secs(30),
                scenario(seed, driver.clone()),
            ))
            .await
            .unwrap_or_else(|_| panic!("seed {seed} timeout"));
    }
    eprintln!("passed {count} HA seeds starting at {start}");
}

#[tokio::test(start_paused = true)]
async fn host_snapshot_io_cannot_consume_the_replication_deadline() {
    let driver = Driver::default();
    driver
        .drive(async {
            let start = Instant::now();
            let copying = driver.snapshot_io.read().await;
            let (release, wait) = tokio::sync::oneshot::channel();
            let host = tokio::task::spawn_blocking(move || wait.blocking_recv());
            // Keep the host callback pending for many simulator turns without
            // relying on the machine's wall-clock speed.
            for _ in 0..256 {
                tokio::task::yield_now().await;
            }
            assert!(start.elapsed().is_zero());
            release.send(()).unwrap();
            host.await.unwrap().unwrap();
            drop(copying);
            tokio::time::sleep(Duration::from_millis(1)).await;
            assert!(start.elapsed() >= Duration::from_millis(1));
        })
        .await;
}

#[test]
fn packet_trace() {
    let trace = |seed| {
        let mut net = SimNetwork::new(seed);
        net.jitter = 35;
        net.duplicates_per_mille = 250;
        net.loss_per_mille = 150;
        let mut q = Events::default();
        for id in 0..200 {
            for d in net.delays(1, 2) {
                q.schedule(id + d, id);
            }
        }
        net.cut(1, 2);
        assert!(net.delays(1, 2).is_empty());
        net.heal();
        assert_eq!(net.delays(2, 1).len(), 1);
        let mut clock = SimClock::default();
        std::iter::from_fn(|| q.next(&mut clock)).collect::<Vec<_>>()
    };
    let t = trace(42);
    assert_eq!(t, trace(42));
    assert_ne!(t, trace(43));
    let unique = t.iter().collect::<HashSet<_>>().len();
    assert!(unique < 200 && unique < t.len() && !t.is_sorted());
}
