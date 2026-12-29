#![allow(clippy::unwrap_used, clippy::panic, clippy::indexing_slicing)]
use rand::{Rng, SeedableRng, rngs::StdRng};
use sha2::{Digest, Sha256};
use std::{collections::HashSet, num::NonZeroU64, path::Path, sync::Arc, time::Duration};
use takt_cluster::ConsensusPort;
use takt_core::*;
use takt_governor::{AcquireDemand, Governor, LeaseKey, ResourcePoolPolicy};
use takt_sim::{Events, SimClock, SimDisk};
use takt_storage::{Config, SnapshotProgress, Storage};
use tokio::time::Instant;

#[path = "seeds/random.rs"]
mod random;

fn digest(s: &mut ShardState) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(postcard::to_stdvec(&s.begin_cut().unwrap()).unwrap());
    let mut records = vec![];
    while let Some(chunk) = s.capture(1) {
        if !chunk.is_empty() {
            records.push(postcard::to_stdvec(&chunk).unwrap());
        }
    }
    records.sort_unstable();
    for r in records {
        hash.update((r.len() as u64).to_le_bytes());
        hash.update(r);
    }
    hash.finalize().into()
}
fn open(d: SimDisk) -> (Storage<SimDisk>, ShardState) {
    let group = AdmissionGroup {
        kinds: vec![KindId(0)],
        classes: None,
        max_unfinished: 10,
        reserved_slots: 1,
    };
    Storage::open(
        d,
        Path::new("sim"),
        [1; 16],
        ShardId(1),
        Config {
            budget: BudgetConfig {
                capacity: 10,
                groups: vec![group],
            },
            ..Default::default()
        },
    )
    .unwrap()
}
struct Node {
    disk: SimDisk,
    store: Option<Storage<SimDisk>>,
    s: ShardState,
    clock: SimClock,
    term: u64,
    seed: u64,
    ack: u64,
    spent: u64,
    completed: HashSet<(Entity, AttemptId)>,
    gov: Governor,
}
impl ConsensusPort for Node {
    fn term(&self) -> u64 {
        self.term
    }
    fn state(&self) -> &ShardState {
        &self.s
    }
    async fn commit(
        &mut self,
        d: CommittedDelta,
    ) -> takt_cluster::Result<takt_proto::v1::LogPosition> {
        self.persist(d)
    }
}

impl Node {
    // This simulator advances virtual time explicitly. A simulated disk
    // barrier must not let Tokio auto-advance to the next lease deadline.
    fn persist(&mut self, d: CommittedDelta) -> takt_cluster::Result<takt_proto::v1::LogPosition> {
        let delta = Arc::new(d);
        self.store
            .as_ref()
            .unwrap()
            .writer
            .submit(delta.clone())?
            .wait()?;
        self.s.apply_batch(&delta);
        self.ack += 1;
        Ok(takt_proto::view::position(&self.s))
    }
}
impl Node {
    fn check(&mut self) {
        let (_, mut replay) = open(self.disk.durable_image());
        assert_eq!(replay.index(), self.ack, "seed {}", self.seed);
        assert_eq!(self.s.index(), self.ack);
        assert_eq!(
            digest(&mut replay),
            digest(&mut self.s),
            "seed {} tick {}",
            self.seed,
            self.clock.tick
        );
        let s = &self.s;
        let m = s.metrics().load();
        assert_eq!(m.index, self.ack);
        assert_eq!(*m, *replay.metrics().load());
        conservation(s, self.spent);
        assert!(self.gov.usage().iter().all(|p| p.used <= p.limit));
    }
    fn stage(&mut self, commands: impl IntoIterator<Item = Command>) -> StageResult {
        let mut tx = TxOverlay::new(&self.s, self.term, self.clock.now()).unwrap();
        let mut last = StageResult::Applied;
        for cmd in commands {
            if let Command::Complete { entity, token, .. } = &cmd {
                assert!(self.completed.insert((*entity, token.attempt)));
            }
            last = tx.stage(cmd).unwrap_or_else(|err| {
                panic!(
                    "seed {} tick {} stage error {err:?}",
                    self.seed, self.clock.tick
                )
            });
        }
        self.persist(tx.into_delta_batch()).unwrap();
        self.check();
        last
    }
    fn rejected(&mut self, cmd: Command, err: CoreError) {
        let mut tx = TxOverlay::new(&self.s, self.term, self.clock.now()).unwrap();
        assert_eq!(tx.stage(cmd), Err(err));
        self.check();
    }
    fn run(&mut self, e: Entity) -> FencingToken {
        let StageResult::Dispatched(t) = self.stage([Command::Dispatch(e)]) else {
            panic!("dispatch")
        };
        t
    }
    fn finish(&mut self, e: Entity, t: FencingToken, o: Outcome) {
        self.stage([Command::Complete {
            entity: e,
            token: t,
            outcome: o,
        }]);
    }
    fn crash(&mut self) {
        self.store.take();
        self.disk.crash();
        let (store, s) = open(self.disk.clone());
        self.s = s;
        self.store = Some(store);
        self.term += 1;
        self.check()
    }
    fn snapshot(&mut self) {
        let store = self.store.as_mut().unwrap();
        store.start_snapshot(&mut self.s).unwrap();
        loop {
            if matches!(
                store.pump(&mut self.s).unwrap(),
                SnapshotProgress::Published(_)
            ) {
                break;
            }
            std::thread::yield_now();
        }
        self.check()
    }
}
fn work() -> Work {
    Work {
        kind: KindId(0),
        class: ClassId(0),
        exec_spec: ExecutionSpecId(0),
        payload_version: 1,
        payload: Bytes::new(),
    }
}
fn job(i: u128) -> JobSpec {
    JobSpec {
        id: JobId(Uuid::from_u128(i)),
        work: work(),
        key: RequestKey {
            namespace: "n".into(),
            idempotency_key: i.to_string(),
        },
        due_at: Timestamp(0),
        hold: RetentionHold::UntilFailureAck,
        exclusive_key: Some((i % 2).to_string()),
        quota: Some(QuotaCharge {
            pool: "q".into(),
            window: 1,
            lane: (i % 2).to_string(),
            units: 1,
            pool_limit: 4,
            lane_limit: 2,
        }),
        receipt: Some(ReceiptSpec {
            fingerprint: [i as u8; 32],
            subject: "test".into(),
            actor: String::new(),
            parameters: String::new(),
            submitted_at: Timestamp(1),
        }),
    }
}
enum Event {
    Rollback,
    Timeout,
    Reconnect,
    Late(FencingToken),
}
async fn scenario(seed: u64, coverage: &mut random::Coverage) {
    let mut rng = StdRng::seed_from_u64(seed);
    let disk = SimDisk::default();
    let (store, s) = open(disk.clone());
    disk.latencies(
        vec![rng.random_range(1..1000); 40],
        vec![rng.random_range(1..5000); 40],
    );
    let gov = Governor::new(
        [(
            "p".into(),
            ResourcePoolPolicy {
                concurrency: 1,
                acquire_on_charge: true,
                ..Default::default()
            },
        )]
        .into(),
    )
    .unwrap();
    let mut n = Node {
        disk,
        store: Some(store),
        s,
        clock: SimClock {
            tick: 0,
            wall: 10000,
        },
        ack: 0,
        spent: 1,
        term: 1,
        completed: HashSet::new(),
        gov,
        seed,
    };
    let mid = MonitorId(Uuid::from_u128(u128::from(seed) + 100));
    let m = Entity::Monitor(mid);
    let j = Entity::Job(job(1).id);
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
    n.stage([
        Command::InternKind("work".into()),
        Command::InternExecution(ExecutionSpec {
            timeout_ms: 10,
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
        Command::SubmitJob(job(1)),
    ]);
    n.rejected(Command::SubmitJob(job(3)), CoreError::AdmissionOccupied);
    let t = n.run(j);
    let key = LeaseKey { id: 1, token: t };
    assert!(
        n.gov
            .reserve(key, Instant::now() + Duration::from_millis(10), &[])
            .unwrap()
            .is_none()
    );
    n.gov
        .acquire_batch(key, &[AcquireDemand::scoped("p", 1)], false)
        .await
        .unwrap();
    n.check();
    let mut events = Events::default();
    events.schedule(rng.random_range(1..10), Event::Rollback);
    events.schedule(10, Event::Timeout);
    events.schedule(12, Event::Reconnect);
    events.schedule(rng.random_range(13..50), Event::Late(t));
    let mut current = t;
    while let Some(e) = events.next(&mut n.clock) {
        match e {
            Event::Rollback => {
                n.clock.jump(-rng.random_range(1..5000));
                n.check();
            }
            Event::Timeout => {
                tokio::time::advance(Duration::from_millis(11)).await;
                assert!(
                    n.gov
                        .acquire_batch(key, &[AcquireDemand::scoped("p", 1)], false)
                        .await
                        .is_err()
                );
                n.gov.close(key);
                n.finish(
                    j,
                    t,
                    Outcome::Retryable {
                        until: None,
                        reason: "timeout".into(),
                    },
                );
                n.clock.jump(6000);
            }
            Event::Reconnect => {
                current = n.run(j);
                n.finish(j, current, Outcome::Deferred(n.clock.now()));
                assert_eq!(n.s.job(job(1).id).unwrap().failures, 1);
                current = n.run(j);
            }
            Event::Late(old) => n.rejected(
                Command::Complete {
                    entity: j,
                    token: old,
                    outcome: Outcome::Completed,
                },
                CoreError::StaleLease,
            ),
        }
    }
    let mt = n.run(m);
    n.snapshot();
    n.finish(
        m,
        mt,
        Outcome::Yield {
            until: n.clock.now(),
            checkpoint: Checkpoint {
                data: Bytes::copy_from_slice(&seed.to_le_bytes()),
                rebuildable: false,
            },
            class: None,
        },
    );
    // Tear a completion after its dispatch has been acknowledged and snapshotted.
    let mut tx = TxOverlay::new(&n.s, n.term, n.clock.now()).unwrap();
    tx.stage(Command::Complete {
        entity: j,
        token: current,
        outcome: Outcome::Completed,
    })
    .unwrap();
    match seed % 3 {
        0 => n.disk.power_cut_after(rng.random_range(1..25)),
        1 => n.disk.enospc_after(rng.random_range(1..25)),
        _ => n.disk.fail_next_sync(),
    }
    assert!(n.commit(tx.into_delta_batch()).await.is_err());
    n.crash();
    n.stage([Command::RecoverInFlight {
        entity: j,
        retry_at: n.clock.now(),
    }]);
    n.rejected(
        Command::Complete {
            entity: j,
            token: current,
            outcome: Outcome::Completed,
        },
        CoreError::StaleLease,
    );
    let t = n.run(j);
    n.finish(
        j,
        t,
        Outcome::PermanentFailure {
            reason: "failed".into(),
        },
    );
    let t = n.run(m);
    n.spent += 2;
    n.finish(
        m,
        t,
        Outcome::EmitBatch {
            next_due: n.clock.now(),
            checkpoint: Checkpoint {
                data: Bytes::from_static(b"next"),
                rebuildable: false,
            },
            children: vec![job(2), job(3)],
            ack_failures: vec![],
        },
    );
    assert!(!n.s.job(job(1).id).unwrap().held_failure());
    n.crash();
    n.rejected(Command::SubmitJob(job(5)), CoreError::AdmissionOccupied);
    // Heal. Both children and the enabled monitor must make bounded progress.
    let bound = n.clock.tick + 100;
    let before = n.s.monitor(mid).unwrap().last_attempt;
    let mut order = [2, 3];
    if rng.random_bool(0.5) {
        order.reverse();
    }
    let mut pending = Vec::new();
    for id in order {
        let e = Entity::Job(job(id).id);
        pending.push((e, n.run(e)));
    }
    for (e, t) in pending.into_iter().rev() {
        n.clock.advance(rng.random_range(1..20));
        n.finish(e, t, Outcome::Completed);
        n.rejected(
            Command::Complete {
                entity: e,
                token: t,
                outcome: Outcome::Skipped,
            },
            CoreError::StaleLease,
        );
    }
    n.rejected(Command::SubmitJob(job(5)), CoreError::QuotaExhausted);
    let t = n.run(m);
    n.finish(m, t, Outcome::Completed);
    assert!(
        n.clock.tick < bound
            && n.s.monitor(mid).unwrap().last_attempt > before
            && n.s.jobs().all(|j| !j.unfinished())
    );
    assert!(
        n.gov
            .usage()
            .iter()
            .all(|p| p.used == 0 && p.waiting == [0; 3])
    );
    n.stage([Command::ReclaimJobs(3)]);
    random::exercise(&mut n, mid, &mut rng, coverage).await;
}
#[tokio::test(start_paused = true)]
async fn single_node_seeds() {
    let mut coverage = random::Coverage::default();
    if let Ok(v) = std::env::var("TAKT_SEED") {
        scenario(v.parse().unwrap(), &mut coverage).await;
    } else {
        for seed in 0..1000 {
            scenario(seed, &mut coverage).await;
        }
        coverage.verify();
    }
}

fn conservation(s: &ShardState, spent: u64) {
    let m = s.metrics().load();
    let mut owners = HashSet::new();
    let mut due = Vec::new();
    let mut occupancy = 0;
    let mut failures = 0;
    let mut terminals = 0;
    for j in s.jobs() {
        if j.unfinished() {
            occupancy += 1;
        }
        if j.owns_key()
            && let Some(k) = &j.exclusive_key
        {
            assert!(owners.insert(k));
            assert_eq!(s.owner(k), Some(j.id));
        }
        if let JobState::Scheduled { due_at } = j.state {
            due.push(due_at);
        }
        if j.held_failure() {
            failures += 1;
        }
        if matches!(
            j.state,
            JobState::Terminal {
                hold: RetentionHold::UntilTerminalAck,
                ..
            }
        ) {
            terminals += 1;
        }
    }
    for mon in s.monitors() {
        occupancy += mon.leases();
        due.extend(mon.next_due);
    }
    assert_eq!(m.held_failures, failures);
    assert_eq!(m.held_terminals, terminals);
    assert_eq!(m.unfinished, occupancy);
    assert_eq!(m.budget_occupancy[0], occupancy);
    assert_eq!(m.budget_occupancy[1..], [0; 63]);
    for status in [
        MonitorStatus::Enabled,
        MonitorStatus::Paused,
        MonitorStatus::Deleted,
    ] {
        assert_eq!(
            m.monitors_by_status
                .get(&status)
                .copied()
                .unwrap_or_default(),
            s.monitors().filter(|v| v.status == status).count()
        );
    }
    for i in 0..16 {
        assert_eq!(
            m.monitors_by_kind_condition.get(KindId(0), i),
            s.monitors().filter(|v| v.condition == i).count()
        );
    }
    use JobPhase::*;
    for phase in [
        Scheduled, Running, Cancelling, Succeeded, Skipped, Failed, Cancelled,
    ] {
        assert_eq!(
            m.jobs_by_phase.get(&phase).copied().unwrap_or_default(),
            s.jobs().filter(|v| v.phase() == phase).count()
        );
    }
    due.retain(|t| *t <= s.now());
    assert_eq!(m.due_count, due.len());
    assert_eq!(m.oldest_due_ms, due.into_iter().min());
    let quota = s.quota("q").cloned().unwrap_or_default();
    assert_eq!(quota.total, spent);
    assert_eq!(quota.lanes.values().sum::<u64>(), spent);
    assert!(quota.total <= 4 && quota.lanes.values().all(|n| *n <= 2));
}

#[path = "seeds/ha.rs"]
mod ha;
