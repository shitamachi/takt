use super::*;
use rand::seq::{IndexedMutRandom, IndexedRandom};
use takt_governor::{CallOutcome, CircuitPolicy, Error as GovError};

#[derive(Default, Debug)]
pub(super) struct Coverage {
    interrupted_cuts: usize,
    torn_writes: usize,
    overlapping_windows: usize,
    timeouts: usize,
    open_circuit_ticks: usize,
    fanouts: usize,
    cancellations: usize,
    upserts: [usize; 3],
}
impl Coverage {
    pub(super) fn verify(&self) {
        eprintln!("{self:?}");
        assert!(self.interrupted_cuts > 0 && self.torn_writes > 0 && self.overlapping_windows > 0);
        assert!(self.open_circuit_ticks > 0 && self.timeouts > 0 && self.fanouts > 0);
        assert!(self.cancellations > 0 && self.upserts.iter().all(|n| *n > 0));
    }
}

struct SimWorker {
    entity: Entity,
    key: LeaseKey,
    deadline: u64,
    held: bool,
    ticket: Option<u64>,
}

fn governor() -> Governor {
    Governor::new(
        [
            ("slot".into(), ResourcePoolPolicy::new(10)),
            ("call".into(), {
                let mut policy = ResourcePoolPolicy::scoped(2);
                policy.circuit = Some(CircuitPolicy::new(1, 4, 16));
                policy
            }),
        ]
        .into(),
    )
    .unwrap()
}

impl SimWorker {
    fn dispatch(n: &mut Node, entity: Entity) -> Self {
        let token = n.run(entity);
        let key = LeaseKey { id: n.ack, token };
        let slot = ResourceDemand {
            resource: "slot".into(),
            units: 1,
            tokens: 0,
            release_early: true,
        };
        assert!(
            n.gov
                .reserve(key, Instant::now() + Duration::from_millis(10), &[slot])
                .unwrap()
                .is_none()
        );
        Self {
            entity,
            key,
            deadline: n.clock.tick + 10,
            held: true,
            ticket: None,
        }
    }
    async fn call(&mut self, gov: &Governor, rng: &mut StdRng) {
        if self.held && rng.random_bool(0.25) {
            gov.release(self.key, "slot").unwrap();
            self.held = false;
        } else if let Some(ticket) = self.ticket.take() {
            let outcome = [
                CallOutcome::Healthy,
                CallOutcome::Neutral,
                CallOutcome::ResourceFailure,
            ]
            .choose(rng)
            .unwrap();
            gov.report(self.key, "call", ticket, *outcome).unwrap();
        } else {
            match gov
                .acquire_batch(self.key, &[AcquireDemand::scoped("call", 1)], false)
                .await
            {
                Ok(grants) => self.ticket = Some(grants[0].ticket),
                Err(GovError::Deferred(..)) => (),
                Err(e) => panic!("acquire {e}"),
            }
        }
    }
    fn finish(self, n: &mut Node, result: Outcome) {
        n.gov.close(self.key);
        n.finish(self.entity, self.key.token, result);
        self.reject_late(n);
    }
    fn reject_late(&self, n: &mut Node) {
        n.rejected(
            Command::Complete {
                entity: self.entity,
                token: self.key.token,
                outcome: Outcome::Completed,
            },
            CoreError::StaleLease,
        );
    }
}

fn new_job(i: u128) -> JobSpec {
    let mut j = job(i);
    j.quota = None;
    j.exclusive_key = Some(format!("key-{i}"));
    j
}
fn spec(id: MonitorId, cadence: Cadence, now: Timestamp) -> MonitorSpec {
    MonitorSpec {
        id,
        enabled: true,
        work: work(),
        cadence,
        initial_due: now,
        reset_first_window: None,
    }
}
fn checkpoint(tick: u64) -> Checkpoint {
    Checkpoint {
        data: Bytes::copy_from_slice(&tick.to_le_bytes()),
        rebuildable: false,
    }
}
fn result(n: &Node, entity: Entity, child: u128, rng: &mut StdRng) -> Outcome {
    let due = Timestamp(n.s.now().0 + rng.random_range(1..6));
    let cp = checkpoint(n.clock.tick);
    match rng.random_range(0..9) {
        0 => Outcome::Deferred(due),
        1 => Outcome::Yield {
            until: due,
            checkpoint: cp,
            class: None,
        },
        2 => Outcome::Retryable {
            until: None,
            reason: "retry".into(),
        },
        3 => match entity {
            Entity::Monitor(id) => {
                let m = n.s.monitor(id).unwrap();
                if m.has_protected_checkpoint()
                    && !matches!(
                        m.cadence,
                        Cadence::CompletionDriven {
                            carry_progress: true,
                            ..
                        }
                    )
                {
                    Outcome::Deferred(due)
                } else {
                    Outcome::Skipped
                }
            }
            Entity::Job(_) => Outcome::Skipped,
        },
        4 if matches!(entity, Entity::Job(_)) => Outcome::PermanentFailure {
            reason: "failed".into(),
        },
        _ => match entity {
            Entity::Monitor(id) => match n.s.monitor(id).unwrap().cadence {
                Cadence::PolicyDriven { .. } => Outcome::PolicyResult {
                    outcome_tag: rng.random_range(0..2),
                    variant: 0,
                },
                Cadence::CompletionDriven { .. } if rng.random_bool(0.5) => Outcome::EmitBatch {
                    next_due: due,
                    checkpoint: cp,
                    children: vec![new_job(child)],
                    ack_failures: vec![],
                },
                Cadence::CompletionDriven { .. } => Outcome::CompletionNext {
                    next_due: due,
                    skipped: false,
                    progress: Some(cp),
                    class: None,
                },
                _ => Outcome::Completed,
            },
            _ => Outcome::Completed,
        },
    }
}

// Sort before sampling so hash table order and recovery layout cannot steer a seed.
fn runnable(n: &Node) -> Vec<Entity> {
    let now = n.s.now().max(n.clock.now());
    let mut v: Vec<_> =
        n.s.jobs()
            .filter(|j| matches!(j.state, JobState::Scheduled{due_at} if due_at <= now))
            .map(|j| Entity::Job(j.id))
            .collect();
    if n.s.metrics().load().unfinished < 10 {
        v.extend(
            n.s.monitors()
                .filter(|m| m.next_due.is_some_and(|t| t <= now))
                .map(|m| Entity::Monitor(m.id)),
        );
    }
    v.sort_unstable();
    v
}

fn restart(n: &mut Node, workers: &mut Vec<SimWorker>, rng: &mut StdRng, coverage: &mut Coverage) {
    // Cut before or after a capture chunk, but always before sending End.
    // Interleave a durable mutation with capture to exercise the WAL tail.
    if n.ack > n.store.as_ref().unwrap().snapshot_index() && rng.random_bool(0.7) {
        let store = n.store.as_mut().unwrap();
        store.start_snapshot(&mut n.s).unwrap();
        if rng.random_bool(0.5) {
            assert_eq!(store.pump(&mut n.s).unwrap(), SnapshotProgress::Capturing);
        }
        let mut tx = TxOverlay::new(&n.s, n.term, n.clock.now()).unwrap();
        tx.stage(Command::InternClass(format!("cut-{}", n.ack)))
            .unwrap();
        n.persist(tx.into_delta_batch()).unwrap();
        // Release only the in-memory cursor so check() can hash the live state.
        // The encoder still owns the incomplete snapshot until power loss.
        n.s.abort_cut();
        coverage.interrupted_cuts += 1;
    } else {
        let mut tx = TxOverlay::new(&n.s, n.term, n.clock.now()).unwrap();
        tx.stage(Command::InternClass(format!("lost-{}", n.ack)))
            .unwrap();
        n.disk.power_cut_after(1 + (n.ack % 24) as usize);
        assert!(n.persist(tx.into_delta_batch()).is_err());
        coverage.torn_writes += 1;
    }
    let before = digest(&mut n.s);
    n.gov = governor();
    n.crash();
    assert_eq!(before, digest(&mut n.s));
    let mut lost: Vec<_> = workers.iter().map(|w| w.entity).collect();
    lost.sort_unstable();
    lost.dedup();
    if !lost.is_empty() {
        let retry_at = n.clock.now();
        n.stage(
            lost.into_iter()
                .map(|entity| Command::RecoverInFlight { entity, retry_at }),
        );
    }
    for w in workers.drain(..) {
        w.reject_late(n);
    }
}

fn update(
    n: &mut Node,
    workers: &mut Vec<SimWorker>,
    id: MonitorId,
    rng: &mut StdRng,
    coverage: &mut Coverage,
) {
    let m = n.s.monitor(id).unwrap();
    let mode = *[
        UpdateMode::ApplyWhenIdle,
        UpdateMode::ImmediateCancelInFlight,
        UpdateMode::KeepInFlightContinue,
    ]
    .choose(rng)
    .unwrap();
    coverage.upserts[match mode {
        UpdateMode::ApplyWhenIdle => 0,
        UpdateMode::ImmediateCancelInFlight => 1,
        UpdateMode::KeepInFlightContinue => 2,
    }] += 1;
    let mut spec = spec(id, m.cadence, n.clock.now());
    spec.work.payload_version = rng.random_range(1..10);
    let blocked = m.blocks_idle_update(&spec);
    let cmd = Command::UpsertMonitor {
        spec,
        expected: m.revision,
        mode,
    };
    if blocked && mode == UpdateMode::ApplyWhenIdle {
        n.rejected(cmd, CoreError::NotReady);
    } else {
        n.stage([cmd]);
        if mode == UpdateMode::ImmediateCancelInFlight {
            workers.retain(|w| {
                if w.entity != Entity::Monitor(id) {
                    return true;
                }
                n.gov.close(w.key);
                w.reject_late(n);
                false
            });
        }
    }
}

fn heal(n: &mut Node, workers: Vec<SimWorker>) {
    let bound = n.clock.tick + 100;
    for w in workers {
        w.finish(n, Outcome::Completed);
    }
    let mut jobs: Vec<_> =
        n.s.jobs()
            .filter(|j| j.unfinished())
            .map(|j| j.id)
            .collect();
    jobs.sort_unstable();
    let mut monitors: Vec<_> =
        n.s.monitors()
            .filter(|m| m.status == MonitorStatus::Enabled)
            .map(|m| (m.id, m.last_attempt))
            .collect();
    monitors.sort_unstable();
    n.clock.wall = n.clock.wall.max(n.s.now().0);
    n.clock.advance(20);
    for e in jobs
        .into_iter()
        .map(Entity::Job)
        .chain(monitors.iter().map(|(id, _)| Entity::Monitor(*id)))
    {
        n.clock.advance(1);
        if let Entity::Monitor(id) = e {
            let m = n.s.monitor(id).unwrap();
            if m.next_due.is_none() {
                // Exhausted retry policies require explicit operator recovery.
                // A silently lost deadline on a runnable monitor is a failure.
                assert!(m.failures >= n.s.execution(m.exec_spec).unwrap().max_failures);
                let mut reset = spec(id, m.cadence, n.clock.now());
                reset.reset_first_window = Some(m.next_window);
                let mode = if m.blocks_idle_update(&reset) {
                    UpdateMode::ImmediateCancelInFlight
                } else {
                    UpdateMode::ApplyWhenIdle
                };
                n.stage([Command::UpsertMonitor {
                    spec: reset,
                    expected: m.revision,
                    mode,
                }]);
            }
        }
        let t = n.run(e);
        n.finish(e, t, Outcome::Completed);
    }
    assert!(n.clock.tick < bound && n.s.jobs().all(|j| !j.unfinished()));
    for (id, last) in monitors {
        assert!(n.s.monitor(id).unwrap().last_attempt > last);
    }
    assert!(
        n.gov
            .usage()
            .iter()
            .all(|p| p.used == 0 && p.waiting == [0; 3])
    );
}

pub(super) async fn exercise(
    n: &mut Node,
    completion: MonitorId,
    rng: &mut StdRng,
    coverage: &mut Coverage,
) {
    n.gov = governor();
    let ids = [
        completion,
        MonitorId(Uuid::from_u128(10)),
        MonitorId(Uuid::from_u128(11)),
        MonitorId(Uuid::from_u128(12)),
    ];
    let interval = NonZeroU64::new(rng.random_range(1..5)).unwrap();
    let fixed = |overlap| Cadence::FixedInterval {
        anchor: n.clock.now(),
        interval_ms: interval,
        missed: MissedPolicy::Skip,
        overlap,
    };
    let create = |id, cadence| Command::UpsertMonitor {
        spec: spec(id, cadence, n.clock.now()),
        expected: Revision(0),
        mode: UpdateMode::ApplyWhenIdle,
    };
    n.stage([
        Command::PutPolicy(SchedulePolicy {
            name: "random".into(),
            default_cadence_ms: interval,
            rules: vec![OutcomeRule {
                outcome_tag: 1,
                variant: 0,
                next_schedule: NextScheduleAction::FixedDelay { delay_ms: interval },
                counter_op: CounterOp::ResetAll,
                set_class: ClassTransition::ToHealthy,
                set_condition: Some(1),
            }],
        }),
        create(
            ids[1],
            Cadence::PolicyDriven {
                policy: PolicyId(0),
                healthy_class: ClassId(0),
                phase_seed: rng.random(),
            },
        ),
        create(ids[2], fixed(OverlapPolicy::Parallel)),
        create(ids[3], fixed(OverlapPolicy::Serial)),
        Command::SubmitJob(new_job(20)),
        Command::SubmitJob(new_job(21)),
    ]);
    let mut workers = vec![];
    let crash_tick = rng.random_range(5..45);
    for tick in 0..48 {
        let step = rng.random_range(0..=2);
        n.clock.advance(step);
        tokio::time::advance(Duration::from_millis(step)).await;
        while let Some(i) = workers
            .iter()
            .position(|w: &SimWorker| w.deadline <= n.clock.tick)
        {
            coverage.timeouts += 1;
            let w = workers.swap_remove(i);
            w.finish(
                n,
                Outcome::Retryable {
                    until: None,
                    reason: "timeout".into(),
                },
            );
        }
        let child = 1000 + tick as u128;
        let action = if tick == crash_tick {
            0
        } else {
            rng.random_range(0..24)
        };
        match action {
            0 => restart(n, &mut workers, rng, coverage),
            1 if n.ack > n.store.as_ref().unwrap().snapshot_index() => n.snapshot(),
            2 => n.clock.jump(rng.random_range(-6..=8)),
            3..=4 => update(n, &mut workers, *ids.choose(rng).unwrap(), rng, coverage),
            5 => {
                let mut jobs: Vec<_> =
                    n.s.jobs()
                        .filter(|j| j.unfinished())
                        .map(|j| j.id)
                        .collect();
                jobs.sort_unstable();
                if let Some(&id) = jobs.choose(rng) {
                    coverage.cancellations += 1;
                    n.stage([Command::CancelJob(id)]);
                }
            }
            6 if n.s.metrics().load().unfinished < 9 => {
                n.stage([Command::SubmitJob(new_job(child))]);
            }
            7..=10 if !workers.is_empty() => {
                workers.choose_mut(rng).unwrap().call(&n.gov, rng).await
            }
            11..=16 if !workers.is_empty() => {
                let w = workers.swap_remove(rng.random_range(0..workers.len()));
                let o = result(n, w.entity, child, rng);
                coverage.fanouts += usize::from(matches!(o, Outcome::EmitBatch { .. }));
                if w.entity == Entity::Monitor(ids[2]) && matches!(o, Outcome::Yield { .. }) {
                    // A parallel window cannot own shared progress. Rejection
                    // leaves the token live for a corrected terminal reply.
                    n.rejected(
                        Command::Complete {
                            entity: w.entity,
                            token: w.key.token,
                            outcome: o,
                        },
                        CoreError::Invalid,
                    );
                    w.finish(n, Outcome::Completed);
                } else {
                    w.finish(n, o);
                }
            }
            _ => {
                if let Some(&entity) = runnable(n).choose(rng) {
                    if entity == Entity::Monitor(ids[2])
                        && n.s.monitor(ids[2]).unwrap().leases() > 0
                    {
                        coverage.overlapping_windows += 1;
                    }
                    let mut worker = SimWorker::dispatch(n, entity);
                    if rng.random_bool(0.7) {
                        worker.call(&n.gov, rng).await;
                    }
                    workers.push(worker);
                }
            }
        }
        n.check();
        for pool in n.gov.usage() {
            coverage.open_circuit_ticks +=
                usize::from(pool.state == takt_governor::CircuitState::Open);
            let used = workers
                .iter()
                .filter(|w| {
                    if pool.name == "call" {
                        w.ticket.is_some()
                    } else {
                        w.held
                    }
                })
                .count();
            assert_eq!(pool.used as usize, used, "seed {} tick {tick}", n.seed);
        }
    }
    heal(n, workers);
}
