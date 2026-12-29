#![allow(clippy::unwrap_used, clippy::panic)]
use proptest::prelude::*;
use std::num::{NonZeroU32, NonZeroU64};
use takt_core::*;

#[path = "core/rounds.rs"]
mod rounds;

fn nz(v: u64) -> NonZeroU64 {
    NonZeroU64::new(v).unwrap()
}
fn mid(i: u8) -> MonitorId {
    MonitorId(Uuid::from_u128(i.into()))
}
fn jid(i: u8) -> JobId {
    JobId(Uuid::from_u128(i.into()))
}
fn work() -> Work {
    Work {
        kind: KindId(0),
        class: ClassId(0),
        exec_spec: ExecutionSpecId(0),
        payload_version: 1,
        payload: Bytes::from_static(b"opaque"),
    }
}
fn job(i: u8) -> JobSpec {
    JobSpec {
        id: jid(i),
        key: RequestKey {
            namespace: "test".into(),
            idempotency_key: i.to_string(),
        },
        work: work(),
        due_at: Timestamp(0),
        hold: RetentionHold::UntilFailureAck,
        quota: None,
        exclusive_key: None,
        receipt: None,
    }
}
fn monitor(i: u8) -> MonitorSpec {
    MonitorSpec {
        id: mid(i),
        work: work(),
        enabled: true,
        cadence: Cadence::PolicyDriven {
            policy: PolicyId(0),
            phase_seed: 1 << 31,
            healthy_class: ClassId(1),
        },
        initial_due: Timestamp(0),
        reset_first_window: None,
    }
}
fn create(s: MonitorSpec) -> Command {
    Command::UpsertMonitor {
        spec: s,
        expected: Revision(0),
        mode: UpdateMode::ApplyWhenIdle,
    }
}
fn run(s: &mut ShardState, t: u64, c: Command) -> Result<StageResult, CoreError> {
    let mut tx = TxOverlay::new(s, 1, Timestamp(t))?;
    let r = tx.stage(c)?;
    let b = tx.into_delta_batch();
    s.apply_batch(&b);
    Ok(r)
}
fn dispatch(s: &mut ShardState, e: Entity) -> FencingToken {
    let StageResult::Dispatched(t) = run(s, s.now().0, Command::Dispatch(e)).unwrap() else {
        panic!()
    };
    t
}
fn complete(e: Entity, t: FencingToken, o: Outcome) -> Command {
    Command::Complete {
        entity: e,
        token: t,
        outcome: o,
    }
}
fn policy(tag: u16) -> Outcome {
    Outcome::PolicyResult {
        outcome_tag: tag,
        variant: 0,
    }
}
fn setup() -> ShardState {
    let g = AdmissionGroup {
        kinds: vec![KindId(0)],
        classes: Some(vec![ClassId(0)]),
        max_unfinished: 12,
        reserved_slots: 1,
    };
    let mut s = ShardState::new(
        ShardId(1),
        BudgetConfig {
            capacity: 16,
            groups: vec![g],
        },
    )
    .unwrap();
    let mut tx = TxOverlay::new(&s, 1, Timestamp(0)).unwrap();
    tx.stage(Command::InternKind("work".into())).unwrap();
    tx.stage(Command::InternClass("next".into())).unwrap();
    let e = ExecutionSpec {
        timeout_ms: 12,
        retry_delay_ms: 3,
        retry_backoff: RetryBackoff::Exponential { max_delay_ms: 30 },
        max_failures: 3,
        resources: Default::default(),
    };
    for _ in 0..2 {
        assert_eq!(
            tx.stage(Command::InternExecution(e.clone())),
            Ok(StageResult::Execution(ExecutionSpecId(0)))
        );
    }
    let rules = vec![
        OutcomeRule {
            outcome_tag: 0,
            variant: 0,
            next_schedule: NextScheduleAction::PhaseAligned { period_ms: nz(100) },
            counter_op: CounterOp::ResetAll,
            set_class: ClassTransition::ToHealthy,
            set_condition: Some(0),
        },
        OutcomeRule {
            outcome_tag: 1,
            variant: 0,
            next_schedule: NextScheduleAction::StreakBackoff {
                counter_slot: 1,
                base_ms: nz(10),
                max_ms: nz(16),
                park_at: NonZeroU32::new(3),
            },
            counter_op: CounterOp::IncrementSlot {
                slot: 1,
                reset_other: true,
                cap: 4,
            },
            set_class: ClassTransition::ToInitial,
            set_condition: Some(2),
        },
    ];
    tx.stage(Command::PutPolicy(SchedulePolicy {
        name: "cadence".into(),
        default_cadence_ms: nz(500),
        rules,
    }))
    .unwrap();
    let b = tx.into_delta_batch();
    s.apply_batch(&b);
    s
}

#[test]
fn lease_policy_parking_cas_and_recovery() {
    let mut s = setup();
    let e = Entity::Monitor(mid(1));
    run(&mut s, 0, create(monitor(1))).unwrap();
    let t = dispatch(&mut s, e);
    let old = s.metrics().load();
    assert_eq!(old.unfinished, 1);
    assert_eq!(
        run(&mut s, 1, create(monitor(1))),
        Err(CoreError::RevisionConflict)
    );
    for wrong in [
        FencingToken { term: 2, ..t },
        FencingToken {
            shard: ShardId(2),
            ..t
        },
        FencingToken { log_index: 0, ..t },
        FencingToken {
            attempt: AttemptId(2),
            ..t
        },
    ] {
        assert_eq!(
            run(&mut s, 10, complete(e, wrong, policy(0))),
            Err(CoreError::StaleLease)
        );
    }
    run(&mut s, 50, complete(e, t, policy(0))).unwrap();
    assert_eq!(s.next_wake_at(), Some(Timestamp(150)));
    assert_eq!(s.monitor(mid(1)).unwrap().current_class, ClassId(1));
    assert_eq!(old.unfinished, 1);
    assert_eq!(s.metrics().load().unfinished, 0);
    for (when, due) in [
        (150, Some(Timestamp(160))),
        (160, Some(Timestamp(176))),
        (176, None),
    ] {
        s.advance_clock(Timestamp(when));
        let token = dispatch(&mut s, e);
        run(&mut s, when, complete(e, token, policy(1))).unwrap();
        assert_eq!(s.next_wake_at(), due);
    }
    assert_eq!(s.jobs().len(), 0);
    run(
        &mut s,
        180,
        Command::DeleteMonitor {
            id: mid(1),
            expected: Revision(1),
        },
    )
    .unwrap();
    assert!(run(&mut s, 181, create(monitor(1))).is_err());
    run(&mut s, 182, Command::SubmitJob(job(1))).unwrap();
    let e = Entity::Job(jid(1));
    let t = dispatch(&mut s, e);
    let mut tx = TxOverlay::new(&s, 2, Timestamp(200)).unwrap();
    assert_eq!(
        tx.stage(complete(e, t, Outcome::Completed)),
        Err(CoreError::StaleLease)
    );
    tx.stage(Command::RecoverInFlight {
        entity: e,
        retry_at: Timestamp(300),
    })
    .unwrap();
    let b = tx.into_delta_batch();
    s.apply_batch(&b);
    assert_eq!(s.next_wake_at(), Some(Timestamp(300)));
}
fn charged(i: u8, k: &str, units: u64) -> JobSpec {
    let mut j = job(i);
    j.exclusive_key = Some(k.into());
    j.quota = Some(QuotaCharge {
        pool: "pool".into(),
        lane: "lane".into(),
        window: 1,
        units,
        pool_limit: 5,
        lane_limit: 4,
    });
    j
}
fn cp(rebuildable: bool) -> Checkpoint {
    Checkpoint {
        data: Bytes::from_static(b"state"),
        rebuildable,
    }
}
#[test]
fn page_is_atomic_and_held_owner_changes_once() {
    let mut s = setup();
    let e = Entity::Monitor(mid(1));
    run(&mut s, 0, create(monitor(1))).unwrap();
    let token = dispatch(&mut s, e);
    run(&mut s, 0, Command::SubmitJob(charged(1, "x", 1))).unwrap();
    let active = Entity::Job(jid(1));
    let t = dispatch(&mut s, active);
    run(
        &mut s,
        0,
        complete(
            active,
            t,
            Outcome::PermanentFailure {
                reason: "failed".into(),
            },
        ),
    )
    .unwrap();
    let mut tx = TxOverlay::new(&s, 1, Timestamp(0)).unwrap();
    tx.stage(Command::SubmitJob(charged(3, "y", 1))).unwrap();
    assert_eq!(
        tx.stage(Command::SubmitJob(charged(4, "y", 1))),
        Err(CoreError::AdmissionOccupied)
    );
    let page = |n| {
        complete(
            e,
            token,
            Outcome::EmitBatch {
                next_due: Timestamp(1),
                checkpoint: cp(false),
                children: vec![charged(2, "x", 1), charged(4, "y", 5), charged(5, "z", n)],
                ack_failures: vec![],
            },
        )
    };
    assert_eq!(tx.stage(page(4)), Err(CoreError::QuotaExhausted));
    tx.stage(page(1)).unwrap();
    assert_eq!(
        tx.stage(Command::ReclaimJobs(64)),
        Ok(StageResult::Reclaimed(1))
    );
    let batch = tx.into_delta_batch();
    assert_eq!(s.quota("pool").unwrap().total, 1);
    s.apply_batch(&batch);
    assert_eq!(s.owner("x"), Some(jid(2)));
    assert_eq!(s.owner("y"), Some(jid(3)));
    assert!(s.job(jid(1)).is_none() && s.job(jid(4)).is_none());
    assert_eq!(s.metrics().load().held_failures, 0);
    assert_eq!(s.quota("pool").unwrap().total, 4);
    let mut j = charged(6, "w", 2);
    j.quota.as_mut().unwrap().window = 2;
    run(&mut s, 1, Command::SubmitJob(j)).unwrap();
    assert_eq!(s.quota("pool").unwrap().total, 2);
    assert_eq!(
        run(&mut s, 1, Command::SubmitJob(charged(7, "a", 1))),
        Err(CoreError::QuotaExhausted)
    );
}
#[test]
fn receipt_survives_reclaim_and_replay_conflict() {
    let mut s = setup();
    let mut j = job(1);
    j.receipt = Some(ReceiptSpec {
        fingerprint: [4; 32],
        actor: String::new(),
        subject: String::new(),
        parameters: String::new(),
        submitted_at: Timestamp(0),
    });
    j.hold = RetentionHold::UntilTerminalAck;
    run(&mut s, 0, Command::SubmitJob(j.clone())).unwrap();
    let e = Entity::Job(j.id);
    let token = dispatch(&mut s, e);
    run(&mut s, 1, Command::CancelJob(j.id)).unwrap();
    run(&mut s, 2, complete(e, token, Outcome::Completed)).unwrap();
    assert_eq!(s.metrics().load().held_terminals, 1);
    run(&mut s, 2, Command::AcknowledgeTerminal(j.id)).unwrap();
    run(&mut s, 2, Command::ReclaimJobs(1)).unwrap();
    assert!(s.job(j.id).is_none());
    assert!(matches!(
        s.receipt(j.id)
            .unwrap()
            .terminal_summary
            .as_ref()
            .unwrap()
            .outcome,
        TerminalOutcome::Cancelled
    ));
    assert_eq!(
        run(&mut s, 3, Command::SubmitJob(j.clone())),
        Ok(StageResult::Duplicate(j.id))
    );
    j.receipt.as_mut().unwrap().fingerprint = [0; 32];
    assert_eq!(
        run(&mut s, 3, Command::SubmitJob(j)),
        Err(CoreError::Conflict)
    );
}
#[test]
fn exact_cut_handles_reuse_and_multiple_mutations() {
    let mut s = setup();
    for i in 0..6 {
        run(&mut s, 0, create(monitor(i))).unwrap();
        run(&mut s, 0, Command::SubmitJob(job(i))).unwrap();
    }
    let mut r = Restore::new(s.begin_cut().unwrap()).unwrap();
    r.extend(s.capture(1).unwrap());
    run(&mut s, 1, Command::CancelJob(jid(3))).unwrap();
    run(&mut s, 1, Command::ReclaimJobs(1)).unwrap();
    run(&mut s, 1, Command::SubmitJob(job(9))).unwrap();
    run(
        &mut s,
        1,
        Command::DeleteMonitor {
            id: mid(4),
            expected: Revision(1),
        },
    )
    .unwrap();
    run(&mut s, 1, create(monitor(9))).unwrap();
    while let Some(chunk) = s.capture(1) {
        r.extend(chunk);
    }
    let pre = r.finish();
    assert_eq!(pre.monitors().len(), 6);
    assert_eq!(pre.jobs().len(), 6);
    assert_eq!(pre.job(jid(3)).unwrap().phase(), JobPhase::Scheduled);
    assert_eq!(pre.monitor(mid(4)).unwrap().status, MonitorStatus::Enabled);
    assert!(pre.job(jid(9)).is_none());
    assert_eq!(pre.metrics().load().due_count, 12);
}
#[test]
fn wheel_and_weighted_cancellation() {
    let mut wheel = TimingWheel::default();
    for t in [0, 9, 2560, 163840, 10485760, 671088640, u64::MAX] {
        wheel.arm(t, Timestamp(t));
    }
    wheel.remove(2560);
    for t in [0, 9, 163840, 10485760, 671088640, u64::MAX] {
        assert_eq!(wheel.next_wake_at(), Some(Timestamp(t)));
        assert_eq!(wheel.pop_due(Timestamp(t)), Some(t));
    }
    let mut q = FairQueue::default();
    q.weight(KindId(0), 2);
    for i in 0..8 {
        q.push(KindId(u16::from(i % 2)), jid(i));
    }
    q.remove(jid(2));
    q.remove(jid(5));
    for i in [0, 4, 1, 6, 3, 7] {
        assert_eq!(q.pop(), Some(jid(i)));
    }
    assert_eq!(q.pop(), None);
    let mut idx = MonitorIndex::default();
    idx.update((KindId(1), ClassId(0)), Timestamp(0), 0, true);
    idx.update((KindId(2), ClassId(0)), Timestamp(1), 1, true);
    idx.block((KindId(1), ClassId(0)), Timestamp(10));
    assert_eq!(idx.peek(Timestamp(2)), Some(1));
    assert_eq!(idx.peek(Timestamp(10)), Some(1));
}
#[test]
fn parallel_fixed_windows_can_finish_out_of_order() {
    let mut s = setup();
    let mut m = monitor(1);
    m.cadence = Cadence::FixedInterval {
        anchor: Timestamp(0),
        interval_ms: nz(10),
        missed: MissedPolicy::CatchUp(NonZeroU32::new(2).unwrap()),
        overlap: OverlapPolicy::Parallel,
    };
    run(&mut s, 100, create(m)).unwrap();
    let e = Entity::Monitor(mid(1));
    let a = dispatch(&mut s, e);
    let b = dispatch(&mut s, e);
    assert_eq!(s.metrics().load().unfinished, 2);
    run(&mut s, 101, complete(e, b, Outcome::Completed)).unwrap();
    assert_eq!(
        run(&mut s, 101, complete(e, b, Outcome::Completed)),
        Err(CoreError::StaleLease)
    );
    run(&mut s, 101, complete(e, a, Outcome::Completed)).unwrap();
    assert_eq!(s.metrics().load().unfinished, 0);
    assert_eq!(s.next_wake_at(), Some(Timestamp(100)));
}
fn audit(s: &ShardState) {
    let actual = s.metrics().load();
    let mut expected = ShardMetricsSnapshot {
        index: s.index(),
        ..Default::default()
    };
    let mut due = Vec::new();
    let mut conditions = [0usize; 16];
    for m in s.monitors() {
        *expected.monitors_by_status.entry(m.status).or_default() += 1;
        *conditions.get_mut(usize::from(m.condition)).unwrap() += 1;
        if let Some(t) = m.next_due {
            due.push(t);
        }
        expected.unfinished += m.leases();
        if m.current_class == ClassId(0) {
            *expected.budget_occupancy.first_mut().unwrap() += m.leases();
        }
    }
    for (c, n) in conditions.into_iter().enumerate() {
        assert_eq!(actual.monitors_by_kind_condition.get(KindId(0), c as u8), n);
    }
    for j in s.jobs() {
        *expected.jobs_by_phase.entry(j.phase()).or_default() += 1;
        if let JobState::Scheduled { due_at } = j.state {
            due.push(due_at);
        }
        match j.state {
            JobState::Terminal {
                hold: RetentionHold::UntilFailureAck,
                ..
            } => expected.held_failures += 1,
            JobState::Terminal {
                hold: RetentionHold::UntilTerminalAck,
                ..
            } => expected.held_terminals += 1,
            JobState::Terminal { .. } => (),
            _ => {
                expected.unfinished += 1;
                if j.work.class == ClassId(0) {
                    *expected.budget_occupancy.first_mut().unwrap() += 1;
                }
            }
        }
    }
    due.retain(|t| *t <= s.now());
    expected.due_count = due.len();
    expected.oldest_due_ms = due.into_iter().min();
    expected.monitors_by_kind_condition = actual.monitors_by_kind_condition.clone();
    assert_eq!(actual.as_ref(), &expected);
}
proptest! {
    #[test]
    fn metrics_match_every_committed_prefix(ops in prop::collection::vec((0u8..17,0u8..8,0u64..50),1..180)){
        let mut s=setup();
        for (op,i,dt) in ops{
            let now=s.now().0+dt;
            let m=mid(i);let j=jid(i);
            let cmd=match op{
                0=>create(monitor(i)),
                1=>Command::Dispatch(Entity::Monitor(m)),
                2|3=>if let Some(f)=s.monitor(m).and_then(Monitor::in_flight){
                    complete(Entity::Monitor(m),f.started_token,policy(u16::from(op-2)))
                }else{create(monitor(i))},
                4=>Command::DeleteMonitor{id:m,expected:Revision(1)},
                5|6=>{let mut spec=job(i);spec.due_at=Timestamp(now+dt);if op==6{spec.hold=RetentionHold::UntilTerminalAck;}Command::SubmitJob(spec)}
                7=>Command::Dispatch(Entity::Job(j)),
                8=>Command::CancelJob(j),
                9=>Command::AcknowledgeTerminal(j),
                10=>Command::AcknowledgeFailure(j),
                11=>Command::ReclaimJobs(3),
                _=>if let Some(JobState::Running{started_token,..}|JobState::Cancelling{started_token,..})=s.job(j).map(|j|&j.state){
                    let out=match op{12=>Outcome::Completed,13=>Outcome::Skipped,14=>Outcome::Retryable{until:None,reason:String::new()},
                        15=>Outcome::PermanentFailure{reason:String::new()},_=>Outcome::Yield{until:Timestamp(now+1),checkpoint:cp(false),class:Some(ClassId(1))}};
                    complete(Entity::Job(j),*started_token,out)
                }else{Command::Dispatch(Entity::Job(j))}
            };
            s.advance_clock(Timestamp(now));
            let _=run(&mut s,now,cmd);
            audit(&s);
        }
    }
}

#[test]
fn reserved_capacity_and_failed_command_rollback() {
    let config = BudgetConfig {
        capacity: 2,
        groups: vec![AdmissionGroup {
            kinds: vec![KindId(0)],
            classes: Some(vec![ClassId(1)]),
            max_unfinished: 1,
            reserved_slots: 1,
        }],
    };
    let mut s = ShardState::new(ShardId(1), config).unwrap();
    let mut tx = TxOverlay::new(&s, 1, Timestamp(0)).unwrap();
    tx.stage(Command::InternKind("kind".into())).unwrap();
    tx.stage(Command::InternClass("reserved".into())).unwrap();
    tx.stage(Command::InternExecution(ExecutionSpec {
        timeout_ms: 1,
        retry_delay_ms: 0,
        retry_backoff: RetryBackoff::Fixed,
        max_failures: 1,
        resources: Default::default(),
    }))
    .unwrap();
    tx.stage(Command::SubmitJob(charged(1, "one", 1))).unwrap();
    assert_eq!(
        tx.stage(Command::SubmitJob(charged(2, "two", 2))),
        Err(CoreError::Capacity)
    );
    let mut r = charged(2, "two", 1);
    r.work.class = ClassId(1);
    tx.stage(Command::SubmitJob(r)).unwrap();
    let b = tx.into_delta_batch();
    s.apply_batch(&b);
    assert_eq!(s.quota("pool").unwrap().total, 2);
    assert_eq!(s.metrics().load().unfinished, 2);
    assert_eq!(s.metrics().load().budget_occupancy.first(), Some(&1));
}
#[test]
fn protected_progress_and_update_modes() {
    let mut s = setup();
    let e = Entity::Monitor(mid(1));
    let mut spec = monitor(1);
    spec.cadence = Cadence::CompletionDriven {
        min_spacing_ms: nz(10),
        carry_progress: true,
    };
    run(&mut s, 0, create(spec.clone())).unwrap();
    let token = dispatch(&mut s, e);
    let update = |mode| Command::UpsertMonitor {
        spec: spec.clone(),
        expected: Revision(1),
        mode,
    };
    assert_eq!(
        run(&mut s, 1, update(UpdateMode::ApplyWhenIdle)),
        Err(CoreError::NotReady)
    );
    run(&mut s, 1, update(UpdateMode::KeepInFlightContinue)).unwrap();
    run(
        &mut s,
        2,
        complete(
            e,
            token,
            Outcome::Yield {
                until: Timestamp(3),
                checkpoint: cp(false),
                class: None,
            },
        ),
    )
    .unwrap();
    s.advance_clock(Timestamp(3));
    let next = dispatch(&mut s, e);
    let bad = Checkpoint {
        data: Bytes::from(vec![0; 4097]),
        rebuildable: false,
    };
    assert_eq!(
        run(
            &mut s,
            3,
            complete(
                e,
                next,
                Outcome::Yield {
                    until: Timestamp(4),
                    checkpoint: bad,
                    class: None
                }
            )
        ),
        Err(CoreError::Invalid)
    );
    for invalid in [
        Outcome::Yield {
            until: Timestamp(9),
            checkpoint: cp(true),
            class: None,
        },
        Outcome::CompletionNext {
            next_due: Timestamp(5),
            skipped: false,
            progress: Some(cp(true)),
            class: None,
        },
        Outcome::CompletionNext {
            next_due: Timestamp(5),
            skipped: true,
            progress: None,
            class: None,
        },
        Outcome::CompletionNext {
            next_due: Timestamp(5),
            skipped: true,
            progress: Some(cp(false)),
            class: None,
        },
        Outcome::EmitBatch {
            next_due: Timestamp(5),
            checkpoint: cp(true),
            children: vec![job(4)],
            ack_failures: vec![],
        },
    ] {
        assert_eq!(
            run(&mut s, 3, complete(e, next, invalid)),
            Err(CoreError::Invalid)
        );
        assert_eq!(s.metrics().load().unfinished, 1);
        assert!(s.job(jid(4)).is_none());
    }
    run(
        &mut s,
        3,
        complete(
            e,
            next,
            Outcome::CompletionNext {
                next_due: Timestamp(5),
                skipped: false,
                progress: Some(cp(false)),
                class: None,
            },
        ),
    )
    .unwrap();
    assert_eq!(s.next_wake_at(), Some(Timestamp(13)));
    assert!(
        !s.monitor(mid(1))
            .unwrap()
            .checkpoint
            .as_ref()
            .unwrap()
            .rebuildable
    );
    s.advance_clock(Timestamp(13));
    let cancelled = dispatch(&mut s, e);
    spec.enabled = false;
    run(
        &mut s,
        14,
        Command::UpsertMonitor {
            spec,
            expected: Revision(2),
            mode: UpdateMode::ImmediateCancelInFlight,
        },
    )
    .unwrap();
    assert_eq!(
        run(&mut s, 14, complete(e, cancelled, Outcome::Completed)),
        Err(CoreError::StaleLease)
    );
    assert_eq!(s.next_wake_at(), None);
}
#[test]
fn invalid_inputs_are_redacted_and_batch_is_bounded() {
    let s = setup();
    let mut tx = TxOverlay::new(&s, 1, Timestamp(0)).unwrap();
    let mut invalid = job(1);
    invalid.work.payload = Bytes::from(vec![b'x'; 65537]);
    assert_eq!(
        tx.stage(Command::SubmitJob(invalid)),
        Err(CoreError::Invalid)
    );
    let message = tx
        .stage(Command::InternKind("secret payload".into()))
        .unwrap_err()
        .to_string();
    assert!(!message.contains("secret"));
    for _ in 0..64 {
        tx.stage(Command::InternClass(String::new())).unwrap();
    }
    assert_eq!(
        tx.stage(Command::InternKind("valid".into())),
        Err(CoreError::BatchFull)
    );
}

proptest! {
    #[test]
    fn overflow_heap_matches_reference(ops in prop::collection::vec((any::<u8>(),any::<u64>(),any::<bool>()),1..500)){
        let mut wheel=TimingWheel::default();
        let mut expected=std::collections::BTreeMap::new();
        for (id,t,remove) in ops{
            if remove{expected.remove(&id);wheel.remove(id);}
            else {expected.insert(id,Timestamp(t));wheel.arm(id,Timestamp(t));}
            prop_assert_eq!(wheel.next_wake_at(),expected.values().min().copied());
        }
        let mut ordered:Vec<_>=expected.into_iter().map(|(id,t)|(t,id)).collect();
        ordered.sort_unstable();
        for (t,id) in ordered{prop_assert_eq!(wheel.pop_due(t),Some(id));}
        prop_assert_eq!(wheel.next_wake_at(),None);
    }
}

#[test]
fn direct_replacement_releases_held_failure_only_if_accepted() {
    let mut s = setup();
    run(&mut s, 0, Command::SubmitJob(charged(1, "key", 1))).unwrap();
    let e = Entity::Job(jid(1));
    let t = dispatch(&mut s, e);
    assert_eq!(
        run(&mut s, 0, Command::SubmitJob(charged(2, "key", 1))),
        Err(CoreError::AdmissionOccupied)
    );
    run(
        &mut s,
        0,
        complete(
            e,
            t,
            Outcome::PermanentFailure {
                reason: "failure".into(),
            },
        ),
    )
    .unwrap();
    let mut tx = TxOverlay::new(&s, 1, Timestamp(1)).unwrap();
    assert_eq!(
        tx.stage(Command::SubmitJob(charged(2, "key", 4))),
        Err(CoreError::QuotaExhausted)
    );
    assert_eq!(
        tx.stage(Command::ReclaimJobs(1)),
        Ok(StageResult::Reclaimed(0))
    );
    assert_eq!(
        tx.stage(Command::SubmitJob(charged(2, "key", 1))),
        Ok(StageResult::Applied)
    );
    assert_eq!(
        tx.stage(Command::SubmitJob(charged(3, "key", 1))),
        Err(CoreError::AdmissionOccupied)
    );
    let batch = tx.into_delta_batch();
    assert_eq!(s.owner("key"), Some(jid(1)));
    assert!(s.job(jid(1)).unwrap().held_failure());
    s.apply_batch(&batch);
    assert_eq!(s.owner("key"), Some(jid(2)));
    assert_eq!(s.quota("pool").unwrap().total, 2);
    assert_eq!(s.metrics().load().held_failures, 0);
    assert_eq!(
        run(&mut s, 2, Command::ReclaimJobs(2)),
        Ok(StageResult::Reclaimed(1))
    );
    assert!(s.job(jid(1)).is_none());
    assert_eq!(s.owner("key"), Some(jid(2)));
    audit(&s);
}

fn edit(spec: MonitorSpec, revision: u64) -> Command {
    Command::UpsertMonitor {
        spec,
        expected: Revision(revision),
        mode: UpdateMode::ApplyWhenIdle,
    }
}
fn rule(action: NextScheduleAction, condition: u8) -> OutcomeRule {
    OutcomeRule {
        outcome_tag: condition.into(),
        variant: 0,
        next_schedule: action,
        counter_op: CounterOp::IncrementSlot {
            slot: 0,
            reset_other: false,
            cap: 10,
        },
        set_class: ClassTransition::ToHealthy,
        set_condition: Some(condition),
    }
}
#[test]
fn edits_preserve_cooling_backoff_and_parked_state() {
    for (condition, action, expected) in [
        (
            1,
            NextScheduleAction::FixedDelay { delay_ms: nz(42) },
            Some(Timestamp(43)),
        ),
        (
            2,
            NextScheduleAction::StreakBackoff {
                counter_slot: 0,
                base_ms: nz(19),
                max_ms: nz(50),
                park_at: None,
            },
            Some(Timestamp(20)),
        ),
        (3, NextScheduleAction::Park, None),
    ] {
        let mut s = setup();
        run(
            &mut s,
            0,
            Command::PutPolicy(SchedulePolicy {
                name: "cadence".into(),
                default_cadence_ms: nz(200),
                rules: vec![rule(action, condition)],
            }),
        )
        .unwrap();
        let mut spec = monitor(1);
        run(&mut s, 0, create(spec.clone())).unwrap();
        let e = Entity::Monitor(spec.id);
        let t = dispatch(&mut s, e);
        run(&mut s, 1, complete(e, t, policy(condition.into()))).unwrap();
        spec.initial_due = Timestamp(900);
        spec.work.payload_version = 2;
        if let Cadence::PolicyDriven { phase_seed, .. } = &mut spec.cadence {
            *phase_seed = 25;
        }
        run(&mut s, 2, edit(spec.clone(), 1)).unwrap();
        let m = s.monitor(spec.id).unwrap();
        assert_eq!(m.condition, condition);
        assert_eq!(m.streak_counters, [1, 0]);
        assert_eq!(m.current_class, ClassId(1));
        assert_eq!(m.payload_version, 2);
        assert_eq!(m.next_due, expected);
        assert_eq!(s.next_wake_at(), expected);
        spec.enabled = false;
        run(&mut s, 3, edit(spec.clone(), 2)).unwrap();
        assert_eq!(s.next_wake_at(), None);
        spec.enabled = true;
        run(&mut s, 4, edit(spec.clone(), 3)).unwrap();
        assert_eq!(s.next_wake_at(), expected.map(|_| spec.initial_due));
        assert_eq!(s.monitor(spec.id).unwrap().condition, condition);
        spec.reset_first_window = Some(0);
        run(&mut s, 5, edit(spec.clone(), 4)).unwrap();
        let m = s.monitor(spec.id).unwrap();
        assert_eq!(m.condition, 0);
        assert_eq!(m.streak_counters, [0; 2]);
        assert_eq!(m.current_class, ClassId(0));
        assert_eq!(s.next_wake_at(), Some(spec.initial_due));
        audit(&s);
    }
}
#[test]
fn edit_keeps_retry_until_cadence_variant_changes() {
    let mut s = setup();
    let mut spec = monitor(1);
    run(&mut s, 0, create(spec.clone())).unwrap();
    let e = Entity::Monitor(spec.id);
    let token = dispatch(&mut s, e);
    run(
        &mut s,
        1,
        complete(
            e,
            token,
            Outcome::Retryable {
                until: Some(Timestamp(60)),
                reason: String::new(),
            },
        ),
    )
    .unwrap();
    spec.initial_due = Timestamp(20);
    let continued = |spec, revision| Command::UpsertMonitor {
        spec,
        expected: Revision(revision),
        mode: UpdateMode::KeepInFlightContinue,
    };
    assert_eq!(
        run(&mut s, 2, edit(spec.clone(), 1)),
        Err(CoreError::NotReady)
    );
    run(&mut s, 2, continued(spec.clone(), 1)).unwrap();
    assert_eq!(s.monitor(spec.id).unwrap().failures, 1);
    assert_eq!(s.next_wake_at(), Some(Timestamp(60)));
    spec.cadence = Cadence::CompletionDriven {
        min_spacing_ms: nz(2),
        carry_progress: true,
    };
    assert_eq!(
        run(&mut s, 3, edit(spec.clone(), 2)),
        Err(CoreError::NotReady)
    );
    run(&mut s, 3, continued(spec.clone(), 2)).unwrap();
    assert_eq!(s.monitor(spec.id).unwrap().failures, 0);
    assert_eq!(s.next_wake_at(), Some(spec.initial_due));
}

#[test]
fn parallel_failure_and_backoff_cannot_move_the_advanced_cursor() {
    let mut s = setup();
    let mut spec = monitor(1);
    spec.cadence = Cadence::FixedInterval {
        anchor: Timestamp(0),
        interval_ms: nz(10),
        missed: MissedPolicy::Skip,
        overlap: OverlapPolicy::Parallel,
    };
    run(&mut s, 0, create(spec)).unwrap();
    let e = Entity::Monitor(mid(1));
    let a = dispatch(&mut s, e);
    s.advance_clock(Timestamp(10));
    let b = dispatch(&mut s, e);
    s.advance_clock(Timestamp(20));
    let c = dispatch(&mut s, e);
    for (token, out) in [
        (
            b,
            Outcome::PermanentFailure {
                reason: String::new(),
            },
        ),
        (
            a,
            Outcome::Retryable {
                until: Some(Timestamp(300)),
                reason: String::new(),
            },
        ),
        (c, Outcome::Deferred(Timestamp(400))),
    ] {
        run(&mut s, 21, complete(e, token, out)).unwrap();
        assert_eq!(s.next_wake_at(), Some(Timestamp(30)));
        assert_eq!(s.monitor(mid(1)).unwrap().next_window, 3);
    }
    s.advance_clock(Timestamp(30));
    assert_eq!(dispatch(&mut s, e).attempt, AttemptId(4));
}
#[test]
fn policy_overflow_is_invalid_and_never_parks_or_consumes_a_lease() {
    let mut s = setup();
    let p = SchedulePolicy {
        name: "cadence".into(),
        default_cadence_ms: nz(50),
        rules: vec![
            rule(NextScheduleAction::FixedDelay { delay_ms: nz(2) }, 1),
            rule(NextScheduleAction::PhaseAligned { period_ms: nz(20) }, 2),
            rule(
                NextScheduleAction::StreakBackoff {
                    counter_slot: 0,
                    base_ms: nz(2),
                    max_ms: nz(5),
                    park_at: None,
                },
                3,
            ),
            rule(NextScheduleAction::Park, 4),
        ],
    };
    run(&mut s, 0, Command::PutPolicy(p.clone())).unwrap();
    run(&mut s, 0, create(monitor(1))).unwrap();
    let e = Entity::Monitor(mid(1));
    let token = dispatch(&mut s, e);
    let original = s.monitor(mid(1)).unwrap();
    for tag in 0..=3 {
        let mut m = original.clone();
        assert_eq!(
            p.advance(&mut m, Timestamp(u64::MAX), tag, 0),
            Err(CoreError::Invalid)
        );
        assert!(&m == original);
    }
    let mut tx = TxOverlay::new(&s, 1, Timestamp(u64::MAX)).unwrap();
    for tag in 0..=3 {
        assert_eq!(
            tx.stage(complete(e, token, policy(tag))),
            Err(CoreError::Invalid)
        );
    }
    tx.stage(complete(e, token, policy(4))).unwrap();
    let batch = tx.into_delta_batch();
    s.apply_batch(&batch);
    assert_eq!(s.next_wake_at(), None);
    assert_eq!(s.metrics().load().unfinished, 0);
}
#[test]
fn quota_checks_bounds_and_inherits_other_lanes_until_rollover() {
    let mut s = setup();
    for (window, pool_limit, lane_limit) in [(0, 5, 4), (1, 0, 0), (1, 4, 5)] {
        let mut bad = charged(1, "a", 1);
        let q = bad.quota.as_mut().unwrap();
        q.window = window;
        q.pool_limit = pool_limit;
        q.lane_limit = lane_limit;
        assert_eq!(
            run(&mut s, 0, Command::SubmitJob(bad)),
            Err(CoreError::Invalid)
        );
        assert!(s.quota("pool").is_none());
    }
    run(&mut s, 0, Command::SubmitJob(charged(1, "a", 3))).unwrap();
    let mut tx = TxOverlay::new(&s, 1, Timestamp(1)).unwrap();
    let mut other = charged(2, "b", 1);
    other.quota.as_mut().unwrap().lane = "other".into();
    tx.stage(Command::SubmitJob(other)).unwrap();
    let mut third = charged(3, "c", 2);
    third.quota.as_mut().unwrap().pool_limit = 10;
    assert_eq!(
        tx.stage(Command::SubmitJob(third.clone())),
        Err(CoreError::QuotaExhausted)
    );
    third.quota.as_mut().unwrap().window = 2;
    tx.stage(Command::SubmitJob(third)).unwrap();
    let batch = tx.into_delta_batch();
    s.apply_batch(&batch);
    let w = s.quota("pool").unwrap();
    assert_eq!(w.window, 2);
    assert_eq!(w.total, 2);
    assert_eq!(w.lanes.len(), 1);
    assert_eq!(w.lanes.get("lane"), Some(&2));
}

#[test]
fn job_cannot_downgrade_protected_progress_on_yield() {
    let mut s = setup();
    let entity = Entity::Job(jid(1));
    run(&mut s, 0, Command::SubmitJob(job(1))).unwrap();
    let yield_progress = |token, rebuildable| {
        complete(
            entity,
            token,
            Outcome::Yield {
                until: Timestamp(0),
                checkpoint: cp(rebuildable),
                class: None,
            },
        )
    };
    let first = dispatch(&mut s, entity);
    run(&mut s, 0, yield_progress(first, false)).unwrap();
    let second = dispatch(&mut s, entity);
    assert_eq!(
        run(&mut s, 0, yield_progress(second, true)),
        Err(CoreError::Invalid)
    );
    assert!(s.job(jid(1)).unwrap().checkpoint == Some(cp(false)));
    run(&mut s, 0, complete(entity, second, Outcome::Completed)).unwrap();
}

#[test]
fn policy_and_fixed_rounds_retire_checkpoint_advance_window_and_guard_idle_updates() {
    let mut s = setup();
    let e = Entity::Monitor(mid(1));
    let mut spec = monitor(1);
    spec.reset_first_window = Some(7);
    run(&mut s, 0, create(spec.clone())).unwrap();

    // Round 7 step 1: yield protected checkpoint and switch class mid-round.
    let first = dispatch(&mut s, e);
    assert_eq!(s.monitor(mid(1)).unwrap().next_window, 7);
    run(
        &mut s,
        10,
        complete(
            e,
            first,
            Outcome::Yield {
                until: Timestamp(20),
                checkpoint: cp(false),
                class: Some(ClassId(1)),
            },
        ),
    )
    .unwrap();
    let yielded = s.monitor(mid(1)).unwrap();
    assert!(yielded.in_flight().is_none());
    assert!(yielded.has_protected_checkpoint());
    assert_eq!(yielded.next_window, 7);

    // ApplyWhenIdle must refuse updates while a protected single-round checkpoint is pending.
    let mut changed = spec.clone();
    changed.reset_first_window = Some(9);
    assert_eq!(
        run(&mut s, 15, edit(changed.clone(), 1)),
        Err(CoreError::NotReady)
    );
    let mut metadata_only = spec.clone();
    metadata_only.reset_first_window = None;
    metadata_only.work.payload_version = 2;
    assert_eq!(
        run(&mut s, 15, edit(metadata_only, 1)),
        Err(CoreError::NotReady)
    );

    // Round 7 step 2: Skipped cannot drop a protected checkpoint; PolicyResult retires it and advances window.
    s.advance_clock(Timestamp(20));
    let second = dispatch(&mut s, e);
    assert_eq!(
        run(&mut s, 20, complete(e, second, Outcome::Skipped)),
        Err(CoreError::Invalid)
    );
    assert!(s.monitor(mid(1)).unwrap().has_protected_checkpoint());
    run(&mut s, 20, complete(e, second, policy(0))).unwrap();
    let after = s.monitor(mid(1)).unwrap();
    assert!(after.checkpoint.is_none());
    assert_eq!(after.next_window, 8);
    assert_eq!(after.current_class, ClassId(1));

    // Once the round finishes, ApplyWhenIdle succeeds cleanly.
    run(&mut s, 25, edit(changed, 1)).unwrap();
    assert_eq!(s.monitor(mid(1)).unwrap().next_window, 9);

    // FixedInterval serial monitor also protects yielded checkpoints and retires them on Completed.
    let fixed_id = mid(2);
    let fixed_entity = Entity::Monitor(fixed_id);
    let mut fixed = monitor(2);
    fixed.cadence = Cadence::FixedInterval {
        anchor: Timestamp(100),
        interval_ms: nz(50),
        missed: MissedPolicy::Coalesce,
        overlap: OverlapPolicy::Serial,
    };
    fixed.reset_first_window = Some(0);
    run(&mut s, 100, create(fixed.clone())).unwrap();
    let f1 = dispatch(&mut s, fixed_entity);
    run(
        &mut s,
        105,
        complete(
            fixed_entity,
            f1,
            Outcome::Yield {
                until: Timestamp(110),
                checkpoint: cp(false),
                class: Some(ClassId(1)),
            },
        ),
    )
    .unwrap();
    let mut retuned = fixed.clone();
    retuned.cadence = Cadence::FixedInterval {
        anchor: Timestamp(100),
        interval_ms: nz(100),
        missed: MissedPolicy::Coalesce,
        overlap: OverlapPolicy::Serial,
    };
    assert_eq!(
        run(&mut s, 106, edit(retuned.clone(), 1)),
        Err(CoreError::NotReady)
    );
    s.advance_clock(Timestamp(110));
    let f2 = dispatch(&mut s, fixed_entity);
    assert_eq!(
        run(&mut s, 110, complete(fixed_entity, f2, Outcome::Skipped)),
        Err(CoreError::Invalid)
    );
    run(&mut s, 110, complete(fixed_entity, f2, Outcome::Completed)).unwrap();
    let done = s.monitor(fixed_id).unwrap();
    assert!(done.checkpoint.is_none());
    assert_eq!(done.current_class, ClassId(0));
    assert_eq!(done.next_window, 1);
    run(&mut s, 111, edit(retuned, 1)).unwrap();

    // CompletionDriven with carry_progress still allows pause/resume without reset,
    // but refuses ApplyWhenIdle reset while holding protected progress.
    let comp_id = mid(3);
    let comp_entity = Entity::Monitor(comp_id);
    let mut comp = monitor(3);
    comp.cadence = Cadence::CompletionDriven {
        min_spacing_ms: nz(10),
        carry_progress: true,
    };
    run(&mut s, 120, create(comp.clone())).unwrap();
    let c1 = dispatch(&mut s, comp_entity);
    run(
        &mut s,
        120,
        complete(
            comp_entity,
            c1,
            Outcome::CompletionNext {
                next_due: Timestamp(130),
                skipped: false,
                progress: Some(cp(false)),
                class: None,
            },
        ),
    )
    .unwrap();
    assert_eq!(s.monitor(comp_id).unwrap().next_window, 1);
    let mut reset_comp = comp.clone();
    reset_comp.reset_first_window = Some(0);
    assert_eq!(
        run(&mut s, 121, edit(reset_comp, 1)),
        Err(CoreError::NotReady)
    );
    comp.enabled = false;
    run(&mut s, 121, edit(comp, 1)).unwrap();
    assert!(s.monitor(comp_id).unwrap().has_protected_checkpoint());
    audit(&s);
}
