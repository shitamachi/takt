#![allow(clippy::unwrap_used, clippy::panic)]
use prost::Message;
use takt_core::{self as c, Command, ShardState, Timestamp, TxOverlay};
use takt_proto::{decode, v1::*, view};
fn state() -> ShardState {
    ShardState::new(c::ShardId(1), Default::default()).unwrap()
}
fn execution() -> ExecutionSpec {
    ExecutionSpec {
        timeout_ms: 100,
        retry_delay_ms: 1,
        backoff: Some(execution_spec::Backoff::Exponential(ExponentialBackoff {
            max_delay_ms: u64::MAX,
        })),
        max_failures: 2,
        resources: vec![ResourceDemand {
            resource: "r".into(),
            units: 2,
            tokens: 4,
            release_early: true,
        }],
    }
}
#[test]
fn monitor_inputs_survive_progress_and_snapshot_undo() {
    let mut s = state();
    let id = c::MonitorId(c::Uuid::from_u128(33));
    let m = MonitorSpec {
        id: id.0.to_string(),
        shard_key: "key".into(),
        enabled: true,
        work: Some(WorkPayload {
            kind: "work".into(),
            payload_version: u32::MAX,
            payload: vec![21, 3, 5],
        }),
        execution: Some(execution()),
        initial_class: "initial".into(),
        cadence: Some(monitor_spec::Cadence::CompletionDriven(
            CompletionDrivenCadence {
                initial_due_ms: 50,
                min_spacing_ms: 1,
                carry_progress: true,
            },
        )),
        cursor_mode: CursorUpdateMode::Reset as i32,
        reset_first_window: 18,
    };
    let mut tx = TxOverlay::new(&s, 1, Timestamp(120)).unwrap();
    let request = |spec, expected_revision| UpsertMonitorRequest {
        spec: Some(spec),
        expected_revision,
        update_mode: UpdateMode::ApplyWhenIdle as i32,
    };
    decode::upsert(&mut tx, request(m.clone(), 0)).unwrap();
    let entity = c::Entity::Monitor(id);
    let c::StageResult::Dispatched(token) = tx.stage(Command::Dispatch(entity)).unwrap() else {
        panic!("dispatch")
    };
    tx.stage(Command::Complete {
        entity,
        token,
        outcome: c::Outcome::Completed,
    })
    .unwrap();
    s.apply_batch(&tx.into_delta_batch());
    let before = view::detail(&s, id).unwrap();
    assert_eq!(before.spec, Some(m.clone()));
    assert_ne!(before.summary.as_ref().unwrap().next_due_ms, Some(50));
    let mut restore = c::Restore::new(s.begin_cut().unwrap()).unwrap();
    let mut tx = TxOverlay::new(&s, 2, Timestamp(122)).unwrap();
    decode::upsert(
        &mut tx,
        request(
            MonitorSpec {
                shard_key: "new".into(),
                ..m
            },
            1,
        ),
    )
    .unwrap();
    s.apply_batch(&tx.into_delta_batch());
    while let Some(chunk) = s.capture(2) {
        restore.extend(chunk);
    }
    assert_eq!(view::detail(&restore.finish(), id).unwrap(), before);
    assert_ne!(view::detail(&s, id).unwrap(), before);
}
#[test]
fn policy_roundtrip_checks_narrowing() {
    use outcome_rule::NextSchedule;
    let mut s = state();
    let mut p = SchedulePolicy {
        name: "calendar".into(),
        default_cadence_ms: 1,
        rules: vec![OutcomeRule {
            outcome_tag: 31,
            variant: 255,
            next_schedule: Some(NextSchedule::StreakBackoff(StreakBackoffAction {
                counter_slot: 1,
                base_ms: 1,
                max_ms: u64::MAX,
                park_at: 65535,
            })),
            counter_op: Some(CounterOp {
                kind: CounterOpKind::IncrementSlot as i32,
                slot: 1,
                cap: 65535,
                reset_other: true,
            }),
            class_transition: Some(ClassTransition {
                kind: ClassTransitionKind::ToFixed as i32,
                fixed_class: "healthy".into(),
            }),
            set_condition: Some(0),
        }],
    };
    let mut tx = TxOverlay::new(&s, 1, Timestamp(1)).unwrap();
    let decoded = decode::policy(&mut tx, p.clone()).unwrap();
    tx.stage(Command::PutPolicy(decoded)).unwrap();
    s.apply_batch(&tx.into_delta_batch());
    assert_eq!(
        view::policy(&s, s.policy(c::PolicyId(0)).unwrap()).unwrap(),
        p
    );
    let mut tx = TxOverlay::new(&s, 1, Timestamp(2)).unwrap();
    p.rules.first_mut().unwrap().variant = 256;
    assert!(matches!(
        decode::policy(&mut tx, p),
        Err(c::CoreError::Invalid)
    ));
    for until_ms in [None, Some(0), Some(u64::MAX)] {
        let o = Outcome {
            kind: Some(outcome::Kind::Retryable(OutcomeRetryable {
                until_ms,
                reason: String::new(),
            })),
        };
        let value = Outcome::decode(o.encode_to_vec().as_slice()).unwrap();
        assert!(
            matches!(decode::outcome(&mut tx,value),Ok(c::Outcome::Retryable{until,..}) if until.map(|t|t.0)==until_ms)
        );
    }
}
#[test]
fn full_page_is_one_command_and_debug_is_redacted() {
    let s = state();
    let mut tx = TxOverlay::new(&s, 1, Timestamp(1)).unwrap();
    let children = (1..=64)
        .map(|i| JobSpec {
            id: c::Uuid::from_u128(i).to_string(),
            work: Some(WorkPayload {
                kind: format!("w{i}"),
                payload: vec![197, 198, 199],
                payload_version: 1,
            }),
            execution: Some(execution()),
            admission_class: format!("class{i}"),
            namespace: "test".into(),
            idempotency_key: i.to_string(),
            retention_hold: RetentionHold::Reclaimable as i32,
            ..Default::default()
        })
        .collect();
    let page = Outcome {
        kind: Some(outcome::Kind::EmitBatch(OutcomeEmitBatch {
            children,
            ..Default::default()
        })),
    };
    assert!(!format!("{page:?}").contains("197"));
    assert!(
        matches!(decode::outcome(&mut tx,page),Ok(c::Outcome::EmitBatch{children,..}) if children.len()==64)
    );
}
