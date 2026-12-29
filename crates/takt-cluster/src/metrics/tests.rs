#![allow(clippy::unwrap_used)]
use super::*;
use takt_core::*;

#[test]
fn cached_ticks_do_not_allocate_and_still_publish_changes() {
    let mut s = ShardState::new(ShardId(1), BudgetConfig::default()).unwrap();
    for i in 0..70 {
        let mut tx = TxOverlay::new(&s, 1, Timestamp(1)).unwrap();
        if i == 0 {
            tx.stage(Command::InternExecution(ExecutionSpec {
                timeout_ms: 10,
                max_failures: 1,
                retry_delay_ms: 0,
                retry_backoff: RetryBackoff::Fixed,
                resources: Default::default(),
            }))
            .unwrap();
        }
        tx.stage(Command::InternKind(format!("kind{i}"))).unwrap();
        tx.stage(Command::UpsertMonitor {
            spec: MonitorSpec {
                id: MonitorId(Uuid::from_u128(u128::from(i) + 1)),
                enabled: true,
                initial_due: Timestamp(5),
                reset_first_window: None,
                cadence: Cadence::CompletionDriven {
                    min_spacing_ms: std::num::NonZeroU64::MIN,
                    carry_progress: false,
                },
                work: Work {
                    kind: KindId(i),
                    class: ClassId(0),
                    exec_spec: ExecutionSpecId(0),
                    payload_version: 1,
                    payload: Bytes::new(),
                },
            },
            expected: Revision(0),
            mode: UpdateMode::ApplyWhenIdle,
        })
        .unwrap();
        s.apply_batch(&tx.into_delta_batch());
    }
    let p = Probes::new(&Governor::default(), false);
    let mut gauges = ActorGauges::new(&p, &s);
    let hub = WorkerSessionHub::default();
    gauges.tick(&p, &s, &hub);
    s.advance_clock(Timestamp(1005));
    let counts = allocation_counter::measure(|| {
        for _ in 0..100 {
            gauges.tick(&p, &s, &hub);
        }
    });
    assert_eq!(counts.count_total, 0);
    let rendered = p.render();
    assert!(rendered.contains("takt_monitors_due{shard=\"1\",kind=\"<other>\"} 6"));
    assert!(!rendered.contains("kind69"));
}

#[test]
fn ha_actor_is_not_ready_before_first_membership_observation() {
    for ha in [false, true] {
        let probes = Probes::new(&Governor::default(), ha);
        probes.ready(true);
        assert_eq!(
            probes.readiness(),
            if ha {
                StatusCode::SERVICE_UNAVAILABLE
            } else {
                StatusCode::OK
            }
        );
    }
}
