//! Round identity over durable advances, snapshot cuts and term changes.
use super::*;

fn assert_legacy_encoding(m: &Monitor) {
    let legacy = postcard::to_stdvec(&m.in_flight()).unwrap();
    assert_eq!(postcard::to_stdvec(&m.round).unwrap(), legacy);
    assert!(postcard::from_bytes::<MonitorRound>(&legacy).unwrap() == m.round);
}

#[tokio::test(start_paused = true)]
async fn deferred_and_paged_round_survives_wal_snapshot_and_lease_recovery() {
    let mut n = Node::new(1);
    let id = MonitorId(Uuid::from_u128(23));
    let entity = Entity::Monitor(id);
    let anchor = n.clock.now();
    let upsert = |revision, interval| Command::UpsertMonitor {
        spec: MonitorSpec {
            id,
            enabled: true,
            work: work(),
            cadence: Cadence::FixedInterval {
                anchor,
                interval_ms: NonZeroU64::new(interval).unwrap(),
                missed: MissedPolicy::Coalesce,
                overlap: OverlapPolicy::Serial,
            },
            initial_due: anchor,
            reset_first_window: Some(0),
        },
        expected: Revision(revision),
        mode: UpdateMode::ApplyWhenIdle,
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
        upsert(0, 60_000),
    ]);
    assert_legacy_encoding(n.s.monitor(id).unwrap());
    let lease = n.run(entity);
    assert_legacy_encoding(n.s.monitor(id).unwrap());
    let due = Timestamp(anchor.0 + 1);
    n.finish(entity, lease, Outcome::Deferred(due));
    n.crash();
    n.rejected(upsert(1, 120_000), CoreError::NotReady);
    n.snapshot();
    n.crash();
    n.rejected(upsert(1, 120_000), CoreError::NotReady);
    let m = n.s.monitor(id).unwrap();
    assert!(m.checkpoint.is_none());
    assert_eq!(m.next_due, Some(due));
    assert_eq!(postcard::to_stdvec(&m.round).unwrap(), [2]);
    assert!(postcard::from_bytes::<Option<Box<MonitorInFlight>>>(&[2]).is_err());

    n.clock.advance(1);
    let interrupted = n.run(entity);
    n.crash();
    n.stage([Command::RecoverInFlight {
        entity,
        retry_at: n.clock.now(),
    }]);
    n.rejected(
        Command::Complete {
            entity,
            token: interrupted,
            outcome: Outcome::Completed,
        },
        CoreError::StaleLease,
    );
    n.rejected(upsert(1, 120_000), CoreError::NotReady);
    for index in 1..=2 {
        let token = n.run(entity);
        let checkpoint = Checkpoint {
            data: Bytes::from(vec![index]),
            rebuildable: false,
        };
        n.spent += 1;
        let child = job(index.into());
        let child_id = child.id;
        n.finish(
            entity,
            token,
            Outcome::EmitBatch {
                next_due: n.clock.now(),
                checkpoint: checkpoint.clone(),
                children: vec![child],
                ack_failures: vec![],
            },
        );
        if index == 1 {
            n.snapshot();
        }
        n.crash();
        let m = n.s.monitor(id).unwrap();
        assert!(matches!(m.round, MonitorRound::Suspended));
        assert!(m.checkpoint.as_deref() == Some(&checkpoint));
        assert_eq!(m.next_window, 0);
        assert_eq!(m.revision, Revision(1));
        assert!(n.s.job(child_id).is_some());
        n.rejected(upsert(1, 120_000), CoreError::NotReady);
    }
    let last = n.run(entity);
    n.finish(entity, last, Outcome::Completed);
    n.crash();
    let m = n.s.monitor(id).unwrap();
    assert_eq!(m.next_due, Some(Timestamp(anchor.0 + 60_000)));
    assert_eq!(m.next_window, 1);
    assert!(m.checkpoint.is_none());
    assert_legacy_encoding(m);
    n.stage([upsert(1, 120_000)]);
}
