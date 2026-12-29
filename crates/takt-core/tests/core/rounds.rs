//! Lease boundaries and round boundaries are independent.
use super::*;

fn fixed(overlap: OverlapPolicy) -> Cadence {
    Cadence::FixedInterval {
        anchor: Timestamp(0),
        interval_ms: nz(60_000),
        missed: MissedPolicy::Coalesce,
        overlap,
    }
}

fn page(next: u64) -> Outcome {
    Outcome::EmitBatch {
        next_due: Timestamp(next),
        checkpoint: cp(true),
        children: vec![job(2)],
        ack_failures: vec![],
    }
}

#[test]
fn pages_do_not_advance_a_serial_cursor_or_apply_missed_ticks_early() {
    let mut spec = monitor(1);
    for (cadence, terminal, final_window) in [
        (fixed(OverlapPolicy::Serial), Outcome::Completed, 8),
        (fixed(OverlapPolicy::Coalesce), Outcome::Completed, 10),
        (spec.cadence, policy(0), 8),
        (
            Cadence::CompletionDriven {
                min_spacing_ms: nz(5),
                carry_progress: false,
            },
            Outcome::CompletionNext {
                next_due: Timestamp(0),
                skipped: false,
                progress: None,
                class: None,
            },
            8,
        ),
    ] {
        let mut s = setup();
        let start = 7 * 60_000;
        spec.initial_due = Timestamp(start);
        spec.reset_first_window = Some(7);
        spec.cadence = cadence;
        let e = Entity::Monitor(spec.id);
        run(&mut s, start, create(spec.clone())).unwrap();
        let first = dispatch(&mut s, e);
        let resume = if final_window == 10 {
            600_001
        } else {
            start + 1
        };
        run(&mut s, start, complete(e, first, page(resume))).unwrap();
        assert!(s.job(jid(2)).is_some());
        let m = s.monitor(spec.id).unwrap();
        assert!(matches!(m.round, MonitorRound::Suspended));
        assert_eq!(m.next_due, Some(Timestamp(resume)));
        assert_eq!(m.next_window, 7);
        assert_eq!(m.leases(), 0);
        assert!(m.checkpoint.as_deref() == Some(&cp(true)));
        assert_eq!(
            run(&mut s, start, edit(spec.clone(), 1)),
            Err(CoreError::NotReady)
        );

        s.advance_clock(Timestamp(resume));
        let next = dispatch(&mut s, e);
        assert!(next.attempt.0 > first.attempt.0);
        assert_eq!(s.monitor(spec.id).unwrap().next_window, 7);
        assert_eq!(
            run(&mut s, resume, complete(e, first, Outcome::Completed)),
            Err(CoreError::StaleLease)
        );
        run(&mut s, resume, complete(e, next, terminal)).unwrap();
        let m = s.monitor(spec.id).unwrap();
        assert!(matches!(m.round, MonitorRound::Idle));
        assert_eq!(m.next_window, final_window);
        assert!(m.checkpoint.is_none());
        if matches!(cadence, Cadence::FixedInterval { .. }) {
            assert_eq!(m.next_due, Some(Timestamp(final_window * 60_000)));
        }
        run(&mut s, resume, edit(spec.clone(), 1)).unwrap();
        audit(&s);
    }
}

#[test]
fn a_suspended_round_blocks_idle_edits_even_with_a_matching_periodic_deadline() {
    for outcome in [
        Outcome::Deferred(Timestamp(0)),
        Outcome::Retryable {
            until: Some(Timestamp(0)),
            reason: String::new(),
        },
        Outcome::Yield {
            until: Timestamp(0),
            checkpoint: cp(true),
            class: None,
        },
    ] {
        let mut s = setup();
        let mut spec = monitor(1);
        spec.cadence = fixed(OverlapPolicy::Serial);
        let e = Entity::Monitor(spec.id);
        run(&mut s, 0, create(spec.clone())).unwrap();
        let lease = dispatch(&mut s, e);
        let mut tx = TxOverlay::new(&s, 1, Timestamp(0)).unwrap();
        tx.stage(complete(e, lease, outcome)).unwrap();
        let mut retimed = spec.clone();
        retimed.reset_first_window = Some(13);
        assert_eq!(tx.stage(edit(retimed.clone(), 1)), Err(CoreError::NotReady));
        s.apply_batch(&tx.into_delta_batch());
        let suspended = s.monitor(spec.id).unwrap().clone();
        assert!(matches!(suspended.round, MonitorRound::Suspended));
        assert_eq!(suspended.next_due, Some(Timestamp(0)));
        assert_eq!(s.active().len(), 0);
        assert_eq!(
            run(&mut s, 0, edit(spec.clone(), 1)),
            Err(CoreError::NotReady)
        );
        assert_eq!(
            run(&mut s, 0, edit(retimed.clone(), 1)),
            Err(CoreError::NotReady)
        );
        let continued = |spec| Command::UpsertMonitor {
            spec,
            expected: Revision(1),
            mode: UpdateMode::KeepInFlightContinue,
        };
        assert_eq!(
            run(&mut s, 0, continued(retimed.clone())),
            Err(CoreError::NotReady)
        );
        spec.cadence = fixed(OverlapPolicy::Parallel);
        assert_eq!(run(&mut s, 0, continued(spec)), Err(CoreError::NotReady));
        assert!(s.monitor(suspended.id) == Some(&suspended));
        run(
            &mut s,
            0,
            Command::UpsertMonitor {
                spec: retimed,
                expected: Revision(1),
                mode: UpdateMode::ImmediateCancelInFlight,
            },
        )
        .unwrap();
        let m = s.monitor(suspended.id).unwrap();
        assert!(matches!(m.round, MonitorRound::Idle));
        assert_eq!(m.next_window, 13);
        assert!(m.checkpoint.is_none());
        audit(&s);
    }
}

#[test]
fn terminal_failures_allow_an_explicit_idle_reset() {
    for tries in [1, 3] {
        let mut s = setup();
        let mut spec = monitor(1);
        spec.cadence = fixed(OverlapPolicy::Serial);
        let e = Entity::Monitor(spec.id);
        run(&mut s, 0, create(spec.clone())).unwrap();
        for _ in 0..tries {
            let lease = dispatch(&mut s, e);
            let result = if tries == 1 {
                Outcome::PermanentFailure {
                    reason: String::new(),
                }
            } else {
                Outcome::Retryable {
                    until: Some(Timestamp(0)),
                    reason: String::new(),
                }
            };
            run(&mut s, 0, complete(e, lease, result)).unwrap();
        }
        let m = s.monitor(spec.id).unwrap();
        assert!(matches!(m.round, MonitorRound::Idle));
        assert_eq!(m.next_due, None);
        assert_eq!(m.failures, tries);
        spec.reset_first_window = Some(1);
        run(&mut s, 0, edit(spec, 1)).unwrap();
        assert_eq!(s.next_wake_at(), Some(Timestamp(60_000)));
        audit(&s);
    }
}

#[test]
fn parallel_pages_are_rejected_atomically_and_recovery_keeps_the_dispatch_cursor() {
    let mut s = setup();
    let mut spec = monitor(1);
    spec.cadence = fixed(OverlapPolicy::Parallel);
    let e = Entity::Monitor(spec.id);
    run(&mut s, 0, create(spec.clone())).unwrap();
    let first = dispatch(&mut s, e);
    s.advance_clock(Timestamp(60_000));
    let second = dispatch(&mut s, e);
    let before = s.monitor(spec.id).unwrap().clone();
    for token in [first, second] {
        let outcome = Outcome::Yield {
            until: Timestamp(60_001),
            checkpoint: cp(false),
            class: Some(ClassId(1)),
        };
        assert_eq!(
            run(&mut s, 60_000, complete(e, token, outcome)),
            Err(CoreError::Invalid)
        );
        assert!(s.monitor(spec.id).unwrap() == &before);
    }
    assert_eq!(
        run(&mut s, 60_000, complete(e, second, page(60_001))),
        Err(CoreError::Invalid)
    );
    assert!(s.job(jid(2)).is_none());
    assert_eq!(s.monitor(spec.id).unwrap().leases(), 2);
    run(&mut s, 60_000, complete(e, second, Outcome::Completed)).unwrap();
    assert_eq!(
        s.monitor(spec.id)
            .unwrap()
            .in_flight()
            .unwrap()
            .started_token,
        first
    );
    let mut tx = TxOverlay::new(&s, 2, Timestamp(60_001)).unwrap();
    tx.stage(Command::RecoverInFlight {
        entity: e,
        retry_at: Timestamp(60_002),
    })
    .unwrap();
    s.apply_batch(&tx.into_delta_batch());
    let m = s.monitor(spec.id).unwrap();
    assert!(matches!(m.round, MonitorRound::Idle));
    assert_eq!(m.next_window, 2);
    assert_eq!(m.next_due, Some(Timestamp(120_000)));
    audit(&s);
}
