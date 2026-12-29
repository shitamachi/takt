#![allow(clippy::unwrap_used, clippy::indexing_slicing)]
use std::time::Duration;
use takt_core::{AttemptId, FencingToken, ShardId};
use takt_governor::*;
use tokio::time::{Instant, advance};
fn key(id: u64) -> LeaseKey {
    LeaseKey {
        id,
        token: FencingToken {
            shard: ShardId(1),
            term: 1,
            log_index: id,
            attempt: AttemptId(1),
        },
    }
}
fn add(g: &Governor, id: u64) {
    assert!(
        g.reserve(key(id), Instant::now() + Duration::from_secs(30), &[])
            .unwrap()
            .is_none()
    );
}
fn pool() -> ResourcePoolPolicy {
    ResourcePoolPolicy::scoped(1)
}
fn call(n: &str) -> AcquireDemand {
    AcquireDemand::scoped(n, 1)
}
#[tokio::test(start_paused = true)]
async fn unrelated_traffic_never_repolls() {
    let g = Governor::new(
        [
            ("a".into(), pool()),
            ("b".into(), pool()),
            ("c".into(), pool()),
        ]
        .into(),
    )
    .unwrap();
    add(&g, 1);
    add(&g, 2);
    g.acquire_batch(key(1), &[call("b")], false).await.unwrap();
    let other = g.clone();
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    let polls = Arc::new(AtomicUsize::new(0));
    let observed = polls.clone();
    let waiter = tokio::spawn(async move {
        let ds = [call("a"), call("b")];
        let mut pending = std::pin::pin!(other.acquire_batch(key(2), &ds, true));
        std::future::poll_fn(|cx| {
            observed.fetch_add(1, Ordering::Relaxed);
            pending.as_mut().poll(cx)
        })
        .await
    });
    tokio::task::yield_now().await;
    assert_eq!(g.usage()[0].used, 0);
    assert_eq!(g.usage()[1].waiting, [1, 0, 0]);
    assert_eq!(polls.load(Ordering::Relaxed), 1);
    let before = g.evaluations();
    for _ in 0..10000 {
        let grants = g.acquire_batch(key(1), &[call("c")], false).await.unwrap();
        g.report(key(1), "c", grants[0].ticket, CallOutcome::Healthy)
            .unwrap();
        tokio::task::yield_now().await;
    }
    assert_eq!(g.evaluations() - before, 10000);
    assert_eq!(polls.load(Ordering::Relaxed), 1);
    g.close(key(1));
    assert_eq!(waiter.await.unwrap().unwrap().len(), 2);
    g.close(key(2));
    assert!(g.usage().iter().all(|u| u.used == 0 && u.waiting == [0; 3]));
}
#[tokio::test(start_paused = true)]
async fn timers_probes_and_cancellation() {
    let mut p = ResourcePoolPolicy::rate_limited(1, 2, 1);
    p.acquire_on_charge = true;
    p.circuit = Some(CircuitPolicy::new(1, 100, 500));
    let g = Governor::new([("p".into(), p)].into()).unwrap();
    add(&g, 1);
    add(&g, 2);
    let ds = [call("p")];
    let t = g.acquire_batch(key(1), &ds, true).await.unwrap()[0].ticket;
    for _ in 0..2 {
        g.report(key(1), "p", t, CallOutcome::ResourceFailure)
            .unwrap();
    }
    assert_eq!(g.usage()[0].failures, 1);
    assert!(matches!(
        g.acquire_batch(key(2), &ds, false).await,
        Err(Error::Deferred(Cause::Circuit, 100))
    ));
    advance(Duration::from_millis(100)).await;
    assert!(matches!(
        g.acquire_batch(key(2), &ds, false).await,
        Err(Error::Deferred(Cause::Rate, 400))
    ));
    g.acquire_batch(key(2), &ds, true).await.unwrap();
    let other = g.clone();
    let w = tokio::spawn(async move { other.acquire_batch(key(1), &[call("p")], true).await });
    tokio::task::yield_now().await;
    assert_eq!(g.usage()[0].waiting, [0, 0, 1]);
    w.abort();
    let _ = w.await;
    assert_eq!(g.usage()[0].waiting, [0; 3]);
    g.close(key(2));
    assert_eq!(g.usage()[0].state, CircuitState::HalfOpen);
    let t = g.acquire_batch(key(1), &ds, true).await.unwrap()[0].ticket;
    g.report(key(1), "p", t, CallOutcome::Healthy).unwrap();
    assert_eq!(g.usage()[0].state, CircuitState::Closed);
}
#[tokio::test(start_paused = true)]
async fn deadline_wakes_capacity_and_declared_release_is_guarded() {
    let g = Governor::new(
        [
            ("p".into(), pool()),
            ("base".into(), ResourcePoolPolicy::new(1)),
        ]
        .into(),
    )
    .unwrap();
    let initial = takt_core::ResourceDemand {
        resource: "base".into(),
        units: 1,
        tokens: 0,
        release_early: true,
    };
    let end = Instant::now() + Duration::from_millis(50);
    g.reserve(key(1), end, &[initial]).unwrap();
    add(&g, 2);
    let t = g
        .acquire_batch(
            key(1),
            &[AcquireDemand::declared("base", 1), call("p")],
            false,
        )
        .await
        .unwrap()[0]
        .ticket;
    assert_eq!(g.release(key(1), "base"), Err(Error::Invalid));
    g.report(key(1), "base", t, CallOutcome::Healthy).unwrap();
    g.release(key(1), "base").unwrap();
    let other = g.clone();
    let waiter = tokio::spawn(async move { other.acquire_batch(key(2), &[call("p")], true).await });
    tokio::task::yield_now().await;
    assert_eq!(g.usage()[1].waiting, [1, 0, 0]);
    advance(Duration::from_millis(51)).await;
    waiter.await.unwrap().unwrap();
    g.close(key(2));
    assert_eq!(g.usage()[1].used, 0);
}

#[tokio::test(start_paused = true)]
async fn declared_zero_token_verifies_reservation_without_charging_or_blocking_release() {
    let mut base = ResourcePoolPolicy::rate_limited(1, 1, 1);
    base.circuit = Some(CircuitPolicy::new(1, 50, 100));
    let g = Governor::new([("base".into(), base), ("p".into(), pool())].into()).unwrap();
    let initial = takt_core::ResourceDemand {
        resource: "base".into(),
        units: 1,
        tokens: 1,
        release_early: true,
    };
    let end = Instant::now() + Duration::from_millis(200);
    g.reserve(key(1), end, &[initial]).unwrap();
    add(&g, 2);

    // Rate bucket is empty (1/1 spent at dispatch), yet 0-token declared check succeeds with no ticket.
    let grants = g
        .acquire_batch(key(1), &[AcquireDemand::declared("base", 0)], false)
        .await
        .unwrap();
    assert!(grants.is_empty());

    // Scoped 0-token demand and unreserved declared demand remain invalid.
    assert_eq!(
        g.acquire_batch(key(1), &[AcquireDemand::scoped("p", 0)], false)
            .await
            .unwrap_err(),
        Error::Invalid
    );
    assert_eq!(
        g.acquire_batch(key(2), &[AcquireDemand::declared("base", 0)], false)
            .await
            .unwrap_err(),
        Error::Invalid
    );
    assert_eq!(
        g.acquire_batch(key(1), &[AcquireDemand::declared("p", 0)], false)
            .await
            .unwrap_err(),
        Error::Invalid
    );

    // Mixed batch verifies declared reservation and only issues a ticket for the positive call.
    let mixed = g
        .acquire_batch(
            key(1),
            &[AcquireDemand::declared("base", 0), call("p")],
            false,
        )
        .await
        .unwrap();
    assert_eq!(mixed.len(), 1);
    assert_eq!(mixed[0].pool, "p");
    g.report(key(1), "p", mixed[0].ticket, CallOutcome::Healthy)
        .unwrap();

    // Early release is not blocked by any synthetic call ticket from 0-token checks.
    g.release(key(1), "base").unwrap();
    assert_eq!(
        g.acquire_batch(key(1), &[AcquireDemand::declared("base", 0)], false)
            .await
            .unwrap_err(),
        Error::Invalid
    );

    // Closed lease is fenced.
    g.close(key(1));
    assert_eq!(
        g.acquire_batch(key(1), &[AcquireDemand::declared("base", 0)], false)
            .await
            .unwrap_err(),
        Error::Fenced
    );
    g.close(key(2));
}

#[tokio::test(start_paused = true)]
async fn one_slot_wakes_one_waiter_in_order() {
    let gov = Governor::new([("p".into(), pool())].into()).unwrap();
    add(&gov, 1);
    gov.acquire_batch(key(1), &[call("p")], false)
        .await
        .unwrap();
    let mut waiting = Vec::new();
    for id in 2..=33 {
        add(&gov, id);
        let g = gov.clone();
        waiting.push(tokio::spawn(async move {
            g.acquire_batch(key(id), &[call("p")], true).await.unwrap();
        }));
        tokio::task::yield_now().await;
    }
    for (i, waiter) in waiting.into_iter().enumerate() {
        let before = gov.evaluations();
        gov.close(key(i as u64 + 1));
        tokio::task::yield_now().await;
        assert!(waiter.is_finished());
        waiter.await.unwrap();
        assert_eq!(gov.evaluations(), before + 1);
    }
}

#[test]
fn synchronous_deadlines_do_not_require_a_runtime() {
    let gov = Governor::default();
    gov.reserve(key(1), Instant::now() + Duration::from_millis(5), &[])
        .unwrap();
    std::thread::sleep(Duration::from_millis(10));
    add(&gov, 1);
}

#[tokio::test(start_paused = true)]
async fn freed_capacity_rechecks_rate_deadline() {
    let mut policy = ResourcePoolPolicy::scoped(1);
    policy.per_second = 1;
    policy.burst = 1;
    let governor = Governor::new([("p".into(), policy)].into()).unwrap();
    add(&governor, 1);
    add(&governor, 2);
    governor
        .acquire_batch(key(1), &[call("p")], false)
        .await
        .unwrap();
    let waiting = governor.clone();
    let next = tokio::spawn(async move { waiting.acquire_batch(key(2), &[call("p")], true).await });
    tokio::task::yield_now().await;
    assert_eq!(governor.usage()[0].waiting, [1, 0, 0]);
    governor.close(key(1));
    tokio::task::yield_now().await;
    assert_eq!(governor.usage()[0].waiting, [0, 1, 0]);
    advance(Duration::from_secs(1)).await;
    assert!(next.await.unwrap().is_ok());
}

async fn assert_pending<F: Future>(mut future: std::pin::Pin<&mut F>) {
    let poll = std::future::poll_fn(|cx| std::task::Poll::Ready(future.as_mut().poll(cx))).await;
    assert!(poll.is_pending());
}

#[tokio::test(start_paused = true)]
async fn compound_waiter_moving_to_another_pool_passes_on_capacity() {
    let governor = Governor::new([("a".into(), pool()), ("b".into(), pool())].into()).unwrap();
    for id in 1..=3 {
        add(&governor, id);
    }
    let taken = governor
        .acquire_batch(key(1), &[call("a"), call("b")], false)
        .await
        .unwrap();
    let both = [call("a"), call("b")];
    let only_a = [call("a")];
    let mut first = std::pin::pin!(governor.acquire_batch(key(2), &both, true));
    let mut second = std::pin::pin!(governor.acquire_batch(key(3), &only_a, true));
    assert_pending(first.as_mut()).await;
    assert_pending(second.as_mut()).await;
    governor
        .report(key(1), "a", taken[0].ticket, CallOutcome::Healthy)
        .unwrap();
    assert_pending(first.as_mut()).await;
    assert_eq!(governor.usage()[1].waiting, [1, 0, 0]);
    tokio::time::timeout(Duration::from_millis(10), second)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn failed_half_open_probe_rearms_existing_circuit_waiter() {
    let mut policy = pool();
    policy.circuit = Some(CircuitPolicy::new(1, 10, 100));
    let governor = Governor::new([("p".into(), policy)].into()).unwrap();
    add(&governor, 1);
    add(&governor, 2);
    let demand = [call("p")];
    let fail = |ticket| {
        governor
            .report(key(1), "p", ticket, CallOutcome::ResourceFailure)
            .unwrap()
    };
    fail(
        governor
            .acquire_batch(key(1), &demand, false)
            .await
            .unwrap()[0]
            .ticket,
    );
    advance(Duration::from_millis(10)).await;
    let probe = governor
        .acquire_batch(key(1), &demand, false)
        .await
        .unwrap();
    let mut waiting = std::pin::pin!(governor.acquire_batch(key(2), &demand, true));
    assert_pending(waiting.as_mut()).await;
    fail(probe[0].ticket);
    let at = Instant::now();
    tokio::time::timeout(Duration::from_millis(50), waiting)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(at.elapsed(), Duration::from_millis(20));
}
