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
                initial_due: Timestamp(if i == 64 { 0 } else { 5 }),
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
    let mut gauges = ActorGauges::new(&p, &[]);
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
    s.advance_clock(Timestamp(300_005));
    gauges.tick(&p, &s, &hub);
    let rendered = p.render();
    for (name, extra, value) in [
        ("immediate", "", 1),
        ("oldest_overdue_seconds", "", 300),
        ("overdue", r#",min_seconds="300""#, 5),
        ("overdue", r#",min_seconds="900""#, 0),
    ] {
        assert!(rendered.contains(&format!(
            r#"takt_monitors_{name}{{shard="1",kind="<other>"{extra}}} {value}"#
        )));
    }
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

#[tokio::test]
async fn multi_scrape_has_ordered_unique_headers_and_node_ingress() {
    use axum::{
        body::{Body, to_bytes},
        http::Request,
    };
    use tower::ServiceExt;
    let gov = Governor::new(
        [(
            "slots".to_owned(),
            takt_governor::ResourcePoolPolicy::new(3),
        )]
        .into(),
    )
    .unwrap();
    let groups = (0..=2)
        .map(|id| {
            let p = Probes::group(&gov, id);
            if id > 0 {
                p.rpc("control", "get_job", Instant::now(), None)
            }
            p
        })
        .collect();
    let scope = crate::scope::Scope::default();
    let (_membership, changes) = tokio::sync::watch::channel(0);
    let p = Probes::aggregate(|| true, &gov, groups, &scope, changes);
    p.rpc("worker", "session", Instant::now(), None);
    p.rpc(
        "governor",
        "acquire_batch",
        Instant::now(),
        Some(&tonic::Status::invalid_argument("denied")),
    );
    p.acquire("slots", Duration::from_millis(3), false);
    tokio::task::yield_now().await;
    assert!(p.0.cache.load().is_none());
    let response = p
        .http()
        .oneshot(Request::get("/metrics").body(Body::empty()).unwrap())
        .await
        .unwrap();
    scope.shutdown().await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let text = String::from_utf8(
        to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    let mut help = HashSet::new();
    let mut kinds = HashSet::new();
    let mut current = "";
    let mut series = HashSet::new();
    assert!(text.ends_with("# EOF\n"));
    assert_eq!(text.matches("# EOF").count(), 1);
    for line in text.lines() {
        if let Some(desc) = line.strip_prefix("# HELP ") {
            current = desc.split_whitespace().next().unwrap();
            assert!(help.insert(current));
        } else if let Some(desc) = line.strip_prefix("# TYPE ") {
            assert_eq!(desc.split_whitespace().next(), Some(current));
            assert!(kinds.insert(current));
        } else if line != "# EOF" {
            let sample = line.split_whitespace().next().unwrap();
            assert!(series.insert(sample), "{sample}");
            assert!(kinds.contains(current));
            let name = sample.split('{').next().unwrap();
            assert!(
                matches!(
                    name.strip_prefix(current),
                    Some("" | "_count" | "_sum" | "_bucket" | "_total")
                ),
                "{name}"
            );
        }
    }
    assert_eq!(help, kinds);
    for id in 0..=2 {
        assert!(text.contains(&format!("takt_shard_role{{shard=\"{id}\"")));
    }
    for (service, shard) in [
        ("worker", "node"),
        ("governor", "node"),
        ("control", "1"),
        ("control", "2"),
    ] {
        for metric in ["takt_rpc_requests_total", "takt_rpc_duration_seconds_count"] {
            assert!(text.lines().any(|l| l.starts_with(metric)
                && l.contains(&format!("service=\"{service}\""))
                && l.contains(&format!("shard=\"{shard}\""))
                && l.ends_with(" 1")));
        }
    }
    assert!(text.contains(
        "takt_governor_acquire_duration_seconds_count{pool=\"slots\",outcome=\"denied\"} 1"
    ));
    assert!(text.contains("takt_governor_pool_limit{pool=\"slots\"} 3"));
}
