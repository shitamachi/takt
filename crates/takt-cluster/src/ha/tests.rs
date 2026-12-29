#![allow(clippy::unwrap_used, clippy::panic, clippy::indexing_slicing)]
use super::{ClusterConfig, Member};
use crate::{Config, Engine};
use openraft::async_runtime::watch::WatchReceiver;
use sha2::{Digest, Sha256};
use std::{
    net::TcpListener,
    num::NonZeroU64,
    time::{Duration, Instant},
};
use takt_core::*;

fn configs() -> Vec<ClusterConfig> {
    let ports: Vec<_> = (0..6)
        .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let members: Vec<_> = (0..3)
        .map(|i| Member {
            zone: String::new(),
            id: i + 1,
            raft_addr: ports[i as usize].local_addr().unwrap().to_string(),
            client_addr: ports[i as usize + 3].local_addr().unwrap().to_string(),
        })
        .collect();
    members
        .iter()
        .map(|m| ClusterConfig {
            total_shards: None,
            join_only: false,
            node_id: m.id,
            cluster_id: "replication".into(),
            bootstrap_node: 1,
            listen: Some(m.raft_addr.parse().unwrap()),
            members: members.clone(),
            forwarding: None,
            snapshot_logs: Some(50000),
            tls_cert: None,
            tls_key: None,
            tls_ca: None,
        })
        .collect()
}
async fn wait(f: impl Fn() -> bool) {
    tokio::time::timeout(Duration::from_secs(45), async {
        while !f() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
}
async fn canonical(e: &Engine, n: usize) -> [u8; 32] {
    e.call(move |a| {
        let s = &mut a.port.state;
        let mut h = s.begin_cut()?;
        h.now = s.committed_now();
        assert_eq!(h.monitors, n);
        let mut hash = Sha256::new();
        hash.update(postcard::to_stdvec(&h).unwrap());
        let mut rows = vec![];
        while let Some(row) = s.capture(1) {
            if !row.is_empty() {
                rows.push(postcard::to_stdvec(&row).unwrap());
            }
        }
        rows.sort_unstable();
        for row in rows {
            hash.update((row.len() as u64).to_le_bytes());
            hash.update(row);
        }
        Ok(hash.finalize().into())
    })
    .await
    .unwrap()
}
async fn replicate(n: usize) {
    let dir = tempfile::tempdir().unwrap();
    let configs = configs();
    let boot = |i: usize| {
        Engine::open_ha(
            Config {
                data_dir: dir.path().join(i.to_string()),
                dispatch: false,
                ..Default::default()
            },
            configs[i].clone(),
            None,
        )
    };
    let a = boot(0).await.unwrap();
    assert_eq!(
        a.probes.readiness(),
        axum::http::StatusCode::SERVICE_UNAVAILABLE
    );
    let b = boot(1).await.unwrap();
    let lead = a.cluster.as_ref().unwrap();
    wait(|| lead.serving()).await;
    wait(|| a.probes.readiness().is_success()).await;
    let start_time = Instant::now();
    for start in (0..n).step_by(60) {
        a.mutate(move |a| {
            Box::pin(async move {
                a.port
                    .transact(|tx| {
                        let work = Work {
                            kind: KindId(0),
                            class: ClassId(0),
                            exec_spec: ExecutionSpecId(0),
                            payload_version: 1,
                            payload: Bytes::new(),
                        };
                        if start == 0 {
                            tx.stage(Command::InternKind("test".into()))?;
                            tx.stage(Command::InternExecution(ExecutionSpec {
                                timeout_ms: 1000,
                                max_failures: 1,
                                retry_delay_ms: 0,
                                retry_backoff: RetryBackoff::Fixed,
                                resources: Default::default(),
                            }))?;
                            tx.stage(Command::PutPolicy(SchedulePolicy {
                                name: "policy".into(),
                                default_cadence_ms: NonZeroU64::MIN,
                                rules: vec![],
                            }))?;
                        }
                        for i in start..(start + 60).min(n) {
                            let id = Uuid::from_u128(i as u128 + 1);
                            let cmd = Command::UpsertMonitor {
                                spec: MonitorSpec {
                                    id: MonitorId(id),
                                    work: work.clone(),
                                    enabled: true,
                                    cadence: Cadence::PolicyDriven {
                                        policy: PolicyId(0),
                                        healthy_class: ClassId(0),
                                        phase_seed: i as u32,
                                    },
                                    initial_due: Timestamp(i as u64),
                                    reset_first_window: None,
                                },
                                expected: Revision(0),
                                mode: UpdateMode::ApplyWhenIdle,
                            };
                            tx.stage(cmd)?;
                        }
                        Ok(StageResult::Applied)
                    })
                    .await
            })
        })
        .await
        .unwrap();
    }
    eprintln!("replicated {n} monitors in {:?}", start_time.elapsed());
    let target = a.snapshot().await.unwrap().log_index;
    wait(|| {
        lead.raft
            .metrics()
            .borrow_watched()
            .purged
            .is_some_and(|v| v.index >= target)
    })
    .await;
    wait(|| {
        a.probes
            .render()
            .contains(r#"takt_wal_bytes_used{shard="1"} 0"#)
    })
    .await;
    let now = Instant::now();
    let c = boot(2).await.unwrap();
    wait(|| {
        c.cluster
            .as_ref()
            .unwrap()
            .raft
            .metrics()
            .borrow_watched()
            .snapshot
            .is_some_and(|v| v.index == target)
    })
    .await;
    wait(|| {
        c.probes
            .render()
            .lines()
            .any(|s| s.starts_with("takt_raft_snapshot_installs{") && s.ends_with(" 1"))
    })
    .await;
    eprintln!("InstallSnapshot index={target} {:?}", now.elapsed());
    let expected = canonical(&a, n).await;
    assert_eq!(canonical(&b, n).await, expected);
    assert_eq!(canonical(&c, n).await, expected);
    eprintln!(
        "all replicas sha256={:x}",
        sha2::digest::Output::<Sha256>::from(expected)
    );
    c.shutdown().await.unwrap();
    let c = boot(2).await.unwrap();
    assert_eq!(canonical(&c, n).await, expected);
    a.transfer_before_drain().await;
    wait(|| b.cluster.as_ref().unwrap().serving() || c.cluster.as_ref().unwrap().serving()).await;
    a.shutdown().await.unwrap();
    b.shutdown().await.unwrap();
    c.shutdown().await.unwrap();
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn install_and_transfer() {
    replicate(121).await
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "333673 monitors on three independent Raft stores"]
async fn phase2a_snapshot() {
    replicate(333_673).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn single_voter_restart_and_identity() {
    let dir = tempfile::tempdir().unwrap();
    let mut ha = configs().remove(0);
    ha.members.truncate(1);
    let cfg = Config::new(dir.path());
    let e = Engine::open_ha(cfg.clone(), ha.clone(), None)
        .await
        .unwrap();
    wait(|| e.cluster.as_ref().unwrap().serving()).await;
    wait(|| {
        let text = e.probes.render();
        [
            "takt_wal_bytes_used",
            "takt_wal_written_bytes_total",
            "takt_wal_fsync_duration_seconds_count",
        ]
        .iter()
        .all(|name| {
            let prefix = format!("{name}{{shard=\"1\"}} ");
            text.lines().any(|l| {
                l.strip_prefix(&prefix)
                    .is_some_and(|v| v.parse::<u64>().is_ok_and(|n| n > 0))
            })
        })
    })
    .await;
    let first = e.cluster.as_ref().unwrap().term().unwrap();
    e.mutate(|a| {
        Box::pin(async move {
            a.port
                .transact(|tx| Ok(tx.stage(Command::InternKind("once".into()))?))
                .await
        })
    })
    .await
    .unwrap();
    // Exceed Tokio's cooperative poll budget without returning to the
    // outer actor loop. Every commit waits for a distinct apply message.
    tokio::time::timeout(
        Duration::from_secs(15),
        e.mutate(|a| {
            Box::pin(async move {
                for i in 1..=160 {
                    a.port
                        .transact(|tx| Ok(tx.stage(Command::InternKind(format!("burst-{i}")))?))
                        .await?;
                }
                Ok(())
            })
        }),
    )
    .await
    .unwrap()
    .unwrap();
    e.shutdown().await.unwrap();
    let e = Engine::open_ha(cfg.clone(), ha.clone(), None)
        .await
        .unwrap();
    wait(|| e.cluster.as_ref().unwrap().serving()).await;
    assert!(e.cluster.as_ref().unwrap().term().unwrap() > first);
    assert!(
        e.call(|a| Ok(a.port.state.kind_name(KindId(0)) == Some("once")
            && a.port.state.kind_name(KindId(160)) == Some("burst-160")))
            .await
            .unwrap()
    );
    e.shutdown().await.unwrap();
    ha.cluster_id = "foreign".into();
    assert!(Engine::open_ha(cfg, ha, None).await.is_err());
}

#[tokio::test]
async fn pod_dns_requires_tls_and_plaintext_requires_both_ends_local() {
    use super::{ClientTlsConfig, raft_endpoint};
    let local = "127.0.0.1:7420".parse().unwrap();
    let public = "0.0.0.0:7420".parse().unwrap();
    let dns = "takt-0.takt-headless:7420";
    assert!(raft_endpoint(public, dns, Some(ClientTlsConfig::new())).is_ok());
    assert!(raft_endpoint(local, dns, None).is_err());
    assert!(raft_endpoint(public, "127.0.0.1:7420", None).is_err());
    assert!(raft_endpoint(local, "127.0.0.1:7420", None).is_ok());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn control_barriers_and_bounded_forwarding() {
    use takt_proto::v1::{self as v, control_service_server::ControlService};
    use tonic::{Code, Request};
    let dir = tempfile::tempdir().unwrap();
    let configs = configs();
    // Complete the TCP handshake but never reply to HTTP/2.
    let _blackhole = TcpListener::bind(&configs[0].members[0].client_addr).unwrap();
    let boot = |i: usize| {
        Engine::open_ha(
            Config {
                data_dir: dir.path().join(i.to_string()),
                dispatch: false,
                ..Default::default()
            },
            configs[i].clone(),
            None,
        )
    };
    let a = boot(0).await.unwrap();
    let b = boot(1).await.unwrap();
    let lead = a.cluster.as_ref().unwrap();
    wait(|| lead.serving() && b.probes.readiness().is_success()).await;
    let barriers = || lead.read_indexes.load(std::sync::atomic::Ordering::Relaxed);
    let id = "00000000-0000-4000-8000-000000000001".to_string();
    let job = v::SubmitJobRequest {
        spec: Some(v::JobSpec {
            id: id.clone(),
            namespace: "test".into(),
            idempotency_key: "a".into(),
            work: Some(v::WorkPayload {
                kind: "wait".into(),
                ..Default::default()
            }),
            execution: Some(v::ExecutionSpec {
                timeout_ms: 5000,
                max_failures: 1,
                backoff: Some(v::execution_spec::Backoff::Fixed(v::FixedBackoff {})),
                ..Default::default()
            }),
            retention_hold: v::RetentionHold::Reclaimable as i32,
            ..Default::default()
        }),
    };
    assert!(
        !a.submit_job(Request::new(job.clone()))
            .await
            .unwrap()
            .into_inner()
            .duplicate
    );
    assert_eq!(barriers(), 0);
    assert!(
        a.submit_job(Request::new(job))
            .await
            .unwrap()
            .into_inner()
            .duplicate
    );
    assert_eq!(barriers(), 1);
    for (consistency, expected) in [
        (v::Consistency::Eventual, 1),
        (v::Consistency::Linearizable, 2),
    ] {
        a.get_job(Request::new(v::GetJobRequest {
            id: id.clone(),
            consistency: consistency as i32,
            ..Default::default()
        }))
        .await
        .unwrap();
        assert_eq!(barriers(), expected);
    }
    a.cancel_job(Request::new(v::CancelJobRequest {
        id,
        ..Default::default()
    }))
    .await
    .unwrap();
    a.set_dispatch(Request::new(v::SetDispatchRequest::default()))
        .await
        .unwrap();
    a.trigger_snapshot(Request::new(v::TriggerSnapshotRequest::default()))
        .await
        .unwrap();
    assert_eq!(barriers(), 2);
    let mut second_hop = Request::new(v::GetAdmissionBudgetsRequest::default());
    second_hop
        .metadata_mut()
        .insert("x-takt-forward-hop", "1".parse().unwrap());
    let redirect = b.get_admission_budgets(second_hop).await.unwrap_err();
    assert_eq!(redirect.code(), Code::FailedPrecondition);
    assert!(redirect.metadata().contains_key("takt-redirect-bin"));
    let failure = tokio::time::timeout(
        super::FORWARD_TIMEOUT + Duration::from_secs(1),
        b.get_admission_budgets(Request::new(Default::default())),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert!(matches!(
        failure.code(),
        Code::DeadlineExceeded | Code::Cancelled
    ));
    wait(|| {
        let text = b.probes.render();
        [redirect.code(),failure.code()].iter().all(|code| text.contains(&format!(
            r#"takt_rpc_requests_total{{service="control",method="get_admission_budgets",code="{code:?}"}} 1"#)))
    }).await;
    b.shutdown().await.unwrap();
    a.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn metadata_join_promote_transfer_drain_remove() {
    use super::directory::Admin;
    use takt_proto::v1::{AddNodeRequest, NodeInfo};
    let root = tempfile::tempdir().unwrap();
    let mut setup = configs();
    let mut extra = setup[0].clone();
    let a = TcpListener::bind("127.0.0.1:0").unwrap();
    let b = TcpListener::bind("127.0.0.1:0").unwrap();
    let fourth = Member {
        id: 4,
        raft_addr: a.local_addr().unwrap().to_string(),
        client_addr: b.local_addr().unwrap().to_string(),
        zone: "z4".into(),
    };
    extra.join_only = true;
    extra.node_id = 4;
    extra.listen = Some(a.local_addr().unwrap());
    extra.members.push(fourth.clone());
    setup.push(extra);
    drop((a, b));
    let mut engines = vec![];
    for mut ha in setup {
        ha.total_shards = Some(3);
        let e = Engine::open_ha(
            Config {
                data_dir: root.path().join(ha.node_id.to_string()),
                ..Default::default()
            },
            ha,
            None,
        )
        .await
        .unwrap();
        engines.push(e);
    }
    let fleet = engines[0].fleet.as_ref().unwrap();
    let dir = &fleet[&0].cluster.as_ref().unwrap().dir;
    wait(|| dir.top.load().shards.iter().all(|r| r.leader_node_id > 0)).await;
    let leader = dir.top.load().shards[0].leader_node_id;
    let groups = engines[leader as usize - 1].fleet.as_ref().unwrap();
    let dir = &groups[&0].cluster.as_ref().unwrap().dir;
    let add = |as_voter| {
        Admin::Add(AddNodeRequest {
            node: Some(NodeInfo {
                node_id: 4,
                raft_addr: fourth.raft_addr.clone(),
                client_addr: fourth.client_addr.clone(),
                zone: "z4".into(),
                ..Default::default()
            }),
            as_voter,
        })
    };
    let t = dir.change(groups, add(false)).await.unwrap();
    assert!(t.shards.iter().all(|s| s.learners.contains(&4)));
    let t = dir.change(groups, add(true)).await.unwrap();
    assert!(t.shards.iter().all(|s| s.voters.contains(&4)));
    let id = t.shards[1].leader_node_id;
    let old = &engines[id as usize - 1].fleet.as_ref().unwrap()[&1];
    old.cluster.as_ref().unwrap().transfer(4).await.unwrap();
    wait(|| dir.top.load().shards[1].leader_node_id == 4).await;
    dir.change(groups, Admin::Drain(4)).await.unwrap();
    wait(|| {
        dir.top
            .load()
            .shards
            .iter()
            .all(|s| s.leader_node_id != 4 && s.leader_node_id != 0)
    })
    .await;
    let t = dir.change(groups, Admin::Remove(4)).await.unwrap();
    assert_eq!(t.nodes.len(), 3);
    assert!(
        t.shards
            .iter()
            .all(|s| !s.voters.contains(&4) && s.learners.is_empty())
    );
    for e in engines {
        e.shutdown().await.unwrap();
    }
}

// Only the opt-in console benchmark invokes this fixture. Populate the same
// three independent stores through normal Raft proposals (56 rows per log).
// The actual BFF measurements run after a cold boot into release daemons.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
#[ignore = "launched by the Go console benchmark with fresh voter directories"]
async fn phase3_fixture() {
    #[derive(serde::Deserialize)]
    struct Fixture {
        cluster: ClusterConfig,
        pools: std::collections::BTreeMap<String, takt_governor::ResourcePoolPolicy>,
    }
    let dirs = std::env::var_os("TAKT_FIXTURE_DIRS").unwrap();
    let mut nodes = Vec::new();
    for dir in std::env::split_paths(&dirs) {
        let input = std::fs::read_to_string(dir.join("node.toml")).unwrap();
        let config: Fixture = toml::from_str(&input)
            .map_err(|_| "invalid fixture")
            .unwrap();
        let data_dir = dir.join("replica");
        assert!(!data_dir.exists());
        nodes.push(
            Engine::open_ha(
                Config {
                    data_dir,
                    pools: config.pools,
                    dispatch: false,
                    ..Default::default()
                },
                config.cluster,
                None,
            )
            .await
            .unwrap(),
        );
    }
    assert_eq!(nodes.len(), 3);
    wait(|| nodes.iter().all(|e| e.probes.readiness().is_success())).await;
    let total = nodes[0].total();
    let now = crate::runtime::now();
    let mut ids = std::collections::BTreeMap::<_, Vec<_>>::new();
    for i in 1..=333_672 {
        let id = Uuid::from_u128(i);
        ids.entry(takt_proto::route::shard("", &id.to_string(), total))
            .or_default()
            .push(id);
    }
    futures_util::future::join_all(ids.into_iter().map(|(shard, rows)| {
        let nodes = &nodes;
        async move {
            let groups: Vec<_> = nodes
                .iter()
                .map(|e| &e.fleet.as_ref().unwrap()[&shard])
                .collect();
            wait(|| groups.iter().any(|e| e.cluster.as_ref().unwrap().serving())).await;
            let leader = groups
                .iter()
                .find(|e| e.cluster.as_ref().unwrap().serving())
                .unwrap();
            let mut target = 0;
            for (batch, chunk) in rows.chunks(56).enumerate() {
                let chunk = chunk.to_owned();
                target = leader
                    .mutate(move |a| {
                        Box::pin(async move {
                            a.port
                                .transact(|tx| {
                                    if batch == 0 {
                                        for kind in ["refresh", "inspect", "sync"] {
                                            tx.stage(Command::InternKind(kind.into()))?;
                                        }
                                        tx.stage(Command::InternExecution(ExecutionSpec {
                                            timeout_ms: 15000,
                                            max_failures: 2,
                                            retry_delay_ms: 0,
                                            retry_backoff: RetryBackoff::Fixed,
                                            resources: Default::default(),
                                        }))?;
                                        tx.stage(Command::PutPolicy(SchedulePolicy {
                                            name: "periodic".into(),
                                            default_cadence_ms: NonZeroU64::new(60000).unwrap(),
                                            rules: vec![],
                                        }))?;
                                    }
                                    for id in chunk {
                                        tx.define(
                                            MonitorSpec {
                                                id: MonitorId(id),
                                                enabled: true,
                                                initial_due: now,
                                                reset_first_window: None,
                                                cadence: Cadence::PolicyDriven {
                                                    policy: PolicyId(0),
                                                    phase_seed: id.as_u128() as u32,
                                                    healthy_class: ClassId(0),
                                                },
                                                work: Work {
                                                    kind: KindId((id.as_u128() % 3) as u16),
                                                    class: ClassId(0),
                                                    exec_spec: ExecutionSpecId(0),
                                                    payload_version: 1,
                                                    payload: Bytes::from_static(b"private-body"),
                                                },
                                            },
                                            Revision(0),
                                            UpdateMode::ApplyWhenIdle,
                                            String::new(),
                                        )?;
                                    }
                                    Ok(StageResult::Applied)
                                })
                                .await
                        })
                    })
                    .await
                    .unwrap()
                    .position
                    .unwrap()
                    .log_index;
            }
            wait(|| {
                groups.iter().all(|g| {
                    g.cluster
                        .as_ref()
                        .unwrap()
                        .raft
                        .metrics()
                        .borrow_watched()
                        .last_applied
                        .is_some_and(|log| log.index >= target)
                })
            })
            .await;
        }
    }))
    .await;
    for result in futures_util::future::join_all(nodes.iter().map(Engine::shutdown)).await {
        result.unwrap();
    }
}

#[tokio::test]
async fn drop_and_partial_startup_release_listener_and_all_volume_locks() {
    let root = tempfile::tempdir().unwrap();
    let cfg = Config {
        data_dir: root.path().into(),
        ..Default::default()
    };
    let mut ha = configs().remove(0);
    ha.total_shards = Some(2);
    let blocked = root.path().join("shards/shard-00000002");
    std::fs::create_dir_all(blocked.parent().unwrap()).unwrap();
    std::fs::write(&blocked, []).unwrap();
    let open = || Engine::open_ha(cfg.clone(), ha.clone(), None);
    assert!(open().await.is_err());
    std::fs::remove_file(blocked).unwrap();
    let engine = open().await.unwrap();
    let tasks = engine.scope.tasks.clone();
    let last = engine.clone();
    drop(engine);
    assert!(!last.scope.cancel.is_cancelled());
    drop(last);
    tasks.close();
    tokio::time::timeout(Duration::from_secs(5), tasks.wait())
        .await
        .unwrap();
    let restarted = open().await.unwrap();
    restarted.shutdown().await.unwrap();
    open().await.unwrap().shutdown().await.unwrap();
}

#[tokio::test]
async fn shutdown_closes_a_stalled_internal_snapshot_stream() {
    use takt_proto::v1::{RaftEnvelope, raft_internal_service_client::RaftInternalServiceClient};
    use tokio_util::sync::CancellationToken;

    let root = tempfile::tempdir().unwrap();
    let mut ha = configs().remove(0);
    ha.members.truncate(1);
    let address = format!("http://{}", ha.listen.unwrap());
    let engine = Engine::open_ha(Config::new(root.path()), ha, None)
        .await
        .unwrap();
    let mut client = RaftInternalServiceClient::connect(address).await.unwrap();

    // Leave the request open before its first frame. A second call on the
    // same HTTP/2 channel confirms the transport is processing RPCs.
    let started = CancellationToken::new();
    let polled = started.clone();
    let mut stream = client.clone();
    let stalled = tokio::spawn(async move {
        stream
            .install_snapshot(futures_util::stream::poll_fn(move |_| {
                polled.cancel();
                std::task::Poll::<Option<RaftEnvelope>>::Pending
            }))
            .await
    });
    tokio::time::timeout(Duration::from_secs(3), started.cancelled())
        .await
        .unwrap();
    let response = client.vote(RaftEnvelope::default()).await.unwrap_err();
    assert_eq!(response.code(), tonic::Code::InvalidArgument);
    tokio::time::timeout(Duration::from_secs(4), async {
        engine.shutdown().await.unwrap();
        assert!(stalled.await.unwrap().is_err());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn node_drain_ends_an_idle_topology_watch_before_shutdown() {
    use takt_proto::v1::{WatchTopologyRequest, cluster_service_client::ClusterServiceClient};
    use tokio_stream::wrappers::TcpListenerStream;

    let root = tempfile::tempdir().unwrap();
    let mut ha = configs().remove(0);
    ha.members.truncate(1);
    let engine = Engine::open_ha(Config::new(root.path()), ha, None)
        .await
        .unwrap();
    wait(|| engine.cluster.as_ref().unwrap().serving()).await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let (stop, shutdown) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(
        tonic::transport::Server::builder()
            .add_routes(engine.routes(crate::Auth::default()))
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                let _ = shutdown.await;
            }),
    );
    let mut client = ClusterServiceClient::connect(address).await.unwrap();
    let mut watch = client
        .watch_topology(WatchTopologyRequest::default())
        .await
        .unwrap()
        .into_inner();
    assert!(watch.message().await.unwrap().is_some());
    engine.drain().await.unwrap();
    tokio::time::timeout(Duration::from_secs(1), async {
        while watch.message().await.unwrap().is_some() {}
    })
    .await
    .unwrap();
    stop.send(()).unwrap();
    server.await.unwrap().unwrap();
    engine.shutdown().await.unwrap();
}

fn imported_seed(
    monitor_id: Uuid,
    job_id: Uuid,
    reclaimed_id: Uuid,
) -> takt_storage::import::SeedDocument {
    use takt_storage::import::SeedDocument;

    let mut seed: SeedDocument = serde_json::from_value(serde_json::json!({
        "schema_version": 1,
        "shard_id": 1,
        "now_ms": 1_700_000_000_000u64,
        "policies": [{
            "name": "sample",
            "default_cadence_ms": 5000,
            "rules": [{
                "outcome_tag": 1,
                "variant": 0,
                "next_schedule": { "kind": "fixed_delay", "delay_ms": 1000 },
                "counter_op": { "kind": "reset_all" },
                "set_class": { "kind": "to_healthy" },
                "set_condition": 0
            }]
        }],
        "quotas": [{
            "pool": "api",
            "window": 7,
            "total": 3,
            "lanes": { "default": 3 }
        }],
        "monitors": [{
            "id": monitor_id.to_string(),
            "revision": 2,
            "status": "enabled",
            "kind": "poll",
            "initial_class": "risky",
            "current_class": "delivery",
            "execution": {
                "timeout_ms": 5000,
                "retry_delay_ms": 100,
                "retry_backoff": { "kind": "fixed" },
                "max_failures": 2,
                "resources": []
            },
            "payload_version": 1,
            "payload_base64": "cGF5bG9hZA==",
            "cadence": {
                "kind": "policy_driven",
                "policy_name": "sample",
                "phase_seed": 11,
                "healthy_class": "healthy"
            },
            "initial_due_ms": 1_700_000_000_000u64,
            "next_window": 4,
            "next_due_ms": 1_700_000_005_000u64,
            "condition": 1,
            "streak_counters": [1, 0],
            "failures": 0,
            "last_attempt": 5,
            "checkpoint": { "data_base64": "Y3A=", "rebuildable": false }
        }],
        "jobs": [{
            "id": job_id.to_string(),
            "namespace": "cutover",
            "idempotency_key": "j1",
            "kind": "alpha",
            "class": "first",
            "execution": {
                "timeout_ms": 4000,
                "retry_delay_ms": 100,
                "retry_backoff": { "kind": "fixed" },
                "max_failures": 2,
                "resources": []
            },
            "payload_version": 1,
            "payload_base64": "",
            "retention_hold": "until_failure_ack",
            "exclusive_key": "held-slot",
            "state": {
                "kind": "terminal",
                "outcome": { "kind": "failed", "reason": "failed before cutover" },
                "hold": "until_failure_ack"
            },
            "last_attempt": 2,
            "failures": 2,
            "accepted_at_index": 1,
            "accepted_term": 1
        }],
        "receipts": [{
            "job_id": reclaimed_id.to_string(),
            "namespace": "cutover",
            "idempotency_key": "reclaimed",
            "fingerprint_hex": "00".repeat(32),
            "terminal_summary": {
                "outcome": { "kind": "succeeded" },
                "last_attempt": 3
            }
        }]
    }))
    .unwrap();

    let mut other = seed.jobs[0].clone();
    other.id = Uuid::from_u128(503).to_string();
    other.idempotency_key = "j2".into();
    other.exclusive_key = None;
    other.kind = "beta".into();
    other.class = "second".into();
    other.execution.max_failures = 5;
    seed.jobs.push(other);
    seed
}

async fn assert_reclaimed_receipt(node: &Engine, id: Uuid) {
    use takt_proto::v1::{self as v, control_service_server::ControlService};
    use tonic::Request;

    let receipt = node
        .get_request(Request::new(v::GetRequestInput {
            job_id: id.to_string(),
            consistency: v::Consistency::Eventual as i32,
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(receipt.phase(), v::JobPhase::Succeeded);
    assert_eq!(receipt.last_attempt, 3);
    let page = node
        .list_requests(Request::new(v::ListRequestsInput {
            shard_id: 1,
            limit: 10,
            consistency: v::Consistency::Eventual as i32,
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(page.requests, [receipt]);
}

#[tokio::test]
async fn three_node_raft_boots_cleanly_from_imported_snapshot() {
    imported_cluster(Default::default()).await;
}

#[tokio::test]
async fn named_admission_agrees_across_import_and_replication() {
    // An unrelated, preallocated dictionary prefix must not mask divergence
    // between the two reordered jobs in the portable seed.
    let plan = toml::from_str(
        r#"
        [priority]
        kinds = ["preallocated"]
        classes = ["urgent"]
        max_unfinished = 2
        reserved_slots = 1
    "#,
    )
    .unwrap();
    imported_cluster(plan).await;
}

async fn imported_cluster(admission: takt_storage::AdmissionPlan) {
    use takt_storage::import::{ImportTarget, RaftMember, import_seed_with_admission};

    let monitor_id = Uuid::from_u128(501);
    let job_id = Uuid::from_u128(502);
    let reclaimed_id = Uuid::from_u128(505);
    let seed = imported_seed(monitor_id, job_id, reclaimed_id);
    let mut cfgs = configs();
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let mut digests = Vec::new();
    for (dir, ha) in dirs.iter().zip(&mut cfgs) {
        // The offline loader and daemon see the same unsorted config.
        ha.members.reverse();
        let mut input = seed.clone();
        if ha.node_id == 3 {
            input.jobs.reverse();
        }
        let members = ha
            .members
            .iter()
            .map(|m| RaftMember {
                id: m.id,
                client_addr: m.client_addr.clone(),
                raft_addr: m.raft_addr.clone(),
            })
            .collect();
        let report = import_seed_with_admission(
            input,
            ImportTarget::Raft {
                root: dir.path().to_path_buf(),
                total_shards: 1,
                cluster_id: ha.cluster_id.clone(),
                node_id: ha.node_id,
                bootstrap_node: ha.bootstrap_node,
                members,
                budget: BudgetConfig::default(),
            },
            &admission,
        )
        .unwrap();
        digests.push(report.sha256);
    }
    assert_eq!(digests[0], digests[1]);
    assert_eq!(digests[1], digests[2]);

    let boot = |i: usize| {
        let mut cfg = Config::new(dirs[i].path());
        cfg.dispatch = false;
        cfg.storage.admission = admission.clone();
        Engine::open_ha(cfg, cfgs[i].clone(), None)
    };
    let mut nodes = Vec::new();
    for i in 0..cfgs.len() {
        nodes.push(boot(i).await.unwrap());
    }
    let original = wait_for_leader(&nodes, None).await;
    if !admission.0.is_empty() {
        for node in &nodes {
            node.call(|actor| {
                assert_eq!(actor.budget_names, ["priority"]);
                assert_eq!(actor.port.state.kind("preallocated"), Some(KindId(0)));
                assert_eq!(actor.port.state.class("urgent"), Some(ClassId(1)));
                Ok(())
            })
            .await
            .unwrap();
        }
    }
    let leader = &nodes[original];

    leader
        .mutate(move |actor| {
            Box::pin(async move {
                actor
                    .port
                    .command(takt_core::Command::AcknowledgeFailure(JobId(job_id)))
                    .await
            })
        })
        .await
        .unwrap();
    let first = submit_import_probe(leader, 504).await;
    assert_imported_replicas(
        &nodes,
        monitor_id,
        reclaimed_id,
        std::slice::from_ref(&first),
    )
    .await;

    // Reopen the old leader from its imported snapshot and replicated tail.
    // A write by the new leader must still resolve the very same numeric IDs.
    leader.transfer_before_drain().await;
    let next = wait_for_leader(&nodes, Some(original)).await;
    leader.shutdown().await.unwrap();
    nodes[original] = boot(original).await.unwrap();
    let second = submit_import_probe(&nodes[next], 506).await;
    assert!(second.1.term > first.1.term);
    assert!(second.1.log_index > first.1.log_index);
    assert_imported_replicas(&nodes, monitor_id, reclaimed_id, &[first, second]).await;

    for result in futures_util::future::join_all(nodes.iter().map(Engine::shutdown)).await {
        result.unwrap();
    }
}

async fn wait_for_leader(nodes: &[Engine], exclude: Option<usize>) -> usize {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if let Some((index, _)) = nodes
                .iter()
                .enumerate()
                .find(|(i, node)| Some(*i) != exclude && node.cluster.as_ref().unwrap().serving())
            {
                return index;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap()
}

// Reusing all three interned IDs omits the corresponding names and
// execution spec from the replicated delta.
async fn submit_import_probe(leader: &Engine, key: u128) -> (String, takt_proto::v1::LogPosition) {
    use takt_proto::v1::{self as v, control_service_server::ControlService};
    use tonic::Request;

    let id = Uuid::from_u128(key).to_string();
    let receipt = leader
        .submit_job(Request::new(v::SubmitJobRequest {
            spec: Some(v::JobSpec {
                id: id.clone(),
                namespace: "cutover".into(),
                idempotency_key: format!("j{key}"),
                work: Some(v::WorkPayload {
                    kind: "alpha".into(),
                    ..Default::default()
                }),
                admission_class: "first".into(),
                execution: Some(v::ExecutionSpec {
                    timeout_ms: 4000,
                    retry_delay_ms: 100,
                    max_failures: 2,
                    backoff: Some(v::execution_spec::Backoff::Fixed(v::FixedBackoff {})),
                    ..Default::default()
                }),
                retention_hold: v::RetentionHold::Reclaimable as i32,
                ..Default::default()
            }),
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(!receipt.duplicate);
    (id, receipt.position.unwrap())
}

async fn assert_imported_replicas(
    nodes: &[Engine],
    monitor_id: Uuid,
    reclaimed_id: Uuid,
    jobs: &[(String, takt_proto::v1::LogPosition)],
) {
    use takt_proto::v1::{self as v, control_service_server::ControlService};
    use takt_storage::import::state_digest;
    use tonic::Request;

    let target = jobs.last().unwrap().1.log_index;
    wait(|| {
        nodes.iter().all(|n| {
            n.cluster
                .as_ref()
                .unwrap()
                .raft
                .metrics()
                .borrow_watched()
                .last_applied
                .is_some_and(|log| log.index >= target)
        })
    })
    .await;

    let mut digests = Vec::new();
    for node in nodes {
        for (id, position) in jobs {
            let summary = node
                .get_job(Request::new(v::GetJobRequest {
                    id: id.clone(),
                    consistency: v::Consistency::Eventual as i32,
                    ..Default::default()
                }))
                .await
                .unwrap()
                .into_inner()
                .summary
                .unwrap();
            assert_eq!(summary.kind, "alpha");
            assert_eq!(summary.admission_class, "first");
            assert_eq!(summary.max_failures, 2);
            assert_eq!(summary.accepted_at.as_ref(), Some(position));
        }
        assert_reclaimed_receipt(node, reclaimed_id).await;
        let digest = node
            .call(move |actor| {
                let s = &actor.port.state;
                let m = s.monitor(MonitorId(monitor_id)).unwrap();
                assert_eq!(m.next_window, 4);
                assert!(m.has_protected_checkpoint());
                assert_eq!(s.quota("api").unwrap().total, 3);
                assert!(s.owner("held-slot").is_none());
                Ok(state_digest(s).unwrap())
            })
            .await
            .unwrap();
        digests.push(digest);
    }
    assert_eq!(digests[0], digests[1]);
    assert_eq!(digests[1], digests[2]);
}
