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
            id: i + 1,
            raft_addr: ports[i as usize].local_addr().unwrap().to_string(),
            client_addr: ports[i as usize + 3].local_addr().unwrap().to_string(),
        })
        .collect();
    members
        .iter()
        .map(|m| ClusterConfig {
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
    let b = boot(1).await.unwrap();
    let lead = a.cluster.as_ref().unwrap();
    wait(|| lead.serving()).await;
    let start_time = Instant::now();
    for start in (0..n).step_by(60) {
        a.call(move |a| {
            a.port.transact(|tx| {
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
    let cfg = Config {
        data_dir: dir.path().into(),
        ..Default::default()
    };
    let e = Engine::open_ha(cfg.clone(), ha.clone(), None)
        .await
        .unwrap();
    wait(|| e.cluster.as_ref().unwrap().serving()).await;
    let first = e.cluster.as_ref().unwrap().term().unwrap();
    e.call(|a| {
        a.port
            .transact(|tx| Ok(tx.stage(Command::InternKind("once".into()))?))
    })
    .await
    .unwrap();
    // Exceed Tokio's cooperative poll budget without returning to the
    // outer actor loop. Every commit waits for a distinct apply message.
    tokio::time::timeout(
        Duration::from_secs(15),
        e.call(|a| {
            for i in 1..=160 {
                a.port
                    .transact(|tx| Ok(tx.stage(Command::InternKind(format!("burst-{i}")))?))?;
            }
            Ok(())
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
