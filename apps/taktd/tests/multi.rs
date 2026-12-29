#![cfg(unix)]
#![allow(clippy::unwrap_used, clippy::indexing_slicing)]
use std::{
    net::TcpListener,
    process::{Child, Command},
    time::Duration,
};
use takt::{wire as v, *};
use tokio::time::{sleep, timeout};

struct Node {
    dir: tempfile::TempDir,
    process: Option<Child>,
}
impl Node {
    fn start(&mut self) {
        let child = Command::new(env!("CARGO_BIN_EXE_taktd"))
            .current_dir(self.dir.path())
            .args(["--config", "node.toml"])
            .spawn()
            .unwrap();
        self.process = Some(child);
    }
    async fn restart(&mut self) {
        let child = self.process.as_mut().unwrap();
        assert!(
            Command::new("kill")
                .args(["-TERM", &child.id().to_string()])
                .status()
                .unwrap()
                .success()
        );
        timeout(Duration::from_secs(20), async {
            loop {
                if let Some(status) = child.try_wait().unwrap() {
                    assert!(status.success());
                    break;
                }
                sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .unwrap();
        self.start();
    }
}
impl Drop for Node {
    fn drop(&mut self) {
        if let Some(mut c) = self.process.take() {
            let _ = c.kill();
            let _ = c.wait();
        }
    }
}

struct Compound;
impl Handler for Compound {
    type Error = Error;
    async fn execute(&self, ctx: ExecutionContext, _: Bytes) -> Result<Outcome> {
        let g = ctx.governor();
        let left = ResourceCallDemand::scoped("left", 1);
        let cross = g
            .try_acquire(&[left.clone(), ResourceCallDemand::scoped("other", 1)])
            .await;
        if !matches!(cross, Err(Error::Rpc(tonic::Code::InvalidArgument))) {
            return Err(Error::Invalid);
        }
        let grants = g
            .acquire_batch(&[left, ResourceCallDemand::scoped("right", 1)])
            .await?;
        if grants.len() != 2 {
            return Err(Error::Invalid);
        }
        g.report_all(&grants, CallOutcome::Healthy).await?;
        Ok(Outcome::completed())
    }
}
fn job(i: u32, kind: &str) -> JobSpec {
    let id = format!("00000000-0000-4000-8000-{i:012}");
    JobSpec {
        id: id.clone(),
        namespace: "test".into(),
        idempotency_key: id,
        work: Some(v::WorkPayload {
            kind: kind.into(),
            ..Default::default()
        }),
        execution: Some(ExecutionSpec {
            max_failures: 1,
            timeout_ms: 15000,
            backoff: Some(v::execution_spec::Backoff::Fixed(v::FixedBackoff {})),
            ..Default::default()
        }),
        retention_hold: v::RetentionHold::Reclaimable as i32,
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn routed_workers_and_rolling_voters() {
    let sockets: Vec<_> = (0..6)
        .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let addrs = sockets
        .iter()
        .map(|s| s.local_addr().unwrap().to_string())
        .collect::<Vec<_>>();
    let members = (0..3)
        .map(|i| {
            format!(
                "{{id={},client_addr={:?},raft_addr={:?}}},",
                i + 1,
                addrs[i],
                addrs[i + 3]
            )
        })
        .collect::<String>();
    let mut nodes = vec![];
    for i in 0..3 {
        let dir = tempfile::tempdir().unwrap();
        let cfg = format!(
            r#"grpc_addr={:?}
http_addr="127.0.0.1:0"
data_dir="./data"
[cluster]
total_shards=3
cluster_id="rolling"
node_id={}
bootstrap_node=1
listen={:?}
members=[{}]
forwarding=false
snapshot_logs=20
[pools.left]
concurrency=2
affinity_group="joint"
acquire_on_charge=true
[pools.right]
concurrency=2
affinity_group="joint"
acquire_on_charge=true
[pools.other]
concurrency=2
affinity_group="different"
acquire_on_charge=true
"#,
            addrs[i],
            i + 1,
            addrs[i + 3],
            members
        );
        std::fs::write(dir.path().join("node.toml"), cfg).unwrap();
        nodes.push(Node { dir, process: None });
    }
    drop(sockets);
    for n in &mut nodes {
        n.start()
    }
    let seeds: Vec<_> = addrs
        .iter()
        .take(3)
        .map(|s| format!("http://{s}"))
        .collect();
    let client = timeout(Duration::from_secs(30), async {
        loop {
            let client = RemoteClient::connect_seeds(seeds.clone()).await.unwrap();
            if let Ok(t) = client.cluster(0).get_topology(v::Empty {}).await
                && t.get_ref().shards.len() == 4
                && t.get_ref().shards.iter().all(|s| s.leader_node_id > 0)
                && t.get_ref().pool_owners.len() == 3
            {
                break client;
            }
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap();
    // Pick a key whose target differs from the ID hash to detect a lost selector.
    let mut keyed = job(40, "queue");
    let id = keyed.id.clone();
    let default_shard = takt_proto::route::shard("", &id, 3);
    let key = (0..100)
        .map(|i| format!("key-{i}"))
        .find(|key| takt_proto::route::shard(key, &id, 3) != default_shard)
        .unwrap();
    keyed.shard_key = key.clone();
    let receipt = client.submit_job(keyed).await.unwrap();
    assert_ne!(receipt.position.unwrap().shard_id, default_shard);
    assert!(matches!(client.job(&id).await, Err(Error::RoutingRequired)));
    assert!(matches!(
        client.cancel_job(&id).await,
        Err(Error::RoutingRequired)
    ));
    assert!(matches!(
        client.put_policy(Default::default()).await,
        Err(Error::RoutingRequired)
    ));
    client.job_with_key(&id, &key).await.unwrap();
    client.cancel_job_with_key(&id, &key).await.unwrap();
    let stop = CancellationToken::new();
    let worker = tokio::spawn(
        RemoteWorker::seeds(seeds.clone())
            .handler("compound", Compound)
            .run(stop.clone()),
    );
    let mut shards = std::collections::BTreeSet::new();
    for i in 1..=12 {
        let spec = job(i, "compound");
        let expected = takt_proto::route::shard("", &spec.id, 3);
        let r = client.submit_job(spec).await.unwrap();
        assert_eq!(r.position.unwrap().shard_id, expected);
        shards.insert(expected);
    }
    assert_eq!(shards.len(), 3);
    for i in 1..=12 {
        timeout(Duration::from_secs(20), async {
            loop {
                let id = job(i, "compound").id;
                if client
                    .job_with_key(&id, "")
                    .await
                    .unwrap()
                    .summary
                    .unwrap()
                    .phase()
                    == v::JobPhase::Succeeded
                {
                    break;
                }
                sleep(Duration::from_millis(40)).await;
            }
        })
        .await
        .unwrap();
    }
    let live = client.clone();
    let until = CancellationToken::new();
    let done = until.clone();
    let load = tokio::spawn(async move {
        let mut i = 100;
        while !done.is_cancelled() {
            let spec = job(i, "queue");
            let id = spec.id.clone();
            live.submit_job(spec).await.unwrap();
            live.job_with_key(id, "").await.unwrap();
            i += 1;
            sleep(Duration::from_millis(50)).await;
        }
        i - 100
    });
    for (n, addr) in nodes.iter_mut().zip(&seeds) {
        n.restart().await;
        timeout(Duration::from_secs(25), async {
            loop {
                if let Ok(local) = RemoteClient::connect(addr.clone()).await
                    && let Ok(top) = local.cluster(0).get_topology(v::Empty {}).await
                    && top.get_ref().epoch > 0
                    && local
                        .control()
                        .get_job(v::GetJobRequest {
                            id: job(1, "compound").id,
                            consistency: v::Consistency::Eventual as i32,
                            ..Default::default()
                        })
                        .await
                        .is_ok()
                {
                    break;
                }
                sleep(Duration::from_millis(50)).await
            }
        })
        .await
        .unwrap();
        sleep(Duration::from_millis(1100)).await;
    }
    until.cancel();
    let count = load.await.unwrap();
    assert!(count > 0);
    eprintln!("Rust rolling restart committed and read {count} jobs");
    client.submit_job(job(99, "compound")).await.unwrap();
    timeout(Duration::from_secs(20), async {
        loop {
            if client
                .job_with_key(job(99, "compound").id, "")
                .await
                .unwrap()
                .summary
                .unwrap()
                .phase()
                == v::JobPhase::Succeeded
            {
                break;
            }
            sleep(Duration::from_millis(40)).await;
        }
    })
    .await
    .unwrap();
    stop.cancel();
    timeout(Duration::from_secs(8), worker)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}
