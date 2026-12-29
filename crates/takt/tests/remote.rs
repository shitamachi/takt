#![allow(clippy::unwrap_used)]
use takt::{wire as v, *};
use tokio::{
    net::TcpListener,
    sync::mpsc,
    time::{Duration, timeout},
};
use tokio_stream::wrappers::TcpListenerStream;
struct Wait(mpsc::Sender<()>);
impl Handler for Wait {
    type Error = Error;
    async fn execute(&self, ctx: ExecutionContext, _: Bytes) -> Result<Outcome> {
        self.0.send(()).await.map_err(|_| Error::Interrupted)?;
        ctx.cancellation().cancelled().await;
        Ok(Outcome::completed())
    }
}
#[tokio::test]
async fn remote_cancel_and_authenticated_drain() {
    standalone(false).await;
}
#[tokio::test]
async fn seeded_standalone_auth_completion_and_cancel() {
    standalone(true).await;
}

struct Finish;
impl Handler for Finish {
    type Error = Error;
    async fn execute(&self, _: ExecutionContext, _: Bytes) -> Result<Outcome> {
        Ok(Outcome::completed())
    }
}
async fn standalone(seeded: bool) {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(EmbeddedConfig::new(dir.path())).await.unwrap();
    let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", tcp.local_addr().unwrap());
    let routes = engine.routes(takt_cluster::Auth::new(
        Some("control-test".into()),
        Some("worker-test".into()),
    ));
    let server = tokio::spawn(
        tonic::transport::Server::builder()
            .add_routes(routes)
            .serve_with_incoming(TcpListenerStream::new(tcp)),
    );
    let stop = CancellationToken::new();
    let (tx, mut rx) = mpsc::channel(1);
    // A second, unavailable seed ensures we take the HA routing path.
    let seeds = [url.clone(), "http://127.0.0.1:0".to_owned()];
    let builder = if seeded {
        let denied = RemoteWorker::seeds(seeds.clone())
            .bearer("wrong")
            .handler("done", Finish);
        let result = timeout(Duration::from_secs(2), denied.run(CancellationToken::new()))
            .await
            .unwrap();
        assert!(matches!(
            result,
            Err(Error::Rpc(tonic::Code::Unauthenticated))
        ));
        RemoteWorker::seeds(seeds)
    } else {
        RemoteWorker::builder(url.clone())
    };
    let worker = tokio::spawn(
        builder
            .handler("done", Finish)
            .worker_id("remote")
            .bearer("worker-test")
            .handler("wait", Wait(tx))
            .run(stop.clone()),
    );
    let id = "00000000-0000-4000-8000-000000000001";
    let denied = RemoteClient::connect(url.clone()).await.unwrap();
    assert!(matches!(
        denied.job(id).await,
        Err(Error::Rpc(tonic::Code::Unauthenticated))
    ));
    let client = RemoteClient::with_endpoint(
        tonic::transport::Endpoint::from_shared(url).unwrap(),
        Some("control-test".into()),
    )
    .await
    .unwrap();
    let mut job = JobSpec {
        id: id.into(),
        namespace: "test".into(),
        idempotency_key: "a".into(),
        work: Some(v::WorkPayload {
            kind: "wait".into(),
            ..Default::default()
        }),
        execution: Some(ExecutionSpec {
            timeout_ms: 5000,
            max_failures: 1,
            backoff: Some(v::execution_spec::Backoff::Fixed(v::FixedBackoff {})),
            ..Default::default()
        }),
        retention_hold: v::RetentionHold::Reclaimable as i32,
        ..Default::default()
    };
    client.submit_job(job.clone()).await.unwrap();
    timeout(Duration::from_secs(3), rx.recv())
        .await
        .unwrap()
        .unwrap();
    client.cancel_job(id).await.unwrap();
    if seeded {
        job.id = "00000000-0000-4000-8000-000000000002".into();
        job.idempotency_key = "b".into();
        job.work.as_mut().unwrap().kind = "done".into();
        let done = job.id.clone();
        client.submit_job(job).await.unwrap();
        timeout(Duration::from_secs(3), async {
            while client.job(&done).await.unwrap().summary.unwrap().phase()
                != v::JobPhase::Succeeded
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }
    stop.cancel();
    timeout(Duration::from_secs(3), worker)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        client.job(id).await.unwrap().summary.unwrap().phase(),
        v::JobPhase::Cancelled
    );
    server.abort();
    engine.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn seeded_worker_rebinds_on_transfer() {
    use takt_cluster::ha::{ClusterConfig, Member};
    let root = tempfile::tempdir().unwrap();
    let mut members = vec![];
    let mut servers = vec![];
    let mut listeners = vec![];
    for id in 1..=3 {
        let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let raft = TcpListener::bind("127.0.0.1:0").await.unwrap();
        members.push(Member::new(
            id,
            tcp.local_addr().unwrap().to_string(),
            raft.local_addr().unwrap().to_string(),
        ));
        listeners.push((tcp, raft));
    }
    let mut nodes = vec![];
    for ((tcp, raft), node) in listeners.into_iter().zip(&members) {
        let listen = raft.local_addr().unwrap();
        drop(raft);
        let engine = Engine::open_ha(
            EmbeddedConfig::new(root.path().join(node.id.to_string())),
            {
                let mut config = ClusterConfig::new("test", node.id, 1, members.clone());
                config.listen = Some(listen);
                config.forwarding = Some(false);
                config
            },
            None,
        )
        .await
        .unwrap();
        servers.push(tokio::spawn(
            tonic::transport::Server::builder()
                .add_routes(engine.routes(Default::default()))
                .serve_with_incoming(TcpListenerStream::new(tcp)),
        ));
        nodes.push(engine);
    }
    let seeds = members
        .iter()
        .rev()
        .map(|n| format!("http://{}", n.client_addr))
        .collect::<Vec<_>>();
    // A single data group has no shard 0. Exercise public discovery with
    // an unreachable first seed and a real healthy voter in the second slot.
    let failover = RemoteClient::connect_seeds(
        std::iter::once("http://127.0.0.1:0".to_owned()).chain(seeds.iter().cloned()),
    )
    .await
    .unwrap();
    let top = failover.topology().await.unwrap();
    assert_eq!(top.total_shards, 1);
    assert_eq!(top.cluster_id, "test");
    let client = RemoteClient::connect_seeds(seeds.clone()).await.unwrap();
    let (tx, mut rx) = mpsc::channel(4);
    let stop = CancellationToken::new();
    let worker = tokio::spawn(
        RemoteWorker::seeds(seeds)
            .handler("wait", Wait(tx))
            .run(stop.clone()),
    );
    let id = "00000000-0000-4000-8000-000000000001";
    client
        .submit_job(JobSpec {
            id: id.into(),
            namespace: "test".into(),
            idempotency_key: "ha".into(),
            work: Some(v::WorkPayload {
                kind: "wait".into(),
                ..Default::default()
            }),
            execution: Some(ExecutionSpec {
                timeout_ms: 30000,
                max_failures: 2,
                backoff: Some(v::execution_spec::Backoff::Fixed(v::FixedBackoff {})),
                ..Default::default()
            }),
            retention_hold: v::RetentionHold::Reclaimable as i32,
            ..Default::default()
        })
        .await
        .unwrap();
    timeout(Duration::from_secs(6), rx.recv())
        .await
        .unwrap()
        .unwrap();
    nodes.first().unwrap().transfer_before_drain().await;
    timeout(Duration::from_secs(4), rx.recv())
        .await
        .unwrap()
        .unwrap();
    client.cancel_job(id).await.unwrap();
    stop.cancel();
    timeout(Duration::from_secs(5), worker)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        client.job(id).await.unwrap().summary.unwrap().phase(),
        v::JobPhase::Cancelled
    );
    for s in servers {
        s.abort();
    }
    for n in nodes {
        n.shutdown().await.unwrap();
    }
}
