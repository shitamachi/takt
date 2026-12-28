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
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(EmbeddedConfig {
        data_dir: dir.path().into(),
        ..Default::default()
    })
    .await
    .unwrap();
    let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", tcp.local_addr().unwrap());
    let routes = engine.routes(takt_cluster::Auth {
        control: Some("control-test".into()),
        worker: Some("worker-test".into()),
    });
    let server = tokio::spawn(
        tonic::transport::Server::builder()
            .add_routes(routes)
            .serve_with_incoming(TcpListenerStream::new(tcp)),
    );
    let stop = CancellationToken::new();
    let (tx, mut rx) = mpsc::channel(1);
    let worker = tokio::spawn(
        RemoteWorker::builder(url.clone())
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
    client
        .submit_job(JobSpec {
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
        })
        .await
        .unwrap();
    timeout(Duration::from_secs(3), rx.recv())
        .await
        .unwrap()
        .unwrap();
    client.cancel_job(id).await.unwrap();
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
