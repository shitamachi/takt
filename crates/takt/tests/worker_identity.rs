#![allow(clippy::unwrap_used)]

use takt::{wire as v, *};
use tokio::{
    net::TcpListener,
    sync::mpsc,
    task::JoinHandle,
    time::{Duration, timeout},
};
use tokio_stream::wrappers::TcpListenerStream;

async fn with_engine(check: impl AsyncFnOnce(String, RemoteClient)) {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(EmbeddedConfig::new(dir.path())).await.unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(
        tonic::transport::Server::builder()
            .add_routes(engine.routes(takt_cluster::Auth::default()))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    let client = RemoteClient::connect(&url).await.unwrap();
    timeout(Duration::from_secs(5), check(url, client))
        .await
        .unwrap();
    server.abort();
    let _ = server.await;
    engine.shutdown().await.unwrap();
}

fn job(n: u32, kind: &str) -> JobSpec {
    let id = format!("00000000-0000-4000-8000-{n:012}");
    JobSpec {
        id: id.clone(),
        namespace: "test".into(),
        idempotency_key: id.clone(),
        work: Some(v::WorkPayload {
            kind: kind.into(),
            ..Default::default()
        }),
        execution: Some(ExecutionSpec {
            timeout_ms: 10_000,
            max_failures: 1,
            backoff: Some(v::execution_spec::Backoff::Fixed(v::FixedBackoff {})),
            ..Default::default()
        }),
        retention_hold: v::RetentionHold::Reclaimable as i32,
        ..Default::default()
    }
}

async fn submit(client: &RemoteClient, n: u32, kind: &str) -> String {
    let spec = job(n, kind);
    let id = spec.id.clone();
    client.submit_job(spec).await.unwrap();
    id
}

struct Hold {
    started: CancellationToken,
    finish: CancellationToken,
}

impl Handler for Hold {
    type Error = Error;

    async fn execute(&self, _: ExecutionContext, _: Bytes) -> Result<Outcome> {
        self.started.cancel();
        self.finish.cancelled().await;
        Ok(Outcome::completed())
    }
}

// A live dispatch proves that registration succeeded and holds the session
// busy until the test releases it or another worker takes its identity.
async fn start(
    worker: RemoteWorker,
    kind: &str,
    stop: &CancellationToken,
) -> JoinHandle<Result<()>> {
    let started = CancellationToken::new();
    let handler = Hold {
        started: started.clone(),
        finish: stop.clone(),
    };
    let task = tokio::spawn(worker.handler(kind, handler).run(stop.clone()));
    started.cancelled().await;
    task
}

#[tokio::test]
async fn default_workers_hold_concurrent_leases_for_distinct_kinds() {
    with_engine(async |url, client| {
        let stop = CancellationToken::new();
        let a = submit(&client, 1, "left").await;
        let b = submit(&client, 2, "right").await;
        let left = start(RemoteWorker::builder(&url), "left", &stop).await;
        let right = start(RemoteWorker::builder(&url), "right", &stop).await;
        for id in [&a, &b] {
            assert_eq!(
                client.job(id).await.unwrap().summary.unwrap().phase(),
                v::JobPhase::Running
            );
        }
        stop.cancel();
        left.await.unwrap().unwrap();
        right.await.unwrap().unwrap();
        for id in [a, b] {
            assert_eq!(
                client.job(id).await.unwrap().summary.unwrap().phase(),
                v::JobPhase::Succeeded
            );
        }
    })
    .await;
}

#[tokio::test]
async fn same_explicit_id_replaces_session_and_retries_its_job() {
    with_engine(async |url, client| {
        let stop = CancellationToken::new();
        let id = submit(&client, 1, "work").await;
        let worker = || RemoteWorker::builder(&url).worker_id("same-instance");
        let first = start(worker(), "work", &stop).await;
        let next = start(worker(), "work", &stop).await;
        assert!(matches!(first.await.unwrap(), Err(Error::Superseded)));
        stop.cancel();
        next.await.unwrap().unwrap();
        let summary = client.job(id).await.unwrap().summary.unwrap();
        assert_eq!(summary.phase(), v::JobPhase::Succeeded);
        assert_eq!(summary.failures, 0);
    })
    .await;
}

#[derive(Clone)]
struct Report(mpsc::Sender<CancellationToken>);

impl Handler for Report {
    type Error = Error;

    #[allow(clippy::panic)]
    async fn execute(&self, ctx: ExecutionContext, _: Bytes) -> Result<Outcome> {
        self.0
            .send(ctx.cancellation().clone())
            .await
            .map_err(|_| Error::Interrupted)?;
        match ctx.dispatch.kind.as_str() {
            "panic" => panic!("fixture handler"),
            "oversized" => Ok(Outcome::failed("x".repeat(600_000))),
            "blocked" => std::future::pending().await,
            "legacy" => {
                let mut result = Outcome::completed();
                result.0.kind = None;
                Ok(result)
            }
            _ => Ok(Outcome::completed()),
        }
    }
}

#[tokio::test]
async fn seeded_worker_charges_bad_results_once_and_continues_dispatch() {
    with_engine(async |url, client| {
        let stop = CancellationToken::new();
        let (tx, mut rx) = mpsc::channel(1);
        let report = Report(tx);
        let worker = RemoteWorker::seeds([url, "http://127.0.0.1:0".into()])
            .credits(1)
            .handler("panic", report.clone())
            .handler("oversized", report.clone())
            .handler("legacy", report.clone())
            .handler("healthy", report);
        let task = tokio::spawn(worker.run(stop.clone()));
        for (n, kind) in [
            (1, "panic"),
            (2, "oversized"),
            (3, "legacy"),
            (4, "healthy"),
        ] {
            let id = submit(&client, n, kind).await;
            // Retiring the invocation is also the ACK barrier. No sleep or
            // polling is needed before a linearizable read of the job.
            rx.recv().await.unwrap().cancelled().await;
            let summary = client.job(id).await.unwrap().summary.unwrap();
            assert_eq!(summary.last_attempt, 1);
            if kind == "healthy" {
                assert_eq!(summary.phase(), v::JobPhase::Succeeded);
            } else {
                assert_eq!(summary.phase(), v::JobPhase::Failed);
                assert_eq!(summary.failures, 1);
            }
            assert!(!task.is_finished());
        }
        stop.cancel();
        task.await.unwrap().unwrap();
    })
    .await;
}

#[tokio::test]
async fn embedded_panic_is_isolated_and_expired_drain_releases_ownership() {
    let dir = tempfile::tempdir().unwrap();
    let (tx, mut rx) = mpsc::channel(1);
    let report = Report(tx);
    let engine = EmbeddedEngine::builder()
        .data_dir(dir.path())
        .credits(1)
        .handler("panic", report.clone())
        .handler("healthy", report.clone())
        .handler("blocked", report)
        .build()
        .await
        .unwrap();
    timeout(Duration::from_secs(5), async {
        for (n, kind, phase) in [
            (1, "panic", v::JobPhase::Failed),
            (2, "healthy", v::JobPhase::Succeeded),
        ] {
            let spec = job(n, kind);
            let id = spec.id.clone();
            engine.submit_job(spec).await.unwrap();
            rx.recv().await.unwrap().cancelled().await;
            let summary = engine.job(id).await.unwrap().summary.unwrap();
            assert_eq!(summary.phase(), phase);
            assert_eq!(summary.last_attempt, 1);
            assert!(!engine.worker_stopped());
        }
        engine.submit_job(job(3, "blocked")).await.unwrap();
        let active = rx.recv().await.unwrap();
        assert!(matches!(
            engine
                .shutdown_with_timeout(Duration::from_millis(50))
                .await,
            Err(Error::DrainTimeout)
        ));
        active.cancelled().await;
        let reopened = EmbeddedEngine::builder()
            .data_dir(dir.path())
            .build()
            .await
            .unwrap();
        reopened.shutdown().await.unwrap();
    })
    .await
    .unwrap();
}
