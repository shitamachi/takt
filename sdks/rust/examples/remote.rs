//! Run against a local `taktd` daemon:
//! `cargo run --locked -p takt-sdk --example remote`
use std::time::Duration;
use takt_sdk::{
    Bytes, CancellationToken, Error, ExecutionContext, ExecutionSpec, Handler, JobSpec, Outcome,
    RemoteClient, RemoteWorker, Result,
    wire::{self as v, execution_spec::Backoff},
};

struct Refresh;

impl Handler for Refresh {
    type Error = Error;

    async fn execute(&self, ctx: ExecutionContext, _payload: Bytes) -> Result<Outcome> {
        if ctx.cancellation().is_cancelled() {
            return Err(Error::Interrupted);
        }
        Ok(Outcome::completed())
    }
}

#[tokio::main]
async fn main() -> std::result::Result<(), Box<dyn std::error::Error>> {
    let endpoint =
        std::env::var("TAKT_ENDPOINT").unwrap_or_else(|_| "http://127.0.0.1:7233".into());
    let client = RemoteClient::connect(&endpoint).await?;
    let id = "00000000-0000-4000-8000-000000000099";
    client
        .submit_job(JobSpec {
            id: id.into(),
            shard_key: "demo-group".into(),
            namespace: "example".into(),
            idempotency_key: "remote-demo-1".into(),
            work: Some(v::WorkPayload {
                kind: "refresh".into(),
                ..Default::default()
            }),
            execution: Some(ExecutionSpec {
                timeout_ms: 5_000,
                max_failures: 1,
                backoff: Some(Backoff::Fixed(v::FixedBackoff {})),
                ..Default::default()
            }),
            retention_hold: v::RetentionHold::Reclaimable as i32,
            ..Default::default()
        })
        .await?;

    let stop = CancellationToken::new();
    let worker_stop = stop.clone();
    let worker = tokio::spawn(
        RemoteWorker::builder(&endpoint)
            .worker_id("rust-remote-example")
            .credits(4)
            .handler("refresh", Refresh)
            .run(worker_stop),
    );

    for _ in 0..50 {
        let view = client.job_with_key(id, "demo-group").await?;
        if view
            .summary
            .is_some_and(|s| s.phase() == v::JobPhase::Succeeded)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    stop.cancel();
    worker.await??;
    println!("Remote Rust SDK job succeeded");
    Ok(())
}
