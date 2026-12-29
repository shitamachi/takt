//! Run against a local `taktd` daemon:
//! `cargo run --locked -p takt-sdk --example remote`
use std::time::Duration;
use takt_sdk::{
    Bytes, CancellationToken, Error, ExecutionContext, ExecutionSpec, Handler, JobRef, JobSpec,
    Outcome, RemoteClient, RemoteWorker, Result,
    wire::{self as v, execution_spec::Backoff},
};
use uuid::Uuid;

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

#[derive(Debug, thiserror::Error)]
enum JobError {
    #[error(transparent)]
    Lookup(#[from] Error),
    #[error("job ended in {0:?}")]
    Unsuccessful(v::JobPhase),
    #[error("timed out waiting for the job")]
    Timeout,
}

async fn wait_for_success(
    mut phase: impl AsyncFnMut() -> Result<v::JobPhase>,
) -> std::result::Result<(), JobError> {
    use v::JobPhase::*;
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match phase().await? {
                Succeeded => return Ok(()),
                Scheduled | Running | Cancelling => {
                    tokio::time::sleep(Duration::from_millis(50)).await
                }
                other => return Err(JobError::Unsuccessful(other)),
            }
        }
    })
    .await
    .map_err(|_| JobError::Timeout)?
}

#[tokio::main]
async fn main() -> std::result::Result<(), Box<dyn std::error::Error>> {
    let endpoint =
        std::env::var("TAKT_ENDPOINT").unwrap_or_else(|_| "http://127.0.0.1:7233".into());
    let client = RemoteClient::connect(&endpoint).await?;
    // Each run submits a new job. Retain this identity across any retries.
    let id = Uuid::new_v4().to_string();
    let spec = JobSpec {
        id: id.clone(),
        shard_key: "demo-group".into(),
        namespace: "example".into(),
        idempotency_key: id,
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
    };
    let job = JobRef::from(&spec);
    client.submit_job(spec).await?;

    let stop = CancellationToken::new();
    let worker = tokio::spawn(
        RemoteWorker::builder(&endpoint)
            .credits(4)
            .handler("refresh", Refresh)
            .run(stop.clone()),
    );

    let result = wait_for_success(async || {
        let view = client.get_job(job.clone()).await?;
        Ok(view.summary.ok_or(Error::Invalid)?.phase())
    })
    .await;

    // Always drain and join, including on lookup failure or timeout.
    stop.cancel();
    worker.await??;
    result?;
    println!("Remote Rust SDK job succeeded");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn requires_confirmed_success() {
        use v::JobPhase::*;
        let mut states = [Scheduled, Running, Succeeded].into_iter();
        assert!(
            wait_for_success(async || states.next().ok_or(Error::Invalid))
                .await
                .is_ok()
        );
        for phase in [Failed, Cancelled, Skipped] {
            assert!(matches!(wait_for_success(async || Ok(phase)).await,
               Err(JobError::Unsuccessful(end)) if end == phase));
        }
        assert!(matches!(
            wait_for_success(async || Ok(Scheduled)).await,
            Err(JobError::Timeout)
        ));
        assert!(matches!(
            wait_for_success(async || std::future::pending().await).await,
            Err(JobError::Timeout)
        ));
        assert!(matches!(
            wait_for_success(async || Err(Error::Connection)).await,
            Err(JobError::Lookup(Error::Connection))
        ));
    }
}
