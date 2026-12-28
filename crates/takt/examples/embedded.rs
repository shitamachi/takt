//! Run with cargo run -p takt --example embedded --locked.
use takt::{
    wire::{self as v, execution_spec::Backoff},
    *,
};
use tokio::sync::mpsc;
struct Local(mpsc::Sender<()>);
impl Handler for Local {
    type Error = Error;
    async fn execute(&self, ctx: ExecutionContext, _: Bytes) -> Result<Outcome> {
        let grants = ctx
            .governor()
            .acquire_batch(&[ResourceCallDemand::scoped("shared", 1)])
            .await?;
        ctx.governor()
            .report_all(&grants, CallOutcome::Healthy)
            .await?;
        self.0.send(()).await.map_err(|_| Error::Interrupted)?;
        ctx.cancellation().cancelled().await;
        Ok(Outcome::completed())
    }
}
#[tokio::main(flavor = "current_thread")]
async fn main() -> std::result::Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let (tx, mut started) = mpsc::channel(1);
    let engine = EmbeddedEngine::builder()
        .data_dir(dir.path())
        .resource_pool(
            "shared",
            ResourcePoolPolicy {
                acquire_on_charge: true,
                concurrency: 1,
                ..Default::default()
            },
        )
        .handler("local", Local(tx))
        .build()
        .await?;
    let id = "00000000-0000-4000-8000-000000000001";
    engine
        .submit_job(JobSpec {
            id: id.into(),
            namespace: "example".into(),
            idempotency_key: "one".into(),
            work: Some(v::WorkPayload {
                kind: "local".into(),
                ..Default::default()
            }),
            execution: Some(ExecutionSpec {
                timeout_ms: 5000,
                max_failures: 1,
                backoff: Some(Backoff::Fixed(v::FixedBackoff {})),
                ..Default::default()
            }),
            retention_hold: v::RetentionHold::Reclaimable as i32,
            ..Default::default()
        })
        .await?;
    tokio::time::timeout(std::time::Duration::from_secs(3), started.recv())
        .await?
        .ok_or(Error::Interrupted)?;
    engine.cancel_job(id).await?;
    engine.shutdown().await?;
    let engine = EmbeddedEngine::builder()
        .data_dir(dir.path())
        .build()
        .await?;
    if engine
        .job(id)
        .await?
        .summary
        .is_none_or(|s| s.phase() != v::JobPhase::Cancelled)
    {
        return Err(Error::Interrupted.into());
    }
    engine.shutdown().await?;
    println!("Embedded dispatch, governor, exact cancel, drain and restart passed");
    Ok(())
}
