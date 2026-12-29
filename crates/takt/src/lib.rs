//! The embedded and remote front ends share one worker loop and handler ABI.
//!
//! A worker and its caller can share the same local engine. Always await
//! shutdown before opening the same data directory again.
//!
//! ```no_run
//! # async fn example() -> takt::Result<()> {
//! let engine = takt::EmbeddedEngine::builder().data_dir("node").build().await?;
//! engine.shutdown().await
//! # }
//! ```
//!
//! Use the same routing key for the entire job lifecycle.
//!
//! ```no_run
//! # async fn example(spec: takt::JobSpec) -> takt::Result<()> {
//! let client = takt::RemoteClient::connect("http://127.0.0.1:7233").await?;
//! let id = spec.id.clone();
//! let key = spec.shard_key.clone();
//! client.submit_job(spec).await?;
//! let view = client.job_with_key(&id, &key).await?;
//! # let _ = view;
//! # Ok(()) }
//! ```
#![forbid(unsafe_code)]
#![warn(missing_debug_implementations, missing_docs)]

use std::{pin::Pin, sync::Arc};
pub use takt_cluster::{Config as EmbeddedConfig, Engine};
use takt_sdk::bridge::{Frames, LocalBackend, LocalWorker, WorkerInput, start_local};
pub use takt_sdk::{
    Bytes, Cadence, CallOutcome, CancellationToken, Error, ExecutionContext, ExecutionSpec,
    GovernorClient, Grant, Handler, JobSpec, MonitorSpec, Outcome, RemoteClient, RemoteWorker,
    ResourceCallDemand, ResourcePoolPolicy, Result, RoutedControl, RpcChannel, SchedulePolicy,
    wire,
};
use tonic::{Request, Status};
use wire::control_service_server::ControlService;

fn map_engine(error: takt_cluster::Error) -> Error {
    Error::from(Status::from(error))
}

struct LocalEngine(Engine);

impl LocalBackend for LocalEngine {
    fn open_session(
        &self,
        input: WorkerInput,
    ) -> Pin<Box<dyn Future<Output = std::result::Result<Frames, Status>> + Send + '_>> {
        Box::pin(async move { Ok(Box::pin(self.0.session_stream(input).await?) as Frames) })
    }

    fn acquire_batch<'a>(
        &'a self,
        key: takt_governor::LeaseKey,
        demands: &'a [ResourceCallDemand],
        wait: bool,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<Grant>>> + Send + 'a>> {
        Box::pin(async move {
            self.0
                .governor
                .acquire_batch(key, demands, wait)
                .await
                .map_err(|e| map_engine(takt_cluster::Error::from(e)))
        })
    }

    fn report(
        &self,
        key: takt_governor::LeaseKey,
        pool: &str,
        ticket: u64,
        outcome: CallOutcome,
    ) -> Result<()> {
        self.0
            .governor
            .report(key, pool, ticket, outcome)
            .map_err(|e| map_engine(takt_cluster::Error::from(e)))
    }

    fn release(&self, key: takt_governor::LeaseKey, pool: &str) -> Result<()> {
        self.0
            .governor
            .release(key, pool)
            .map_err(|e| map_engine(takt_cluster::Error::from(e)))
    }
}

/// Configuration for an embedded engine and optional worker.
#[derive(Default)]
#[must_use = "call build to start the engine"]
#[non_exhaustive]
pub struct Builder {
    config: EmbeddedConfig,
    worker: LocalWorker,
}

impl std::fmt::Debug for Builder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Builder").finish_non_exhaustive()
    }
}

impl Builder {
    /// Replace the embedded engine configuration.
    pub fn config(mut self, c: EmbeddedConfig) -> Self {
        self.config = c;
        self
    }

    /// Choose a private directory for durable state.
    pub fn data_dir(mut self, path: impl Into<std::path::PathBuf>) -> Self {
        self.config.data_dir = path.into();
        self
    }

    /// Set a WAL ceiling and adjust segment and snapshot thresholds.
    pub fn wal_max_bytes(mut self, n: u64) -> Self {
        self.config.storage.set_wal_max_bytes(n);
        self
    }

    /// Define or replace a named resource policy.
    pub fn resource_pool(mut self, name: impl Into<String>, p: ResourcePoolPolicy) -> Self {
        self.config.pools.insert(name.into(), p);
        self
    }

    /// Set the worker identity presented during registration.
    pub fn worker_id(mut self, id: impl Into<String>) -> Self {
        self.worker.set_worker_id(id);
        self
    }

    /// Set maximum concurrent attempts per session, from 1 to 4096.
    pub fn credits(mut self, n: u32) -> Self {
        self.worker.set_credits(n);
        self
    }

    /// Register or replace the handler for this work kind.
    pub fn handler<H: Handler>(mut self, kind: impl Into<String>, handler: H) -> Self {
        self.worker.insert_handler(kind, handler);
        self
    }

    /// Recover local storage and start any configured handlers.
    pub async fn build(self) -> Result<EmbeddedEngine> {
        let local = Engine::open(self.config).await.map_err(map_engine)?;
        let stop = CancellationToken::new();
        let task = if self.worker.is_empty() {
            None
        } else {
            let backend: Arc<dyn LocalBackend> = Arc::new(LocalEngine(local.clone()));
            let run = start_local(self.worker, backend, stop.clone()).await?;
            Some(tokio::spawn(run))
        };
        Ok(EmbeddedEngine { local, task, stop })
    }
}

/// A running local engine and its optional in-process worker.
#[non_exhaustive]
pub struct EmbeddedEngine {
    local: Engine,
    stop: CancellationToken,
    task: Option<tokio::task::JoinHandle<Result<()>>>,
}

impl std::fmt::Debug for EmbeddedEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EmbeddedEngine").finish_non_exhaustive()
    }
}

impl EmbeddedEngine {
    /// Create a builder with default storage and no registered handlers.
    pub fn builder() -> Builder {
        Builder::default()
    }

    /// Borrow the underlying engine for lower-level control operations.
    pub fn control(&self) -> &Engine {
        &self.local
    }

    /// Drain handlers and wait for the local storage writers to exit.
    pub async fn shutdown(mut self) -> Result<()> {
        self.stop.cancel();
        // Retain ownership across the await. If the caller cancels shutdown,
        // Drop must still be able to abort a worker stalled in a handler.
        let drain = if let Some(task) = self.task.as_mut() {
            task.await.unwrap_or(Err(Error::Interrupted))
        } else {
            Ok(())
        };
        self.local.shutdown().await.map_err(map_engine)?;
        drain
    }

    /// Install a policy in the local single-shard engine.
    pub async fn put_policy(&self, policy: SchedulePolicy) -> Result<wire::MutationReceipt> {
        self.put_policy_on(1, policy).await
    }

    /// Install a policy on a data shard. Shard zero is metadata.
    pub async fn put_policy_on(
        &self,
        shard_id: u32,
        policy: SchedulePolicy,
    ) -> Result<wire::MutationReceipt> {
        if shard_id == 0 {
            return Err(Error::Invalid);
        }
        Ok(self
            .local
            .put_policy(Request::new(wire::PutPolicyRequest {
                policy: Some(policy),
                shard_id,
            }))
            .await?
            .into_inner())
    }

    /// Submit a monitor definition with revision zero and idle-only updates.
    pub async fn upsert_monitor(&self, spec: MonitorSpec) -> Result<wire::MutationReceipt> {
        self.update_monitor(spec, 0, wire::UpdateMode::ApplyWhenIdle)
            .await
    }

    /// Apply a definition with an explicit compare-and-set revision and update mode.
    pub async fn update_monitor(
        &self,
        spec: MonitorSpec,
        expected_revision: u64,
        mode: wire::UpdateMode,
    ) -> Result<wire::MutationReceipt> {
        Ok(self
            .local
            .upsert_monitor(Request::new(wire::UpsertMonitorRequest {
                spec: Some(spec),
                expected_revision,
                update_mode: mode as i32,
            }))
            .await?
            .into_inner())
    }

    /// Read a monitor detail from the local engine.
    pub async fn monitor(&self, id: impl Into<String>) -> Result<wire::MonitorDetail> {
        self.monitor_with_key(id, "").await
    }

    /// Read a linearizable monitor detail using its submission routing key.
    pub async fn monitor_with_key(
        &self,
        id: impl Into<String>,
        shard_key: impl Into<String>,
    ) -> Result<wire::MonitorDetail> {
        Ok(self
            .local
            .get_monitor(Request::new(wire::GetMonitorRequest {
                id: id.into(),
                shard_key: shard_key.into(),
                consistency: wire::Consistency::Linearizable as i32,
            }))
            .await?
            .into_inner())
    }

    /// Submit an idempotent job using the routing key in its specification.
    pub async fn submit_job(&self, spec: JobSpec) -> Result<wire::MutationReceipt> {
        Ok(self
            .local
            .submit_job(Request::new(wire::SubmitJobRequest { spec: Some(spec) }))
            .await?
            .into_inner())
    }

    /// Request cancellation of a job.
    pub async fn cancel_job(&self, id: impl Into<String>) -> Result<wire::MutationReceipt> {
        self.cancel_job_with_key(id, "").await
    }

    /// Cancel a job using the submission key.
    pub async fn cancel_job_with_key(
        &self,
        id: impl Into<String>,
        shard_key: impl Into<String>,
    ) -> Result<wire::MutationReceipt> {
        Ok(self
            .local
            .cancel_job(Request::new(wire::CancelJobRequest {
                id: id.into(),
                shard_key: shard_key.into(),
            }))
            .await?
            .into_inner())
    }

    /// Read a job view.
    pub async fn job(&self, id: impl Into<String>) -> Result<wire::JobView> {
        self.job_with_key(id, "").await
    }

    /// Read a linearizable job view using the submission key.
    pub async fn job_with_key(
        &self,
        id: impl Into<String>,
        shard_key: impl Into<String>,
    ) -> Result<wire::JobView> {
        Ok(self
            .local
            .get_job(Request::new(wire::GetJobRequest {
                id: id.into(),
                shard_key: shard_key.into(),
                consistency: wire::Consistency::Linearizable as i32,
            }))
            .await?
            .into_inner())
    }

    /// Acknowledge a held failed job so it can be reclaimed.
    pub async fn ack_failure(
        &self,
        id: impl Into<String>,
        shard_key: impl Into<String>,
    ) -> Result<wire::MutationReceipt> {
        Ok(self
            .local
            .acknowledge_failure(Request::new(wire::AcknowledgeJobRequest {
                id: id.into(),
                shard_key: shard_key.into(),
            }))
            .await?
            .into_inner())
    }

    /// Acknowledge a held terminal job so it can be reclaimed.
    pub async fn ack_terminal(
        &self,
        id: impl Into<String>,
        shard_key: impl Into<String>,
    ) -> Result<wire::MutationReceipt> {
        Ok(self
            .local
            .acknowledge_terminal(Request::new(wire::AcknowledgeJobRequest {
                id: id.into(),
                shard_key: shard_key.into(),
            }))
            .await?
            .into_inner())
    }
}

impl Drop for EmbeddedEngine {
    fn drop(&mut self) {
        self.stop.cancel();
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use std::time::Duration;
    use takt_sdk::bridge::local_governor;
    use tokio::sync::mpsc;
    use tokio_stream::wrappers::ReceiverStream;
    use wire::engine_frame::Payload as E;

    fn token() -> wire::FencingToken {
        wire::FencingToken {
            shard_id: 1,
            term: 1,
            log_index: 1,
            attempt: 1,
        }
    }

    struct WaitCancel(CancellationToken);
    impl Handler for WaitCancel {
        type Error = Error;
        async fn execute(&self, ctx: ExecutionContext, _: Bytes) -> Result<Outcome> {
            ctx.cancellation().cancelled().await;
            self.0.cancel();
            Ok(Outcome::completed())
        }
    }

    #[tokio::test]
    async fn saturated_output_still_delivers_cancellation() {
        let dir = tempfile::tempdir().unwrap();
        let engine = EmbeddedEngine::builder()
            .data_dir(dir.path())
            .build()
            .await
            .unwrap();
        let cancelled = CancellationToken::new();
        let mut worker = LocalWorker::default();
        worker.insert_handler("work", WaitCancel(cancelled.clone()));
        let (output, _blocked) = mpsc::channel(1);
        output.try_send(wire::WorkerFrame::default()).unwrap();
        let (input, frames) = mpsc::channel(2);
        let backend: Arc<dyn LocalBackend> = Arc::new(LocalEngine(engine.local.clone()));
        let task = tokio::spawn(worker.drive_local(
            backend,
            CancellationToken::new(),
            output,
            Box::pin(ReceiverStream::new(frames)),
            1,
        ));
        let dispatch = E::Dispatch(wire::EngineDispatch {
            lease_id: 1,
            kind: "work".into(),
            fencing_token: Some(token()),
            ..Default::default()
        });
        let cancel = E::Cancel(wire::EngineCancel {
            lease_id: 1,
            ..Default::default()
        });
        for payload in [dispatch, cancel] {
            tokio::time::sleep(Duration::from_millis(5)).await;
            input
                .send(Ok(wire::EngineFrame {
                    payload: Some(payload),
                }))
                .await
                .unwrap();
        }
        tokio::time::timeout(Duration::from_secs(1), cancelled.cancelled())
            .await
            .unwrap();
        drop(input);
        assert!(matches!(task.await.unwrap(), Err(Error::Interrupted)));
        engine.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn bad_report_does_not_strand_remaining_grants() {
        let dir = tempfile::tempdir().unwrap();
        let mut pool = ResourcePoolPolicy::rate_limited(1, 0, 0);
        pool.acquire_on_charge = true;
        let engine = EmbeddedEngine::builder()
            .data_dir(dir.path())
            .resource_pool("p", pool)
            .build()
            .await
            .unwrap();
        let key = takt_governor::LeaseKey {
            id: 1,
            token: takt_proto::decode::token(Some(token())).unwrap(),
        };
        let governor = &engine.local.governor;
        governor
            .reserve(
                key,
                tokio::time::Instant::now() + Duration::from_secs(5),
                &[],
            )
            .unwrap();
        let backend: Arc<dyn LocalBackend> = Arc::new(LocalEngine(engine.local.clone()));
        let client = local_governor(backend, key, CancellationToken::new());
        let demand = [ResourceCallDemand::scoped("p", 1)];
        let mut grants = client.try_acquire(&demand).await.unwrap();
        grants.insert(
            0,
            Grant {
                pool: "unknown".into(),
                ticket: 0,
            },
        );
        assert!(
            client
                .report_all(&grants, CallOutcome::Healthy)
                .await
                .is_err()
        );
        assert!(client.try_acquire(&demand).await.is_ok());
        governor.close(key);
        engine.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn cancelling_embedded_shutdown_does_not_detach_the_worker() {
        let dir = tempfile::tempdir().unwrap();
        let local = Engine::open(EmbeddedConfig::new(dir.path())).await.unwrap();
        let (guard, dropped) = tokio::sync::oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            let _guard = guard;
            std::future::pending().await
        });
        let engine = EmbeddedEngine {
            local: local.clone(),
            task: Some(task),
            stop: CancellationToken::new(),
        };
        assert!(futures_util::FutureExt::now_or_never(engine.shutdown()).is_none());
        tokio::time::timeout(Duration::from_secs(1), dropped)
            .await
            .unwrap()
            .unwrap_err();
        local.shutdown().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn drain_interrupts_stalled_transport_in_both_directions() {
        let dir = tempfile::tempdir().unwrap();
        let local = Engine::open(EmbeddedConfig::new(dir.path())).await.unwrap();
        let backend: Arc<dyn LocalBackend> = Arc::new(LocalEngine(local.clone()));
        for saturated in [false, true] {
            let stop = CancellationToken::new();
            let (tx, _rx) = mpsc::channel(16);
            if saturated {
                while tx.try_send(wire::WorkerFrame::default()).is_ok() {}
            }
            let session = LocalWorker::default().drive_local(
                backend.clone(),
                stop.clone(),
                tx,
                Box::pin(tokio_stream::pending()),
                100,
            );
            tokio::pin!(session);
            assert!(futures_util::FutureExt::now_or_never(session.as_mut()).is_none());
            stop.cancel();
            let start = tokio::time::Instant::now();
            let result = tokio::time::timeout(Duration::from_millis(500), session)
                .await
                .unwrap();
            assert!(matches!(result, Err(Error::Interrupted)));
            assert!(start.elapsed() >= Duration::from_millis(300));
        }
        local.shutdown().await.unwrap();
    }
}
