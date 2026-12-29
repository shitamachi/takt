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
//! let job = takt::JobRef::from(&spec);
//! client.submit_job(spec).await?;
//! let view = client.get_job(job).await?;
//! # let _ = view;
//! # Ok(()) }
//! ```
#![forbid(unsafe_code)]
#![warn(missing_debug_implementations, missing_docs)]

use std::{pin::Pin, sync::Arc};
pub use takt_cluster::{Config as EmbeddedConfig, Engine, Error as EngineError};
use takt_sdk::bridge::{Frames, LocalBackend, WorkerConfig, WorkerInput, start_local};
pub use takt_sdk::{
    Bytes, Cadence, CallOutcome, CancellationToken, DataShardId, Error, ExecutionContext,
    ExecutionSpec, GovernorClient, Grant, Handler, JobRef, JobSpec, LocalFailure, MonitorRef,
    MonitorSpec, Outcome, RemoteClient, RemoteWorker, ResourceCallDemand, ResourcePoolPolicy,
    Result, RoutedControl, RpcChannel, SchedulePolicy, wire,
};
pub use takt_storage::StorageError;
use tonic::{Request, Status};
use wire::control_service_server::ControlService;

fn map_engine(error: EngineError) -> Error {
    use StorageError as Storage;
    let kind = match error {
        EngineError::Storage(Storage::Locked) => LocalFailure::Locked,
        EngineError::Storage(Storage::Identity) => LocalFailure::Identity,
        EngineError::Storage(Storage::Corrupted) => LocalFailure::Corrupted,
        EngineError::Storage(Storage::Io(kind)) => LocalFailure::Io(kind),
        EngineError::Storage(Storage::Fenced) => LocalFailure::Fenced,
        EngineError::Storage(Storage::StoragePressure) => LocalFailure::StoragePressure,
        EngineError::Storage(Storage::Busy | Storage::Interrupted) => LocalFailure::Busy,
        EngineError::Storage(Storage::Invalid | Storage::TooLarge)
        | EngineError::Governor(takt_governor::Error::Invalid) => LocalFailure::Invalid,
        EngineError::Closed => LocalFailure::Closed,
        _ => LocalFailure::Other,
    };
    Error::Local {
        kind,
        source: Box::new(error),
    }
}

// Resource hints have the same public meaning in both transports.
fn map_governor(error: takt_governor::Error) -> Error {
    Error::from(Status::from(EngineError::from(error)))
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
                .map_err(map_governor)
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
            .map_err(map_governor)
    }

    fn release(&self, key: takt_governor::LeaseKey, pool: &str) -> Result<()> {
        self.0.governor.release(key, pool).map_err(map_governor)
    }
}

/// Configuration for an embedded engine and optional worker.
#[derive(Default)]
#[must_use = "call build to start the engine"]
#[non_exhaustive]
pub struct Builder {
    config: EmbeddedConfig,
    worker: WorkerConfig,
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
        self.worker.validate()?;
        let local = Engine::open(self.config).await.map_err(map_engine)?;
        let stop = CancellationToken::new();
        let task = if self.worker.is_empty() {
            None
        } else {
            let backend: Arc<dyn LocalBackend> = Arc::new(LocalEngine(local.clone()));
            let run = match start_local(self.worker, backend, stop.clone()).await {
                Ok(run) => run,
                Err(error) => {
                    local.shutdown().await.map_err(map_engine)?;
                    return Err(error);
                }
            };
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

    /// True if the configured worker has already stopped. An engine without
    /// handlers has no worker. Call [Self::shutdown] to retrieve the result.
    pub fn worker_stopped(&self) -> bool {
        self.task
            .as_ref()
            .is_some_and(tokio::task::JoinHandle::is_finished)
    }

    /// Bound the worker drain, then wait for the storage writers to exit.
    /// On [Error::DrainTimeout] unacknowledged outcomes need reconciliation.
    pub async fn shutdown_with_timeout(self, budget: std::time::Duration) -> Result<()> {
        self.close(Some(budget)).await
    }

    /// Drain handlers and wait for the local storage writers to exit.
    pub async fn shutdown(self) -> Result<()> {
        self.close(None).await
    }

    async fn close(mut self, budget: Option<std::time::Duration>) -> Result<()> {
        self.stop.cancel();
        // Retain ownership across the await. If the caller cancels shutdown,
        // Drop must still be able to abort a worker stalled in a handler.
        let drain = if let Some(task) = self.task.as_mut() {
            if let Some(limit) = budget {
                match tokio::time::timeout(limit, &mut *task).await {
                    Ok(result) => result.unwrap_or(Err(Error::Interrupted)),
                    Err(_) => {
                        task.abort();
                        let _ = task.await;
                        Err(Error::DrainTimeout)
                    }
                }
            } else {
                task.await.unwrap_or(Err(Error::Interrupted))
            }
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
        let shard = DataShardId::try_from(shard_id)?;
        Ok(self
            .local
            .put_policy(Request::new(shard.policy_request(policy)))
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
        self.get_monitor(MonitorRef::new(id, shard_key)).await
    }

    /// Read a monitor using its original identity and routing key.
    pub async fn get_monitor(&self, entity: MonitorRef) -> Result<wire::MonitorDetail> {
        Ok(self
            .local
            .get_monitor(Request::new(entity.read()))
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
        self.cancel(JobRef::new(id, shard_key)).await
    }

    /// Cancel a job on the shard that accepted it.
    pub async fn cancel(&self, entity: JobRef) -> Result<wire::MutationReceipt> {
        Ok(self
            .local
            .cancel_job(Request::new(entity.cancel()))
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
        self.get_job(JobRef::new(id, shard_key)).await
    }

    /// Read a job using its original identity and routing key.
    pub async fn get_job(&self, entity: JobRef) -> Result<wire::JobView> {
        Ok(self
            .local
            .get_job(Request::new(entity.read()))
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
            .acknowledge_failure(Request::new(JobRef::new(id, shard_key).acknowledge()))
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
            .acknowledge_terminal(Request::new(JobRef::new(id, shard_key).acknowledge()))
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

    #[test]
    fn storage_errors_retain_recovery_decisions_and_sources() {
        use StorageError as Storage;
        use std::{error::Error as _, io::ErrorKind};

        for (error, expected) in [
            (Storage::Corrupted, LocalFailure::Corrupted),
            (Storage::Fenced, LocalFailure::Fenced),
            (
                Storage::Io(ErrorKind::PermissionDenied),
                LocalFailure::Io(ErrorKind::PermissionDenied),
            ),
            (Storage::StoragePressure, LocalFailure::StoragePressure),
            (Storage::Busy, LocalFailure::Busy),
            (Storage::Interrupted, LocalFailure::Busy),
            (Storage::TooLarge, LocalFailure::Invalid),
            (Storage::Invalid, LocalFailure::Invalid),
        ] {
            let mapped = map_engine(EngineError::Storage(error));
            assert!(matches!(mapped, Error::Local { kind, .. } if kind == expected));
            assert!(matches!(
                mapped.source().unwrap().downcast_ref::<EngineError>(),
                Some(EngineError::Storage(actual)) if *actual == error
            ));
        }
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
}
