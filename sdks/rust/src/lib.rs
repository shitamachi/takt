//! Lightweight remote Rust client and worker SDK for Takt.
//!
//! Client builds use shared core and governor types with the Tonic client
//! transport. The SDK does not require Raft, Axum, or a storage engine. For
//! an in-process scheduler, use the `takt` crate, which re-exports this SDK
//! alongside `EmbeddedEngine`.
//!
//! Use the same routing key for the entire job lifecycle:
//!
//! ```no_run
//! # async fn example(spec: takt_sdk::JobSpec) -> takt_sdk::Result<()> {
//! let client = takt_sdk::RemoteClient::connect("http://127.0.0.1:7233").await?;
//! let job = takt_sdk::JobRef::from(&spec);
//! client.submit_job(spec).await?;
//! let view = client.get_job(job).await?;
//! # let _ = view;
//! # Ok(()) }
//! ```
#![forbid(unsafe_code)]
#![warn(missing_debug_implementations, missing_docs)]
mod identity;
mod routing;
mod transport;
mod worker;

pub use identity::{DataShardId, JobRef, MonitorRef};
pub use routing::{RemoteClient, RoutedControl};
pub use takt_core::Bytes;
pub use takt_governor::{
    AcquireDemand as ResourceCallDemand, CallOutcome, Grant, ResourcePoolPolicy,
};
pub use takt_proto::v1::{
    self as wire, ExecutionSpec, JobSpec, MonitorSpec, SchedulePolicy, monitor_spec::Cadence,
};
pub use tokio_util::sync::CancellationToken;
use tonic::{Request, Status, transport::Endpoint};
pub use transport::RpcChannel;
use transport::authorization;
use wire::control_service_client::ControlServiceClient;
pub use worker::{ExecutionContext, GovernorClient, Handler, Outcome, RemoteWorker};

/// Internal bridge used by the `takt` crate to share the exact worker loop
/// and handler ABI with `EmbeddedEngine` without pulling server crates into `takt-sdk`.
#[doc(hidden)]
pub mod bridge {
    pub use crate::worker::{
        Frames, LocalBackend, WorkerConfig, WorkerConfig as LocalWorker, WorkerInput,
        local_governor, start_local,
    };
}

/// Stable classification of failures while opening or shutting down a local engine.
/// The original engine error is available through [std::error::Error::source].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum LocalFailure {
    /// Another engine owns the directory.
    Locked,
    /// The directory belongs to a different node or shard.
    Identity,
    /// Durable data could not be verified.
    Corrupted,
    /// I/O failed. Reopen and reconcile before retrying mutations.
    Io(std::io::ErrorKind),
    /// A write may already be durable. Reopen and reconcile it.
    Fenced,
    /// Storage has reached its admission limit.
    StoragePressure,
    /// The writer is busy or an operation was interrupted.
    Busy,
    /// Configuration or local input is invalid.
    Invalid,
    /// The engine or a supervised task stopped.
    Closed,
    /// A local failure without a more specific classification.
    Other,
}

/// Typed failures. An interrupted mutation may already be committed.
#[non_exhaustive]
#[derive(thiserror::Error)]
pub enum Error {
    /// A local engine operation failed. Diagnostics never format the source.
    #[error("local engine failed ({kind:?})")]
    Local {
        /// Recovery classification independent of the storage implementation.
        kind: LocalFailure,
        /// Original error for applications that need engine-specific details.
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },
    /// No configured endpoint could serve the operation.
    #[error("connection failed")]
    Connection,
    /// The supplied configuration or dispatch is invalid.
    #[error("invalid configuration")]
    Invalid,
    /// An unkeyed shortcut cannot select a shard in this deployment.
    #[error("explicit shard or routing key required")]
    RoutingRequired,
    /// The contacted node rejected the operation before execution.
    #[error("not leader")]
    NotLeader {
        /// Redirected shard.
        shard_id: u32,
        /// Topology version observed by the peer.
        epoch: u64,
        /// Advertised endpoint. Follow only configured seed addresses.
        addr: String,
    },
    /// RPC status without a recognized structured hint.
    #[error("RPC failed ({0:?})")]
    Rpc(tonic::Code),
    /// Admission control refused the request.
    #[error("admission refused ({0:?})")]
    Admission(wire::AdmissionCause),
    /// Resource wait cause and suggested delay in milliseconds.
    #[error("resource deferred ({0:?}, {1} ms)")]
    Deferred(wire::ResourceWaitCause, u64),
    /// A new session took this worker identity. Do not reconnect automatically.
    #[error("worker session replaced")]
    Superseded,
    /// The peer violated the worker stream protocol.
    #[error("invalid worker protocol transition")]
    Protocol,
    /// The drain budget expired. Reconcile any unacknowledged effects.
    #[error("worker drain timed out, completion status unknown")]
    DrainTimeout,
    /// The session closed before all attempts were acknowledged.
    #[error("worker stream interrupted")]
    Interrupted,
}

impl std::fmt::Debug for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotLeader {
                shard_id, epoch, ..
            } => f
                .debug_struct("NotLeader")
                .field("shard_id", shard_id)
                .field("epoch", epoch)
                .finish_non_exhaustive(),
            _ => std::fmt::Display::fmt(self, f),
        }
    }
}

impl Error {
    // An unmarked ALREADY_EXISTS can also be an EmitBatch conflict.
    fn session_status(status: Status) -> Self {
        if status.code() == tonic::Code::AlreadyExists
            && status.metadata().get_bin("takt-superseded-bin").is_some()
        {
            Self::Superseded
        } else if status.code() == tonic::Code::Unknown
            && std::error::Error::source(&status).is_some()
        {
            Self::Interrupted
        } else {
            status.into()
        }
    }
}

impl From<Status> for Error {
    fn from(s: Status) -> Self {
        use prost::Message;
        if let Some(h) = routing::hint(&s) {
            return Self::NotLeader {
                shard_id: h.shard_id,
                epoch: h.topology_epoch,
                addr: h.leader_addr,
            };
        }
        if s.code() == tonic::Code::ResourceExhausted {
            let bytes =
                |name: &'static str| s.metadata().get_bin(name).and_then(|v| v.to_bytes().ok());
            if let Some(h) =
                bytes("takt-admission-bin").and_then(|b| wire::AdmissionHint::decode(b).ok())
            {
                return Self::Admission(h.cause());
            }
            if let Some(h) =
                bytes("takt-wait-hint-bin").and_then(|b| wire::ResourceWaitHint::decode(b).ok())
            {
                return Self::Deferred(h.cause(), h.retry_after_ms);
            }
        }
        Self::Rpc(s.code())
    }
}

/// Result returned by the SDK.
pub type Result<T> = std::result::Result<T, Error>;

fn endpoint(s: impl Into<String>) -> Result<Endpoint> {
    Endpoint::from_shared(s.into()).map_err(|_| Error::Invalid)
}

impl RemoteClient {
    /// Install a policy in a single-shard deployment.
    pub async fn put_policy(&self, policy: SchedulePolicy) -> Result<wire::MutationReceipt> {
        self.require_single().await?;
        self.put_policy_on(1, policy).await
    }

    /// Install a policy on exactly one data shard. Shard zero is metadata.
    pub async fn put_policy_on(
        &self,
        shard_id: u32,
        policy: SchedulePolicy,
    ) -> Result<wire::MutationReceipt> {
        let shard = DataShardId::try_from(shard_id)?;
        Ok(self
            .routed()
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
            .routed()
            .upsert_monitor(Request::new(wire::UpsertMonitorRequest {
                spec: Some(spec),
                expected_revision,
                update_mode: mode as i32,
            }))
            .await?
            .into_inner())
    }

    /// Read a monitor detail from a single-shard deployment.
    pub async fn monitor(&self, id: impl Into<String>) -> Result<wire::MonitorDetail> {
        self.require_single().await?;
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
            .routed()
            .get_monitor(Request::new(entity.read()))
            .await?
            .into_inner())
    }

    /// Submit an idempotent job using the routing key in its specification.
    pub async fn submit_job(&self, spec: JobSpec) -> Result<wire::MutationReceipt> {
        Ok(self
            .routed()
            .submit_job(Request::new(wire::SubmitJobRequest { spec: Some(spec) }))
            .await?
            .into_inner())
    }

    /// Request cancellation in a single-shard deployment.
    pub async fn cancel_job(&self, id: impl Into<String>) -> Result<wire::MutationReceipt> {
        self.require_single().await?;
        self.cancel_job_with_key(id, "").await
    }

    /// Cancel a job using the submission key. Pass an empty key for ID-based routing.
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
            .routed()
            .cancel_job(Request::new(entity.cancel()))
            .await?
            .into_inner())
    }

    /// Read a job from a single-shard deployment.
    pub async fn job(&self, id: impl Into<String>) -> Result<wire::JobView> {
        self.require_single().await?;
        self.job_with_key(id, "").await
    }

    /// Read a job using the submission key. Pass an empty key for ID-based routing.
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
            .routed()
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
            .routed()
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
            .routed()
            .acknowledge_terminal(Request::new(JobRef::new(id, shard_key).acknowledge()))
            .await?
            .into_inner())
    }
}

// Opaque handles intentionally omit all transport, application and lease data.
macro_rules! opaque_debug {
    ($($ty:ident),+ $(,)?) => {
        $(impl std::fmt::Debug for $ty {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.debug_struct(stringify!($ty)).finish_non_exhaustive()
            }
        })+
    };
}

opaque_debug!(
    JobRef,
    MonitorRef,
    RpcChannel,
    RemoteClient,
    RoutedControl,
    ExecutionContext,
    GovernorClient,
    Outcome,
    RemoteWorker
);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn diagnostic_output_excludes_application_data() {
        let worker = RemoteWorker::builder("http://127.0.0.1:7233").bearer("private-value");
        let outcome = Outcome::failed("private-value");
        let redirect = Error::NotLeader {
            shard_id: 1,
            epoch: 3,
            addr: "private-value".into(),
        };
        let local = Error::Local {
            kind: LocalFailure::Other,
            source: Box::new(std::io::Error::other("private-value")),
        };
        let job = JobRef::new("private-value", "private-value");
        let monitor = MonitorRef::new("private-value", "private-value");
        let diagnostics =
            format!("{worker:?} {outcome:?} {redirect:?} {local} {local:?} {job:?} {monitor:?}");
        assert!(!diagnostics.contains("private-value"));
    }
}
