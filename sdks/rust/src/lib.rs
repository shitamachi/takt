//! Lightweight remote Rust client and worker SDK for Takt.
//!
//! This crate depends only on the wire contract and Tokio/Tonic transport —
//! zero Raft, Axum, or storage engine dependencies. For an in-process embedded
//! scheduler, use the `takt` crate, which re-exports this SDK alongside
//! `EmbeddedEngine`.
//!
//! Use the same routing key for the entire job lifecycle:
//!
//! ```no_run
//! # async fn example(spec: takt_sdk::JobSpec) -> takt_sdk::Result<()> {
//! let client = takt_sdk::RemoteClient::connect("http://127.0.0.1:7233").await?;
//! let id = spec.id.clone();
//! let key = spec.shard_key.clone();
//! client.submit_job(spec).await?;
//! let view = client.job_with_key(&id, &key).await?;
//! # let _ = view;
//! # Ok(()) }
//! ```
#![forbid(unsafe_code)]
#![warn(missing_debug_implementations, missing_docs)]
mod routing;
mod transport;
mod worker;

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
        Frames, LocalBackend, LocalWorker, WorkerInput, local_governor, start_local,
    };
}

/// Typed failures. An interrupted mutation may already be committed.
#[non_exhaustive]
#[derive(thiserror::Error)]
pub enum Error {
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
    /// Fetch the cluster topology from the metadata shard leader or a seed.
    pub async fn topology(&self) -> Result<wire::ClusterTopology> {
        Ok(self
            .cluster(0)
            .get_topology(wire::Empty {})
            .await?
            .into_inner())
    }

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
        if shard_id == 0 {
            return Err(Error::Invalid);
        }
        Ok(self
            .routed()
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
        Ok(self
            .routed()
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
        Ok(self
            .routed()
            .cancel_job(Request::new(wire::CancelJobRequest {
                id: id.into(),
                shard_key: shard_key.into(),
            }))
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
        Ok(self
            .routed()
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
            .routed()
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
            .routed()
            .acknowledge_terminal(Request::new(wire::AcknowledgeJobRequest {
                id: id.into(),
                shard_key: shard_key.into(),
            }))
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
        assert!(!format!("{worker:?} {outcome:?} {redirect:?}").contains("private-value"));
    }
}
