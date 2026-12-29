//! The embedded and remote front ends share one worker loop and handler ABI.
#![forbid(unsafe_code)]
mod routing;
mod worker;
pub use routing::{RemoteClient, RoutedControl};
pub use takt_cluster::{Config as EmbeddedConfig, Engine};
pub use takt_core::Bytes;
pub use takt_governor::{
    AcquireDemand as ResourceCallDemand, CallOutcome, Grant, ResourcePoolPolicy,
};
pub use takt_proto::v1::{
    self as wire, ExecutionSpec, JobSpec, MonitorSpec, SchedulePolicy, monitor_spec::Cadence,
};
pub use tokio_util::sync::CancellationToken;
use tonic::{
    Request, Status,
    service::interceptor::InterceptedService,
    transport::{Channel, Endpoint},
};
use wire::{control_service_client::ControlServiceClient, control_service_server::ControlService};
pub use worker::*;
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("connection failed")]
    Connection,
    #[error("invalid configuration")]
    Invalid,
    #[error("not leader")]
    NotLeader {
        shard_id: u32,
        epoch: u64,
        addr: String,
    },
    #[error("RPC failed ({0:?})")]
    Rpc(tonic::Code),
    #[error("admission refused ({0:?})")]
    Admission(wire::AdmissionCause),
    #[error("resource deferred ({0:?}, {1} ms)")]
    Deferred(wire::ResourceWaitCause, u64),
    #[error("worker stream interrupted")]
    Interrupted,
    #[error(transparent)]
    Engine(#[from] takt_cluster::Error),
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
pub type Result<T> = std::result::Result<T, Error>;
#[derive(Clone)]
pub struct Bearer(Option<tonic::metadata::AsciiMetadataValue>);
impl tonic::service::Interceptor for Bearer {
    fn call(&mut self, mut req: Request<()>) -> std::result::Result<Request<()>, Status> {
        if let Some(v) = &self.0 {
            req.metadata_mut().insert("authorization", v.clone());
        }
        Ok(req)
    }
}
pub type Connection = InterceptedService<Channel, Bearer>;
fn bearer(token: Option<String>) -> Result<Bearer> {
    let mut token: Option<tonic::metadata::AsciiMetadataValue> = token
        .map(|t| format!("Bearer {t}").parse().map_err(|_| Error::Invalid))
        .transpose()?;
    if let Some(v) = token.as_mut() {
        v.set_sensitive(true);
    }
    Ok(Bearer(token))
}
fn endpoint(s: impl Into<String>) -> Result<Endpoint> {
    Endpoint::from_shared(s.into()).map_err(|_| Error::Invalid)
}
pub struct EmbeddedEngine {
    local: Engine,
    stop: CancellationToken,
    task: Option<tokio::task::JoinHandle<Result<()>>>,
}
impl EmbeddedEngine {
    pub fn builder() -> Builder {
        Builder::default()
    }
    fn routed(&self) -> &Engine {
        &self.local
    }
    pub fn control(&self) -> &Engine {
        &self.local
    }
    pub async fn shutdown(mut self) -> Result<()> {
        self.stop.cancel();
        let drain = if let Some(task) = self.task.take() {
            task.await.map_err(|_| Error::Interrupted)?
        } else {
            Ok(())
        };
        self.local.shutdown().await?;
        drain
    }
}
impl Drop for EmbeddedEngine {
    fn drop(&mut self) {
        self.stop.cancel();
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}
macro_rules! api {
    ($ty:ty) => {
        impl $ty {
            pub async fn put_policy(
                &self,
                policy: SchedulePolicy,
            ) -> Result<wire::MutationReceipt> {
                Ok(self
                    .routed()
                    .put_policy(Request::new(wire::PutPolicyRequest {
                        policy: Some(policy),
                        shard_id: 1,
                    }))
                    .await?
                    .into_inner())
            }
            pub async fn upsert_monitor(&self, spec: MonitorSpec) -> Result<wire::MutationReceipt> {
                self.update_monitor(spec, 0, wire::UpdateMode::ApplyWhenIdle)
                    .await
            }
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
            pub async fn submit_job(&self, spec: JobSpec) -> Result<wire::MutationReceipt> {
                Ok(self
                    .routed()
                    .submit_job(Request::new(wire::SubmitJobRequest { spec: Some(spec) }))
                    .await?
                    .into_inner())
            }
            pub async fn cancel_job(&self, id: impl Into<String>) -> Result<wire::MutationReceipt> {
                Ok(self
                    .routed()
                    .cancel_job(Request::new(wire::CancelJobRequest {
                        id: id.into(),
                        ..Default::default()
                    }))
                    .await?
                    .into_inner())
            }
            pub async fn job(&self, id: impl Into<String>) -> Result<wire::JobView> {
                Ok(self
                    .routed()
                    .get_job(Request::new(wire::GetJobRequest {
                        id: id.into(),
                        ..Default::default()
                    }))
                    .await?
                    .into_inner())
            }
        }
    };
}
api!(EmbeddedEngine);
api!(RemoteClient);
