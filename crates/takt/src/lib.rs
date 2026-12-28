//! The embedded and remote front ends share one worker loop and handler ABI.
#![forbid(unsafe_code)]
mod worker;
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
async fn connect(endpoint: Endpoint, token: Option<String>) -> Result<Connection> {
    let mut token: Option<tonic::metadata::AsciiMetadataValue> = token
        .map(|t| format!("Bearer {t}").parse().map_err(|_| Error::Invalid))
        .transpose()?;
    if let Some(v) = token.as_mut() {
        v.set_sensitive(true);
    }
    Ok(InterceptedService::new(
        endpoint.connect().await.map_err(|_| Error::Connection)?,
        Bearer(token),
    ))
}
fn endpoint(s: impl Into<String>) -> Result<Endpoint> {
    Endpoint::from_shared(s.into()).map_err(|_| Error::Invalid)
}
#[derive(Clone)]
pub struct RemoteClient(ControlServiceClient<Connection>);
impl RemoteClient {
    pub async fn connect(addr: impl Into<String>) -> Result<Self> {
        Self::with_endpoint(endpoint(addr)?, None).await
    }
    pub async fn with_endpoint(ep: Endpoint, token: Option<String>) -> Result<Self> {
        Ok(Self(
            ControlServiceClient::new(connect(ep, token).await?)
                .max_decoding_message_size(takt_proto::OUTPUT)
                .max_encoding_message_size(takt_proto::INPUT),
        ))
    }
    pub fn control(&self) -> ControlServiceClient<Connection> {
        self.0.clone()
    }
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
                    .control()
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
                    .control()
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
                    .control()
                    .submit_job(Request::new(wire::SubmitJobRequest { spec: Some(spec) }))
                    .await?
                    .into_inner())
            }
            pub async fn cancel_job(&self, id: impl Into<String>) -> Result<wire::MutationReceipt> {
                Ok(self
                    .control()
                    .cancel_job(Request::new(wire::CancelJobRequest {
                        id: id.into(),
                        ..Default::default()
                    }))
                    .await?
                    .into_inner())
            }
            pub async fn job(&self, id: impl Into<String>) -> Result<wire::JobView> {
                Ok(self
                    .control()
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
