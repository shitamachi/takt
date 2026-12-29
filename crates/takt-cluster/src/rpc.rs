use crate::{Engine, Error};
use std::sync::Arc;
use subtle::ConstantTimeEq;
use takt_governor::{self as g, LeaseKey};
use takt_proto::{INPUT, OUTPUT, decode, v1::*};
use tonic::{
    Request, Response, Status,
    service::{Routes, interceptor::InterceptedService},
};
#[derive(Clone, Default)]
#[non_exhaustive]
pub struct Auth {
    pub control: Option<String>,
    pub worker: Option<String>,
}

impl Auth {
    /// Configure independent control and worker credentials.
    pub fn new(control: Option<String>, worker: Option<String>) -> Self {
        Self { control, worker }
    }
}

impl std::fmt::Debug for Auth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Auth")
            .field("control_enabled", &self.control.is_some())
            .field("worker_enabled", &self.worker.is_some())
            .finish()
    }
}

#[derive(Clone)]
pub(crate) struct Credentials(Option<Arc<str>>);

impl Credentials {
    pub(crate) fn new(token: Option<String>) -> Self {
        Self(token.map(|token| Arc::from(format!("Bearer {token}"))))
    }

    pub(crate) fn accepts<T>(&self, request: &Request<T>) -> bool {
        let mut values = request.metadata().get_all("authorization").iter();
        let value = values.next();
        values.next().is_none()
            && self.0.as_ref().is_none_or(|expected| {
                value.is_some_and(|value| {
                    bool::from(value.as_encoded_bytes().ct_eq(expected.as_bytes()))
                })
            })
    }
}

impl tonic::service::Interceptor for Credentials {
    fn call(&mut self, request: Request<()>) -> Result<Request<()>, Status> {
        if self.accepts(&request) {
            Ok(request)
        } else {
            Err(Status::unauthenticated("invalid credentials"))
        }
    }
}

impl Engine {
    pub fn routes(&self, keys: Auth) -> Routes {
        let control = control_service_server::ControlServiceServer::new(self.clone())
            .max_decoding_message_size(INPUT)
            .max_encoding_message_size(OUTPUT);
        let worker = worker_service_server::WorkerServiceServer::new(self.clone())
            .max_decoding_message_size(INPUT)
            .max_encoding_message_size(INPUT);
        let governor = governor_service_server::GovernorServiceServer::new(self.clone())
            .max_decoding_message_size(INPUT)
            .max_encoding_message_size(OUTPUT);
        let cluster = self.cluster.clone();
        let mut check = Credentials::new(keys.worker.clone());
        let worker_auth = move |r: Request<()>| {
            use tonic::service::Interceptor;
            let r = check.call(r)?;
            if let Some(c) = &cluster
                && c.total() == 1
                && !c.serving()
            {
                return Err(c.redirect());
            }
            Ok(r)
        };
        let routes = Routes::new(InterceptedService::new(
            control,
            Credentials::new(keys.control.clone()),
        ))
        .add_service(InterceptedService::new(worker, worker_auth.clone()))
        .add_service(InterceptedService::new(governor, worker_auth));
        self.topology_routes(routes, keys)
    }
}

type Rpc<T> = Result<Response<T>, Status>;
#[tonic::async_trait]
impl worker_service_server::WorkerService for Engine {
    type SessionStream = tokio_stream::wrappers::ReceiverStream<Result<EngineFrame, Status>>;
    async fn session(&self, r: Request<tonic::Streaming<WorkerFrame>>) -> Rpc<Self::SessionStream> {
        let start = std::time::Instant::now();
        let result = self.session_stream(r.into_inner()).await.map(Response::new);
        self.probes
            .rpc("worker", "session", start, result.as_ref().err());
        result
    }
}

fn key(id: u64, t: Option<FencingToken>) -> crate::Result<LeaseKey> {
    let token = decode::token(t)?;
    if token.shard.0 == 0 {
        return Err(Error::CrossShard);
    }
    Ok(LeaseKey { id, token })
}

#[tonic::async_trait]
impl governor_service_server::GovernorService for Engine {
    async fn acquire_batch(&self, r: Request<AcquireBatchRequest>) -> Rpc<AcquireBatchResponse> {
        let start = std::time::Instant::now();
        let r = r.into_inner();
        let mode = r.wait_mode();
        let ds = decode::demands(r.demands);
        let grants = async {
            if let Some(c) = &self.cluster {
                c.owner(
                    r.fencing_token.as_ref().map_or(1, |t| t.shard_id),
                    ds.iter().map(|d| d.pool.as_str()),
                )?;
            }

            let wait = match mode {
                AcquireWaitMode::Wait => true,
                AcquireWaitMode::NonBlocking => false,
                _ => return Err(Status::invalid_argument("invalid wait mode")),
            };
            self.governor
                .acquire_batch(key(r.lease_id, r.fencing_token)?, &ds, wait)
                .await
                .map_err(Error::from)
                .map_err(Status::from)
        }
        .await;
        self.probes
            .rpc("governor", "acquire_batch", start, grants.as_ref().err());
        for d in ds {
            self.probes
                .acquire(&d.pool, start.elapsed(), grants.is_ok());
        }
        Ok(Response::new(AcquireBatchResponse {
            grants: grants?
                .into_iter()
                .map(|v| AcquireGrant {
                    pool: v.pool,
                    ticket: v.ticket,
                })
                .collect(),
        }))
    }

    async fn report_call(&self, r: Request<ReportCallRequest>) -> Rpc<Empty> {
        let start = std::time::Instant::now();
        let result = async {
            let r = r.into_inner();
            if let Some(c) = &self.cluster {
                c.owner(
                    r.fencing_token.as_ref().map_or(1, |t| t.shard_id),
                    std::iter::once(r.pool.as_str()),
                )?;
            }
            let outcome = match r.outcome() {
                CallOutcome::Healthy => g::CallOutcome::Healthy,
                CallOutcome::ResourceFailure => g::CallOutcome::ResourceFailure,
                CallOutcome::Neutral => g::CallOutcome::Neutral,
                _ => return Err(Status::invalid_argument("invalid outcome")),
            };
            self.governor
                .report(
                    key(r.lease_id, r.fencing_token)?,
                    &r.pool,
                    r.ticket,
                    outcome,
                )
                .map_err(Error::from)?;
            Ok(Response::new(Empty {}))
        }
        .await;
        self.probes
            .rpc("governor", "report_call", start, result.as_ref().err());
        result
    }

    async fn release_resource(&self, r: Request<ReleaseResourceRequest>) -> Rpc<Empty> {
        let start = std::time::Instant::now();
        let result = async {
            let r = r.into_inner();
            if let Some(c) = &self.cluster {
                c.owner(
                    r.fencing_token.as_ref().map_or(1, |t| t.shard_id),
                    std::iter::once(r.pool.as_str()),
                )?;
            }
            self.governor
                .release(key(r.lease_id, r.fencing_token)?, &r.pool)
                .map_err(Error::from)?;
            Ok(Response::new(Empty {}))
        }
        .await;
        self.probes
            .rpc("governor", "release_resource", start, result.as_ref().err());
        result
    }

    async fn get_pool_policies(&self, _: Request<Empty>) -> Rpc<GetPoolPoliciesResponse> {
        let start = std::time::Instant::now();
        let result = async {
            let policies = self
                .governor
                .policies()
                .into_iter()
                .map(|(pool, p)| ResourcePoolPolicy {
                    pool,
                    affinity_group: p.affinity_group,
                    concurrency: p.concurrency,
                    per_second: p.per_second,
                    burst: p.burst,
                    acquire_on_charge: p.acquire_on_charge,
                    circuit: p.circuit.map(|c| CircuitPolicy {
                        failure_threshold: c.failure_threshold,
                        initial_delay_ms: c.initial_delay_ms,
                        max_delay_ms: c.max_delay_ms,
                    }),
                })
                .collect();
            Ok(Response::new(GetPoolPoliciesResponse { policies }))
        }
        .await;
        self.probes.rpc(
            "governor",
            "get_pool_policies",
            start,
            result.as_ref().err(),
        );
        result
    }

    async fn get_pool_usage(&self, _: Request<Empty>) -> Rpc<GetPoolUsageResponse> {
        let start = std::time::Instant::now();
        let result = async {
            let pools = self
                .governor
                .usage()
                .into_iter()
                .map(|u| ResourcePoolUsage {
                    pool: u.name,
                    available: u.limit - u.used,
                    capacity: u.limit,
                    waiting: u.waiting.iter().sum(),
                    circuit: Some(CircuitUsage {
                        state: match u.state {
                            g::CircuitState::Closed => CircuitState::Closed,
                            g::CircuitState::HalfOpen => CircuitState::HalfOpen,
                            g::CircuitState::Open => CircuitState::Open,
                        } as i32,
                        consecutive_failures: u.failures,
                        retry_after_ms: u.retry_ms,
                    }),
                })
                .collect();
            Ok(Response::new(GetPoolUsageResponse { pools }))
        }
        .await;
        self.probes
            .rpc("governor", "get_pool_usage", start, result.as_ref().err());
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn duplicate_authorization_is_always_rejected() {
        let credentials = Credentials::new(Some("example".into()));
        let mut request = Request::new(());
        request.metadata_mut().append(
            "authorization",
            tonic::metadata::MetadataValue::from_static("Bearer example"),
        );
        assert!(credentials.accepts(&request));
        request.metadata_mut().append(
            "authorization",
            tonic::metadata::MetadataValue::from_static("Bearer example"),
        );
        assert!(!credentials.accepts(&request));
        assert!(!Credentials::new(None).accepts(&request));
    }
}
