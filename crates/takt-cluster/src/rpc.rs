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
pub struct Auth {
    pub control: Option<String>,
    pub worker: Option<String>,
}
pub(crate) fn auth(token: Option<String>) -> impl tonic::service::Interceptor + Clone {
    let expected = token.map(|s| Arc::new(format!("Bearer {s}")));
    move |r: Request<()>| {
        if let Some(key) = &expected
            && !r
                .metadata()
                .get("authorization")
                .is_some_and(|v| bool::from(v.as_encoded_bytes().ct_eq(key.as_bytes())))
        {
            return Err(Status::unauthenticated("invalid credentials"));
        }
        Ok(r)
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
        let mut check = auth(keys.worker.clone());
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
        let routes = Routes::new(InterceptedService::new(control, auth(keys.control.clone())))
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
