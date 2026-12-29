use super::*;
use wire::governor_service_client::GovernorServiceClient;

// Only an explicit pre-execution redirect permits replay of these calls.
macro_rules! owner_call {
    ($routes:expr,$pool:expr,$method:ident,$request:expr) => {{
        let pool = $pool;
        let request = $request;
        match GovernorServiceClient::new($routes.owner(pool))
            .$method(request.clone())
            .await
        {
            Err(s) if $routes.redirect_pool(pool, &s) => {
                GovernorServiceClient::new($routes.owner(pool))
                    .$method(request)
                    .await
            }
            result => result,
        }
    }};
}

/// Resource operations bound to a single live attempt.
#[non_exhaustive]
pub struct GovernorClient {
    cancel: CancellationToken,
    transport: Transport,
    key: takt_governor::LeaseKey,
    rpc_timeout: Duration,
}

impl GovernorClient {
    pub(super) fn new(
        transport: Transport,
        key: takt_governor::LeaseKey,
        cancel: CancellationToken,
        rpc_timeout: Duration,
    ) -> Self {
        Self {
            cancel,
            transport,
            key,
            rpc_timeout,
        }
    }

    // Only immediate operations get this progress limit. Waiting for capacity
    // can legitimately take longer and is cancelled with the attempt.
    async fn bounded<T>(&self, work: impl Future<Output = Result<T>>) -> Result<T> {
        tokio::time::timeout(self.rpc_timeout, work)
            .await
            .map_err(|_| Error::Rpc(tonic::Code::DeadlineExceeded))?
    }

    /// Wait for all demands to be granted atomically or for cancellation.
    pub async fn acquire_batch(&self, ds: &[ResourceCallDemand]) -> Result<Vec<Grant>> {
        self.acquire(ds, true).await
    }

    /// Try once without queuing for capacity. A request still in transit is
    /// interrupted on cancellation and is never replayed after a timeout.
    pub async fn try_acquire(&self, ds: &[ResourceCallDemand]) -> Result<Vec<Grant>> {
        self.bounded(self.acquire(ds, false)).await
    }

    async fn acquire(&self, ds: &[ResourceCallDemand], wait: bool) -> Result<Vec<Grant>> {
        tokio::select! {
            biased;
            _ = self.cancel.cancelled() => Err(Error::Interrupted),
            result = self.request_grants(ds, wait) => result,
        }
    }

    async fn request_grants(&self, ds: &[ResourceCallDemand], wait: bool) -> Result<Vec<Grant>> {
        match &self.transport {
            Transport::Local(backend) => backend.acquire_batch(self.key, ds, wait).await,
            Transport::Remote(_, routes) => {
                let demands = ds
                    .iter()
                    .map(|d| wire::AcquireDemand {
                        pool: d.pool.clone(),
                        units: d.units,
                        tokens: d.tokens,
                        scoped: d.scoped,
                    })
                    .collect();
                let r = owner_call!(
                    routes,
                    ds.first().map_or("", |d| d.pool.as_str()),
                    acquire_batch,
                    wire::AcquireBatchRequest {
                        lease_id: self.key.id,
                        fencing_token: Some(takt_proto::view::token(self.key.token)),
                        demands,
                        wait_mode: if wait {
                            wire::AcquireWaitMode::Wait
                        } else {
                            wire::AcquireWaitMode::NonBlocking
                        } as i32,
                    }
                )?;
                Ok(r.into_inner()
                    .grants
                    .into_iter()
                    .map(|g| Grant {
                        pool: g.pool,
                        ticket: g.ticket,
                    })
                    .collect())
            }
        }
    }

    /// Report every grant concurrently. Return the first error in input order.
    pub async fn report_all(&self, grants: &[Grant], outcome: CallOutcome) -> Result<()> {
        let reports = grants
            .iter()
            .map(|grant| self.bounded(self.report(grant, outcome)));
        futures_util::future::join_all(reports)
            .await
            .into_iter()
            .collect()
    }

    async fn report(&self, g: &Grant, outcome: CallOutcome) -> Result<()> {
        match &self.transport {
            Transport::Local(backend) => backend.report(self.key, &g.pool, g.ticket, outcome)?,
            Transport::Remote(_, routes) => {
                let o = match outcome {
                    CallOutcome::Healthy => wire::CallOutcome::Healthy,
                    CallOutcome::ResourceFailure => wire::CallOutcome::ResourceFailure,
                    CallOutcome::Neutral => wire::CallOutcome::Neutral,
                };
                owner_call!(
                    routes,
                    &g.pool,
                    report_call,
                    wire::ReportCallRequest {
                        lease_id: self.key.id,
                        fencing_token: Some(takt_proto::view::token(self.key.token)),
                        pool: g.pool.clone(),
                        ticket: g.ticket,
                        outcome: o as i32,
                    }
                )?;
            }
        }
        Ok(())
    }

    /// Release an eligible declared resource before completion.
    pub async fn release(&self, pool: &str) -> Result<()> {
        self.bounded(self.release_pool(pool)).await
    }

    async fn release_pool(&self, pool: &str) -> Result<()> {
        match &self.transport {
            Transport::Local(backend) => backend.release(self.key, pool)?,
            Transport::Remote(_, routes) => {
                owner_call!(
                    routes,
                    pool,
                    release_resource,
                    wire::ReleaseResourceRequest {
                        lease_id: self.key.id,
                        fencing_token: Some(takt_proto::view::token(self.key.token)),
                        pool: pool.to_owned(),
                    }
                )?;
            }
        }
        Ok(())
    }
}
