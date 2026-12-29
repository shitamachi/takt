use super::*;
use std::{collections::HashMap, pin::Pin, sync::Arc, time::Duration};
use tokio::sync::mpsc;
use tokio_stream::{Stream, StreamExt, wrappers::ReceiverStream};
use wire::{
    engine_frame::Payload as E, governor_service_client::GovernorServiceClient, outcome::Kind as K,
    worker_frame::Payload as W,
};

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

/// Boxed inbound stream of `EngineFrame`s used by both local and remote sessions.
#[doc(hidden)]
pub type Frames =
    Pin<Box<dyn Stream<Item = std::result::Result<wire::EngineFrame, Status>> + Send>>;

/// Boxed outbound worker frame stream used by the local backend bridge.
#[doc(hidden)]
pub type WorkerInput =
    Pin<Box<dyn Stream<Item = std::result::Result<wire::WorkerFrame, Status>> + Send>>;

/// Internal transport trait implemented by `takt` for `EmbeddedEngine`.
#[doc(hidden)]
pub trait LocalBackend: Send + Sync + 'static {
    fn open_session(
        &self,
        input: WorkerInput,
    ) -> Pin<Box<dyn Future<Output = std::result::Result<Frames, Status>> + Send + '_>>;

    fn acquire_batch<'a>(
        &'a self,
        key: takt_governor::LeaseKey,
        demands: &'a [ResourceCallDemand],
        wait: bool,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<Grant>>> + Send + 'a>>;

    fn report(
        &self,
        key: takt_governor::LeaseKey,
        pool: &str,
        ticket: u64,
        outcome: CallOutcome,
    ) -> Result<()>;

    fn release(&self, key: takt_governor::LeaseKey, pool: &str) -> Result<()>;
}

/// A completion sent to the engine for one fenced attempt.
#[non_exhaustive]
pub struct Outcome(
    /// Wire representation of the completion.
    pub wire::Outcome,
);
impl Outcome {
    /// Wrap a protocol outcome.
    pub fn new(kind: K) -> Self {
        Self(wire::Outcome { kind: Some(kind) })
    }

    /// Report successful completion.
    pub fn completed() -> Self {
        Self::new(K::Completed(wire::OutcomeCompleted {}))
    }

    /// Select a rule using its numeric outcome tag and variant.
    pub fn policy_result(outcome_tag: u32, variant: u32) -> Self {
        Self::new(K::PolicyResult(wire::OutcomePolicyResult {
            outcome_tag,
            variant,
        }))
    }

    /// Request another attempt under the configured retry policy.
    pub fn retryable() -> Self {
        Self::new(K::Retryable(wire::OutcomeRetryable::default()))
    }

    /// Report terminal failure. Supply a non-sensitive reason.
    pub fn failed(reason: impl Into<String>) -> Self {
        Self::new(K::PermanentFailure(wire::OutcomePermanentFailure {
            reason: reason.into(),
        }))
    }
}

/// Application callback invoked once per dispatch. Execution is at least once.
/// Use an idempotency key for external effects and observe cancellation.
pub trait Handler: Send + Sync + 'static {
    /// Application error. Only its static type and discriminant are recorded.
    type Error: Send;
    /// Handle a payload and return its completion or a retryable error.
    fn execute(
        &self,
        ctx: ExecutionContext,
        payload: Bytes,
    ) -> impl Future<Output = std::result::Result<Outcome, Self::Error>> + Send;
}

type JobFuture = Pin<Box<dyn Future<Output = Outcome> + Send>>;
type Handlers = HashMap<String, Arc<dyn Fn(ExecutionContext, Bytes) -> JobFuture + Send + Sync>>;

#[derive(Clone)]
enum Transport {
    Local(Arc<dyn LocalBackend>),
    Remote(RpcChannel, RemoteClient),
}

/// Attempt-local dispatch metadata, resource access and cancellation.
#[non_exhaustive]
pub struct ExecutionContext {
    /// Dispatch metadata with the payload moved into the handler argument.
    pub dispatch: wire::EngineDispatch,
    cancel: CancellationToken,
    governor: GovernorClient,
}

impl ExecutionContext {
    /// Borrow the resource client for this dispatch.
    pub fn governor(&self) -> &GovernorClient {
        &self.governor
    }

    /// Observe cancellation, lease retirement and session loss.
    pub fn cancellation(&self) -> &CancellationToken {
        &self.cancel
    }
}

/// Resource operations bound to a single live attempt.
#[non_exhaustive]
pub struct GovernorClient {
    cancel: CancellationToken,
    transport: Transport,
    key: takt_governor::LeaseKey,
}

/// Construct a lease-scoped local governor client (used by `takt` tests).
#[doc(hidden)]
pub fn local_governor(
    backend: Arc<dyn LocalBackend>,
    key: takt_governor::LeaseKey,
    cancel: CancellationToken,
) -> GovernorClient {
    GovernorClient {
        cancel,
        transport: Transport::Local(backend),
        key,
    }
}

impl GovernorClient {
    /// Wait for all demands to be granted atomically or for cancellation.
    pub async fn acquire_batch(&self, ds: &[ResourceCallDemand]) -> Result<Vec<Grant>> {
        tokio::select! {
            biased;
            _ = self.cancel.cancelled() => Err(Error::Interrupted),
            result = self.acquire(ds, true) => result,
        }
    }

    /// Try the whole batch once without waiting for capacity.
    pub async fn try_acquire(&self, ds: &[ResourceCallDemand]) -> Result<Vec<Grant>> {
        if self.cancel.is_cancelled() {
            return Err(Error::Interrupted);
        }
        self.acquire(ds, false).await
    }

    async fn acquire(&self, ds: &[ResourceCallDemand], wait: bool) -> Result<Vec<Grant>> {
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
        let reports = grants.iter().map(|grant| self.report(grant, outcome));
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

/// Shared worker registration state bridged to `takt::Builder`.
#[doc(hidden)]
#[derive(Clone)]
pub struct LocalWorker {
    handlers: Handlers,
    id: String,
    credits: u32,
}

impl std::fmt::Debug for LocalWorker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LocalWorker").finish_non_exhaustive()
    }
}

impl Default for LocalWorker {
    fn default() -> Self {
        Self {
            handlers: HashMap::new(),
            id: "embedded".into(),
            credits: 16,
        }
    }
}

impl LocalWorker {
    pub fn is_empty(&self) -> bool {
        self.handlers.is_empty()
    }

    pub fn set_worker_id(&mut self, id: impl Into<String>) {
        self.id = id.into();
    }

    pub fn set_credits(&mut self, n: u32) {
        self.credits = n;
    }

    pub fn insert_handler<H: Handler>(&mut self, kind: impl Into<String>, handler: H) {
        let h = Arc::new(handler);
        self.handlers.insert(
            kind.into(),
            Arc::new(move |ctx, payload| {
                let h = h.clone();
                Box::pin(async move {
                    match h.execute(ctx, payload).await {
                        Ok(outcome) => outcome,
                        Err(error) => {
                            // Display and Debug are application-controlled and may
                            // contain payloads, credentials or checkpoint values.
                            tracing::warn!(
                                handler = std::any::type_name::<H>(),
                                error_type = std::any::type_name::<H::Error>(),
                                variant = ?std::mem::discriminant(&error),
                                "handler failed, requesting retry"
                            );
                            Outcome::retryable()
                        }
                    }
                })
            }),
        );
    }

    pub async fn drive_local(
        self,
        backend: Arc<dyn LocalBackend>,
        stop: CancellationToken,
        tx: mpsc::Sender<wire::WorkerFrame>,
        frames: Frames,
        heartbeat_ms: u64,
    ) -> Result<()> {
        self.drive(Transport::Local(backend), stop, tx, frames, heartbeat_ms)
            .await
    }
}

/// Start an in-process worker loop against a `LocalBackend`.
#[doc(hidden)]
pub async fn start_local(
    worker: LocalWorker,
    backend: Arc<dyn LocalBackend>,
    stop: CancellationToken,
) -> Result<impl Future<Output = Result<()>> + Send> {
    worker.start(Transport::Local(backend), stop).await
}

/// A remote worker with a shared session pool and registered handlers.
#[must_use = "call run to start the worker"]
#[non_exhaustive]
pub struct RemoteWorker {
    worker: LocalWorker,
    endpoint: Result<Vec<Endpoint>>,
    token: Option<String>,
}

impl RemoteWorker {
    /// Start configuring a worker against a single endpoint URI.
    pub fn builder(addr: impl Into<String>) -> Self {
        Self {
            worker: LocalWorker::default(),
            endpoint: endpoint(addr).map(|ep| vec![ep]),
            token: None,
        }
    }

    /// Use one preconfigured endpoint, including its TLS settings.
    pub fn with_endpoint(ep: Endpoint) -> Self {
        Self {
            worker: LocalWorker::default(),
            endpoint: Ok(vec![ep]),
            token: None,
        }
    }

    /// Use a set of preconfigured endpoints for leader discovery.
    pub fn with_endpoints(endpoints: Vec<Endpoint>) -> Self {
        Self {
            worker: LocalWorker::default(),
            endpoint: Ok(endpoints),
            token: None,
        }
    }

    /// Use endpoint URIs as the redirect allowlist.
    pub fn seeds(seeds: impl IntoIterator<Item = String>) -> Self {
        Self {
            worker: LocalWorker::default(),
            endpoint: seeds.into_iter().map(endpoint).collect(),
            token: None,
        }
    }

    /// Set the worker credential for all session and resource RPCs.
    pub fn bearer(mut self, t: impl Into<String>) -> Self {
        self.token = Some(t.into());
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

    /// Run shard sessions until cancellation, draining siblings on fatal errors.
    /// A draining stream that stalls for three heartbeat intervals is interrupted.
    pub async fn run(self, stop: CancellationToken) -> Result<()> {
        let routes = tokio::select! {
            biased;
            _ = stop.cancelled() => return Ok(()),
            result = async {
                let routes = RemoteClient::with_endpoints(self.endpoint?, self.token).await?;
                routes.discover().await;
                Ok::<_, Error>(routes)
            } => result?,
        };
        let child_stop = stop.child_token();
        let mut sessions = tokio::task::JoinSet::new();
        let _cancel = child_stop.clone().drop_guard();
        for shard in 1..=routes.total() {
            sessions.spawn(Self::session(
                self.worker.clone(),
                routes.group(shard),
                child_stop.clone(),
            ));
        }
        let watch = routes.watch();
        tokio::pin!(watch);
        let mut watching = routes.ha();
        let mut failure = None;
        while !sessions.is_empty() {
            tokio::select! {
                () = &mut watch, if watching => watching = false,
                Some(done) = sessions.join_next() => {
                    if let Err(error) = done.unwrap_or(Err(Error::Interrupted)) {
                        failure.get_or_insert(error);
                        child_stop.cancel();
                    }
                }
            }
        }
        failure.map_or(Ok(()), Err)
    }

    async fn session(
        worker: LocalWorker,
        routes: RemoteClient,
        stop: CancellationToken,
    ) -> Result<()> {
        let mut attempt = 0;
        loop {
            let (connection, moved) = routes.session_target();
            tokio::pin!(moved);
            let transport = Transport::Remote(connection, routes.clone());
            let registration = tokio::select! {
                _ = stop.cancelled() => return Ok(()),
                _ = &mut moved => continue,
                result = worker.clone().start(transport, stop.clone()) => result,
            };
            let result = match registration {
                Err(error) => Err(error),
                Ok(run) => {
                    attempt = 0;
                    tokio::select! {
                        result = run => result,
                        _ = moved => Err(Error::Interrupted),
                    }
                }
            };
            if let Err(error) = &result {
                tracing::warn!(shard = routes.1, attempt, error = %error, "worker session disconnected");
            }
            if !routes.ha() || stop.is_cancelled() {
                return result;
            }
            match result {
                Ok(()) => return Ok(()),
                Err(Error::NotLeader {
                    shard_id,
                    epoch,
                    addr,
                }) => {
                    if shard_id == routes.1 {
                        routes.accept(shard_id, epoch, &addr);
                    }
                }
                Err(
                    Error::Interrupted
                    | Error::Connection
                    | Error::Rpc(
                        tonic::Code::Unavailable
                        | tonic::Code::Cancelled
                        | tonic::Code::Unknown
                        | tonic::Code::FailedPrecondition,
                    ),
                ) => {}
                Err(e) => return Err(e),
            }
            tokio::select! {
                _ = stop.cancelled() => return Ok(()),
                _ = routes.retry(attempt) => {}
            }
            attempt = attempt.saturating_add(1);
        }
    }
}

#[derive(PartialEq, Eq)]
enum Drain {
    Running,
    Requested,
    Sent,
}

impl LocalWorker {
    async fn start(
        mut self,
        t: Transport,
        stop: CancellationToken,
    ) -> Result<impl Future<Output = Result<()>> + Send> {
        if self.handlers.is_empty() || !(1..=4096).contains(&self.credits) {
            return Err(Error::Invalid);
        }
        let (tx, rx) = mpsc::channel(64);
        let register = wire::WorkerRegister {
            worker_id: std::mem::take(&mut self.id),
            shard_id: match &t {
                Transport::Local(_) => 1,
                Transport::Remote(_, r) => r.1,
            },
            kinds: self.handlers.keys().cloned().collect(),
            max_credits: self.credits,
            ..Default::default()
        };
        tx.send(wire::WorkerFrame {
            payload: Some(W::Register(register)),
        })
        .await
        .map_err(|_| Error::Interrupted)?;
        let rx = ReceiverStream::new(rx);
        let mut frames: Frames = match &t {
            Transport::Local(backend) => backend.open_session(Box::pin(rx.map(Ok))).await?,
            Transport::Remote(c, _) => Box::pin(
                wire::worker_service_client::WorkerServiceClient::new(c.clone())
                    .max_decoding_message_size(takt_proto::INPUT)
                    .max_encoding_message_size(takt_proto::INPUT)
                    .session(rx)
                    .await?
                    .into_inner(),
            ),
        };
        let Some(E::Registered(r)) = frames.next().await.transpose()?.and_then(|f| f.payload)
        else {
            return Err(Error::Interrupted);
        };
        Ok(self.drive(t, stop, tx, frames, r.heartbeat_interval_ms))
    }

    async fn drive(
        self,
        transport: Transport,
        stop: CancellationToken,
        tx: mpsc::Sender<wire::WorkerFrame>,
        mut frames: Frames,
        heartbeat_ms: u64,
    ) -> Result<()> {
        let root = CancellationToken::new();
        let mut active = HashMap::<u64, CancellationToken>::new();
        let mut tasks = tokio::task::JoinSet::new();
        // Drop order matters: signal handlers before JoinSet aborts them.
        let _guard = root.clone().drop_guard();
        let heartbeat = Duration::from_millis(heartbeat_ms.max(1));
        let mut tick = tokio::time::interval(heartbeat);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // Keep only one unsent frame. Backpressure stops polling new
        // completions, never incoming cancellation or acknowledgements.
        let mut pending = None;
        let mut drain = Drain::Running;
        let silence = heartbeat.saturating_mul(3);
        let read_timeout = tokio::time::sleep(silence);
        let write_timeout = tokio::time::sleep(silence);
        tokio::pin!(read_timeout, write_timeout);
        loop {
            if drain == Drain::Requested && pending.is_none() {
                pending = Some(W::Drain(wire::WorkerDrain::default()));
            }
            let send = tokio::select! {
                _ = stop.cancelled(), if drain == Drain::Running => {
                    drain = Drain::Requested;
                    read_timeout.set(tokio::time::sleep(silence));
                    write_timeout.set(tokio::time::sleep(silence));
                    continue;
                }
                _ = &mut read_timeout, if drain != Drain::Running => return Err(Error::Interrupted),
                _ = &mut write_timeout, if drain != Drain::Running => return Err(Error::Interrupted),
                permit = tx.reserve(), if pending.is_some() => {
                    if drain != Drain::Running {
                        write_timeout.set(tokio::time::sleep(silence));
                    }
                    if matches!(pending, Some(W::Drain(_))) {
                        drain = Drain::Sent;
                    }
                    permit.map_err(|_| Error::Interrupted)?.send(wire::WorkerFrame {
                        payload: pending.take(),
                    });
                    continue;
                }
                _ = tick.tick(), if pending.is_none() => W::Heartbeat(wire::WorkerHeartbeat {
                    inflight_lease_ids: active.keys().copied().collect(),
                }),
                Some(result) = tasks.join_next(), if pending.is_none() && !tasks.is_empty() => {
                    W::Complete(result.map_err(|_| Error::Interrupted)?)
                }
                frame = frames.next() => {
                    let Some(p) = frame.transpose()?.and_then(|f| f.payload) else {
                        return if drain == Drain::Sent && active.is_empty() {
                            Ok(())
                        } else {
                            Err(Error::Interrupted)
                        };
                    };
                    if drain != Drain::Running {
                        read_timeout.set(tokio::time::sleep(silence));
                    }
                    match p {
                        E::Cancel(c) => {
                            if let Some(token) = active.get(&c.lease_id) {
                                token.cancel();
                            }
                        }
                        E::CompleteAck(a) => { active.remove(&a.lease_id); }
                        E::Dispatch(mut d) => {
                            let id = d.lease_id;
                            if active.contains_key(&id) || active.len() >= self.credits as usize {
                                return Err(Error::Invalid);
                            }
                            let token = d.fencing_token;
                            let key = takt_governor::LeaseKey {
                                id,
                                token: takt_proto::decode::token(token).map_err(|_| Error::Invalid)?,
                            };
                            let handler = self.handlers.get(&d.kind).ok_or(Error::Invalid)?;
                            let payload = std::mem::take(&mut d.payload).into();
                            let cancel = root.child_token();
                            active.insert(id, cancel.clone());
                            let governor = GovernorClient {
                                transport: transport.clone(), key, cancel: cancel.clone(),
                            };
                            let run = handler(ExecutionContext { dispatch: d, cancel, governor }, payload);
                            tasks.spawn(async move {
                                wire::WorkerComplete {
                                    lease_id: id,
                                    fencing_token: token,
                                    outcome: Some(run.await.0),
                                    credit_replenish: 1,
                                }
                            });
                        }
                        E::HeartbeatAck(_) => {}
                        E::Registered(_) => return Err(Error::Invalid),
                    }
                    continue
                }
            };
            pending = Some(send);
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn stop_during_initial_discovery_does_not_wait_for_the_rpc_deadline() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let seed = format!("http://{}", listener.local_addr().unwrap());
        let stop = CancellationToken::new();
        let worker = RemoteWorker::seeds([seed.clone(), seed]);
        let task = tokio::spawn(worker.run(stop.clone()));
        let _connection = listener.accept().await.unwrap();
        stop.cancel();
        tokio::time::timeout(Duration::from_millis(100), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
}
