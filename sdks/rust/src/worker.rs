use super::*;
use std::{collections::HashMap, pin::Pin, sync::Arc, time::Duration};
use tokio::sync::mpsc;
use tokio_stream::Stream;
use wire::outcome::Kind as K;

mod governor;
mod session;
#[cfg(test)]
mod tests;

pub use governor::GovernorClient;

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
    /// Original 0.1 wire field. Prefer [Self::kind] or [Self::into_kind].
    /// Clearing this field's variant reports an invalid completion for this lease.
    pub wire::Outcome,
);

// 0.1.0 exposed a mutable wire value. Validate at the handler boundary
// as well as at construction, so invalid legacy edits cannot break the stream.
static INVALID_COMPLETION: std::sync::LazyLock<K> = std::sync::LazyLock::new(|| {
    K::PermanentFailure(wire::OutcomePermanentFailure {
        reason: "invalid completion".into(),
    })
});

impl TryFrom<wire::Outcome> for Outcome {
    type Error = Error;

    fn try_from(value: wire::Outcome) -> Result<Self> {
        value.kind.map(Self::new).ok_or(Error::Invalid)
    }
}

impl From<Outcome> for wire::Outcome {
    fn from(value: Outcome) -> Self {
        Self {
            kind: Some(value.into_kind()),
        }
    }
}

impl Outcome {
    /// Wrap a protocol outcome.
    pub fn new(kind: K) -> Self {
        Self(wire::Outcome { kind: Some(kind) })
    }

    /// Inspect the selected protocol variant without making it optional.
    pub fn kind(&self) -> &K {
        self.0.kind.as_ref().unwrap_or_else(|| &INVALID_COMPLETION)
    }

    /// Consume this outcome and return its protocol variant.
    pub fn into_kind(self) -> K {
        self.0.kind.unwrap_or_else(|| INVALID_COMPLETION.clone())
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
type Handlers = HashMap<String, Arc<dyn ErasedHandler>>;

// Erase only at the heterogeneous registry boundary. A running task owns a
// single handler reference, independently of the session and its registry.
trait ErasedHandler: Send + Sync {
    fn run(self: Arc<Self>, ctx: ExecutionContext, payload: Bytes) -> JobFuture;
}

impl<H: Handler> ErasedHandler for H {
    fn run(self: Arc<Self>, ctx: ExecutionContext, payload: Bytes) -> JobFuture {
        Box::pin(async move {
            match self.execute(ctx, payload).await {
                Ok(outcome) => outcome,
                Err(error) => {
                    // Application Display and Debug may disclose invocation data.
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
    }
}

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

    /// Borrow the monotonic fencing token for this attempt.
    pub fn fencing_token(&self) -> Option<&wire::FencingToken> {
        self.dispatch.fencing_token.as_ref()
    }

    /// Observe cancellation, lease retirement and session loss.
    pub fn cancellation(&self) -> &CancellationToken {
        &self.cancel
    }
}

#[derive(Clone)]
struct WorkerId(String);

impl TryFrom<String> for WorkerId {
    type Error = Error;

    fn try_from(id: String) -> Result<Self> {
        if !(1..=128).contains(&id.len()) {
            return Err(Error::Invalid);
        }
        Ok(Self(id))
    }
}

#[derive(Clone, Copy)]
struct Credits(u32);

impl TryFrom<u32> for Credits {
    type Error = Error;

    fn try_from(value: u32) -> Result<Self> {
        match value {
            1..=4096 => Ok(Self(value)),
            _ => Err(Error::Invalid),
        }
    }
}

/// Accumulates handler registrations before the worker starts.
#[doc(hidden)]
#[derive(Clone)]
pub struct WorkerConfig {
    handlers: Handlers,
    id: Option<WorkerId>,
    credits: Option<Credits>,
}

// One immutable registry per worker. Each shard and each reconnect borrows
// the same handlers and identity through Arc<Worker>.
struct Worker {
    handlers: Handlers,
    id: WorkerId,
    credits: Credits,
}

impl std::fmt::Debug for WorkerConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkerConfig").finish_non_exhaustive()
    }
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            handlers: HashMap::new(),
            id: Some(WorkerId("embedded".into())),
            credits: Some(Credits(16)),
        }
    }
}

impl WorkerConfig {
    fn remote() -> Self {
        Self {
            id: Some(WorkerId(format!("rust-{:032x}", rand::random::<u128>()))),
            ..Self::default()
        }
    }

    pub fn validate(&self) -> Result<()> {
        if self.id.is_none()
            || self.credits.is_none()
            || self.handlers.len() > 256
            || self
                .handlers
                .keys()
                .any(|kind| !(1..=64).contains(&kind.len()))
        {
            return Err(Error::Invalid);
        }
        Ok(())
    }

    fn prepare(self) -> Result<Arc<Worker>> {
        self.validate()?;
        if self.is_empty() {
            return Err(Error::Invalid);
        }
        self.freeze()
    }

    fn freeze(self) -> Result<Arc<Worker>> {
        Ok(Arc::new(Worker {
            id: self.id.ok_or(Error::Invalid)?,
            credits: self.credits.ok_or(Error::Invalid)?,
            handlers: self.handlers,
        }))
    }

    // These two adapters keep downstream 0.1.0 bridge users source compatible.
    #[doc(hidden)]
    pub async fn drive_local(
        self,
        backend: Arc<dyn LocalBackend>,
        stop: CancellationToken,
        tx: mpsc::Sender<wire::WorkerFrame>,
        frames: Frames,
        heartbeat_ms: u64,
    ) -> Result<()> {
        self.validate()?;
        self.freeze()?
            .drive(Transport::Local(backend), stop, tx, frames, heartbeat_ms)
            .await
    }

    pub fn is_empty(&self) -> bool {
        self.handlers.is_empty()
    }

    pub fn set_worker_id(&mut self, id: impl Into<String>) {
        self.id = WorkerId::try_from(id.into()).ok();
    }

    pub fn set_credits(&mut self, n: u32) {
        self.credits = Credits::try_from(n).ok();
    }

    pub fn insert_handler<H: Handler>(&mut self, kind: impl Into<String>, handler: H) {
        self.handlers.insert(kind.into(), Arc::new(handler));
    }
}

#[doc(hidden)]
pub fn local_governor(
    backend: Arc<dyn LocalBackend>,
    key: takt_governor::LeaseKey,
    cancel: CancellationToken,
) -> GovernorClient {
    GovernorClient::new(
        Transport::Local(backend),
        key,
        cancel,
        Duration::from_secs(15),
    )
}

/// Start an in-process worker loop against a `LocalBackend`.
#[doc(hidden)]
pub async fn start_local(
    worker: WorkerConfig,
    backend: Arc<dyn LocalBackend>,
    stop: CancellationToken,
) -> Result<impl Future<Output = Result<()>> + Send> {
    let (_, run) = worker
        .prepare()?
        .start(Transport::Local(backend), stop)
        .await?;
    Ok(run)
}

/// A remote worker with a shared session pool and registered handlers.
#[must_use = "call run to start the worker"]
#[non_exhaustive]
pub struct RemoteWorker {
    worker: WorkerConfig,
    endpoint: Result<Vec<Endpoint>>,
    token: Option<String>,
}

impl RemoteWorker {
    /// Start configuring a worker against a single endpoint URI.
    pub fn builder(addr: impl Into<String>) -> Self {
        Self {
            worker: WorkerConfig::remote(),
            endpoint: endpoint(addr).map(|ep| vec![ep]),
            token: None,
        }
    }

    /// Use one preconfigured endpoint, including its TLS settings.
    pub fn with_endpoint(ep: Endpoint) -> Self {
        Self {
            worker: WorkerConfig::remote(),
            endpoint: Ok(vec![ep]),
            token: None,
        }
    }

    /// Use a set of preconfigured endpoints for leader discovery.
    pub fn with_endpoints(endpoints: Vec<Endpoint>) -> Self {
        Self {
            worker: WorkerConfig::remote(),
            endpoint: Ok(endpoints),
            token: None,
        }
    }

    /// Use endpoint URIs as the redirect allowlist.
    pub fn seeds(seeds: impl IntoIterator<Item = String>) -> Self {
        Self {
            worker: WorkerConfig::remote(),
            endpoint: seeds.into_iter().map(endpoint).collect(),
            token: None,
        }
    }

    /// Set the worker credential for all session and resource RPCs.
    pub fn bearer(mut self, t: impl Into<String>) -> Self {
        self.token = Some(t.into());
        self
    }

    /// Set a stable worker identity (1 to 128 bytes). By default each worker
    /// generates a distinct ID and reuses it across shards and reconnects.
    /// Reusing another worker’s ID replaces its active session on the same shard.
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

    /// Limit the time spent waiting for in-flight handlers and acknowledgements
    /// after cancellation or a sibling session failure. This does not set a
    /// lifetime for active sessions. On [Error::DrainTimeout] reconcile any
    /// unacknowledged work before retrying it.
    pub async fn run_with_drain_timeout(
        self,
        stop: CancellationToken,
        budget: Duration,
    ) -> Result<()> {
        self.supervise(stop, Some(budget)).await
    }

    /// Run shard sessions until cancellation, draining siblings on fatal errors.
    /// A stream that stops receiving frames or cannot send a pending frame
    /// for three negotiated heartbeats is interrupted, including during drain.
    /// Healthy peers can keep a drain open indefinitely. Use
    /// [Self::run_with_drain_timeout] for a bounded shutdown.
    pub async fn run(self, stop: CancellationToken) -> Result<()> {
        self.supervise(stop, None).await
    }

    async fn supervise(self, stop: CancellationToken, budget: Option<Duration>) -> Result<()> {
        let worker = self.worker.prepare()?;
        let routes = tokio::select! {
            biased;
            _ = stop.cancelled() => return Ok(()),
            result = async {
                let routes = RemoteClient::with_endpoints(self.endpoint?, self.token).await?;
                routes.discover().await?;
                Ok::<_, Error>(routes)
            } => result?,
        };
        let child_stop = stop.child_token();
        let mut sessions = tokio::task::JoinSet::new();
        let _cancel = child_stop.clone().drop_guard();
        for shard in 1..=routes.total() {
            sessions.spawn(Self::session(
                worker.clone(),
                routes.group(shard),
                child_stop.clone(),
            ));
        }
        let watch = routes.watch();
        tokio::pin!(watch);
        let mut watching = routes.ha();
        let mut failure = None;
        let deadline = async {
            child_stop.cancelled().await;
            if let Some(limit) = budget {
                tokio::time::sleep(limit).await;
            } else {
                std::future::pending::<()>().await;
            }
        };
        tokio::pin!(deadline);
        while !sessions.is_empty() {
            tokio::select! {
                () = &mut deadline => {
                    sessions.shutdown().await;
                    return Err(failure.unwrap_or(Error::DrainTimeout));
                }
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
        worker: Arc<Worker>,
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
                result = tokio::time::timeout(
                    Duration::from_secs(15),
                    worker.clone().start(transport, stop.clone()),
                ) => result.unwrap_or(Err(Error::Interrupted)),
            };
            let result = match registration {
                Err(error) => Err(error),
                Ok((heartbeat, run)) => {
                    // A peer can accept registration and immediately close
                    // the stream. Only a stable session resets retry pacing.
                    let started = tokio::time::Instant::now();
                    let result = tokio::select! {
                        biased;
                        result = run => result,
                        _ = moved => Err(Error::Interrupted),
                    };
                    if started.elapsed() >= heartbeat * 3 {
                        attempt = 0;
                    }
                    result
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
                        | tonic::Code::DeadlineExceeded
                        | tonic::Code::Cancelled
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
