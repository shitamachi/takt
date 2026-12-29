use super::*;
use prost::Message;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use takt_proto::route::Route;
use wire::cluster_service_client::ClusterServiceClient;

// A redirect advances one destination only. A delayed discovery response
// can still populate unrelated shards without rolling that destination back.
#[derive(Clone, Copy)]
struct Destination {
    seed: usize,
    epoch: u64,
}

#[derive(Default)]
struct Table {
    epoch: u64,
    discovery: Discovery,
    leaders: HashMap<u32, Destination>,
    pools: HashMap<String, Destination>,
}

#[derive(Clone, Copy, Default)]
enum Discovery {
    #[default]
    Pending,
    Standalone {
        seed: usize,
    },
    Cluster {
        shards: DataShardId,
    },
}

impl Discovery {
    fn total(self) -> Option<u32> {
        match self {
            Self::Pending => None,
            Self::Standalone { .. } => Some(1),
            Self::Cluster { shards } => Some(shards.get()),
        }
    }
}

#[derive(PartialEq, Eq)]
enum RouteUpdate {
    Stale,
    Unchanged,
    Moved,
}

impl Table {
    fn set_leader(&mut self, shard: u32, target: Destination) -> RouteUpdate {
        if self.epoch > target.epoch
            || self.discovery.total().is_some_and(|count| shard > count)
            || self
                .leaders
                .get(&shard)
                .is_some_and(|current| current.epoch > target.epoch)
        {
            return RouteUpdate::Stale;
        }
        match self.leaders.insert(shard, target) {
            Some(old) if old.seed == target.seed => RouteUpdate::Unchanged,
            _ => RouteUpdate::Moved,
        }
    }
}

struct Routes {
    seeds: Vec<(String, RpcChannel)>,
    table: Mutex<Table>,
    fallback: RpcChannel,
    changes: tokio::sync::watch::Sender<()>,
}

/// Cloneable client with a shared topology cache and configured seed allowlist.
#[derive(Clone)]
#[non_exhaustive]
pub struct RemoteClient(Arc<Routes>, pub(crate) u32);

/// Control RPCs with typed routing and operation-specific replay rules.
/// A [Request::set_timeout] budget covers all attempts, rediscovery and backoff.
/// Expiry does not imply that an in-flight mutation was rolled back.
#[non_exhaustive]
pub struct RoutedControl(RemoteClient);

impl RemoteClient {
    /// Connect to one endpoint URI.
    pub async fn connect(addr: impl Into<String>) -> Result<Self> {
        Self::with_endpoint(endpoint(addr)?, None).await
    }

    /// Connect with a preconfigured transport and optional bearer token.
    pub async fn with_endpoint(ep: Endpoint, token: Option<String>) -> Result<Self> {
        Self::with_endpoints(vec![ep], token).await
    }

    /// Build a client from one or more allowed endpoint URIs.
    pub async fn connect_seeds(seeds: impl IntoIterator<Item = String>) -> Result<Self> {
        Self::with_endpoints(
            seeds.into_iter().map(endpoint).collect::<Result<_>>()?,
            None,
        )
        .await
    }

    /// Use configured endpoints for TLS, discovery and leader redirects.
    pub async fn with_endpoints(eps: Vec<Endpoint>, token: Option<String>) -> Result<Self> {
        if eps.is_empty() {
            return Err(Error::Invalid);
        }
        let multi = eps.len() > 1;
        let auth = authorization(token)?;
        let mut seeds = Vec::new();
        for ep in eps {
            let addr = ep.uri().authority().ok_or(Error::Invalid)?.to_string();
            let channel = if multi {
                ep.connect_timeout(Duration::from_millis(400))
                    .connect_lazy()
            } else {
                ep.connect().await.map_err(|_| Error::Connection)?
            };
            seeds.push((addr, RpcChannel::new(channel, auth.clone())));
        }
        let client = Self(
            Arc::new(Routes {
                fallback: seeds.first().ok_or(Error::Invalid)?.1.clone(),
                seeds,
                table: Mutex::default(),
                changes: tokio::sync::watch::channel(()).0,
            }),
            1,
        );
        if multi {
            client.refresh().await?;
        }
        Ok(client)
    }

    pub(super) async fn require_single(&self) -> Result<()> {
        if self.table().discovery.total().is_none() {
            self.refresh().await?;
        }
        match self.table().discovery.total() {
            None => Err(Error::Connection),
            Some(1) => Ok(()),
            _ => Err(Error::RoutingRequired),
        }
    }

    pub(crate) fn ha(&self) -> bool {
        self.0.seeds.len() > 1
    }

    pub(crate) fn group(&self, shard: u32) -> Self {
        Self(self.0.clone(), shard)
    }

    fn table(&self) -> std::sync::MutexGuard<'_, Table> {
        self.0.table.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) fn total(&self) -> u32 {
        self.table().discovery.total().unwrap_or(1)
    }

    pub(crate) async fn discover(&self) -> Result<()> {
        let mut n = 0u32;
        while self.ha() && self.table().discovery.total().is_none() {
            backoff(n).await;
            self.refresh().await?;
            n = n.saturating_add(1);
        }
        Ok(())
    }

    pub(crate) fn redirect_pool(&self, pool: &str, status: &Status) -> bool {
        let Some(h) = hint(status) else { return false };
        let Some(idx) = self.0.seeds.iter().position(|(s, _)| s == &h.leader_addr) else {
            return false;
        };
        let mut table = self.table();
        let epoch = h.topology_epoch;
        if h.shard_id != self.1
            || epoch < table.epoch
            || table
                .pools
                .get(pool)
                .is_some_and(|target| epoch < target.epoch)
        {
            return false;
        }
        table
            .pools
            .insert(pool.to_owned(), Destination { seed: idx, epoch });
        true
    }

    fn selected(&self) -> usize {
        let table = self.table();
        if let Discovery::Standalone { seed } = table.discovery {
            return seed;
        }
        table.leaders.get(&self.1).map_or(0, |target| target.seed)
    }

    pub(crate) fn current(&self) -> RpcChannel {
        self.channel(self.selected())
    }

    pub(crate) fn owner(&self, pool: &str) -> RpcChannel {
        let idx = self.table().pools.get(pool).map(|target| target.seed);
        self.channel(idx.unwrap_or_else(|| self.selected()))
    }

    fn channel(&self, index: usize) -> RpcChannel {
        self.0
            .seeds
            .get(index)
            .map(|(_, c)| c.clone())
            .unwrap_or_else(|| self.0.fallback.clone())
    }

    /// Return a raw administration client for the selected shard.
    pub fn cluster(&self, shard: u32) -> ClusterServiceClient<RpcChannel> {
        ClusterServiceClient::new(self.group(shard).current())
    }

    /// Retry a cluster operation once, only on an explicit redirect for this
    /// group to a configured endpoint. Transport failures remain ambiguous.
    pub async fn cluster_command<T>(
        &self,
        shard: u32,
        call: impl AsyncFn(
            ClusterServiceClient<RpcChannel>,
        ) -> std::result::Result<tonic::Response<T>, Status>,
    ) -> std::result::Result<tonic::Response<T>, Status> {
        match call(self.cluster(shard)).await {
            Err(e)
                if let Some(h) = hint(&e)
                    && h.shard_id == shard
                    && self.accept(shard, h.topology_epoch, &h.leader_addr) =>
            {
                call(self.cluster(shard)).await
            }
            result => result,
        }
    }

    /// Raw channel for callers controlling retries themselves.
    pub fn control(&self) -> ControlServiceClient<RpcChannel> {
        ControlServiceClient::new(self.current())
            .max_decoding_message_size(takt_proto::OUTPUT)
            .max_encoding_message_size(takt_proto::INPUT)
    }

    /// Return the high-level routing facade for control RPCs.
    pub fn routed(&self) -> RoutedControl {
        RoutedControl(self.clone())
    }

    pub(crate) fn accept(&self, shard_id: u32, epoch: u64, addr: &str) -> bool {
        if shard_id > 128 {
            return false;
        }
        let Some(id) = self.0.seeds.iter().position(|(s, _)| s == addr) else {
            return false;
        };
        let update = self
            .table()
            .set_leader(shard_id, Destination { seed: id, epoch });
        if update == RouteUpdate::Moved {
            self.0.changes.send_replace(());
        }
        update != RouteUpdate::Stale
    }

    fn learn(&self, topology: &wire::ClusterTopology) {
        let Ok(shards) = DataShardId::try_from(topology.total_shards) else {
            return;
        };
        let epoch = topology.epoch;
        // Resolve addresses before locking. Only configured seeds are eligible.
        let nodes: HashMap<_, _> = topology
            .nodes
            .iter()
            .filter(|node| node.node_id != 0)
            .filter_map(|node| {
                self.0
                    .seeds
                    .iter()
                    .position(|(addr, _)| addr == &node.client_addr)
                    .map(|seed| (node.node_id, Destination { seed, epoch }))
            })
            .collect();
        let mut table = self.table();
        if epoch < table.epoch {
            return;
        }
        table.epoch = epoch;
        table.discovery = Discovery::Cluster { shards };
        let mut changed = false;
        for route in &topology.shards {
            if let Some(&target) = nodes.get(&route.leader_node_id) {
                changed |= table.set_leader(route.shard_id, target) == RouteUpdate::Moved;
            }
        }
        table.pools.retain(|_, target| target.epoch > epoch);
        for (pool, owner) in &topology.pool_owners {
            if let Some(&target) = nodes.get(owner) {
                table.pools.entry(pool.clone()).or_insert(target);
            }
        }
        drop(table);
        if changed {
            self.0.changes.send_replace(());
        }
    }

    /// Query configured seeds concurrently and cache the newest valid topology.
    ///
    /// Single-shard deployments do not advertise a metadata shard. Bypassing
    /// the cached route here lets discovery recover even if seed zero is down.
    pub async fn topology(&self) -> Result<wire::ClusterTopology> {
        let queries = self.0.seeds.iter().map(|(_, channel)| {
            let mut client = ClusterServiceClient::new(channel.clone());
            async move {
                tokio::time::timeout(
                    Duration::from_millis(300),
                    client.get_topology(wire::Empty {}),
                )
                .await
                .map_err(|_| Error::Connection)?
                .map(tonic::Response::into_inner)
                .map_err(Error::from)
            }
        });
        let replies = futures_util::future::join_all(queries).await;
        match newest_topology(replies) {
            Ok(topology) => {
                self.learn(&topology);
                Ok(topology)
            }
            Err((seed, error)) => {
                if matches!(error, Error::Rpc(tonic::Code::Unimplemented)) {
                    // Pin the first responsive standalone. Retrying an ambiguous
                    // write on another independent server would duplicate it.
                    let mut table = self.table();
                    if matches!(table.discovery, Discovery::Pending) {
                        table.discovery = Discovery::Standalone { seed };
                    }
                }
                Err(error)
            }
        }
    }

    async fn refresh(&self) -> Result<()> {
        if matches!(self.table().discovery, Discovery::Standalone { .. }) {
            return Ok(());
        }
        match self.topology().await {
            Err(e @ Error::Rpc(tonic::Code::PermissionDenied | tonic::Code::Unauthenticated)) => {
                Err(e)
            }
            _ => Ok(()),
        }
    }

    /// A session takes both values before connecting so a concurrent
    /// topology update cannot be lost between registration and the first read.
    pub(crate) fn session_target(&self) -> (RpcChannel, impl Future<Output = ()> + Send + '_) {
        let mut changes = self.0.changes.subscribe();
        let index = self.selected();
        (self.channel(index), async move {
            while self.selected() == index && changes.changed().await.is_ok() {}
        })
    }

    // The worker supervisor polls this one stream for the entire session pool.
    pub(crate) async fn watch(&self) {
        let mut attempt = 0u32;
        loop {
            let mut client = ClusterServiceClient::new(self.current());
            let result = client
                .watch_topology(wire::WatchTopologyRequest::default())
                .await;
            let error = match result {
                Err(status) => Some(status),
                Ok(response) => {
                    let mut stream = response.into_inner();
                    loop {
                        match stream.message().await {
                            Ok(Some(top)) => {
                                attempt = 0;
                                self.learn(&top);
                            }
                            Ok(None) => break None,
                            Err(status) => break Some(status),
                        }
                    }
                }
            };
            if error.is_some_and(|s| {
                matches!(
                    s.code(),
                    tonic::Code::Unauthenticated
                        | tonic::Code::PermissionDenied
                        | tonic::Code::Unimplemented
                )
            }) {
                return;
            }
            self.retry(attempt).await;
            attempt = attempt.saturating_add(1);
        }
    }

    pub(crate) async fn retry(&self, n: u32) {
        backoff(n).await;
        let _ = self.refresh().await;
    }

    fn redirect(&self, s: &Status) -> Option<bool> {
        let h = hint(s)?;
        // Only a guessed target can legitimately differ. A response to a
        // known group must never displace a session on another group.
        if h.shard_id != self.1 {
            if h.shard_id != 0 && matches!(self.table().discovery, Discovery::Pending) {
                self.accept(h.shard_id, h.topology_epoch, &h.leader_addr);
            }
            return Some(false);
        }
        Some(self.accept(h.shard_id, h.topology_epoch, &h.leader_addr))
    }
}

fn newest_topology(
    responses: impl IntoIterator<Item = Result<wire::ClusterTopology>>,
) -> std::result::Result<wire::ClusterTopology, (usize, Error)> {
    // Responses are in configured seed order. Prefer a verified topology,
    // then an explicit rejection over any standalone fallback.
    let mut best: Option<wire::ClusterTopology> = None;
    let mut failure = (0, Error::Connection);
    for (seed, response) in responses.into_iter().enumerate() {
        let error = match response {
            Ok(top) if DataShardId::try_from(top.total_shards).is_ok() => {
                if best.as_ref().is_none_or(|old| top.epoch > old.epoch) {
                    best = Some(top);
                }
                continue;
            }
            Ok(_) => Error::Invalid,
            Err(e) => e,
        };
        if discovery_priority(&error) > discovery_priority(&failure.1) {
            failure = (seed, error);
        }
    }
    best.ok_or(failure)
}

fn discovery_priority(error: &Error) -> u8 {
    match error {
        Error::Rpc(tonic::Code::PermissionDenied | tonic::Code::Unauthenticated) => 4,
        Error::Invalid => 3,
        Error::Rpc(tonic::Code::Unimplemented) => 2,
        Error::Connection => 0,
        _ => 1,
    }
}

async fn backoff(n: u32) {
    let delay = 10_u64 << n.min(3);
    tokio::time::sleep(Duration::from_millis(delay + rand::random_range(0..delay))).await;
}

pub(crate) fn hint(s: &Status) -> Option<wire::LeaderRedirect> {
    if s.code() != tonic::Code::FailedPrecondition {
        return None;
    }
    let b = s.metadata().get_bin("takt-redirect-bin")?.to_bytes().ok()?;
    let h = wire::LeaderRedirect::decode(b).ok()?;
    Some(h)
}

fn is_transport_error(s: &Status) -> bool {
    // Tonic can map a dropped HTTP/2 request during peer shutdown to
    // CANCELLED. Only a locally generated status retains a source error.
    match s.code() {
        tonic::Code::Unavailable => true,
        tonic::Code::Unknown | tonic::Code::Cancelled => std::error::Error::source(s).is_some(),
        _ => false,
    }
}

// Tonic exposes Request::set_timeout but no getter. Read its wire format
// once, before retrying, and only ever send the remaining relative budget.
fn grpc_timeout(value: &[u8]) -> Option<Duration> {
    let (&unit, digits) = value.split_last()?;
    if !(1..=8).contains(&digits.len()) || !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let n: u64 = std::str::from_utf8(digits).ok()?.parse().ok()?;
    Some(match unit {
        b'n' => Duration::from_nanos(n),
        b'u' => Duration::from_micros(n),
        b'm' => Duration::from_millis(n),
        b'S' => Duration::from_secs(n),
        b'M' => Duration::from_secs(n * 60),
        b'H' => Duration::from_secs(n * 3600),
        _ => return None,
    })
}

impl RoutedControl {
    async fn invoke<I: Route + Clone, O>(
        &self,
        req: Request<I>,
        safe: bool,
        send: impl AsyncFn(
            ControlServiceClient<RpcChannel>,
            Request<I>,
        ) -> std::result::Result<tonic::Response<O>, Status>,
    ) -> std::result::Result<tonic::Response<O>, Status> {
        let expired = || Status::deadline_exceeded("operation deadline elapsed");
        let deadline = req
            .metadata()
            .get("grpc-timeout")
            .map(|value| {
                grpc_timeout(value.as_bytes())
                    .and_then(|budget| tokio::time::Instant::now().checked_add(budget))
                    .ok_or_else(|| Status::invalid_argument("invalid gRPC timeout"))
            })
            .transpose()?;
        let operation = async {
            if !self.0.ha() {
                return send(self.0.control(), req).await;
            }
            let mut attempt = 0;
            loop {
                let mut copy = Request::new(req.get_ref().clone());
                *copy.metadata_mut() = req.metadata().clone();
                *copy.extensions_mut() = req.extensions().clone();
                if let Some(end) = deadline {
                    let remaining = end.saturating_duration_since(tokio::time::Instant::now());
                    if remaining.is_zero() {
                        return Err(expired());
                    }
                    copy.set_timeout(remaining);
                }
                let target = self.0.group(req.get_ref().target(self.0.total()));
                let status = match send(target.control(), copy).await {
                    Err(s) if attempt < 32 => s,
                    result => return result,
                };
                match target.redirect(&status) {
                    Some(true) if attempt == 0 => {}
                    Some(_) => self.0.retry(attempt).await,
                    None if is_transport_error(&status) => {
                        if !safe {
                            // The peer may already have committed this mutation.
                            let _ = self.0.refresh().await;
                            return Err(status);
                        }
                        self.0.retry(attempt).await;
                    }
                    None => return Err(status),
                }
                attempt += 1;
            }
        };
        match deadline {
            Some(end) if end <= tokio::time::Instant::now() => Err(expired()),
            Some(end) => tokio::time::timeout_at(end, operation)
                .await
                .map_err(|_| expired())?,
            None => operation.await,
        }
    }
}

macro_rules! unary {
    ($($method:ident,$input:ident,$output:ident,$safe:literal;)*) => {
        impl RoutedControl {
            $(
            #[doc = concat!("Route the `", stringify!($method), "` RPC using its typed shard selector. Transport replay enabled: `", stringify!($safe), "`.")]
            pub async fn $method(
                &self,
                request: impl tonic::IntoRequest<wire::$input>,
            ) -> std::result::Result<tonic::Response<wire::$output>, Status> {
                self.invoke(request.into_request(), $safe, async |mut client, req| {
                    client.$method(req).await
                }).await
            })*
        }
    }
}

unary! {
    put_policy,PutPolicyRequest,MutationReceipt,false;
    list_policies,ListPoliciesRequest,ListPoliciesResponse,true;
    upsert_monitor,UpsertMonitorRequest,MutationReceipt,false;
    delete_monitor,DeleteMonitorRequest,MutationReceipt,false;
    get_monitor,GetMonitorRequest,MonitorDetail,true;
    get_monitors,GetMonitorsRequest,GetMonitorsResponse,true;
    list_monitors,ListMonitorsRequest,ListMonitorsResponse,true;
    submit_job,SubmitJobRequest,MutationReceipt,true;
    cancel_job,CancelJobRequest,MutationReceipt,false;
    acknowledge_failure,AcknowledgeJobRequest,MutationReceipt,false;
    acknowledge_terminal,AcknowledgeJobRequest,MutationReceipt,false;
    reclaim_jobs,ReclaimJobsRequest,ReclaimJobsResponse,false;
    get_job,GetJobRequest,JobView,true;
    get_job_input,GetJobRequest,JobInputView,true;
    get_failed_exclusive,GetFailedExclusiveRequest,JobInputView,true;
    list_jobs,ListJobsRequest,ListJobsResponse,true;
    get_request,GetRequestInput,RequestView,true;
    list_requests,ListRequestsInput,ListRequestsResponse,true;
    get_quota_usage,GetQuotaUsageRequest,GetQuotaUsageResponse,true;
    get_admission_budgets,GetAdmissionBudgetsRequest,GetAdmissionBudgetsResponse,true;
    set_dispatch,SetDispatchRequest,SetDispatchResponse,false;
    trigger_snapshot,TriggerSnapshotRequest,TriggerSnapshotResponse,false;
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use std::cell::Cell;
    const SECOND: &str = "127.0.0.1:2";
    #[test]
    fn discovery_prefers_the_newest_valid_success_in_any_order() {
        let response = |epoch, total_shards| {
            Ok(wire::ClusterTopology {
                epoch,
                total_shards,
                ..Default::default()
            })
        };
        for epochs in [[4, 7], [7, 4]] {
            let [a, b] = epochs;
            let top = newest_topology([
                Err(Error::Connection),
                response(a, 2),
                response(10, 0),
                response(b, 2),
                Err(Error::Rpc(tonic::Code::Unavailable)),
            ])
            .unwrap();
            assert_eq!(top.epoch, 7);
        }
        assert!(matches!(
            newest_topology([response(7, 129)]),
            Err((_, Error::Invalid))
        ));
    }

    async fn undiscovered() -> RemoteClient {
        RemoteClient::connect_seeds(["http://127.0.0.1:1".into(), format!("http://{SECOND}")])
            .await
            .unwrap()
    }

    fn interrupted() -> Status {
        let status = Status::from_error(Box::new(std::io::Error::from(
            std::io::ErrorKind::BrokenPipe,
        )));
        assert_eq!(status.code(), tonic::Code::Unknown);
        assert!(is_transport_error(&status));
        status
    }

    async fn check_attempts<I: Route + Clone>(
        input: I,
        safe: bool,
        failure: Status,
        attempts: usize,
        refresh: bool,
    ) {
        // An unimplemented discovery RPC marks the seed as single-shard.
        // Starting at zero lets us observe a real refresh independently of replay.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(
            tonic::transport::Server::builder()
                .add_routes(tonic::service::Routes::default())
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
        );
        let client = RemoteClient::connect_seeds([addr.clone(), addr])
            .await
            .unwrap();
        client.table().discovery = Discovery::Pending;
        let calls = Cell::new(0);
        let result = client
            .routed()
            .invoke(Request::new(input), safe, async |_, _| {
                calls.set(calls.get() + 1);
                if calls.get() == 1 {
                    Err(failure.clone())
                } else {
                    Ok(tonic::Response::new(()))
                }
            })
            .await;
        server.abort();
        assert_eq!(calls.get(), attempts);
        assert_eq!(client.table().discovery.total(), refresh.then_some(1));
        if attempts == 1 {
            let returned = result.unwrap_err();
            assert_eq!(returned.code(), failure.code());
            assert_eq!(is_transport_error(&returned), is_transport_error(&failure));
        } else {
            result.unwrap();
        }
    }

    #[tokio::test]
    async fn transport_unknown_retries_reads_and_idempotent_submissions_only() {
        check_attempts(wire::GetJobRequest::default(), true, interrupted(), 2, true).await;
        check_attempts(
            wire::SubmitJobRequest::default(),
            true,
            interrupted(),
            2,
            true,
        )
        .await;
        check_attempts(
            wire::UpsertMonitorRequest::default(),
            false,
            interrupted(),
            1,
            true,
        )
        .await;
        check_attempts(
            wire::GetJobRequest::default(),
            true,
            Status::unavailable("offline"),
            2,
            true,
        )
        .await;
    }

    #[tokio::test]
    async fn transport_cancellation_during_a_restart_preserves_replay_boundaries() {
        let mut reset = Status::cancelled("request cancelled");
        reset.set_source(std::sync::Arc::new(std::io::Error::from(
            std::io::ErrorKind::ConnectionReset,
        )));
        check_attempts(wire::GetJobRequest::default(), true, reset.clone(), 2, true).await;
        check_attempts(
            wire::SubmitJobRequest::default(),
            true,
            reset.clone(),
            2,
            true,
        )
        .await;
        check_attempts(wire::UpsertMonitorRequest::default(), false, reset, 1, true).await;
        // A peer's explicit CANCELLED has no local transport cause.
        check_attempts(
            wire::SubmitJobRequest::default(),
            true,
            Status::cancelled("request cancelled"),
            1,
            false,
        )
        .await;
    }

    #[tokio::test]
    async fn explicit_unknown_is_returned_without_refresh_or_replay() {
        let status = Status::unknown("application error");
        assert!(!is_transport_error(&status));
        check_attempts(wire::SubmitJobRequest::default(), true, status, 1, false).await;
    }

    fn redirect(shard_id: u32) -> Status {
        let h = wire::LeaderRedirect {
            shard_id,
            leader_addr: SECOND.into(),
            leader_node_id: 2,
            topology_epoch: 7,
        };
        let mut s = Status::failed_precondition("not leader");
        s.metadata_mut().insert_bin(
            "takt-redirect-bin",
            tonic::metadata::MetadataValue::from_bytes(&h.encode_to_vec()),
        );
        s
    }
    #[test]
    fn discovery_rejections_do_not_create_a_standalone_route() {
        use tonic::Code::*;
        for statuses in [
            [Unavailable, Unimplemented, PermissionDenied],
            [Unauthenticated, Unimplemented, Unavailable],
        ] {
            let (_, error) =
                newest_topology(statuses.map(|code| Err(Error::Rpc(code)))).unwrap_err();
            assert!(matches!(
                error,
                Error::Rpc(PermissionDenied | Unauthenticated)
            ));
        }
        let result = newest_topology([Err(Error::Connection), Err(Error::Rpc(Unimplemented))]);
        assert!(matches!(result, Err((1, Error::Rpc(Unimplemented)))));
    }

    #[tokio::test(start_paused = true)]
    async fn routed_timeout_is_shared_across_redirects_and_pending_calls() {
        let client = undiscovered().await;
        let mut request = Request::new(wire::GetJobRequest::default());
        request.set_timeout(Duration::from_millis(80));
        let calls = Cell::new(0);
        let start = tokio::time::Instant::now();
        let result = client
            .routed()
            .invoke::<_, ()>(request, true, async |_, req| {
                calls.set(calls.get() + 1);
                if calls.get() == 1 {
                    tokio::time::sleep(Duration::from_millis(30)).await;
                    return Err(redirect(1));
                }
                let remaining =
                    grpc_timeout(req.metadata().get("grpc-timeout").unwrap().as_bytes()).unwrap();
                assert!(remaining <= Duration::from_millis(50));
                std::future::pending().await
            })
            .await;
        assert_eq!(result.unwrap_err().code(), tonic::Code::DeadlineExceeded);
        assert_eq!(calls.get(), 2);
        assert_eq!(start.elapsed(), Duration::from_millis(80));
    }

    #[test]
    fn grpc_timeout_accepts_all_units_and_rejects_malformed_headers() {
        for (value, expected) in [
            ("12n", Duration::from_nanos(12)),
            ("5u", Duration::from_micros(5)),
            ("50m", Duration::from_millis(50)),
            ("3S", Duration::from_secs(3)),
            ("2M", Duration::from_secs(120)),
            ("1H", Duration::from_secs(3600)),
        ] {
            assert_eq!(grpc_timeout(value.as_bytes()), Some(expected));
        }
        for value in ["", "10", "1s", "S", "+1S", "100000000H"] {
            assert_eq!(grpc_timeout(value.as_bytes()), None);
        }
    }

    #[tokio::test]
    async fn guessed_shard_redirect_requires_refresh_without_overwriting_one() {
        let c = undiscovered().await;
        assert_eq!(c.table().discovery.total(), None);
        assert!(c.accept(1, 0, "127.0.0.1:1"));
        let s = redirect(13);
        assert_eq!(c.redirect(&s), Some(false));
        assert_eq!(c.group(13).selected(), 1);
        assert_eq!(c.group(1).selected(), 0);
        assert!(matches!(
            Error::from(s),
            Error::NotLeader {
                shard_id: 13,
                epoch: 7,
                ..
            }
        ));
        assert_eq!(c.group(13).redirect(&redirect(13)), Some(true));
    }
    #[tokio::test]
    async fn a_wrong_group_hint_cannot_move_an_unrelated_live_session() {
        let client = undiscovered().await;
        client.learn(&wire::ClusterTopology {
            epoch: 2,
            total_shards: 2,
            ..Default::default()
        });
        let other = client.group(2);
        let (_, moved) = other.session_target();
        assert_eq!(client.redirect(&redirect(2)), Some(false));
        assert!(!client.accept(3, 7, SECOND));
        assert!(futures_util::FutureExt::now_or_never(moved).is_none());
        assert_eq!(other.selected(), 0);
        assert!(other.accept(2, 3, SECOND));
    }

    #[test]
    fn worker_only_retries_unknown_status_with_a_transport_cause() {
        assert!(matches!(
            Error::session_status(interrupted()),
            Error::Interrupted
        ));
        assert!(matches!(
            Error::session_status(Status::unknown("application failure")),
            Error::Rpc(tonic::Code::Unknown)
        ));
    }

    #[tokio::test]
    async fn administrative_redirect_is_bounded_and_group_specific() {
        for (target, reported, calls) in [(0, 0, 2), (3, 3, 2), (0, 3, 1)] {
            let c = undiscovered().await;
            let attempts = Cell::new(0);
            let r = c
                .cluster_command::<()>(target, async |_| {
                    attempts.set(attempts.get() + 1);
                    Err(redirect(reported))
                })
                .await;
            assert!(r.is_err());
            assert_eq!(attempts.get(), calls);
            assert_eq!(c.group(target).selected(), calls - 1);
        }
    }

    #[tokio::test]
    async fn invalid_watch_cannot_poison_the_topology_epoch() {
        let client = undiscovered().await;
        for total_shards in [0, 129] {
            client.learn(&wire::ClusterTopology {
                total_shards,
                epoch: u64::MAX,
                ..Default::default()
            });
        }
        assert_eq!(client.table().discovery.total(), None);
        assert!(client.accept(1, 1, SECOND));
    }

    #[tokio::test]
    async fn one_topology_update_only_interrupts_moved_sessions() {
        let client = undiscovered().await;
        let other = client.group(2);
        let (_, stayed) = client.session_target();
        let (_, moved) = other.session_target();
        client.learn(&wire::ClusterTopology {
            epoch: 1,
            total_shards: 2,
            nodes: vec![wire::NodeInfo {
                node_id: 2,
                client_addr: SECOND.into(),
                ..Default::default()
            }],
            shards: vec![wire::ShardRoute {
                shard_id: 2,
                leader_node_id: 2,
                ..Default::default()
            }],
            ..Default::default()
        });
        tokio::time::timeout(Duration::from_secs(1), moved)
            .await
            .unwrap();
        assert!(futures_util::FutureExt::now_or_never(stayed).is_none());
    }

    #[tokio::test]
    async fn delayed_discovery_cannot_undo_a_newer_redirect() {
        let client = undiscovered().await;
        assert!(client.accept(1, 7, SECOND));
        assert!(client.redirect_pool("p", &redirect(1)));
        client.learn(&wire::ClusterTopology {
            epoch: 6,
            total_shards: 2,
            nodes: vec![
                wire::NodeInfo {
                    node_id: 1,
                    client_addr: "127.0.0.1:1".into(),
                    ..Default::default()
                },
                wire::NodeInfo {
                    node_id: 2,
                    client_addr: SECOND.into(),
                    ..Default::default()
                },
            ],
            shards: vec![
                wire::ShardRoute {
                    shard_id: 1,
                    leader_node_id: 1,
                    ..Default::default()
                },
                wire::ShardRoute {
                    shard_id: 2,
                    leader_node_id: 2,
                    ..Default::default()
                },
            ],
            pool_owners: [("p".to_owned(), 1)].into(),
            ..Default::default()
        });
        assert_eq!(client.selected(), 1);
        assert!(!client.accept(1, 6, "127.0.0.1:1"));
        assert_eq!(client.group(2).selected(), 1);
        assert_eq!(client.total(), 2);
        assert_eq!(
            client.table().pools.get("p").map(|target| target.seed),
            Some(1)
        );
    }
}
