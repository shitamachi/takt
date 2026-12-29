use super::*;
use prost::Message;
use std::collections::HashMap;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use takt_proto::route::Route;
use wire::cluster_service_client::ClusterServiceClient;

#[derive(Default)]
struct Table {
    epoch: u64,
    total: u32,
    leaders: HashMap<u32, usize>,
    pools: HashMap<String, usize>,
}
struct Routes {
    seeds: Vec<(String, Connection)>,
    table: Mutex<Table>,
    fallback: Connection,
}
#[derive(Clone)]
pub struct RemoteClient(Arc<Routes>, pub(crate) u32);
pub struct RoutedControl(RemoteClient);
impl RemoteClient {
    pub async fn connect(addr: impl Into<String>) -> Result<Self> {
        Self::with_endpoint(endpoint(addr)?, None).await
    }
    pub async fn with_endpoint(ep: Endpoint, token: Option<String>) -> Result<Self> {
        Self::with_endpoints(vec![ep], token).await
    }
    pub async fn connect_seeds(seeds: impl IntoIterator<Item = String>) -> Result<Self> {
        Self::with_endpoints(
            seeds.into_iter().map(endpoint).collect::<Result<_>>()?,
            None,
        )
        .await
    }
    pub async fn with_endpoints(eps: Vec<Endpoint>, token: Option<String>) -> Result<Self> {
        if eps.is_empty() {
            return Err(Error::Invalid);
        }
        let multi = eps.len() > 1;
        let auth = bearer(token)?;
        let mut seeds = Vec::new();
        for ep in eps {
            let addr = ep.uri().authority().ok_or(Error::Invalid)?.to_string();
            let channel = if multi {
                ep.connect_timeout(Duration::from_millis(400))
                    .connect_lazy()
            } else {
                ep.connect().await.map_err(|_| Error::Connection)?
            };
            seeds.push((addr, InterceptedService::new(channel, auth.clone())));
        }
        let client = Self(
            Arc::new(Routes {
                fallback: seeds.first().ok_or(Error::Invalid)?.1.clone(),
                seeds,
                table: Mutex::default(),
            }),
            1,
        );
        if multi {
            client.refresh().await;
        }
        Ok(client)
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
        self.table().total.max(1)
    }
    pub(crate) async fn discover(&self) {
        let mut n = 0u32;
        while self.ha() && self.table().total == 0 {
            self.retry(n).await;
            n = n.saturating_add(1);
        }
    }
    pub(crate) fn redirect_pool(&self, pool: &str, status: &Status) -> bool {
        let Some(h) = hint(status) else { return false };
        let Some(idx) = self.0.seeds.iter().position(|(s, _)| s == &h.leader_addr) else {
            return false;
        };
        let mut table = self.table();
        if h.topology_epoch < table.epoch || h.shard_id != self.1 {
            return false;
        }
        table.pools.insert(pool.to_owned(), idx);
        true
    }
    fn selected(&self) -> usize {
        self.table()
            .leaders
            .get(&self.1)
            .copied()
            .unwrap_or_default()
    }
    pub(crate) fn current(&self) -> Connection {
        self.channel(self.selected())
    }
    pub(crate) fn owner(&self, pool: &str) -> Connection {
        let idx = self.table().pools.get(pool).copied();
        self.channel(idx.unwrap_or_else(|| self.selected()))
    }
    fn channel(&self, index: usize) -> Connection {
        self.0
            .seeds
            .get(index)
            .map(|(_, c)| c.clone())
            .unwrap_or_else(|| self.0.fallback.clone())
    }
    pub fn cluster(&self, shard: u32) -> ClusterServiceClient<Connection> {
        ClusterServiceClient::new(self.group(shard).current())
    }
    /// Retry a cluster operation once, only on an explicit redirect for this
    /// group to a configured endpoint. Transport failures remain ambiguous.
    pub async fn cluster_command<T>(
        &self,
        shard: u32,
        call: impl AsyncFn(
            ClusterServiceClient<Connection>,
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
    pub fn control(&self) -> ControlServiceClient<Connection> {
        ControlServiceClient::new(self.current())
            .max_decoding_message_size(takt_proto::OUTPUT)
            .max_encoding_message_size(takt_proto::INPUT)
    }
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
        let mut table = self.table();
        if epoch < table.epoch {
            return false;
        }
        table.leaders.insert(shard_id, id);
        true
    }
    fn learn(&self, t: wire::ClusterTopology) -> bool {
        let mut table = self.table();
        if t.epoch < table.epoch {
            return false;
        }
        table.epoch = t.epoch;
        table.total = t.total_shards.clamp(1, 128);
        let nodes = t
            .nodes
            .iter()
            .filter(|n| n.node_id != 0)
            .filter_map(|n| {
                self.0
                    .seeds
                    .iter()
                    .position(|(s, _)| s == &n.client_addr)
                    .map(|i| (n.node_id, i))
            })
            .collect::<HashMap<_, _>>();
        let mut accepted = false;
        for s in t.shards {
            if let Some(&i) = nodes.get(&s.leader_node_id) {
                table.leaders.insert(s.shard_id, i);
                accepted |= s.shard_id == self.1;
            }
        }
        table.pools = t
            .pool_owners
            .into_iter()
            .filter_map(|(p, id)| nodes.get(&id).map(|&i| (p, i)))
            .collect();
        accepted
    }
    async fn refresh(&self) {
        let mut queries = tokio::task::JoinSet::new();
        for (_, conn) in &self.0.seeds {
            let mut client = ClusterServiceClient::new(conn.clone());
            queries.spawn(async move {
                tokio::time::timeout(
                    Duration::from_millis(300),
                    client.get_topology(wire::Empty {}),
                )
                .await
            });
        }
        while let Some(r) = queries.join_next().await {
            match r {
                Ok(Ok(Ok(response))) => {
                    self.learn(response.into_inner());
                }
                Ok(Ok(Err(e)))
                    if matches!(
                        e.code(),
                        tonic::Code::Unimplemented
                            | tonic::Code::PermissionDenied
                            | tonic::Code::Unauthenticated
                    ) =>
                {
                    let mut t = self.table();
                    t.total = t.total.max(1);
                }
                _ => {}
            }
        }
    }
    // A false result disables this select branch for the rest of the
    // session. Only an accepted route to another endpoint returns true.
    pub(crate) async fn watch(&self, conn: Connection) -> bool {
        let index = self.selected();
        let mut client = ClusterServiceClient::new(conn);
        let mut attempt = 0u32;
        loop {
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
                                if self.learn(top) && self.selected() != index {
                                    return true;
                                }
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
                return false;
            }
            backoff(attempt).await;
            attempt = attempt.saturating_add(1);
        }
    }
    pub(crate) async fn retry(&self, n: u32) {
        backoff(n).await;
        self.refresh().await;
    }
    fn redirect(&self, s: &Status) -> Option<bool> {
        let h = hint(s)?;
        // A guessed target may differ before discovery. Cache the hint for
        // its actual group but require refresh before recomputing the key.
        Some(self.accept(h.shard_id, h.topology_epoch, &h.leader_addr) && h.shard_id == self.1)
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
macro_rules! unary{
    ($($method:ident,$input:ident,$output:ident,$safe:literal;)*)=>{impl RoutedControl{$(
        pub async fn $method(&self,request:impl tonic::IntoRequest<wire::$input>)->std::result::Result<tonic::Response<wire::$output>,Status>{
            let req=request.into_request();
            if !self.0.ha(){return self.0.control().$method(req).await}
            let mut attempt=0;
            loop{
                let mut copy=Request::new(req.get_ref().clone());
                *copy.metadata_mut()=req.metadata().clone();
                *copy.extensions_mut()=req.extensions().clone();
                let target=self.0.group(req.get_ref().target(self.0.total()));
                match target.control().$method(copy).await{
                    Err(s) if attempt<32=>{
                        match target.redirect(&s){
                            Some(true) if attempt==0=>{},
                            Some(_)=>self.0.retry(attempt).await,
                            None if $safe && s.code()==tonic::Code::Unavailable=>self.0.retry(attempt).await,
                            None if s.code()==tonic::Code::Unavailable=>{self.0.refresh().await;return Err(s)},
                            _=>return Err(s)
                        }
                        attempt+=1;
                    },
                    r=>return r
                }
            }
        }
    )*}}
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
    async fn undiscovered() -> RemoteClient {
        RemoteClient::connect_seeds(["http://127.0.0.1:1".into(), format!("http://{SECOND}")])
            .await
            .unwrap()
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
    #[tokio::test]
    async fn guessed_shard_redirect_requires_refresh_without_overwriting_one() {
        let c = undiscovered().await;
        assert_eq!(c.table().total, 0);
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
}
