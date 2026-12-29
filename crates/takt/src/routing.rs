use super::*;
use prost::Message;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use wire::cluster_service_client::ClusterServiceClient;

struct Routes {
    seeds: Vec<(String, Connection)>,
    leader: Mutex<(u64, usize)>,
    fallback: Connection,
}
#[derive(Clone)]
pub struct RemoteClient(Arc<Routes>);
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
        let client = Self(Arc::new(Routes {
            fallback: seeds.first().ok_or(Error::Invalid)?.1.clone(),
            seeds,
            leader: Mutex::new((0, 0)),
        }));
        if multi {
            client.refresh().await;
        }
        Ok(client)
    }
    pub(crate) fn ha(&self) -> bool {
        self.0.seeds.len() > 1
    }
    fn selected(&self) -> (u64, usize) {
        *self.0.leader.lock().unwrap_or_else(|e| e.into_inner())
    }
    pub(crate) fn current(&self) -> Connection {
        let (_, index) = self.selected();
        self.0
            .seeds
            .get(index)
            .map(|(_, c)| c.clone())
            .unwrap_or_else(|| self.0.fallback.clone())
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
    pub(crate) fn accept(&self, epoch: u64, addr: &str) -> bool {
        let Some(id) = self.0.seeds.iter().position(|(s, _)| s == addr) else {
            return false;
        };
        let mut leader = self.0.leader.lock().unwrap_or_else(|e| e.into_inner());
        if epoch < leader.0 {
            return false;
        }
        *leader = (epoch, id);
        true
    }
    fn learn(&self, t: wire::ClusterTopology) -> bool {
        if let Some(s) = t
            .shards
            .iter()
            .find(|s| s.shard_id == 1 && s.leader_node_id != 0)
            && let Some(n) = t.nodes.iter().find(|n| n.node_id == s.leader_node_id)
        {
            self.accept(t.epoch, &n.client_addr)
        } else {
            false
        }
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
            if let Ok(Ok(Ok(response))) = r {
                self.learn(response.into_inner());
            }
        }
    }
    // A false result disables this select branch for the rest of the
    // session. Only an accepted route to another endpoint returns true.
    pub(crate) async fn watch(&self, conn: Connection) -> bool {
        let (_, index) = self.selected();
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
                                if self.learn(top) && self.selected().1 != index {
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
        Some(self.accept(h.topology_epoch, &h.leader_addr))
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
    (h.shard_id == 1).then_some(h)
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
                match self.0.control().$method(copy).await{
                    Err(s) if attempt<32=>{
                        match self.0.redirect(&s){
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
