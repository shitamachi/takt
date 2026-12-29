use openraft::Instant as _;
mod network;
use sha2::Digest;
use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};
use takt_storage::raft::{TaktStateMachine, Types};
type Raft = openraft::Raft<Types, TaktStateMachine>;
mod routing;
use crate::{Config, Engine, Error, Probes};
use arc_swap::ArcSwap;
use openraft::{BasicNode, async_runtime::watch::WatchReceiver};
use serde::{Deserialize, Serialize};
use std::{net::SocketAddr, path::PathBuf, time::Duration};
use takt_core::{CommittedDelta, ShardState};
use takt_proto::v1::*;
use takt_storage::{
    LocalDisk,
    raft::{MachineEvent, Proposal, TaktLogStore},
};
use tokio::sync::{mpsc, watch};
use tokio_util::sync::CancellationToken;
use tonic::transport::{Channel, ClientTlsConfig, Endpoint, Server, ServerTlsConfig};

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Member {
    pub id: u64,
    pub client_addr: String,
    pub raft_addr: String,
}
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClusterConfig {
    pub node_id: u64,
    pub cluster_id: String,
    pub members: Vec<Member>,
    pub bootstrap_node: u64,
    pub listen: Option<SocketAddr>,
    pub forwarding: Option<bool>,
    pub snapshot_logs: Option<u64>,
    pub tls_cert: Option<PathBuf>,
    pub tls_key: Option<PathBuf>,
    pub tls_ca: Option<PathBuf>,
}
pub(crate) const FORWARD_TIMEOUT: Duration = Duration::from_secs(5);
pub(crate) struct Cluster {
    #[cfg(test)]
    read_indexes: AtomicU64,
    id: u64,
    raft: Raft,
    routes: ArcSwap<ClusterTopology>,
    changes: watch::Sender<u64>,
    forwarding: bool,
    clients: BTreeMap<u64, Channel>,
    serving: AtomicU64,
    cancel: CancellationToken,
}
pub struct RaftConsensus {
    pub(crate) shared: Arc<Cluster>,
    pub(crate) rx: mpsc::UnboundedReceiver<MachineEvent>,
    handle: tokio::runtime::Handle,
}
fn closed<T>(_: T) -> Error {
    Error::Closed
}
fn invalid<T>(_: T) -> Error {
    takt_core::CoreError::Invalid.into()
}
fn endpoint(addr: &str, tls: Option<ClientTlsConfig>) -> crate::Result<Channel> {
    let scheme = if tls.is_some() { "https" } else { "http" };
    let ep = Endpoint::from_shared(format!("{scheme}://{addr}"))
        .map_err(invalid)?
        .connect_timeout(Duration::from_millis(400));
    Ok(if let Some(tls) = tls {
        ep.tls_config(tls).map_err(invalid)?
    } else {
        ep
    }
    .connect_lazy())
}
fn raft_endpoint(
    listen: SocketAddr,
    addr: &str,
    tls: Option<ClientTlsConfig>,
) -> crate::Result<Channel> {
    if tls.is_none()
        && (!listen.ip().is_loopback()
            || !addr
                .parse::<SocketAddr>()
                .is_ok_and(|a| a.ip().is_loopback()))
    {
        return Err(invalid(()));
    }
    endpoint(addr, tls)
}
impl ClusterConfig {
    fn tls(&self) -> crate::Result<Option<(ServerTlsConfig, ClientTlsConfig)>> {
        use tonic::transport::{Certificate, Identity};
        match (&self.tls_cert, &self.tls_key, &self.tls_ca) {
            (Some(cert), Some(key), Some(ca)) => {
                let identity = Identity::from_pem(
                    std::fs::read(cert).map_err(invalid)?,
                    std::fs::read(key).map_err(invalid)?,
                );
                let ca = Certificate::from_pem(std::fs::read(ca).map_err(invalid)?);
                Ok(Some((
                    ServerTlsConfig::new()
                        .identity(identity.clone())
                        .client_ca_root(ca.clone()),
                    ClientTlsConfig::new().identity(identity).ca_certificate(ca),
                )))
            }
            (None, None, None) => Ok(None),
            _ => Err(invalid(())),
        }
    }
}
impl Cluster {
    pub(crate) fn term(&self) -> Option<u64> {
        let metrics = self.raft.metrics();
        let m = metrics.borrow_watched();
        (m.state.is_leader()
            && m.current_leader == Some(self.id)
            && m.last_applied
                .is_some_and(|id| id.leader_id.term == m.current_term)
            && (self.clients.len() == 1
                || m.last_quorum_acked
                    .as_ref()
                    .is_some_and(|t| t.elapsed() < Duration::from_millis(500)))
            && m.running_state.is_ok())
        .then_some(m.current_term)
    }
    pub(crate) fn caught_up(&self, index: u64) -> bool {
        let rx = self.raft.metrics();
        let m = rx.borrow_watched();
        m.last_log_index == Some(index) && m.last_applied.is_some_and(|id| id.index == index)
    }
    pub(crate) fn serving(&self) -> bool {
        self.term()
            .is_some_and(|t| self.serving.load(Ordering::Acquire) == t)
    }
    pub(crate) fn served(&self, t: u64) {
        self.serving.store(t, Ordering::Release);
    }
    pub(crate) fn epoch(&self) -> u64 {
        self.routes.load().epoch
    }
    pub(crate) async fn shutdown(&self) {
        self.cancel.cancel();
        let _ = self.raft.shutdown().await;
    }
    pub(crate) async fn snapshot(&self) -> crate::Result<LogPosition> {
        let mut rx = self.raft.metrics();
        let target = rx.borrow_watched().last_applied.ok_or(Error::Closed)?.index;
        self.raft.trigger().snapshot().await.map_err(closed)?;
        tokio::time::timeout(Duration::from_secs(90), async {
            loop {
                if let Some(id) = rx.borrow_watched().snapshot.filter(|id| id.index >= target) {
                    return Ok(LogPosition {
                        log_index: id.index,
                        shard_id: 1,
                        term: id.leader_id.term,
                    });
                }
                rx.changed().await.map_err(closed)?;
            }
        })
        .await
        .map_err(closed)?
    }
    fn observe(self: &Arc<Self>, p: Probes, installs: Arc<AtomicU64>) {
        let cancel = self.cancel.clone();
        let metrics = p.clone();
        metrics.raft(&self.raft.metrics().borrow_watched(), 0);
        metrics.publish();
        tokio::spawn(async move {
            loop {
                tokio::select! {_=cancel.cancelled()=>break,_=tokio::time::sleep(Duration::from_millis(100))=>metrics.publish()}
            }
        });
        let cluster = self.clone();
        tokio::spawn(async move {
            let mut rx = cluster.raft.metrics();
            loop {
                {
                    let m = rx.borrow_and_update();
                    if m.running_state.is_err() {
                        p.ready(false);
                        break;
                    }
                    let leader = m.current_leader.unwrap_or_default();
                    let epoch = m
                        .current_term
                        .saturating_mul(2)
                        .saturating_add(u64::from(leader != 0));
                    if epoch >= cluster.epoch() {
                        let mut route = cluster.routes.load_full();
                        if route.epoch != epoch
                            || route
                                .shards
                                .first()
                                .is_some_and(|s| s.leader_node_id != leader)
                        {
                            let top = Arc::make_mut(&mut route);
                            top.epoch = epoch;
                            if let Some(s) = top.shards.first_mut() {
                                s.term = m.current_term;
                                s.leader_node_id = leader;
                            }
                            cluster.routes.store(route);
                            cluster.changes.send_replace(epoch);
                        }
                    }
                    p.raft(&m, installs.load(Ordering::Acquire));
                }
                tokio::select! {_=cluster.cancel.cancelled()=>break,r=rx.changed()=>if r.is_err(){break}}
            }
        });
    }
}
impl RaftConsensus {
    // Only the OS shard owner calls this. Continue processing state machine
    // messages while waiting for quorum, including the apply that resolves us.
    pub(crate) fn commit(&mut self, s: &mut ShardState, d: CommittedDelta) -> crate::Result<()> {
        let term = d.term();
        if self.shared.term() != Some(term) {
            return Err(Error::Closed);
        }
        let raft = self.shared.raft.clone();
        let mut changed = raft.metrics();
        let mut result = self
            .handle
            .spawn(async move { raft.client_write(Proposal(Arc::new(d))).await });
        // The outer Tokio task cannot return its cooperative budget until
        // this synchronous OS-thread turn finishes. Waiting for a new budget
        // here would deadlock the very apply that acknowledges this write.
        futures_executor::block_on(tokio::task::unconstrained(async {
            loop {
                tokio::select! {
                    r=&mut result=>{
                        let reply=r.map_err(closed)?.map_err(closed)?;
                        if !reply.data || self.shared.term()!=Some(term){return Err(Error::Closed)}
                        return Ok(())
                    },
                    r=changed.changed()=>if r.is_err()||self.shared.term()!=Some(term){
                        result.abort();
                        return Err(Error::Closed)
                    },
                    _=self.shared.cancel.cancelled()=>{result.abort();return Err(Error::Closed)},
                    msg=self.rx.recv()=>msg.ok_or(Error::Closed)?.apply(s),
                }
            }
        }))
    }
}
impl Engine {
    pub async fn open_ha(
        cfg: Config,
        mut ha: ClusterConfig,
        public_tls: Option<ClientTlsConfig>,
    ) -> crate::Result<Self> {
        ha.members.sort_by_key(|n| n.id);
        let id = ha.node_id;
        let listen = ha.listen.unwrap_or(([127, 0, 0, 1], 7420).into());
        let tls = ha.tls()?;
        let mut members = BTreeMap::new();
        let mut channels = BTreeMap::new();
        let mut clients = BTreeMap::new();
        let mut nodes = vec![];
        for n in &ha.members {
            if n.id == 0 || members.insert(n.id, BasicNode::new(&n.raft_addr)).is_some() {
                return Err(invalid(()));
            }
            channels.insert(
                n.id,
                raft_endpoint(listen, &n.raft_addr, tls.as_ref().map(|(_, v)| v.clone()))?,
            );
            clients.insert(n.id, endpoint(&n.client_addr, public_tls.clone())?);
            nodes.push(NodeInfo {
                node_id: n.id,
                client_addr: n.client_addr.clone(),
                raft_addr: n.raft_addr.clone(),
                ..Default::default()
            })
        }
        if !(1..=128).contains(&ha.cluster_id.len())
            || !matches!(nodes.len(), 1 | 3)
            || !members.contains_key(&id)
            || !members.contains_key(&ha.bootstrap_node)
        {
            return Err(invalid(()));
        }
        let listener = tokio::net::TcpListener::bind(listen)
            .await
            .map_err(closed)?;
        let mut server = Server::builder();
        if let Some((tls, _)) = tls {
            server = server.tls_config(tls).map_err(invalid)?;
        }
        let (link, mut rx) = mpsc::unbounded_channel();
        let root = cfg.data_dir.clone();
        let receive_root = root.clone();
        let storage = cfg.storage.clone();
        let identity = postcard::to_stdvec(&(
            &ha.cluster_id,
            id,
            &ha.members,
            ha.bootstrap_node,
            &storage.budget,
        ))
        .map_err(invalid)?;
        let governor = takt_governor::Governor::new(cfg.pools.clone())?;
        let probes = Probes::new(&governor, true);
        let observer = probes.wal_observer();
        let (log, sm, mut state) = tokio::task::spawn_blocking(move || {
            let log = TaktLogStore::open_with_observer(
                LocalDisk,
                &root,
                &identity,
                storage.segment_bytes,
                Some(observer),
            )?;
            let (sm, state) = TaktStateMachine::open(&root, storage.budget, link)?;
            Ok::<_, std::io::Error>((log, sm, state))
        })
        .await
        .map_err(closed)?
        .map_err(closed)?;
        let logs = ha.snapshot_logs.unwrap_or(10000);
        let rc = openraft::Config {
            cluster_name: ha.cluster_id.clone(),
            heartbeat_interval: 60,
            election_timeout_min: 220,
            election_timeout_max: 450,
            snapshot_policy: openraft::SnapshotPolicy::LogsSinceLast(logs),
            replication_lag_threshold: logs.saturating_mul(2),
            max_in_snapshot_log_to_keep: 0,
            purge_batch_size: 1,
            install_snapshot_timeout: 60000,
            max_payload_entries: 8,
            enable_pre_vote: Some(true),
            enable_leader_restore: Some(false),
            quorum_loss_probe_interval: Some(900),
            ..Default::default()
        }
        .validate()
        .map_err(invalid)?;
        let network = network::Network {
            channels,
            cid: ha.cluster_id.clone(),
        };
        let create = Raft::new(id, Arc::new(rc), network, log, sm);
        tokio::pin!(create);
        let raft = loop {
            tokio::select! {
                r=&mut create=>break r.map_err(closed)?,
                msg=rx.recv()=>msg.ok_or(Error::Closed)?.apply(&mut state),
            }
        };
        let top = ClusterTopology {
            epoch: 0,
            cluster_id: ha.cluster_id.clone(),
            total_shards: 1,
            nodes,
            shards: vec![ShardRoute {
                shard_id: 1,
                voters: members.keys().copied().collect(),
                ..Default::default()
            }],
        };
        let cluster = Arc::new(Cluster {
            #[cfg(test)]
            read_indexes: AtomicU64::new(0),
            id,
            raft: raft.clone(),
            routes: ArcSwap::from_pointee(top),
            changes: watch::channel(0).0,
            forwarding: ha.forwarding.unwrap_or(true),
            clients,
            serving: AtomicU64::new(0),
            cancel: CancellationToken::new(),
        });
        let consensus = RaftConsensus {
            shared: cluster.clone(),
            rx,
            handle: tokio::runtime::Handle::current(),
        };
        let engine = Self::start(cfg, Some((state, consensus)), governor, probes).await?;
        let installs = Arc::new(AtomicU64::new(0));
        cluster.observe(engine.probes.clone(), installs.clone());
        let service = network::Internal {
            root: receive_root,
            raft: raft.clone(),
            cid: ha.cluster_id,
            installs,
        };
        let service = raft_internal_service_server::RaftInternalServiceServer::new(service)
            .max_decoding_message_size(network::MAX)
            .max_encoding_message_size(network::MAX);
        let cancel = cluster.cancel.clone();
        let p = engine.probes.clone();
        tokio::spawn(async move {
            if server
                .add_service(service)
                .serve_with_incoming_shutdown(
                    tokio_stream::wrappers::TcpListenerStream::new(listener),
                    cancel.cancelled(),
                )
                .await
                .is_err()
            {
                p.ready(false);
            }
        });
        if id == ha.bootstrap_node && !raft.is_initialized().await.map_err(closed)? {
            raft.initialize(members).await.map_err(closed)?;
        }
        Ok(engine)
    }
}

#[cfg(test)]
mod tests;
