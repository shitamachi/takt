//! Node startup, leadership observation and the Raft commit boundary.
mod directory;
mod incoming;
mod network;
mod pools;
mod routing;

use crate::{Config, Engine, Error, Probes, scope::Scope};
use arc_swap::ArcSwap;
use directory::Directory;
use openraft::{BasicNode, Instant as _, async_runtime::watch::WatchReceiver};
use serde::{Deserialize, Serialize};
use sha2::Digest;
use std::{
    collections::BTreeMap,
    net::SocketAddr,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use takt_core::{CommittedDelta, ShardState};
use takt_proto::v1::*;
use takt_storage::{
    LocalDisk,
    raft::{MachineEvent, Proposal, TaktLogStore, TaktStateMachine, Types},
};
use tokio::sync::{mpsc, watch};
use tokio_util::sync::CancellationToken;
use tonic::transport::{Channel, ClientTlsConfig, Endpoint, Server, ServerTlsConfig};

type Raft = openraft::Raft<Types, TaktStateMachine>;
pub(crate) type Fleet = BTreeMap<u32, Engine>;
impl Engine {
    pub(crate) fn shard(&self) -> u32 {
        self.cluster.as_ref().map_or(1, |c| c.shard)
    }

    pub(crate) fn total(&self) -> u32 {
        self.cluster.as_ref().map_or(1, |c| c.dir.total)
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct Member {
    #[serde(default)]
    pub zone: String,
    pub id: u64,
    pub client_addr: String,
    pub raft_addr: String,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct ClusterConfig {
    pub total_shards: Option<u32>,
    #[serde(default)]
    pub join_only: bool,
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
    shard: u32,
    dir: Arc<Directory>,
    #[cfg(test)]
    read_indexes: AtomicU64,
    id: u64,
    raft: Raft,
    routes: ArcSwap<ClusterTopology>,
    changes: watch::Sender<u64>,
    forwarding: bool,
    clients: BTreeMap<u64, Channel>,
    serving: AtomicU64,
    scope: Scope,
    releases: Arc<tokio::sync::Semaphore>,
}

pub struct RaftConsensus {
    pub(crate) shared: Arc<Cluster>,
    pub(crate) rx: mpsc::UnboundedReceiver<MachineEvent>,
    reservations: std::collections::HashMap<takt_governor::LeaseKey, Vec<pools::Peer>>,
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

impl Member {
    /// Declare the public and internal endpoints for one voter.
    pub fn new(id: u64, client_addr: impl Into<String>, raft_addr: impl Into<String>) -> Self {
        Self {
            id,
            client_addr: client_addr.into(),
            raft_addr: raft_addr.into(),
            zone: String::new(),
        }
    }
}

impl std::fmt::Debug for Member {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Member")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for ClusterConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClusterConfig")
            .field("node_id", &self.node_id)
            .field("members", &self.members)
            .field("total_shards", &self.total_shards)
            .field("join_only", &self.join_only)
            .finish_non_exhaustive()
    }
}

impl ClusterConfig {
    /// Start with one data shard. Configure listen and TLS before opening the node.
    pub fn new(
        cluster_id: impl Into<String>,
        node_id: u64,
        bootstrap_node: u64,
        members: Vec<Member>,
    ) -> Self {
        Self {
            node_id,
            cluster_id: cluster_id.into(),
            members,
            bootstrap_node,
            total_shards: None,
            join_only: false,
            listen: None,
            forwarding: None,
            snapshot_logs: None,
            tls_cert: None,
            tls_key: None,
            tls_ca: None,
        }
    }

    async fn tls(&self) -> crate::Result<Option<(ServerTlsConfig, ClientTlsConfig)>> {
        use tonic::transport::{Certificate, Identity};
        match (&self.tls_cert, &self.tls_key, &self.tls_ca) {
            (Some(cert), Some(key), Some(ca)) => {
                let identity = Identity::from_pem(
                    tokio::fs::read(cert).await.map_err(invalid)?,
                    tokio::fs::read(key).await.map_err(invalid)?,
                );
                let ca = Certificate::from_pem(tokio::fs::read(ca).await.map_err(invalid)?);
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
    pub(crate) fn metrics(
        &self,
    ) -> openraft::alias::WatchReceiverOf<Types, openraft::RaftMetrics<Types>> {
        self.raft.metrics()
    }

    // A silent partition can expire the lease without a metrics change.
    pub(crate) fn quorum_deadline(&self) -> Option<tokio::time::Instant> {
        if self.clients.len() == 1 || self.serving.load(Ordering::Acquire) == 0 {
            return None;
        }
        let metrics = self.raft.metrics();
        let watched = metrics.borrow_watched();
        let elapsed = watched.last_quorum_acked.as_ref()?.elapsed();
        Some(tokio::time::Instant::now() + Duration::from_millis(500).saturating_sub(elapsed))
    }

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

    pub(crate) async fn shutdown(&self) -> crate::Result<()> {
        self.raft.try_shutdown().await.map_err(closed)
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
                        shard_id: self.shard,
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
        let cluster = self.clone();
        self.scope.background(async move {
            let mut rx = cluster.raft.metrics();
            loop {
                {
                    let m = rx.borrow_and_update();
                    if m.running_state.is_err() {
                        // During an intentional stop the actor still needs to
                        // acknowledge shutdown after Raft has closed its log.
                        if !cluster.scope.cancel.is_cancelled() {
                            p.ready(false);
                        }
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
                            tracing::info!(
                                node = cluster.id,
                                shard = cluster.shard,
                                term = m.current_term,
                                leader,
                                "Raft leader changed"
                            );
                            cluster.routes.store(route);
                            cluster.changes.send_replace(epoch);
                        }
                    }
                    p.raft(&m, installs.load(Ordering::Acquire));
                }
                if rx.changed().await.is_err() {
                    break;
                }
            }
        });
    }
}

impl RaftConsensus {
    /// While awaiting quorum the same owner must process the apply that
    /// resolves client_write. No other mailbox command can interleave.
    pub(crate) async fn commit(
        &mut self,
        state: &mut ShardState,
        delta: CommittedDelta,
    ) -> crate::Result<()> {
        let term = delta.term();
        let mut metrics = self.shared.metrics();
        let write = self.shared.raft.client_write(Proposal(Arc::new(delta)));
        tokio::pin!(write);
        loop {
            if self.shared.term() != Some(term) {
                return Err(Error::Closed);
            }
            tokio::select! {
                result = &mut write => {
                    let reply = result.map_err(closed)?;
                    return (reply.data && self.shared.term() == Some(term))
                        .then_some(()).ok_or(Error::Closed);
                }
                changed = metrics.changed() => changed.map_err(closed)?,
                _ = self.shared.scope.cancel.cancelled() => return Err(Error::Closed),
                event = self.rx.recv() => event.ok_or(Error::Closed)?.apply(state),
            }
        }
    }
}

impl Engine {
    /// Start all replicas atomically from the caller's perspective.
    pub async fn open_ha(
        cfg: Config,
        ha: ClusterConfig,
        public_tls: Option<ClientTlsConfig>,
    ) -> crate::Result<Self> {
        let scope = Scope::default();
        let guard = scope.cancel.clone().drop_guard();
        match Self::build_ha(cfg, ha, public_tls, &scope).await {
            Ok(mut engine) => {
                engine.owner = Some(Arc::new(guard));
                Ok(engine)
            }
            Err(error) => {
                let _ = scope.shutdown().await;
                Err(error)
            }
        }
    }

    async fn build_ha(
        cfg: Config,
        mut ha: ClusterConfig,
        public_tls: Option<ClientTlsConfig>,
        scope: &Scope,
    ) -> crate::Result<Self> {
        ha.members.sort_by_key(|n| n.id);
        let id = ha.node_id;
        let listen = ha.listen.unwrap_or(([127, 0, 0, 1], 7420).into());
        let tls = ha.tls().await?;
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
                zone: n.zone.clone(),
                client_addr: n.client_addr.clone(),
                raft_addr: n.raft_addr.clone(),
                ..Default::default()
            })
        }
        let total = ha.total_shards.unwrap_or(1);
        if !(1..=128).contains(&total)
            || !(1..=128).contains(&ha.cluster_id.len())
            || !(if total == 1 {
                matches!(nodes.len(), 1 | 3) && !ha.join_only
            } else {
                (3..=15).contains(&nodes.len())
            })
            || !members.contains_key(&id)
            || !members.contains_key(&ha.bootstrap_node)
        {
            return Err(invalid(()));
        }
        // Preserve the public topology ID. Raft peers must additionally agree
        // on all implicit symbol IDs before they can vote or replicate a log.
        let admission = &cfg.storage.admission;
        let budget = admission
            .compile(cfg.storage.budget.clone())
            .map_err(invalid)?;
        let raft_id = if admission.0.is_empty() {
            ha.cluster_id.clone()
        } else {
            let identity = admission
                .identity((budget.capacity as u64).to_le_bytes().to_vec())
                .map_err(invalid)?;
            // Longer than the maximum legacy cluster ID, so a legacy voter
            // can never join this protocol by choosing a colliding name.
            format!(
                "admission-v1:{:x}{:x}",
                sha2::Sha256::digest(&ha.cluster_id),
                sha2::Sha256::digest(identity)
            )
        };
        let listener = tokio::net::TcpListener::bind(listen)
            .await
            .map_err(closed)?;
        let mut server = Server::builder();
        let peer_tls = tls.as_ref().map(|(_, v)| v.clone());
        if let Some((tls, _)) = tls {
            server = server.tls_config(tls).map_err(invalid)?;
        }
        let root_dir = cfg.data_dir.clone();
        let (governor, expiry) = takt_governor::Governor::supervised(cfg.pools.clone())?;
        scope.background(expiry);
        let first = u32::from(total == 1);
        let dir = Arc::new(Directory::new(
            &ha,
            nodes.clone(),
            channels.clone(),
            peer_tls.clone(),
            listen,
            public_tls,
            cfg.pools.clone(),
        ));
        let mut groups = Fleet::new();
        let mut replicas = BTreeMap::new();
        let mut initializers = Vec::new();
        let base = ha
            .members
            .iter()
            .position(|n| n.id == ha.bootstrap_node)
            .ok_or(Error::Closed)?;
        let mut commits = if total > 1 {
            let root = root_dir.clone();
            Some(
                tokio::task::spawn_blocking(move || {
                    takt_storage::raft::CommitLog::open(LocalDisk, &root)
                })
                .await
                .map_err(closed)?
                .map_err(closed)?,
            )
        } else {
            None
        };
        if let Some(worker) = commits
            .as_mut()
            .and_then(takt_storage::raft::CommitLog::take_worker)
        {
            scope.supervise(worker);
        }
        for shard in first..=total {
            let commits = commits.clone();
            let sid = takt_core::ShardId(shard);
            let (link, mut rx) = mpsc::unbounded_channel();
            let root = root_dir.clone();
            let storage = cfg.storage.clone();
            let budget = budget.clone();
            let member_refs = ha
                .members
                .iter()
                .map(|m| (m.id, m.client_addr.as_str(), m.raft_addr.as_str()))
                .collect::<Vec<_>>();
            let identity = takt_storage::raft::ha_identity(
                &ha.cluster_id,
                id,
                total,
                shard,
                ha.bootstrap_node,
                &member_refs,
                &budget,
            )
            .map_err(invalid)?;
            let identity = admission.identity(identity).map_err(invalid)?;
            let probes = if total == 1 {
                Probes::new(&governor, true)
            } else {
                Probes::group(&governor, shard)
            };
            probes.configure(storage.max_wal_bytes);
            let observer = probes.wal_observer();
            let supervisor = scope.clone();
            let (log, mut sm, mut state) = tokio::task::spawn_blocking(move || {
                let mut log = TaktLogStore::open_shard(
                    LocalDisk,
                    &root,
                    &identity,
                    storage.segment_bytes,
                    Some(observer),
                    sid,
                    commits,
                )?;
                if let Some(worker) = log.take_worker() {
                    supervisor.supervise(worker);
                }
                let (sm, state) = TaktStateMachine::open_replica(&log, budget, link)?;
                let state = storage
                    .admission
                    .prepare(state)
                    .map_err(std::io::Error::other)?;
                Ok::<_, std::io::Error>((log, sm, state))
            })
            .await
            .map_err(closed)?
            .map_err(closed)?;
            let metrics = probes.clone();
            sm.observe_snapshots(move |result| {
                metrics.snapshot_running(result.is_none());
                if let Some((duration, ok)) = result {
                    metrics.snapshot("total", duration);
                    if !ok {
                        tracing::error!(shard, "Raft snapshot failed");
                        metrics.snapshot_error();
                    }
                }
            });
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
                channels: channels.clone(),
                shard,
                listen,
                tls: peer_tls.clone(),
                cid: raft_id.clone(),
            };
            let create = Raft::new(id, Arc::new(rc), network, log, sm);
            tokio::pin!(create);
            let raft = loop {
                tokio::select! {
                    result = &mut create => break result.map_err(closed)?,
                    event = rx.recv() => event.ok_or(Error::Closed)?.apply(&mut state),
                }
            };
            let top = ClusterTopology {
                epoch: 0,
                cluster_id: ha.cluster_id.clone(),
                total_shards: total,
                pool_owners: Default::default(),
                nodes: nodes.clone(),
                shards: vec![ShardRoute {
                    shard_id: shard,
                    voters: members.keys().copied().collect(),
                    ..Default::default()
                }],
            };
            let cluster = Arc::new(Cluster {
                #[cfg(test)]
                read_indexes: AtomicU64::new(0),
                id,
                shard,
                dir: dir.clone(),
                raft: raft.clone(),
                routes: ArcSwap::from_pointee(top),
                changes: watch::channel(0).0,
                forwarding: ha.forwarding.unwrap_or(true),
                clients: clients.clone(),
                serving: AtomicU64::new(0),
                scope: scope.clone(),
                releases: Arc::new(tokio::sync::Semaphore::new(128)),
            });
            let consensus = RaftConsensus {
                reservations: Default::default(),
                shared: cluster.clone(),
                rx,
            };
            let engine = Self::start(
                cfg.clone(),
                Some((state, consensus)),
                governor.clone(),
                probes,
                scope.clone(),
            )
            .await?;
            let installs = Arc::new(AtomicU64::new(0));
            cluster.observe(engine.probes.clone(), installs.clone());
            replicas.insert(
                shard,
                network::Replica {
                    raft: raft.clone(),
                    installs,
                },
            );
            groups.insert(shard, engine);
            let primary = ha
                .members
                .get((base + shard.saturating_sub(1) as usize) % ha.members.len())
                .ok_or(Error::Closed)?;
            if !ha.join_only && id == primary.id && !raft.is_initialized().await.map_err(closed)? {
                initializers.push(raft);
            }
        }
        let mut engine = groups.get(&1).ok_or(Error::Closed)?.clone();

        let groups = Arc::new(groups);
        let service = network::Internal {
            groups: groups.clone(),
            root: root_dir,
            replicas: Arc::new(replicas),
            cid: ha.cluster_id,
            raft_id,
            governor,
            dir: dir.clone(),
        };
        let service = raft_internal_service_server::RaftInternalServiceServer::new(service)
            .max_decoding_message_size(network::MAX)
            .max_encoding_message_size(network::MAX);
        let supervisor = scope.clone();
        // Tonic runs accepted HTTP/2 connections in separate tasks. Dropping
        // the listener alone leaves peers talking to the previous replica.
        scope.tasks.spawn(async move {
            use futures_util::TryStreamExt;
            let cutoff = CancellationToken::new();
            let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener)
                .map_ok(|tcp| incoming::PeerIo::new(tcp, &cutoff));
            let serving = server
                .add_service(service)
                .serve_with_incoming_shutdown(incoming, supervisor.cancel.cancelled());
            tokio::pin!(serving);
            let result = tokio::select! {
                result = &mut serving => result,
                () = async {
                    supervisor.cancel.cancelled().await;
                    tokio::time::sleep(Duration::from_secs(1)).await;
                } => {
                    cutoff.cancel();
                    serving.await
                }
            };
            if result.is_err() {
                supervisor.fail();
            }
        });
        for raft in initializers {
            raft.initialize(members.clone()).await.map_err(closed)?;
        }
        if total > 1 {
            let membership = dir.clone();
            engine.probes = Probes::aggregate(
                move || {
                    let t = membership.top.load();
                    t.epoch > 0
                        && t.nodes
                            .iter()
                            .any(|n| n.node_id == membership.id && !n.draining && !n.unavailable)
                },
                &engine.governor,
                groups.values().map(|g| g.probes.clone()).collect(),
                scope,
                dir.changes.subscribe(),
            );
            dir.start(groups.clone(), scope);
            engine.fleet = Some(groups);
        }
        Ok(engine)
    }
}

#[cfg(test)]
mod tests;
