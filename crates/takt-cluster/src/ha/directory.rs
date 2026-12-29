use super::*;
use prost::Message;
use raft_internal_service_client::RaftInternalServiceClient as Peer;
use std::collections::BTreeSet;
use takt_governor::ResourcePoolPolicy;
use tonic::Status;

pub(super) struct Directory {
    pub id: u64,
    pub total: u32,
    pub top: ArcSwap<ClusterTopology>,
    pub changes: watch::Sender<u64>,
    pub policies: BTreeMap<String, ResourcePoolPolicy>,
    pub charge_pools: Vec<String>,
    channels: BTreeMap<u64, Channel>,
    listen: SocketAddr,
    tls: Option<ClientTlsConfig>,
    pub public_tls: Option<ClientTlsConfig>,
    serial: tokio::sync::Mutex<()>,
}

// Validate every resulting membership before issuing the first edit.
// Count missing descriptors as unavailable and never count learners.
fn check_removal(t: &ClusterTopology, id: u64) -> Result<(), Status> {
    for route in &t.shards {
        let mut remaining = 0;
        let mut healthy = 0;
        for &voter in &route.voters {
            if voter == id {
                continue;
            }
            remaining += 1;
            if t.nodes.iter().any(|n| n.node_id == voter && !n.unavailable) {
                healthy += 1;
            }
        }
        if healthy <= remaining / 2 {
            return Err(Status::failed_precondition(
                "removal would lose voter quorum",
            ));
        }
    }
    Ok(())
}

fn unavailable<T>(_: T) -> Status {
    Status::unavailable("metadata unavailable")
}

fn bad() -> Status {
    Status::invalid_argument("invalid membership change")
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) enum Edit {
    Join(u64, String, bool),
    Remove(u64),
}

pub(super) async fn edit(raft: &Raft, edit: Edit) -> Result<(), Status> {
    use openraft::ChangeMembers;
    // Discovery can see a new leader before it has committed its blank.
    // OpenRaft rejects membership changes until then. Wait on that term's
    // applied prefix, never replay an edit after an ambiguous RPC failure.
    let mut metrics = raft.metrics();
    let term = metrics.borrow_watched().current_term;
    let voters = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            {
                let current = metrics.borrow_and_update();
                if current.current_term != term || !current.state.is_leader() {
                    return Err(unavailable(()));
                }
                if current
                    .last_applied
                    .is_some_and(|id| id.leader_id.term == term)
                {
                    return Ok(current
                        .membership_config
                        .voter_ids()
                        .collect::<BTreeSet<_>>());
                }
            }
            metrics.changed().await.map_err(unavailable)?;
        }
    })
    .await
    .map_err(unavailable)??;
    match edit {
        Edit::Join(id, addr, voter) => {
            if !voters.contains(&id) {
                raft.add_learner(id, BasicNode::new(addr), true)
                    .await
                    .map_err(unavailable)?;
                if voter {
                    raft.change_membership(ChangeMembers::AddVoterIds(BTreeSet::from([id])), true)
                        .await
                        .map_err(unavailable)?;
                }
            }
        }
        Edit::Remove(id) => {
            if voters.contains(&id) {
                if voters.len() <= 1 {
                    return Err(bad());
                }
                raft.change_membership(ChangeMembers::RemoveVoters(BTreeSet::from([id])), false)
                    .await
                    .map_err(unavailable)?;
            } else {
                raft.change_membership(ChangeMembers::RemoveNodes(BTreeSet::from([id])), false)
                    .await
                    .map_err(unavailable)?;
            }
        }
    }
    Ok(())
}

pub(super) enum Admin {
    Add(AddNodeRequest),
    Remove(u64),
    Drain(u64),
}

impl Directory {
    pub fn new(
        ha: &ClusterConfig,
        nodes: Vec<NodeInfo>,
        channels: BTreeMap<u64, Channel>,
        tls: Option<ClientTlsConfig>,
        listen: SocketAddr,
        public_tls: Option<ClientTlsConfig>,
        policies: BTreeMap<String, ResourcePoolPolicy>,
    ) -> Self {
        let total = ha.total_shards.unwrap_or(1);
        let shards = (0..=total)
            .map(|shard_id| ShardRoute {
                shard_id,
                voters: channels.keys().copied().collect(),
                ..Default::default()
            })
            .collect();
        Self {
            id: ha.node_id,
            total,
            top: ArcSwap::from_pointee(ClusterTopology {
                cluster_id: ha.cluster_id.clone(),
                total_shards: total,
                nodes,
                shards,
                ..Default::default()
            }),
            changes: watch::channel(0).0,
            channels,
            tls,
            listen,
            public_tls,
            charge_pools: policies
                .iter()
                .filter(|(_, p)| p.acquire_on_charge)
                .map(|(k, _)| k.clone())
                .collect(),
            policies,
            serial: Default::default(),
        }
    }

    pub fn peer(&self, node: &NodeInfo) -> Result<Peer<Channel>, Status> {
        let channel = if let Some(c) = self.channels.get(&node.node_id) {
            c.clone()
        } else {
            raft_endpoint(self.listen, &node.raft_addr, self.tls.clone()).map_err(|_| bad())?
        };
        Ok(Peer::new(channel))
    }

    fn publish(&self, top: ClusterTopology) {
        let epoch = top.epoch;
        if epoch > self.top.load().epoch {
            self.top.store(Arc::new(top));
            self.changes.send_replace(epoch);
        }
    }

    async fn applied(&self, meta: &Engine) -> Result<(), Status> {
        if let Some(bytes) = meta.call(|a| Ok(a.port.state.topology().cloned())).await?
            && let Ok(t) = ClusterTopology::decode(bytes)
        {
            self.publish(t);
        }
        Ok(())
    }

    async fn store(
        &self,
        meta: &Engine,
        mut t: ClusterTopology,
    ) -> Result<ClusterTopology, Status> {
        let epoch = t.epoch;
        t.epoch = epoch.checked_add(1).ok_or_else(bad)?;
        let bytes = t.encode_to_vec();
        meta.mutate(move |a| {
            Box::pin(async move {
                let current = a
                    .port
                    .state
                    .topology()
                    .and_then(|b| ClusterTopology::decode(b.clone()).ok())
                    .map_or(0, |t| t.epoch);
                if current != epoch {
                    return Err(Error::Closed);
                }
                a.port
                    .transact(|tx| Ok(tx.set_topology(bytes.into())?))
                    .await?;
                Ok(())
            })
        })
        .await?;
        self.publish(t.clone());
        Ok(t)
    }

    async fn probe(&self, t: &mut ClusterTopology) {
        let cid = &t.cluster_id;
        futures_util::future::join_all(t.nodes.iter_mut().map(|n| async move {
            n.unavailable = n.node_id != self.id
                && !matches!(
                    tokio::time::timeout(Duration::from_millis(300), async {
                        self.peer(n)?.health(network::encode(cid, 0, &())?).await
                    })
                    .await,
                    Ok(Ok(_))
                );
        }))
        .await;
    }

    fn place(&self, t: &mut ClusterTopology) {
        t.pool_owners = self
            .policies
            .iter()
            .filter_map(|(name, p)| {
                let ids = t
                    .nodes
                    .iter()
                    .filter(|n| !n.draining && !n.unavailable)
                    .map(|n| n.node_id);
                takt_governor::owner(name, p, ids).map(|id| (name.clone(), id))
            })
            .collect();
    }

    // The metadata leader publishes a single authoritative placement. Local
    // failure detectors never independently redirect outstanding permits.
    async fn tick(&self, groups: &Fleet, probe: bool) -> Result<(), Status> {
        let _serial = self.serial.lock().await;
        let meta = groups.get(&0).ok_or_else(bad)?;
        self.applied(meta).await?;
        let current = self.top.load_full();
        if current
            .nodes
            .iter()
            .any(|n| n.node_id == self.id && n.draining)
        {
            for g in groups.values() {
                if let Some(c) = &g.cluster
                    && c.serving()
                    && let Some(node) = current.nodes.iter().find(|n| {
                        !n.draining
                            && !n.unavailable
                            && current
                                .shards
                                .iter()
                                .any(|r| r.shard_id == c.shard && r.voters.contains(&n.node_id))
                    })
                {
                    let _ = c.raft.trigger().transfer_leader(node.node_id).await;
                }
            }
        }
        if !meta.cluster.as_ref().is_some_and(|c| c.serving()) {
            return Ok(());
        }
        let mut t = (*current).clone();
        for route in &mut t.shards {
            let c = groups
                .get(&route.shard_id)
                .and_then(|e| e.cluster.as_ref())
                .ok_or_else(bad)?;
            let rx = c.raft.metrics();
            let m = rx.borrow_watched();
            if m.current_term >= route.term {
                route.term = m.current_term;
                route.leader_node_id = m.current_leader.unwrap_or_default();
            }
            let voters = m.membership_config.voter_ids().collect::<Vec<_>>();
            if !voters.is_empty() {
                route.learners = m
                    .membership_config
                    .nodes()
                    .filter_map(|(id, _)| (!voters.contains(id)).then_some(*id))
                    .collect();
                route.voters = voters;
            }
        }
        if probe {
            self.probe(&mut t).await;
        }
        self.place(&mut t);
        if t != *current || t.epoch == 0 {
            self.store(meta, t).await?;
        }
        Ok(())
    }

    pub fn start(self: &Arc<Self>, groups: Arc<Fleet>, scope: &Scope) {
        let this = self.clone();
        scope.background(async move {
            let mut count = 0u8;
            loop {
                tokio::time::sleep(Duration::from_millis(80)).await;
                let _ = this.tick(&groups, count == 0).await;
                count = (count + 1) % 10;
            }
        });
    }

    pub async fn change(&self, groups: &Fleet, op: Admin) -> Result<ClusterTopology, Status> {
        let _serial = self.serial.lock().await;
        let meta = groups.get(&0).ok_or_else(bad)?;
        let c = meta.cluster.as_ref().ok_or_else(bad)?;
        if !c.serving() {
            return Err(c.redirect());
        }
        c.read_index().await?;
        self.applied(meta).await?;
        let mut t = (*self.top.load_full()).clone();
        let edit = match op {
            Admin::Drain(id) => {
                if !t.shards.iter().all(|route| {
                    t.nodes.iter().any(|n| {
                        n.node_id != id
                            && !n.draining
                            && !n.unavailable
                            && route.voters.contains(&n.node_id)
                    })
                }) {
                    return Err(bad());
                }
                t.nodes
                    .iter_mut()
                    .find(|n| n.node_id == id)
                    .ok_or_else(bad)?
                    .draining = true;
                self.place(&mut t);
                return self.store(meta, t).await;
            }
            Admin::Add(r) => {
                let n = r.node.ok_or_else(bad)?;
                if n.node_id == 0
                    || n.draining
                    || n.unavailable
                    || t.nodes
                        .iter()
                        .any(|other| other.node_id == n.node_id && other != &n)
                {
                    return Err(bad());
                }
                endpoint(&n.client_addr, self.public_tls.clone()).map_err(|_| bad())?;
                let response = tokio::time::timeout(
                    Duration::from_secs(2),
                    self.peer(&n)?
                        .health(network::encode(&t.cluster_id, 0, &())?),
                )
                .await
                .map_err(unavailable)??
                .into_inner();
                if postcard::from_bytes::<u64>(&response.message).ok() != Some(n.node_id) {
                    return Err(bad());
                }
                if !t.nodes.contains(&n) {
                    t.nodes.push(n.clone());
                    t.nodes.sort_by_key(|n| n.node_id);
                }
                Edit::Join(n.node_id, n.raft_addr, r.as_voter)
            }
            Admin::Remove(id) => {
                if !t.nodes.iter().any(|n| n.node_id == id && n.draining)
                    || t.shards.iter().any(|s| s.leader_node_id == id)
                {
                    return Err(bad());
                }
                check_removal(&t, id)?;
                // Close the gap between the periodic health check and removal.
                self.probe(&mut t).await;
                check_removal(&t, id)?;
                t.nodes.retain(|n| n.node_id != id);
                Edit::Remove(id)
            }
        };
        // Reconfigure metadata last. Each group independently commits the
        // OpenRaft membership change. Retries can resume partially applied edits.
        for route in t.shards.iter_mut().rev() {
            let leader = t
                .nodes
                .iter()
                .find(|n| n.node_id == route.leader_node_id)
                .ok_or_else(|| unavailable(()))?;
            let frame = network::encode(&t.cluster_id, route.shard_id, &edit)?;
            tokio::time::timeout(
                Duration::from_secs(12),
                self.peer(leader)?.reconfigure(frame),
            )
            .await
            .map_err(unavailable)??;
            match &edit {
                Edit::Join(id, _, true) => {
                    route.learners.retain(|i| i != id);
                    if !route.voters.contains(id) {
                        route.voters.push(*id);
                        route.voters.sort_unstable();
                    }
                }
                Edit::Join(id, _, false) => {
                    if !route.learners.contains(id) && !route.voters.contains(id) {
                        route.learners.push(*id);
                        route.learners.sort_unstable();
                    }
                }
                Edit::Remove(id) => {
                    route.learners.retain(|i| i != id);
                    route.voters.retain(|i| i != id);
                }
            }
        }
        self.place(&mut t);
        self.store(meta, t).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn removal_requires_majority_on_every_resulting_group() {
        let route = |shard_id, voters| ShardRoute {
            shard_id,
            voters,
            ..Default::default()
        };
        let mut t = ClusterTopology {
            nodes: (1..=4)
                .map(|node_id| NodeInfo {
                    node_id,
                    draining: node_id == 2,
                    unavailable: node_id == 3,
                    ..Default::default()
                })
                .collect(),
            shards: vec![route(0, vec![1, 2, 4]), route(1, vec![1, 2, 3])],
            ..Default::default()
        };
        // Voter 4 is healthy but cannot contribute to shard 1's quorum.
        assert!(check_removal(&t, 2).is_err());
        assert!(check_removal(&t, 3).is_ok());
        t.shards.reverse();
        assert!(check_removal(&t, 2).is_err());
        for n in &mut t.nodes {
            n.unavailable = false;
        }
        assert!(check_removal(&t, 2).is_ok());
        t.shards.push(route(2, vec![2]));
        assert!(check_removal(&t, 2).is_err());
    }
}
