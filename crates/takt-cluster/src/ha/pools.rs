use super::*;
use takt_core::ResourceDemand;
use takt_governor::ResourcePoolPolicy;
pub(super) type Peer = raft_internal_service_client::RaftInternalServiceClient<Channel>;
use takt_governor::{Governor, LeaseKey};
use tokio::time::Instant;
use tonic::Status;

#[derive(Serialize, Deserialize)]
pub(super) struct Reserve {
    id: u64,
    token: takt_core::FencingToken,
    deadline: u64,
    resources: Vec<takt_core::ResourceDemand>,
}
impl Directory {
    pub(super) async fn reserve(&self, g: &Governor, shard: u32, r: Reserve) -> Result<(), Status> {
        if shard == 0 || shard > self.total || r.token.shard.0 != shard || self.total == 1 {
            return Err(crate::cross_shard());
        }
        let key = LeaseKey {
            id: r.id,
            token: r.token,
        };
        let ms = r.deadline.saturating_sub(crate::runtime::now().0);
        if ms == 0 || ms > 3_610_000 {
            return Err(Status::failed_precondition("expired lease"));
        }
        let deadline = Instant::now() + Duration::from_millis(ms);
        if r.resources
            .iter()
            .any(|d| self.top.load().pool_owners.get(&d.resource) != Some(&self.id))
        {
            return Err(Status::unavailable("owner changed"));
        }
        if let Some(w) = g
            .reserve(key, deadline, &r.resources)
            .map_err(Error::from)?
        {
            // Avoid holding a shard turn while another completion frees units.
            return Err(Error::from(w.reason).into());
        }
        Ok(())
    }
}
impl Cluster {
    pub(crate) fn owner<'a>(
        &self,
        shard: u32,
        pools: impl Iterator<Item = &'a str>,
    ) -> Result<(), Status> {
        if shard == 0 || shard > self.dir.total {
            return Err(crate::cross_shard());
        }
        if self.dir.total == 1 {
            return Ok(());
        }
        if let Some(id) = self.batch_owner(pools)?
            && self.id != id
        {
            return Err(self.redirect_to(shard, id, &self.dir.top.load()));
        }
        Ok(())
    }
    pub(crate) fn batch_owner<'a>(
        &self,
        pools: impl Iterator<Item = &'a str>,
    ) -> Result<Option<u64>, Status> {
        let t = self.dir.top.load();
        batch_owner(&self.dir.policies, &t, pools)
    }
}
fn batch_owner<'a>(
    policies: &BTreeMap<String, ResourcePoolPolicy>,
    t: &ClusterTopology,
    pools: impl Iterator<Item = &'a str>,
) -> Result<Option<u64>, Status> {
    let mut first: Option<(u64, &str, bool)> = None;
    for name in pools {
        let policy = policies
            .get(name)
            .ok_or_else(|| Status::invalid_argument("unknown pool"))?;
        let id = *t
            .pool_owners
            .get(name)
            .ok_or_else(|| Status::unavailable("owner unavailable"))?;
        let group = policy.affinity_key(name);
        // The implicit key of an ungrouped pool can also equal another
        // pool's explicit group. Neither case establishes shared affinity.
        let explicit = !policy.affinity_group.is_empty();
        if let Some((owner, affinity, shared)) = first {
            if owner != id || affinity != group || !explicit || !shared {
                return Err(Status::invalid_argument("cross-owner batch rejected"));
            }
        } else {
            first = Some((id, group, explicit));
        }
    }
    Ok(first.map(|(id, _, _)| id))
}

pub(crate) struct Reservations {
    pub local: Vec<ResourceDemand>,
    peers: Vec<(Peer, Vec<ResourceDemand>)>,
}
fn targets(
    t: &ClusterTopology,
    local: u64,
    charge: &[String],
    demands: &[ResourceDemand],
) -> crate::Result<BTreeMap<u64, Vec<ResourceDemand>>> {
    let mut out = BTreeMap::new();
    let owner = |pool: &str| t.pool_owners.get(pool).copied().ok_or(Error::Closed);
    for pool in charge {
        let id = owner(pool)?;
        if id != local {
            out.entry(id).or_insert_with(Vec::new);
        }
    }
    for demand in demands {
        let id = owner(&demand.resource)?;
        if id != local {
            out.entry(id).or_default().push(demand.clone());
        }
    }
    Ok(out)
}

impl RaftConsensus {
    pub(crate) fn reservations(
        &self,
        ds: &[ResourceDemand],
    ) -> crate::Result<Option<Reservations>> {
        let dir = &self.shared.dir;
        if dir.total == 1 || (dir.charge_pools.is_empty() && ds.is_empty()) {
            return Ok(None);
        }
        let t = dir.top.load();
        let remote = targets(&t, dir.id, &dir.charge_pools, ds)?;
        if remote.is_empty() {
            return Ok(None);
        }
        let mut peers = Vec::with_capacity(remote.len());
        for (id, resources) in remote {
            let n = t
                .nodes
                .iter()
                .find(|n| n.node_id == id)
                .ok_or(Error::Closed)?;
            peers.push((dir.peer(n).map_err(closed)?, resources));
        }
        let local = ds
            .iter()
            .filter(|d| t.pool_owners.get(&d.resource) == Some(&dir.id))
            .cloned()
            .collect();
        Ok(Some(Reservations { local, peers }))
    }
    pub(crate) fn release_peers(&mut self, key: LeaseKey) {
        let Some(peers) = self.reservations.remove(&key) else {
            return;
        };
        let top = self.shared.dir.top.load();
        for mut peer in peers {
            if let Ok(frame) =
                network::encode(&top.cluster_id, key.token.shard.0, &(key.id, key.token))
            {
                // Bound best-effort closes under disconnect storms. Expiry
                // at the remote owner is authoritative if the queue is full.
                let Ok(permit) = self.shared.releases.clone().try_acquire_owned() else {
                    break;
                };
                self.shared.scope.background(async move {
                    let _permit = permit;
                    let _ =
                        tokio::time::timeout(Duration::from_secs(1), peer.close_lease(frame)).await;
                });
            }
        }
    }
    // Release uses exactly the peers that received Reserve even after a
    // placement change. No state or topology borrow crosses the wait.
    pub(crate) async fn prepare(
        &mut self,
        state: &mut ShardState,
        key: LeaseKey,
        deadline: u64,
        plan: Reservations,
    ) -> bool {
        let mut jobs = Vec::with_capacity(plan.peers.len());
        let mut peers = Vec::with_capacity(plan.peers.len());
        let cid = &self.shared.dir.top.load_full().cluster_id;
        for (mut peer, resources) in plan.peers {
            let req = Reserve {
                id: key.id,
                token: key.token,
                deadline,
                resources,
            };
            let Ok(frame) = network::encode(cid, self.shared.shard, &req) else {
                return false;
            };
            peers.push(peer.clone());
            jobs.push(async move {
                matches!(
                    tokio::time::timeout(Duration::from_millis(500), peer.reserve(frame)).await,
                    Ok(Ok(_))
                )
            });
        }
        self.reservations.insert(key, peers);
        let result = async move {
            futures_util::future::join_all(jobs)
                .await
                .into_iter()
                .all(|ok| ok)
        };
        wait_for_reservations(state, &mut self.rx, &self.shared.scope.cancel, result).await
            && self.shared.term() == Some(key.token.term)
            && crate::runtime::now().0 < deadline
    }
}

async fn wait_for_reservations(
    state: &mut ShardState,
    rx: &mut mpsc::UnboundedReceiver<MachineEvent>,
    cancel: &CancellationToken,
    result: impl Future<Output = bool>,
) -> bool {
    let base = (state.term(), state.index());
    tokio::pin!(result);
    loop {
        tokio::select! {
            accepted = &mut result => return accepted && (state.term(), state.index()) == base,
            _ = cancel.cancelled() => return false,
            event = rx.recv() => match event {
                Some(event) => event.apply(state),
                None => return false,
            },
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn co_location_requires_explicit_shared_affinity() {
        let mut policies = BTreeMap::new();
        let mut t = ClusterTopology::default();
        for (name, group) in [("one", ""), ("two", ""), ("a", "one"), ("b", "one")] {
            policies.insert(
                name.into(),
                ResourcePoolPolicy {
                    affinity_group: group.into(),
                    ..Default::default()
                },
            );
            t.pool_owners.insert(name.into(), 2);
        }
        for pair in [["one", "two"], ["one", "a"], ["b", "one"]] {
            assert_eq!(
                batch_owner(&policies, &t, pair.into_iter())
                    .unwrap_err()
                    .code(),
                tonic::Code::InvalidArgument
            );
        }
        assert_eq!(
            batch_owner(&policies, &t, ["a", "b"].into_iter()).unwrap(),
            Some(2)
        );
        assert_eq!(
            batch_owner(&policies, &t, ["one"].into_iter()).unwrap(),
            Some(2)
        );
    }

    #[test]
    fn only_declared_and_charge_owners_receive_reservations() {
        let mut t = ClusterTopology::default();
        for (pool, id) in [
            ("here", 1),
            ("charge", 2),
            ("also", 2),
            ("declared", 3),
            ("unused", 4),
        ] {
            t.pool_owners.insert(pool.into(), id);
        }
        let demand = ResourceDemand {
            resource: "declared".into(),
            units: 1,
            tokens: 0,
            release_early: false,
        };
        assert!(targets(&t, 1, &["here".into()], &[]).unwrap().is_empty());
        let plan = targets(
            &t,
            1,
            &["here".into(), "charge".into(), "also".into()],
            &[demand],
        )
        .unwrap();
        assert_eq!(plan.len(), 2);
        assert!(plan.get(&2).unwrap().is_empty());
        assert_eq!(plan.get(&3).unwrap().len(), 1);
        assert!(targets(&t, 1, &["unknown".into()], &[]).is_err());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn slow_owner_allows_apply_and_snapshot_and_invalidates_stale_plan() {
        use openraft::{EntryPayload, RaftSnapshotBuilder, storage::RaftStateMachine};
        use takt_storage::raft::{Entry, Id};
        let root = tempfile::tempdir().unwrap();
        let (tx, mut rx) = mpsc::unbounded_channel();
        let (mut sm, mut state) =
            TaktStateMachine::open(root.path(), Default::default(), tx).unwrap();
        let (release, slow) = tokio::sync::oneshot::channel();
        let result = async move { slow.await.is_ok() };
        let stop = CancellationToken::new();
        let signal = stop.clone();
        let owner = tokio::spawn(async move {
            let allowed = wait_for_reservations(&mut state, &mut rx, &signal, result).await;
            (allowed, state.index())
        });
        // The delayed owner cannot reply until both machine operations
        // have completed. A plain join on the peer RPC would deadlock.
        let progress = tokio::time::timeout(Duration::from_secs(3), async {
            let entry = Entry {
                log_id: Id::new(openraft::alias::CommittedLeaderIdOf::<Types>::new(1), 1),
                payload: EntryPayload::Blank,
            };
            sm.apply(futures_util::stream::iter([Ok((entry, None))]))
                .await
                .unwrap();
            let snap = sm
                .get_snapshot_builder()
                .await
                .build_snapshot()
                .await
                .unwrap();
            assert_eq!(snap.meta.last_log_id.unwrap().index, 1);
        })
        .await;
        if progress.is_err() {
            stop.cancel();
        }
        progress.unwrap();
        release.send(()).unwrap();
        assert_eq!(owner.await.unwrap(), (false, 1));
    }
}
