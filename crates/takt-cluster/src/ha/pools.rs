use super::*;
use std::collections::BTreeSet;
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
    pub(crate) fn distributed(&self) -> bool {
        self.dir.total > 1 && !self.dir.policies.is_empty()
    }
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
        let mut owner = None;
        let mut affinity = None;
        for name in pools {
            let policy = self
                .dir
                .policies
                .get(name)
                .ok_or_else(|| Status::invalid_argument("unknown pool"))?;
            let group = &policy.affinity_group;
            let id = *t
                .pool_owners
                .get(name)
                .ok_or_else(|| Status::unavailable("owner unavailable"))?;
            if owner.replace(id).is_some_and(|old| old != id)
                || affinity.replace(group).is_some_and(|old| old != group)
            {
                return Err(Status::invalid_argument("cross-owner batch rejected"));
            }
        }
        Ok(owner)
    }
}
impl RaftConsensus {
    pub(crate) fn release_peers(&self, key: LeaseKey) {
        if !self.shared.distributed() {
            return;
        }
        let dir = self.shared.dir.clone();
        let t = dir.top.load_full();
        for n in &t.nodes {
            if n.node_id == dir.id {
                continue;
            }
            if let Ok(mut peer) = dir.peer(n)
                && let Ok(frame) =
                    network::encode(&t.cluster_id, key.token.shard.0, &(key.id, key.token))
            {
                self.handle.spawn(async move {
                    let _ =
                        tokio::time::timeout(Duration::from_secs(1), peer.close_lease(frame)).await;
                });
            }
        }
    }
    // Called on the dedicated shard owner. A remote owner must confirm
    // the volatile reservation before the attempt can reach a Worker.
    pub(crate) fn prepare(
        &self,
        key: LeaseKey,
        deadline: u64,
        demands: &[takt_core::ResourceDemand],
    ) -> bool {
        let dir = self.shared.dir.clone();
        let t = dir.top.load_full();
        if t.pool_owners.len() != dir.policies.len() {
            return false;
        }
        let mut jobs = Vec::new();
        for id in t.pool_owners.values().copied().collect::<BTreeSet<_>>() {
            if id == dir.id {
                continue;
            }
            let Some(n) = t.nodes.iter().find(|n| n.node_id == id) else {
                return false;
            };
            let Ok(mut peer) = dir.peer(n) else {
                return false;
            };
            let resources = demands
                .iter()
                .filter(|d| t.pool_owners.get(&d.resource) == Some(&id))
                .cloned()
                .collect();
            let req = Reserve {
                id: key.id,
                token: key.token,
                deadline,
                resources,
            };
            let Ok(frame) = network::encode(&t.cluster_id, self.shared.shard, &req) else {
                return false;
            };
            jobs.push(self.handle.spawn(async move {
                matches!(
                    tokio::time::timeout(Duration::from_millis(500), peer.reserve(frame)).await,
                    Ok(Ok(_))
                )
            }));
        }
        futures_executor::block_on(futures_util::future::join_all(jobs))
            .into_iter()
            .all(|v| matches!(v, Ok(true)))
    }
    pub(crate) fn local_demands(
        &self,
        ds: &[takt_core::ResourceDemand],
    ) -> Vec<takt_core::ResourceDemand> {
        let t = self.shared.dir.top.load();
        ds.iter()
            .filter(|d| t.pool_owners.get(&d.resource) == Some(&self.shared.id))
            .cloned()
            .collect()
    }
}
