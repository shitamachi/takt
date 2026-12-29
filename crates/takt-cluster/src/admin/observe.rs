use super::*;
use futures_util::future::{join_all, try_join_all};
use serde::Serialize;
use takt_governor::Governor;

#[derive(Clone, Copy, Serialize, Deserialize)]
pub(crate) enum QueryKind {
    Workers,
    Pools,
    Replicas,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct Worker {
    pub shard: u32,
    pub id: String,
    pub kinds: Vec<String>,
    pub active: usize,
    pub max_credits: u32,
    pub draining: bool,
    pub heartbeat_ms: u64,
}
#[derive(Serialize, Deserialize)]
struct Pool {
    name: String,
    used: u32,
    limit: u32,
    per_second: u32,
    burst: u32,
    circuit: String,
    retry_ms: u64,
    capacity: u32,
    rate: u32,
    circuit_wait: u32,
}
#[derive(Serialize, Deserialize)]
struct Replica {
    shard: u32,
    ready: bool,
    dispatch: bool,
    draining: bool,
    term: u64,
    commit: u64,
    applied: u64,
    lag: u64,
    wal_used: u64,
    wal_limit: u64,
    snapshot_index: u64,
    snapshot_running: bool,
    snapshot_failures: u64,
    completions: u64,
}
#[derive(Default, Serialize, Deserialize)]
pub(crate) struct Observation {
    workers: Vec<Worker>,
    pools: Vec<Pool>,
    replicas: Vec<Replica>,
}

pub(crate) async fn observe<'a>(
    groups: impl Iterator<Item = &'a Engine>,
    gov: &Governor,
    q: QueryKind,
) -> crate::Result<Observation> {
    let mut out = Observation::default();
    match q {
        QueryKind::Workers => {
            let rows =
                try_join_all(groups.map(|e| e.call(|a| Ok(a.hub.roster(a.port.state.shard().0)))))
                    .await?;
            out.workers = rows.into_iter().flatten().collect();
        }
        QueryKind::Pools => {
            let policies: std::collections::HashMap<_, _> = gov.policies().into_iter().collect();
            for u in gov.usage() {
                let Some(p) = policies.get(&u.name) else {
                    continue;
                };
                let [capacity, rate, circuit_wait] = u.waiting;
                out.pools.push(Pool {
                    name: u.name,
                    used: u.used,
                    limit: u.limit,
                    per_second: p.per_second,
                    burst: p.burst,
                    circuit: format!("{:?}", u.state),
                    retry_ms: u.retry_ms,
                    capacity,
                    rate,
                    circuit_wait,
                });
            }
        }
        QueryKind::Replicas => {
            out.replicas = try_join_all(groups.map(|e| async move {
                let (dispatch, draining) = e.call(|a| Ok((a.dispatch, a.quiescing))).await?;
                let p = &e.probes;
                let commit = p.value("takt_raft_commit_index");
                let applied = p.value("takt_raft_applied_index");
                Ok::<_, crate::Error>(Replica {
                    shard: e.shard(),
                    ready: p.readiness().is_success(),
                    dispatch,
                    draining,
                    term: p.value("takt_raft_term"),
                    commit,
                    applied,
                    lag: commit.saturating_sub(applied),
                    wal_used: p.value("takt_wal_bytes_used"),
                    wal_limit: p.value("takt_wal_bytes_limit"),
                    snapshot_index: p.value("takt_raft_snapshot_index"),
                    snapshot_running: p.pending().load(Ordering::Acquire)
                        || p.value("takt_snapshot_in_progress") > 0,
                    snapshot_failures: p.value("takt_snapshot_failures"),
                    completions: p.completions(),
                })
            }))
            .await?;
        }
    }
    Ok(out)
}
impl Admin {
    fn topology(&self) -> std::sync::Arc<crate::ClusterTopology> {
        self.engine
            .cluster
            .as_ref()
            .map(|c| c.topology())
            .unwrap_or_else(|| {
                std::sync::Arc::new(crate::ClusterTopology {
                    cluster_id: "standalone".into(),
                    total_shards: 1,
                    nodes: vec![crate::NodeInfo {
                        node_id: 1,
                        ..Default::default()
                    }],
                    shards: vec![crate::ShardRoute {
                        shard_id: 1,
                        ..Default::default()
                    }],
                    ..Default::default()
                })
            })
    }
    async fn collect(
        &self,
        t: &crate::ClusterTopology,
        q: QueryKind,
    ) -> (BTreeMap<u64, Observation>, Vec<u64>) {
        let e = &self.engine;
        let local = self.node();
        let mut data = BTreeMap::new();
        let mut missing = vec![];
        let results = join_all(t.nodes.iter().map(|node| async move {
            let read = async {
                if node.node_id == local {
                    let groups = e
                        .fleet
                        .as_ref()
                        .map_or_else(|| vec![e], |f| f.values().collect());
                    observe(groups.into_iter(), &e.governor, q).await.ok()
                } else {
                    e.cluster.as_ref()?.observations(node, q).await.ok()
                }
            };
            (
                node.node_id,
                tokio::time::timeout(std::time::Duration::from_millis(60), read)
                    .await
                    .ok()
                    .flatten(),
            )
        }))
        .await;
        for (id, o) in results {
            if let Some(o) = o {
                data.insert(id, o);
            } else {
                missing.push(id);
            }
        }
        (data, missing)
    }
}
pub(super) async fn cluster(State(a): State<Admin>) -> Json<Value> {
    let t = a.topology();
    let (data, missing) = a.collect(&t, QueryKind::Replicas).await;
    let nodes: Vec<_> = t
        .nodes
        .iter()
        .map(|n| {
            let replicas = data.get(&n.node_id).map(|d| &d.replicas);
            let ready = replicas.is_some_and(|rows| rows.iter().all(|r| r.ready && !r.draining))
                && !n.draining
                && !n.unavailable;
            json!({
                "id": n.node_id,
                "client_addr": n.client_addr,
                "raft_addr": n.raft_addr,
                "zone": n.zone,
                "ready": ready,
                "unavailable": n.unavailable,
                "draining": n.draining||replicas.is_some_and(|rows|rows.iter().any(|r|r.draining)),
                "replicas": replicas
            })
        })
        .collect();
    let shards: Vec<_> = t
        .shards
        .iter()
        .map(|r| {
            let roles: BTreeMap<_, _> = t
                .nodes
                .iter()
                .map(|n| {
                    (
                        n.node_id,
                        if a.engine.cluster.is_none() {
                            "Standalone"
                        } else if r.leader_node_id == n.node_id {
                            "Leader"
                        } else if r.learners.contains(&n.node_id) {
                            "Learner"
                        } else if r.voters.contains(&n.node_id) {
                            "Follower"
                        } else {
                            "Absent"
                        },
                    )
                })
                .collect();
            let local = data
                .get(&a.node())
                .and_then(|d| d.replicas.iter().find(|s| s.shard == r.shard_id));
            json!({
                "id": r.shard_id,
                "leader": r.leader_node_id,
                "term": r.term,
                "roles": roles,
                "voters": r.voters,
                "learners": r.learners,
                "local": local
            })
        })
        .collect();
    Json(json!({
        "cluster_id": t.cluster_id,
        "node": a.node(),
        "epoch": t.epoch,
        "version": env!("CARGO_PKG_VERSION"),
        "total_shards": t.total_shards,
        "nodes": nodes,
        "shards": shards,
        "pool_owners": t.pool_owners,
        "missing_nodes": missing
    }))
}
pub(super) async fn workers(State(a): State<Admin>) -> Json<Value> {
    let (data, missing) = a.collect(&a.topology(), QueryKind::Workers).await;
    let mut rows = vec![];
    for (node, d) in data {
        for w in d.workers {
            rows.push(json!({"node":node,"session":w}));
        }
    }
    Json(json!({"items":rows,"missing_nodes":missing}))
}
pub(super) async fn pools(State(a): State<Admin>) -> Json<Value> {
    let t = a.topology();
    let (data, missing) = a.collect(&t, QueryKind::Pools).await;
    let mut rows = vec![];
    for (name, _) in a.engine.governor.policies() {
        let owner = if a.engine.cluster.is_none() {
            1
        } else if t.total_shards == 1 {
            t.shards.first().map_or(0, |s| s.leader_node_id)
        } else {
            t.pool_owners.get(&name).copied().unwrap_or_default()
        };
        let usage = data
            .get(&owner)
            .and_then(|d| d.pools.iter().find(|p| p.name == name));
        rows.push(json!({"name":name,"owner":owner,"usage":usage}));
    }
    Json(json!({"items":rows,"missing_nodes":missing}))
}
