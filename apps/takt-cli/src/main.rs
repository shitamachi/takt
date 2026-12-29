#![forbid(unsafe_code)]
use std::{env, fs, process::ExitCode};
use takt::RemoteClient;
use takt_proto::v1::*;
use tonic::transport::{Certificate, ClientTlsConfig, Endpoint, Identity};
fn endpoint(addr: &str) -> Result<Endpoint, &'static str> {
    let mut ep = Endpoint::from_shared(addr.to_owned()).map_err(|_| "invalid endpoint")?;
    if ep.uri().scheme_str() == Some("https") {
        let read = |k| {
            env::var(k)
                .ok()
                .and_then(|v| fs::read(v).ok())
                .ok_or("TLS files required")
        };
        let tls = ClientTlsConfig::new()
            .ca_certificate(Certificate::from_pem(read("TAKT_TLS_CA")?))
            .identity(Identity::from_pem(
                read("TAKT_TLS_CERT")?,
                read("TAKT_TLS_KEY")?,
            ));
        ep = ep
            .tls_config(tls)
            .map_err(|_| "invalid TLS configuration")?;
    }
    Ok(ep)
}
fn show(t: ClusterTopology, shard: Option<u32>) {
    println!(
        "cluster={} epoch={} data_shards={}",
        t.cluster_id, t.epoch, t.total_shards
    );
    for n in t.nodes {
        println!(
            "node={} client={} raft={} zone={} draining={} unavailable={}",
            n.node_id, n.client_addr, n.raft_addr, n.zone, n.draining, n.unavailable
        )
    }
    for r in t
        .shards
        .into_iter()
        .filter(|r| shard.is_none_or(|id| id == r.shard_id))
    {
        println!(
            "shard={} leader={} term={} voters={:?} learners={:?}",
            r.shard_id, r.leader_node_id, r.term, r.voters, r.learners
        );
    }
}
async fn run() -> Result<(), &'static str> {
    let args = env::args().skip(1).collect::<Vec<_>>();
    let arg = |i: usize| args.get(i).map(String::as_str);
    let flag = |key: &str| {
        args.iter()
            .position(|v| v == key)
            .map(|i| arg(i + 1).ok_or("missing flag value"))
            .transpose()
    };
    let shard = flag("--shard")?
        .map(str::parse::<u32>)
        .transpose()
        .map_err(|_| "invalid shard")?;
    let id = shard.unwrap_or(1);
    if id == 0 && matches!(arg(0), Some("inspect" | "snapshot")) {
        return Err("expected a data shard");
    }
    let addr = env::var("TAKT_ENDPOINT").unwrap_or_else(|_| "http://127.0.0.1:7233".into());
    let endpoints = addr
        .split(',')
        .map(endpoint)
        .collect::<Result<Vec<_>, _>>()?;
    let remote = RemoteClient::with_endpoints(endpoints, env::var("TAKT_CONTROL_TOKEN").ok())
        .await
        .map_err(|_| "connection failed")?;
    let client = remote.routed();
    let node = || {
        flag("--node")?
            .ok_or("--node required")?
            .parse::<u64>()
            .map_err(|_| "invalid node")
    };
    match arg(0)
        .ok_or("expected topology, shard status, node, transfer-leadership, inspect or snapshot")?
    {
        "topology" | "shard" if arg(0) == Some("topology") || arg(1) == Some("status") => {
            let t = remote
                .cluster(0)
                .get_topology(Empty {})
                .await
                .map_err(|_| "topology unavailable")?
                .into_inner();
            show(t, shard);
        }
        "transfer-leadership" => {
            let req = TransferLeadershipRequest {
                shard_id: id,
                target_node_id: node()?,
            };
            remote
                .cluster_command(id, async |mut admin| admin.transfer_leadership(req).await)
                .await
                .map_err(|_| "transfer failed")?;
            println!("transferred shard={id}");
        }
        "node" => {
            let node_id = node()?;
            let t = match arg(1) {
                Some("join") => {
                    let req = AddNodeRequest {
                        as_voter: args.iter().any(|v| v == "--voter"),
                        node: Some(NodeInfo {
                            node_id,
                            client_addr: flag("--client")?.ok_or("missing --client")?.into(),
                            raft_addr: flag("--raft")?.ok_or("missing --raft")?.into(),
                            zone: flag("--zone")?.unwrap_or_default().into(),
                            ..Default::default()
                        }),
                    };
                    remote
                        .cluster_command(0, async |mut admin| admin.add_node(req.clone()).await)
                        .await
                }
                Some("drain") => {
                    remote
                        .cluster_command(0, async |mut admin| {
                            admin.drain_node(DrainNodeRequest { node_id }).await
                        })
                        .await
                }
                Some("remove") => {
                    remote
                        .cluster_command(0, async |mut admin| {
                            admin.remove_node(RemoveNodeRequest { node_id }).await
                        })
                        .await
                }
                _ => return Err("expected node join, drain or remove"),
            }
            .map_err(|_| "membership change failed")?
            .into_inner();
            show(t, None)
        }
        "inspect" => {
            let v = client
                .get_admission_budgets(GetAdmissionBudgetsRequest { shard_id: id })
                .await
                .map_err(|_| "inspect failed")?
                .into_inner();
            let p = v.position.ok_or("missing position")?;
            println!(
                "shard={} term={} index={} jobs={} reserved_unfilled={}",
                p.shard_id, p.term, p.log_index, v.job_retained, v.reserved_unfilled
            );
        }
        "snapshot" => {
            let p = client
                .trigger_snapshot(TriggerSnapshotRequest { shard_id: id })
                .await
                .map_err(|_| "snapshot failed")?
                .into_inner()
                .snapshot_position
                .ok_or("missing position")?;
            println!(
                "snapshot shard={} term={} index={}",
                p.shard_id, p.term, p.log_index
            );
        }
        _ => return Err("invalid command"),
    }
    Ok(())
}
#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("{e}");
            ExitCode::FAILURE
        }
    }
}
