#![forbid(unsafe_code)]
use clap::{Parser, Subcommand};
use std::{env, num::NonZeroU64, process::ExitCode};
use takt_proto::v1::{
    AddNodeRequest, ClusterTopology, DrainNodeRequest, Empty, GetAdmissionBudgetsRequest, NodeInfo,
    RemoveNodeRequest, TransferLeadershipRequest, TriggerSnapshotRequest,
};
use takt_sdk::RemoteClient;
use tonic::transport::{Certificate, ClientTlsConfig, Endpoint, Identity};

async fn endpoint(addr: &str) -> Result<Endpoint, &'static str> {
    let mut endpoint = Endpoint::from_shared(addr.to_owned()).map_err(|_| "invalid endpoint")?;
    if endpoint.uri().scheme_str() == Some("https") {
        async fn read(key: &str) -> Result<Vec<u8>, &'static str> {
            let path = env::var_os(key).ok_or("TLS files required")?;
            tokio::fs::read(path)
                .await
                .map_err(|_| "cannot read TLS files")
        }
        let (ca, cert, key) = tokio::try_join!(
            read("TAKT_TLS_CA"),
            read("TAKT_TLS_CERT"),
            read("TAKT_TLS_KEY")
        )?;
        let tls = ClientTlsConfig::new()
            .ca_certificate(Certificate::from_pem(ca))
            .identity(Identity::from_pem(cert, key));
        endpoint = endpoint
            .tls_config(tls)
            .map_err(|_| "invalid TLS configuration")?;
    }
    Ok(endpoint)
}

fn show_topology(topology: ClusterTopology, shard: Option<u32>) {
    println!(
        "cluster={} epoch={} data_shards={}",
        topology.cluster_id, topology.epoch, topology.total_shards
    );
    for node in topology.nodes {
        println!(
            "node={} client={} raft={} zone={} draining={} unavailable={}",
            node.node_id,
            node.client_addr,
            node.raft_addr,
            node.zone,
            node.draining,
            node.unavailable
        );
    }
    for route in topology
        .shards
        .into_iter()
        .filter(|route| shard.is_none_or(|id| id == route.shard_id))
    {
        println!(
            "shard={} leader={} term={} voters={:?} learners={:?}",
            route.shard_id, route.leader_node_id, route.term, route.voters, route.learners
        );
    }
}

/// Inspect and administer a Takt cluster.
///
/// Set TAKT_ENDPOINT to comma-separated seed URLs. Credentials are read
/// from TAKT_CONTROL_TOKEN and TAKT_TLS_CA, TAKT_TLS_CERT, TAKT_TLS_KEY.
#[derive(Parser)]
#[command(version)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// List cluster members and shard placement.
    Topology {
        #[arg(long)]
        shard: Option<u32>,
    },
    /// Inspect shard placement.
    #[command(subcommand)]
    Shard(ShardCommand),
    /// Transfer one shard to a voter. Shard zero selects metadata.
    TransferLeadership {
        #[arg(long, default_value_t = 1)]
        shard: u32,
        #[arg(long)]
        node: NonZeroU64,
    },
    /// Change cluster membership.
    #[command(subcommand)]
    Node(NodeCommand),
    /// Show admission budgets and log position.
    Inspect {
        #[arg(long, default_value_t = 1, value_parser = clap::value_parser!(u32).range(1..))]
        shard: u32,
    },
    /// Request a durable snapshot.
    Snapshot {
        #[arg(long, default_value_t = 1, value_parser = clap::value_parser!(u32).range(1..))]
        shard: u32,
    },
}

#[derive(Subcommand)]
enum ShardCommand {
    /// Show voters, learners and leader for one shard or all shards.
    Status {
        #[arg(long)]
        shard: Option<u32>,
    },
}

#[derive(Subcommand)]
enum NodeCommand {
    /// Add a learner or promote a node to voter.
    Join {
        #[arg(long)]
        node: NonZeroU64,
        #[arg(long)]
        client: String,
        #[arg(long)]
        raft: String,
        #[arg(long, default_value = "")]
        zone: String,
        #[arg(long)]
        voter: bool,
    },
    /// Move leadership and new reservations away from a node.
    Drain {
        #[arg(long)]
        node: NonZeroU64,
    },
    /// Remove a drained node.
    Remove {
        #[arg(long)]
        node: NonZeroU64,
    },
}

async fn run(command: Command) -> Result<(), &'static str> {
    let addr = env::var("TAKT_ENDPOINT").unwrap_or_else(|_| "http://127.0.0.1:7233".into());
    let mut endpoints = Vec::new();
    for seed in addr.split(',') {
        endpoints.push(endpoint(seed.trim()).await?);
    }
    let remote = RemoteClient::with_endpoints(endpoints, env::var("TAKT_CONTROL_TOKEN").ok())
        .await
        .map_err(|_| "connection failed")?;
    let client = remote.routed();
    match command {
        Command::Topology { shard } | Command::Shard(ShardCommand::Status { shard }) => {
            let topology = remote
                .cluster(0)
                .get_topology(Empty {})
                .await
                .map_err(|_| "topology unavailable")?
                .into_inner();
            show_topology(topology, shard);
        }
        Command::TransferLeadership { shard: id, node } => {
            let request = TransferLeadershipRequest {
                shard_id: id,
                target_node_id: node.get(),
            };
            remote
                .cluster_command(id, async |mut admin| {
                    admin.transfer_leadership(request).await
                })
                .await
                .map_err(|_| "transfer failed")?;
            println!("transferred shard={id}");
        }
        Command::Node(action) => {
            let topology = match action {
                NodeCommand::Join {
                    node,
                    client,
                    raft,
                    zone,
                    voter,
                } => {
                    let request = AddNodeRequest {
                        as_voter: voter,
                        node: Some(NodeInfo {
                            node_id: node.get(),
                            client_addr: client,
                            raft_addr: raft,
                            zone,
                            ..Default::default()
                        }),
                    };
                    remote
                        .cluster_command(0, async |mut admin| admin.add_node(request.clone()).await)
                        .await
                }
                NodeCommand::Drain { node } => {
                    let node_id = node.get();
                    remote
                        .cluster_command(0, async |mut admin| {
                            admin.drain_node(DrainNodeRequest { node_id }).await
                        })
                        .await
                }
                NodeCommand::Remove { node } => {
                    let node_id = node.get();
                    remote
                        .cluster_command(0, async |mut admin| {
                            admin.remove_node(RemoveNodeRequest { node_id }).await
                        })
                        .await
                }
            }
            .map_err(|_| "membership change failed")?
            .into_inner();
            show_topology(topology, None);
        }
        Command::Inspect { shard: id } => {
            let budgets = client
                .get_admission_budgets(GetAdmissionBudgetsRequest { shard_id: id })
                .await
                .map_err(|_| "inspect failed")?
                .into_inner();
            let position = budgets.position.ok_or("missing position")?;
            println!(
                "shard={} term={} index={} jobs={} reserved_unfilled={}",
                position.shard_id,
                position.term,
                position.log_index,
                budgets.job_retained,
                budgets.reserved_unfilled
            );
        }
        Command::Snapshot { shard: id } => {
            let position = client
                .trigger_snapshot(TriggerSnapshotRequest { shard_id: id })
                .await
                .map_err(|_| "snapshot failed")?
                .into_inner()
                .snapshot_position
                .ok_or("missing position")?;
            println!(
                "snapshot shard={} term={} index={}",
                position.shard_id, position.term, position.log_index
            );
        }
    }
    Ok(())
}

#[tokio::main]
async fn main() -> ExitCode {
    match run(Cli::parse().command).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("{e}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validate_offline_before_connecting() {
        use clap::{CommandFactory, error::ErrorKind};
        Cli::command().debug_assert();
        for (option, expected) in [
            ("--help", ErrorKind::DisplayHelp),
            ("--version", ErrorKind::DisplayVersion),
        ] {
            assert!(
                Cli::try_parse_from(["takt-cli", option])
                    .is_err_and(|error| error.kind() == expected)
            );
        }
        assert!(Cli::try_parse_from(["takt-cli", "shard", "status", "--shard", "0"]).is_ok());
        assert!(Cli::try_parse_from(["takt-cli", "snapshot", "--shard", "0"]).is_err());
        assert!(Cli::try_parse_from(["takt-cli", "node", "join", "--node", "1"]).is_err());
        assert!(Cli::try_parse_from(["takt-cli", "node", "drain", "--node", "0"]).is_err());
    }
}
