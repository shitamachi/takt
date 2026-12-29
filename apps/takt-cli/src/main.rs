#![forbid(unsafe_code)]
use clap::{Parser, Subcommand};
use serde::Deserialize;
use std::{env, num::NonZeroU64, path::PathBuf, process::ExitCode};
use takt_core::{BudgetConfig, ShardId};
use takt_proto::v1::{
    AddNodeRequest, ClusterTopology, DrainNodeRequest, GetAdmissionBudgetsRequest, NodeInfo,
    RemoveNodeRequest, TransferLeadershipRequest, TriggerSnapshotRequest,
};
use takt_sdk::RemoteClient;
use takt_storage::import::{
    ImportReport, ImportTarget, RaftMember, SeedDocument, import_seed_with_admission,
    verify_snapshot,
};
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
    /// Trigger a live snapshot, import a portable JSON seed offline, or verify a snapshot.
    Snapshot {
        #[arg(long, default_value_t = 1, value_parser = clap::value_parser!(u32).range(1..))]
        shard: u32,
        #[command(subcommand)]
        action: Option<SnapshotCommand>,
    },
}

#[derive(Subcommand)]
enum SnapshotCommand {
    /// Request a live durable snapshot from the cluster.
    Trigger {
        #[arg(long, default_value_t = 1, value_parser = clap::value_parser!(u32).range(1..))]
        shard: u32,
    },
    /// Import a portable JSON v1 seed file into an empty shard data directory offline.
    Import {
        /// Path to the JSON v1 seed document.
        #[arg(long)]
        input: PathBuf,
        /// Target data directory (overrides data_dir from --config if both are set).
        #[arg(long)]
        data_dir: Option<PathBuf>,
        /// Optional taktd.toml config file (required to seed a Raft HA replica).
        #[arg(long)]
        config: Option<PathBuf>,
        /// Override shard ID (must match the seed document if both are specified).
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..))]
        shard: Option<u32>,
        /// Override admission job capacity budget (defaults to --config or 100000).
        #[arg(long)]
        job_capacity: Option<usize>,
    },
    /// Verify an on-disk standalone or Raft snapshot and print its canonical state digest.
    Verify {
        /// Data directory containing shards/.
        #[arg(long)]
        data_dir: PathBuf,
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

#[derive(Default, Deserialize)]
#[serde(default)]
struct DaemonFile {
    data_dir: Option<PathBuf>,
    job_capacity: Option<usize>,
    #[serde(default)]
    admission: takt_storage::AdmissionPlan,
    cluster: Option<ClusterFile>,
}

#[derive(Deserialize)]
struct ClusterFile {
    total_shards: Option<u32>,
    node_id: u64,
    cluster_id: String,
    bootstrap_node: u64,
    members: Vec<MemberFile>,
}

#[derive(Deserialize)]
struct MemberFile {
    id: u64,
    client_addr: String,
    raft_addr: String,
}

fn show_report(verb: &str, r: &ImportReport) {
    println!(
        "{verb} shard={} term={} index={} policies={} monitors={} jobs={} quotas={} receipts={} sha256={}",
        r.shard, r.term, r.index, r.policies, r.monitors, r.jobs, r.quotas, r.receipts, r.sha256
    );
}

fn run_offline_import(
    input: PathBuf,
    data_dir: Option<PathBuf>,
    config: Option<PathBuf>,
    shard_override: Option<u32>,
    job_capacity: Option<usize>,
) -> Result<(), &'static str> {
    let raw = std::fs::read_to_string(&input).map_err(|_| "cannot read seed file")?;
    let mut seed: SeedDocument = serde_json::from_str(&raw).map_err(|_| "invalid seed JSON")?;
    if let Some(shard) = shard_override {
        if seed.shard_id != shard {
            return Err("seed shard_id does not match --shard");
        }
        seed.shard_id = shard;
    }
    let daemon = if let Some(path) = config {
        let text = std::fs::read_to_string(path).map_err(|_| "cannot read config file")?;
        toml::from_str::<DaemonFile>(&text).map_err(|_| "invalid config TOML")?
    } else {
        DaemonFile::default()
    };
    let root = data_dir
        .or(daemon.data_dir)
        .ok_or("either --data-dir or --config with data_dir is required")?;
    let mut budget = BudgetConfig::default();
    if let Some(cap) = job_capacity.or(daemon.job_capacity) {
        budget.capacity = cap;
    }
    let target = if let Some(cluster) = daemon.cluster {
        ImportTarget::Raft {
            root,
            total_shards: cluster.total_shards.unwrap_or(1),
            cluster_id: cluster.cluster_id,
            node_id: cluster.node_id,
            bootstrap_node: cluster.bootstrap_node,
            members: cluster
                .members
                .into_iter()
                .map(|m| RaftMember {
                    id: m.id,
                    client_addr: m.client_addr,
                    raft_addr: m.raft_addr,
                })
                .collect(),
            budget,
        }
    } else {
        ImportTarget::Standalone {
            root,
            node_id: [1; 16],
            budget,
        }
    };
    let report =
        import_seed_with_admission(seed, target, &daemon.admission).map_err(|e| match e {
            takt_storage::StorageError::Busy => "target shard directory is not empty",
            takt_storage::StorageError::Identity => "target directory identity mismatch",
            takt_storage::StorageError::Corrupted => "snapshot verification failed",
            _ => "snapshot import failed",
        })?;
    show_report("imported", &report);
    Ok(())
}

async fn run(command: Command) -> Result<(), &'static str> {
    if let Command::Snapshot {
        action:
            Some(SnapshotCommand::Import {
                input,
                data_dir,
                config,
                shard,
                job_capacity,
            }),
        ..
    } = command
    {
        return run_offline_import(input, data_dir, config, shard, job_capacity);
    }
    if let Command::Snapshot {
        action: Some(SnapshotCommand::Verify { data_dir, shard }),
        ..
    } = command
    {
        let report = verify_snapshot(&data_dir, ShardId(shard))
            .map_err(|_| "snapshot verification failed")?;
        show_report("verified", &report);
        return Ok(());
    }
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
                .topology()
                .await
                .map_err(|_| "topology unavailable")?;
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
        Command::Snapshot { shard, action } => {
            let id = match action {
                Some(SnapshotCommand::Trigger { shard }) => shard,
                None => shard,
                Some(SnapshotCommand::Import { .. } | SnapshotCommand::Verify { .. }) => {
                    return Ok(());
                }
            };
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
        assert!(Cli::try_parse_from(["takt-cli", "snapshot", "--shard", "1"]).is_ok());
        assert!(Cli::try_parse_from(["takt-cli", "snapshot", "trigger", "--shard", "1"]).is_ok());
        assert!(
            Cli::try_parse_from([
                "takt-cli",
                "snapshot",
                "import",
                "--input",
                "seed.json",
                "--data-dir",
                ".data",
            ])
            .is_ok()
        );
        assert!(
            Cli::try_parse_from(["takt-cli", "snapshot", "verify", "--data-dir", ".data"]).is_ok()
        );
        assert!(Cli::try_parse_from(["takt-cli", "node", "join", "--node", "1"]).is_err());
        assert!(Cli::try_parse_from(["takt-cli", "node", "drain", "--node", "0"]).is_err());
    }
}
