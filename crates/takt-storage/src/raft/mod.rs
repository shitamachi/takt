//! OpenRaft adapters. The log owner serializes writes, votes and truncation.
//! All state machine changes run on the same shard owner as transaction planning.
mod log;
mod positions;
pub use log::{TaktLogStore, WalObserver};
use openraft::alias::*;
pub use positions::CommitLog;
use serde::{Deserialize, Serialize};
use std::{fmt, io, sync::Arc};
use takt_core::CommittedDelta;

#[derive(Clone, Serialize, Deserialize)]
pub struct Proposal(pub Arc<CommittedDelta>);
impl fmt::Debug for Proposal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Proposal([redacted])")
    }
}
impl fmt::Display for Proposal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self, f)
    }
}
openraft::declare_raft_types!(pub Types: D = Proposal, R = bool, Node = openraft::BasicNode, LeaderId = openraft::impls::leader_id_std::LeaderId<u64,u64>);
pub type Entry = EntryOf<Types>;
pub type Id = LogIdOf<Types>;
pub type Vote = VoteOf<Types>;
pub type Meta = SnapshotMetaOf<Types>;
fn bad() -> io::Error {
    io::ErrorKind::InvalidData.into()
}
fn disk(e: crate::StorageError) -> io::Error {
    io::Error::other(e)
}
fn pack<T: Serialize>(v: &T) -> io::Result<Vec<u8>> {
    postcard::to_stdvec(v).map_err(|_| bad())
}
fn encode<T: Serialize>(v: &T) -> io::Result<Vec<u8>> {
    let mut b = pack(v)?;
    b.extend(crc32c::crc32c(&b).to_le_bytes());
    Ok(b)
}
fn checked<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> io::Result<T> {
    let (b, crc) = bytes
        .split_at_checked(bytes.len().checked_sub(4).ok_or_else(bad)?)
        .ok_or_else(bad)?;
    if crc32c::crc32c(b).to_le_bytes() != crc {
        return Err(bad());
    }
    crate::decode(b).map_err(disk)
}
mod machine;
pub(crate) use log::seed_raft_log;
pub use machine::{Checks, Image, ImageMeta, MachineEvent, TaktStateMachine};
pub(crate) use machine::{seed_raft_snapshot, verify_raft_snapshot};

/// Compute the persisted cluster identity blob shared by Raft nodes and offline snapshot import.
pub fn ha_identity(
    cluster_id: &str,
    node_id: u64,
    total_shards: u32,
    shard: u32,
    bootstrap_node: u64,
    members: &[(u64, &str, &str)],
    budget: &takt_core::BudgetConfig,
) -> io::Result<Vec<u8>> {
    if total_shards == 1 {
        // Match the daemon's voter order even for an offline import from
        // an unsorted configuration. Keep the existing on-disk encoding.
        let mut members = members.to_vec();
        members.sort_unstable_by_key(|m| m.0);
        pack(&(cluster_id, node_id, members, bootstrap_node, budget))
    } else {
        pack(&("multi-v1", cluster_id, node_id, total_shards, shard, budget))
    }
}

fn directory(root: &std::path::Path, shard: takt_core::ShardId) -> std::path::PathBuf {
    root.join(format!("shards/shard-{:08}", shard.0))
}

/// A completion handle never owns a request sender. The channel closes
/// naturally when OpenRaft releases its last reader, including on startup errors.
pub struct IoThread {
    finished: tokio::sync::oneshot::Receiver<()>,
    thread: std::thread::JoinHandle<io::Result<()>>,
}

impl IoThread {
    fn spawn(
        name: &str,
        run: impl FnOnce() -> io::Result<()> + Send + 'static,
    ) -> io::Result<Self> {
        let (done, finished) = tokio::sync::oneshot::channel();
        let thread = std::thread::Builder::new()
            .name(name.into())
            .spawn(move || {
                let result = run();
                let _ = done.send(());
                result
            })?;
        Ok(Self { finished, thread })
    }

    /// Wait for file locks to be released without occupying an executor thread.
    pub async fn join(self) -> io::Result<()> {
        let _ = self.finished.await;
        tokio::task::spawn_blocking(move || {
            self.thread
                .join()
                .map_err(|_| io::Error::other("writer panicked"))?
        })
        .await?
    }
}
