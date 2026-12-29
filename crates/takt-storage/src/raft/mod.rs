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
pub use machine::{Checks, Image, ImageMeta, MachineEvent, TaktStateMachine};

fn directory(root: &std::path::Path, shard: takt_core::ShardId) -> std::path::PathBuf {
    root.join(format!("shards/shard-{:08}", shard.0))
}
