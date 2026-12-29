#![forbid(unsafe_code)]
mod admission;
pub use admission::{AdmissionPlan, AdmissionRule};
mod io;
mod sim;
mod snapshot;
mod wal;
pub use io::{LocalDisk, WalFile, WalIo};
pub use sim::SimDisk;
pub use snapshot::SnapshotProgress;
use std::{
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};
use takt_core::{BudgetConfig, ShardId, ShardState};
pub use wal::{Ack, WalWriter};

pub type Result<T> = std::result::Result<T, StorageError>;
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum StorageError {
    #[error("data directory in use")]
    Locked,
    #[error("storage identity mismatch")]
    Identity,
    #[error("corrupted or incompatible durable data")]
    Corrupted,
    #[error("I/O failure")]
    Io(std::io::ErrorKind),
    #[error("ambiguous write, reopen and reconcile")]
    Fenced,
    #[error("storage admission pressure")]
    StoragePressure,
    #[error("writer busy")]
    Busy,
    #[error("invalid log position or configuration")]
    Invalid,
    #[error("frame too large")]
    TooLarge,
    #[error("snapshot interrupted")]
    Interrupted,
}
impl From<std::io::Error> for StorageError {
    fn from(e: std::io::Error) -> Self {
        Self::Io(e.kind())
    }
}
impl StorageError {
    pub fn retryable(self) -> bool {
        matches!(self, Self::StoragePressure | Self::Busy | Self::Interrupted)
    }
    pub fn requires_recovery(self) -> bool {
        matches!(self, Self::Fenced | Self::Corrupted | Self::Io(_))
    }
}
/// Storage geometry and capacity. Start with the default limits and adjust
/// the WAL ceiling with [Config::set_wal_max_bytes] to retain compaction room.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Config {
    pub segment_bytes: u64,
    pub max_wal_bytes: u64,
    pub snapshot_threshold_bytes: u64,
    pub budget: BudgetConfig,
    pub admission: AdmissionPlan,
    pub queue_depth: usize,
}
impl Config {
    /// Override the segment rotation threshold in bytes.
    #[must_use]
    pub fn with_segment_bytes(mut self, bytes: u64) -> Self {
        self.segment_bytes = bytes;
        self
    }

    /// Keep multiple sealed segments reclaimable before admission closes at 75%.
    pub fn set_wal_max_bytes(&mut self, n: u64) {
        self.max_wal_bytes = n;
        self.segment_bytes = self.segment_bytes.min(n / 8).max(64);
        self.snapshot_threshold_bytes = self.snapshot_threshold_bytes.min(n / 4).max(64);
    }
}
impl Default for Config {
    fn default() -> Self {
        Self {
            segment_bytes: 64 << 20,
            max_wal_bytes: 1 << 30,
            snapshot_threshold_bytes: 256 << 20,
            budget: BudgetConfig::default(),
            admission: AdmissionPlan::default(),
            queue_depth: 1024,
        }
    }
}
struct Shared<D: WalIo> {
    disk: D,
    dir: PathBuf,
    shard: ShardId,
    _lock: D::File,
    config: Config,
    used: AtomicU64,
    durable: AtomicU64,
    cut: AtomicU64,
    capture_ns: AtomicU64,
    compress_ns: AtomicU64,
    publish_ns: AtomicU64,
    sync_ns: AtomicU64,
    batch: AtomicU64,
    written: AtomicU64,
    unsnapped: AtomicU64,
}

pub struct Storage<D: WalIo> {
    pub writer: WalWriter,
    // Drop the chunk sender before joining the encoder.
    snapshot: Option<snapshot::Task>,
    encoder: snapshot::Encoder,
    shared: Arc<Shared<D>>,
}
impl<D: WalIo> Storage<D> {
    /// Blocking startup. A single directory is exclusively owned until drop.
    pub fn open(
        disk: D,
        root: &Path,
        node_id: [u8; 16],
        shard: ShardId,
        mut config: Config,
    ) -> Result<(Self, ShardState)> {
        config.budget = config.admission.compile(config.budget)?;
        if config.max_wal_bytes < 8 * 64
            || config.segment_bytes < 64
            || config.queue_depth == 0
            || config.max_wal_bytes < config.segment_bytes
        {
            return Err(StorageError::Invalid);
        }
        disk.create_dir(root)?;
        let mut lock = disk.open_or_create(&root.join("node.lock"))?;
        lock.try_lock()?;
        if lock.is_empty()? {
            lock.write_vectored_all(&[std::io::IoSlice::new(&node_id)])?;
            lock.sync_data()?;
            disk.sync_dir(root)?;
        } else if io::read_file(&lock, 16)? != node_id {
            return Err(StorageError::Identity);
        }
        let shards = root.join("shards");
        let dir = shards.join(format!("shard-{:08x}", shard.0));
        for p in [&shards, &dir, &dir.join("wal"), &dir.join("snapshots")] {
            disk.create_dir(p)?;
        }
        let meta = config
            .admission
            .shard_meta(node_id, shard, config.budget.capacity)?;
        match disk.open(&dir.join("shard.meta")) {
            Ok(f) => {
                if io::read_file(&f, 128)? != meta {
                    return Err(StorageError::Identity);
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                io::atomic(&disk, &dir, "shard.meta", &meta)?
            }
            Err(e) => return Err(e.into()),
        }
        for path in [dir.join("wal"), dir.join("snapshots")] {
            let mut removed = false;
            for name in disk.list_dir(&path)? {
                if name.ends_with(".pending") {
                    disk.remove(&path.join(name))?;
                    removed = true;
                }
            }
            if removed {
                disk.sync_dir(&path)?;
            }
        }
        let shared = Arc::new(Shared {
            disk,
            dir,
            shard,
            _lock: lock,
            config,
            used: AtomicU64::new(0),
            durable: AtomicU64::new(0),
            cut: AtomicU64::new(0),
            capture_ns: AtomicU64::new(0),
            compress_ns: AtomicU64::new(0),
            publish_ns: AtomicU64::new(0),
            sync_ns: AtomicU64::new(0),
            batch: AtomicU64::new(0),
            written: AtomicU64::new(0),
            unsnapped: AtomicU64::new(0),
        });
        let mut state = shared
            .config
            .admission
            .prepare(snapshot::recover(&shared)?)?;
        shared.cut.store(state.index(), Ordering::Release);
        let writer = wal::start(shared.clone(), &mut state)?;
        Ok((
            Self {
                writer,
                snapshot: None,
                encoder: snapshot::Encoder::new(shared.clone())?,
                shared,
            },
            state,
        ))
    }
    pub fn snapshot_index(&self) -> u64 {
        self.shared.cut.load(Ordering::Acquire)
    }
    pub fn snapshot_timings(&self) -> [std::time::Duration; 3] {
        let s = &self.shared;
        [&s.capture_ns, &s.compress_ns, &s.publish_ns]
            .map(|ns| std::time::Duration::from_nanos(ns.load(Ordering::Acquire)))
    }
    pub fn writer_stats(&self) -> (u64, u64, u64) {
        let s = &self.shared;
        (
            s.sync_ns.load(Ordering::Acquire),
            s.batch.load(Ordering::Acquire),
            s.written.load(Ordering::Acquire),
        )
    }
    pub fn used_wal_bytes(&self) -> u64 {
        self.shared.used.load(Ordering::Acquire)
    }
    pub fn durable_index(&self) -> u64 {
        self.shared.durable.load(Ordering::Acquire)
    }
    pub fn snapshot_due(&self) -> bool {
        let s = &self.shared;
        self.durable_index() > s.cut.load(Ordering::Acquire)
            && (s.unsnapped.load(Ordering::Acquire) >= s.config.snapshot_threshold_bytes
                || self.used_wal_bytes() >= s.config.max_wal_bytes / 2)
    }
}
fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    let (v, rest) = postcard::take_from_bytes(bytes).map_err(|_| StorageError::Corrupted)?;
    if !rest.is_empty() {
        return Err(StorageError::Corrupted);
    }
    Ok(v)
}

pub mod import;
pub mod raft;

fn observe_sync(elapsed: std::time::Duration, entries: usize) {
    if elapsed >= std::time::Duration::from_millis(50) {
        tracing::warn!(
            entries,
            elapsed_ms = elapsed.as_millis() as u64,
            "slow WAL sync"
        );
    }
}
