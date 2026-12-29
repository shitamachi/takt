use super::*;
use crate::{
    LocalDisk, WalFile, WalIo,
    io::{atomic, read_file},
    snapshot::{self, Part},
};
use futures_util::{Stream, StreamExt};
use openraft::{
    EntryPayload, RaftSnapshotBuilder,
    storage::{EntryResponder, RaftStateMachine},
};
use sha2::Digest;
use std::{
    fs::File,
    path::{Path, PathBuf},
    sync::{
        Mutex,
        atomic::{AtomicU64, Ordering},
    },
};
use takt_core::{BudgetConfig, CutHeader, ShardId, ShardState};
use tempfile::{NamedTempFile, TempPath};
use tokio::sync::{mpsc, oneshot};

pub type Checks = (u64, [u8; 32], [u8; 32]);
// OpenRaft 0.10 has no SnapshotMeta.snapshot_id. Carry our build
// identity in SnapshotData, both on the wire and in the durable manifest.
#[derive(Serialize, Deserialize)]
pub struct ImageMeta {
    pub checks: Checks,
    pub snapshot_id: String,
}
pub struct Image {
    pub file: File,
    pub meta: ImageMeta,
    pending: Option<TempPath>,
}
impl Image {
    pub fn staging_file(root: &Path) -> io::Result<NamedTempFile> {
        Self::stage(root, ShardId(1))
    }
    pub fn stage(root: &Path, shard: ShardId) -> io::Result<NamedTempFile> {
        pending(&snapshot_dir(root, shard)?)
    }
    pub fn received(tmp: NamedTempFile, meta: ImageMeta) -> Self {
        let (file, path) = tmp.into_parts();
        Self {
            file,
            meta,
            pending: Some(path),
        }
    }
}
fn snapshot_dir(root: &Path, shard: ShardId) -> io::Result<PathBuf> {
    std::path::absolute(super::directory(root, shard).join("snapshots"))
}
fn pending(dir: &Path) -> io::Result<NamedTempFile> {
    tempfile::Builder::new()
        .prefix("")
        .rand_bytes(24)
        .suffix(".pending")
        .tempfile_in(dir)
}
type Snap = SnapshotOf<Types, Image>;
type Link = mpsc::UnboundedSender<MachineEvent>;
pub struct MachineEvent(Box<dyn FnOnce(&mut ShardState) + Send>);
impl MachineEvent {
    pub fn apply(self, s: &mut ShardState) {
        (self.0)(s)
    }
}
fn send<T: Send + 'static>(
    link: &Link,
    f: impl FnOnce(&mut ShardState) -> T + Send + 'static,
) -> io::Result<oneshot::Receiver<T>> {
    let (tx, rx) = oneshot::channel();
    link.send(MachineEvent(Box::new(move |s| {
        let _ = tx.send(f(s));
    })))
    .map_err(|_| bad())?;
    Ok(rx)
}
fn apply(s: &mut ShardState, id: Id, d: Option<Proposal>) -> io::Result<bool> {
    if !(id.index == 0 && s.index() == 0) && s.index().checked_add(1) != Some(id.index) {
        return Err(bad());
    }
    let term = id.leader_id.term;
    if let Some(Proposal(delta)) = d
        && delta.index() == id.index
        && delta.term() == term
        && delta.shard() == s.shard()
    {
        s.apply_batch(&delta);
        return Ok(true);
    }
    s.apply_marker(term, id.index);
    Ok(false)
}

#[derive(Clone)]
struct Files {
    shard: ShardId,
    dir: PathBuf,
    publication: Arc<Mutex<()>>,
    // OpenRaft spawns builders independently. A blocking publication may
    // outlive even its builder future. Retain a reader until the last file
    // operation exits so neither the WAL owner nor the volume lock retires.
    _volume: Option<TaktLogStore<LocalDisk>>,
}
fn position(meta: &Meta) -> io::Result<String> {
    let id = meta.last_log_id.ok_or_else(bad)?;
    Ok(format!("{:016x}-{:016x}", id.leader_id.term, id.index))
}
fn binding(meta: &Meta, id: &str) -> io::Result<Vec<u8>> {
    let prefix = position(meta)?;
    if id == prefix {
        return pack(meta);
    } // legacy manifest
    let suffix = id
        .strip_prefix(&prefix)
        .and_then(|v| v.strip_prefix('-'))
        .ok_or_else(bad)?;
    if suffix.len() != 24 || !suffix.bytes().all(|b| b.is_ascii_alphanumeric()) {
        return Err(bad());
    }
    pack(&(meta, id))
}
fn verify(shard: ShardId, meta: &Meta, image: &Image) -> io::Result<ShardState> {
    let id = meta.last_log_id.ok_or_else(bad)?;
    snapshot::restore(
        &image.file,
        shard,
        id.leader_id.term,
        id.index,
        image.meta.checks,
        &binding(meta, &image.meta.snapshot_id)?,
    )
    .map_err(disk)
}
impl Files {
    fn current(&self) -> io::Result<Option<Snap>> {
        let mf = match File::open(self.dir.join("manifest.bin")) {
            Ok(f) => f,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e),
        };
        let manifest = read_file(&mf, 65536).map_err(disk)?;
        let (meta, image) = match checked::<(Meta, ImageMeta)>(&manifest) {
            Ok(v) => v,
            Err(_) => {
                let (meta, checks): (Meta, Checks) = checked(&manifest)?;
                let snapshot_id = position(&meta)?;
                (
                    meta,
                    ImageMeta {
                        checks,
                        snapshot_id,
                    },
                )
            }
        };
        binding(&meta, &image.snapshot_id)?;
        let file = File::open(self.dir.join(format!("snap-{}.zst", image.snapshot_id)))?;
        Ok(Some(Snap {
            meta,
            snapshot: Image {
                file,
                meta: image,
                pending: None,
            },
        }))
    }
    fn publish(
        &self,
        mut tmp: tempfile::NamedTempFile,
        meta: Meta,
        image: ImageMeta,
    ) -> io::Result<Snap> {
        let _guard = self.publication.lock().map_err(|_| bad())?;
        if let Some(current) = self.current()?
            && current.meta.last_log_id > meta.last_log_id
        {
            return Ok(current);
        }
        WalFile::sync_data(tmp.as_file_mut())?;
        let filename = format!("snap-{}.zst", image.snapshot_id);
        tmp.persist(self.dir.join(&filename)).map_err(|e| e.error)?;
        LocalDisk.sync_dir(&self.dir)?;
        atomic(
            &LocalDisk,
            &self.dir,
            "manifest.bin",
            &encode(&(&meta, image))?,
        )
        .map_err(disk)?;
        for n in LocalDisk.list_dir(&self.dir)? {
            if n.starts_with("snap-") && n.ends_with(".zst") && n != filename {
                LocalDisk.remove(&self.dir.join(n))?;
            }
        }
        LocalDisk.sync_dir(&self.dir)?;
        self.current()?.ok_or_else(bad)
    }
}

type Observer = Arc<dyn Fn(Option<(std::time::Duration, bool)>) + Send + Sync>;
pub struct TaktStateMachine {
    observer: Option<Observer>,
    link: Link,
    files: Files,
    applied: Meta,
    active: Arc<AtomicU64>,
    sequence: u64,
}
impl TaktStateMachine {
    pub fn observe_snapshots(
        &mut self,
        f: impl Fn(Option<(std::time::Duration, bool)>) + Send + Sync + 'static,
    ) {
        self.observer = Some(Arc::new(f));
    }
    pub fn open(root: &Path, budget: BudgetConfig, link: Link) -> io::Result<(Self, ShardState)> {
        Self::open_shard(root, ShardId(1), budget, link)
    }

    /// Open a local replica with the same lifetime as its WAL. Shutdown of
    /// the WAL owner also waits for outstanding snapshot file operations.
    pub fn open_replica(
        log: &TaktLogStore<LocalDisk>,
        budget: BudgetConfig,
        link: Link,
    ) -> io::Result<(Self, ShardState)> {
        let (shard, dir) = log.snapshot_location()?;
        Self::recover(
            Files {
                shard,
                dir,
                publication: Default::default(),
                _volume: Some(log.clone()),
            },
            budget,
            link,
        )
    }

    /// Open a state machine with caller-managed directory ownership.
    pub fn open_shard(
        root: &Path,
        shard: ShardId,
        budget: BudgetConfig,
        link: Link,
    ) -> io::Result<(Self, ShardState)> {
        Self::recover(
            Files {
                shard,
                dir: snapshot_dir(root, shard)?,
                publication: Default::default(),
                _volume: None,
            },
            budget,
            link,
        )
    }

    fn recover(files: Files, budget: BudgetConfig, link: Link) -> io::Result<(Self, ShardState)> {
        let shard = files.shard;
        if !files.dir.is_dir() {
            LocalDisk.create_dir(&files.dir)?;
        }
        let mut removed = false;
        for n in LocalDisk.list_dir(&files.dir)? {
            if n.ends_with(".pending") {
                LocalDisk.remove(&files.dir.join(n))?;
                removed = true;
            }
        }
        if removed {
            LocalDisk.sync_dir(&files.dir)?;
        }
        let (applied, state) = if let Some(snap) = files.current()? {
            let s = verify(shard, &snap.meta, &snap.snapshot)?;
            (snap.meta, s)
        } else {
            (
                Meta::default(),
                ShardState::new(shard, budget).map_err(|_| bad())?,
            )
        };
        Ok((
            Self {
                link,
                files,
                applied,
                active: Default::default(),
                observer: None,
                sequence: 0,
            },
            state,
        ))
    }
}
// Only the shard owner changes the active generation. Both cancellation
// and late messages from spawn_blocking are ordered through the same link.
#[derive(Clone)]
struct CutGuard {
    generation: u64,
    active: Arc<AtomicU64>,
    link: Link,
}
impl Drop for CutGuard {
    fn drop(&mut self) {
        let active = self.active.clone();
        let generation = self.generation;
        let _ = send(&self.link, move |s| {
            if active
                .compare_exchange(generation, 0, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                s.abort_cut();
            }
        });
    }
}
impl CutGuard {
    fn next(&self) -> crate::Result<Part> {
        let generation = self.generation;
        let active = self.active.clone();
        send(&self.link, move |s| {
            if active.load(Ordering::Acquire) != generation {
                return Err(crate::StorageError::Interrupted);
            }
            if let Some(chunk) = s.capture(128) {
                Ok(Part::Chunk(chunk))
            } else {
                active.store(0, Ordering::Release);
                Ok(Part::End)
            }
        })
        .and_then(|rx| rx.blocking_recv().map_err(|_| bad()))
        .map_err(|_| crate::StorageError::Interrupted)?
    }
}
struct Build {
    guard: CutGuard,
    start: oneshot::Receiver<io::Result<(CutHeader, Meta)>>,
}
pub struct Builder {
    observer: Option<Observer>,
    files: Files,
    build: Option<Build>,
}
impl RaftSnapshotBuilder<Types> for Builder {
    type SnapshotData = Image;
    async fn build_snapshot(&mut self) -> io::Result<Snap> {
        let started = std::time::Instant::now();
        if let Some(f) = &self.observer {
            f(None);
        }
        let result = self.produce().await;
        if let Some(f) = &self.observer {
            f(Some((started.elapsed(), result.is_ok())));
        }
        result
    }
}
impl Builder {
    async fn produce(&mut self) -> io::Result<Snap> {
        let Build { guard, start } = self.build.take().ok_or_else(bad)?;
        let (h, meta) = start.await.map_err(|_| bad())??;
        let files = self.files.clone();
        // Keep a guard in the future even when the blocking job is already
        // running. Dropping a JoinHandle alone does not cancel that job.
        let producer = guard.clone();
        tokio::task::spawn_blocking(move || {
            let tmp = pending(&files.dir)?;
            let suffix = tmp
                .path()
                .file_stem()
                .and_then(|s| s.to_str())
                .ok_or_else(bad)?;
            let snapshot_id = format!("{}-{suffix}", position(&meta)?);
            let membership = binding(&meta, &snapshot_id)?;
            let (sink, plain) =
                snapshot::compress(tmp.reopen()?, &h, || producer.next(), &membership)
                    .map_err(disk)?;
            let checks = (sink.len, sink.hash.finalize().into(), plain);
            files.publish(
                tmp,
                meta,
                ImageMeta {
                    checks,
                    snapshot_id,
                },
            )
        })
        .await?
    }
}
impl RaftStateMachine<Types> for TaktStateMachine {
    type SnapshotData = Image;
    type SnapshotBuilder = Builder;
    async fn applied_state(&mut self) -> io::Result<(Option<Id>, StoredMembershipOf<Types>)> {
        Ok((
            self.applied.last_log_id,
            self.applied.last_membership.clone(),
        ))
    }
    async fn apply<S>(&mut self, mut entries: S) -> io::Result<()>
    where
        S: Stream<Item = io::Result<EntryResponder<Types>>> + Unpin + Send,
    {
        while let Some(r) = entries.next().await {
            let (entry, reply) = r?;
            let id = entry.log_id;
            let proposal = match entry.payload {
                EntryPayload::Membership(m) => {
                    self.applied.last_membership = StoredMembershipOf::<Types>::new(Some(id), m);
                    None
                }
                EntryPayload::Blank => None,
                EntryPayload::Normal(d) => Some(d),
            };
            let accepted = send(&self.link, move |s| apply(s, id, proposal))?
                .await
                .map_err(|_| bad())??;
            self.applied.last_log_id = Some(id);
            if let Some(tx) = reply {
                tx.send(accepted);
            }
        }
        Ok(())
    }
    async fn get_snapshot_builder(&mut self) -> Builder {
        let meta = self.applied.clone();
        let active = self.active.clone();
        let generation = self.sequence.wrapping_add(1).max(1);
        self.sequence = generation;
        let start = send(&self.link, move |s| {
            if meta.last_log_id.map(|id| (id.index, id.leader_id.term))
                != Some((s.index(), s.term()))
            {
                return Err(bad());
            }
            let mut h = s.begin_cut().map_err(|_| bad())?;
            active.store(generation, Ordering::Release);
            h.now = s.committed_now();
            Ok((h, meta))
        });
        Builder {
            observer: self.observer.clone(),
            files: self.files.clone(),
            build: start.ok().map(|start| Build {
                start,
                guard: CutGuard {
                    link: self.link.clone(),
                    generation,
                    active: self.active.clone(),
                },
            }),
        }
    }
    async fn install_snapshot(&mut self, meta: &Meta, snapshot: Image) -> io::Result<()> {
        let files = self.files.clone();
        let incoming = meta.clone();
        let new = tokio::task::spawn_blocking(move || {
            let state = verify(files.shard, &incoming, &snapshot)?;
            let path = snapshot.pending.ok_or_else(bad)?;
            if path.parent() != Some(files.dir.as_path()) {
                return Err(bad());
            }
            let tmp = NamedTempFile::from_parts(snapshot.file, path);
            if files.publish(tmp, incoming.clone(), snapshot.meta)?.meta != incoming {
                return Err(bad());
            }
            Ok(state)
        })
        .await??;
        let active = self.active.clone();
        let old = send(&self.link, move |s| {
            active.store(0, Ordering::Release);
            std::mem::replace(s, new)
        })?
        .await
        .map_err(|_| bad())?;
        tokio::task::spawn_blocking(move || drop(old)).await?;
        self.applied = meta.clone();
        Ok(())
    }
    async fn get_current_snapshot(&mut self) -> io::Result<Option<Snap>> {
        let files = self.files.clone();
        tokio::task::spawn_blocking(move || {
            let _guard = files.publication.lock().map_err(|_| bad())?;
            files.current()
        })
        .await?
    }
}

#[cfg(test)]
mod tests;

pub(crate) fn seed_raft_snapshot(
    root: &Path,
    shard: ShardId,
    state: &mut ShardState,
    meta: Meta,
) -> io::Result<()> {
    let dir = snapshot_dir(root, shard)?;
    if !dir.is_dir() {
        LocalDisk.create_dir(&dir)?;
    }
    let files = Files {
        shard,
        dir,
        publication: Default::default(),
        _volume: None,
    };
    if files.current()?.is_some() {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "snapshot already exists",
        ));
    }
    let mut header = state.begin_cut().map_err(|_| bad())?;
    header.now = state.committed_now();
    let tmp = pending(&files.dir)?;
    let suffix = tmp
        .path()
        .file_stem()
        .and_then(|s| s.to_str())
        .ok_or_else(bad)?;
    let snapshot_id = format!("{}-{suffix}", position(&meta)?);
    let membership = binding(&meta, &snapshot_id)?;
    let compressed = snapshot::compress(
        tmp.reopen()?,
        &header,
        || Ok(state.capture(128).map_or(Part::End, Part::Chunk)),
        &membership,
    )
    .map_err(disk);
    state.abort_cut();
    let (sink, plain) = compressed?;
    let checks = (sink.len, sink.hash.finalize().into(), plain);
    files.publish(
        tmp,
        meta,
        ImageMeta {
            checks,
            snapshot_id,
        },
    )?;
    Ok(())
}

pub(crate) fn verify_raft_snapshot(root: &Path, shard: ShardId) -> io::Result<Option<ShardState>> {
    let dir = snapshot_dir(root, shard)?;
    if !dir.join("manifest.bin").is_file() {
        return Ok(None);
    }
    let files = Files {
        shard,
        dir,
        publication: Default::default(),
        _volume: None,
    };
    let Some(snap) = files.current()? else {
        return Ok(None);
    };
    verify(shard, &snap.meta, &snap.snapshot).map(Some)
}
