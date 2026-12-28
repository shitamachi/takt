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
};
use takt_core::{BudgetConfig, CutHeader, ShardId, ShardState};
use tokio::sync::{Mutex, mpsc, oneshot};

pub type Checks = (u64, [u8; 32], [u8; 32]);
pub struct Image {
    pub file: File,
    pub checks: Checks,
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
    dir: PathBuf,
    publication: Arc<Mutex<()>>,
}
fn name(meta: &Meta) -> io::Result<String> {
    let id = meta.last_log_id.ok_or_else(bad)?;
    Ok(format!(
        "snap-{:016x}-{:016x}.zst",
        id.leader_id.term, id.index
    ))
}
fn verify(meta: &Meta, image: &Image) -> io::Result<ShardState> {
    let id = meta.last_log_id.ok_or_else(bad)?;
    snapshot::restore(
        &image.file,
        ShardId(1),
        id.leader_id.term,
        id.index,
        image.checks,
        &pack(meta)?,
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
        let (meta, checks): (Meta, Checks) = checked(&read_file(&mf, 65536).map_err(disk)?)?;
        let file = File::open(self.dir.join(name(&meta)?))?;
        Ok(Some(Snap {
            meta,
            snapshot: Image { file, checks },
        }))
    }
    fn publish(
        &self,
        mut tmp: tempfile::NamedTempFile,
        meta: Meta,
        checks: Checks,
    ) -> io::Result<Snap> {
        let _guard = self.publication.blocking_lock();
        if let Some(current) = self.current()?
            && current.meta.last_log_id >= meta.last_log_id
        {
            return Ok(current);
        }
        WalFile::sync_data(tmp.as_file_mut())?;
        let filename = name(&meta)?;
        tmp.persist(self.dir.join(&filename)).map_err(|e| e.error)?;
        LocalDisk.sync_dir(&self.dir)?;
        atomic(
            &LocalDisk,
            &self.dir,
            "manifest.bin",
            &encode(&(&meta, checks))?,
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

pub struct TaktStateMachine {
    link: Link,
    files: Files,
    applied: Meta,
}
impl TaktStateMachine {
    pub fn open(root: &Path, budget: BudgetConfig, link: Link) -> io::Result<(Self, ShardState)> {
        let files = Files {
            dir: root.join("shards/shard-00000001/snapshots"),
            publication: Default::default(),
        };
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
            let s = verify(&snap.meta, &snap.snapshot)?;
            (snap.meta, s)
        } else {
            (
                Meta::default(),
                ShardState::new(ShardId(1), budget).map_err(|_| bad())?,
            )
        };
        Ok((
            Self {
                link,
                files,
                applied,
            },
            state,
        ))
    }
}
pub struct Builder {
    link: Link,
    files: Files,
    start: Option<oneshot::Receiver<io::Result<(CutHeader, Meta)>>>,
}
impl RaftSnapshotBuilder<Types> for Builder {
    type SnapshotData = Image;
    async fn build_snapshot(&mut self) -> io::Result<Snap> {
        let (h, meta) = self
            .start
            .take()
            .ok_or_else(bad)?
            .await
            .map_err(|_| bad())??;
        let link = self.link.clone();
        let files = self.files.clone();
        tokio::task::spawn_blocking(move || {
            let tmp = tempfile::Builder::new()
                .suffix(".pending")
                .tempfile_in(&files.dir)?;
            let membership = pack(&meta)?;
            let next = || {
                send(&link, |s| s.capture(128).map_or(Part::End, Part::Chunk))
                    .and_then(|rx| rx.blocking_recv().map_err(|_| bad()))
                    .map_err(|_| crate::StorageError::Interrupted)
            };
            let (sink, plain) =
                snapshot::compress(tmp.reopen()?, &h, next, &membership).map_err(disk)?;
            let checks = (sink.len, sink.hash.finalize().into(), plain);
            files.publish(tmp, meta, checks)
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
        let start = send(&self.link, move |s| {
            let mut h = s.begin_cut().map_err(|_| bad())?;
            h.now = s.committed_now();
            if meta.last_log_id.map(|id| (id.index, id.leader_id.term)) != Some((h.index, h.term)) {
                return Err(bad());
            }
            Ok((h, meta))
        })
        .ok();
        Builder {
            files: self.files.clone(),
            link: self.link.clone(),
            start,
        }
    }
    async fn install_snapshot(&mut self, meta: &Meta, snapshot: Image) -> io::Result<()> {
        let files = self.files.clone();
        let incoming = meta.clone();
        let new = tokio::task::spawn_blocking(move || {
            let state = verify(&incoming, &snapshot)?;
            let mut tmp = tempfile::Builder::new()
                .suffix(".pending")
                .tempfile_in(&files.dir)?;
            io::copy(
                &mut crate::wal::Reader(&snapshot.file, 0),
                tmp.as_file_mut(),
            )?;
            if files.publish(tmp, incoming.clone(), snapshot.checks)?.meta != incoming {
                return Err(bad());
            }
            Ok(state)
        })
        .await??;
        let old = send(&self.link, move |s| std::mem::replace(s, new))?
            .await
            .map_err(|_| bad())?;
        tokio::task::spawn_blocking(move || drop(old)).await?;
        self.applied = meta.clone();
        Ok(())
    }
    async fn get_current_snapshot(&mut self) -> io::Result<Option<Snap>> {
        let files = self.files.clone();
        tokio::task::spawn_blocking(move || {
            let _guard = files.publication.blocking_lock();
            files.current()
        })
        .await?
    }
}
