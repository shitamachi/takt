use super::*;
use crate::{
    WalFile, WalIo,
    io::{atomic, read_file},
    wal,
};
use openraft::{
    EntryPayload, RaftLogReader,
    storage::{IOFlushed, LogState, RaftLogStorage},
};
use std::{
    collections::BTreeMap,
    io::IoSlice,
    ops::{Bound, RangeBounds},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};
use takt_core::ShardId;
use tokio::sync::{mpsc, oneshot};

// Bound pipelined writes even when the disk falls behind replication.
// The owner can coalesce at most one queue of callbacks before a barrier.
const QUEUE_DEPTH: usize = 64;

#[derive(Serialize, Deserialize, Default)]
struct HardState {
    identity: [u8; 32],
    vote: Option<Vote>,
    committed: Option<Id>,
    purged: Option<Id>,
}

#[derive(Serialize, Deserialize)]
enum Payload {
    Normal(Proposal),
    Membership(Vec<u8>),
    Blank,
}

fn frame(e: Entry) -> io::Result<Vec<u8>> {
    let p = match e.payload {
        EntryPayload::Normal(v) => Payload::Normal(v),
        EntryPayload::Blank => Payload::Blank,
        EntryPayload::Membership(v) => Payload::Membership(pack(&v)?),
    };
    let mut bytes = vec![0; 24];
    postcard::to_io(&(e.log_id.leader_id.term, p), &mut bytes).map_err(|_| bad())?;
    wal::finalize(&mut bytes, 0, e.log_id.index).map_err(disk)?;
    Ok(bytes)
}

fn parse(index: u64, b: &[u8]) -> io::Result<Entry> {
    let (term, p): (u64, Payload) = crate::decode(b).map_err(disk)?;
    let payload = match p {
        Payload::Normal(v) => EntryPayload::Normal(v),
        Payload::Blank => EntryPayload::Blank,
        Payload::Membership(v) => EntryPayload::Membership(crate::decode(&v).map_err(disk)?),
    };
    Ok(Entry {
        log_id: Id::new(
            openraft::alias::CommittedLeaderIdOf::<Types>::new(term),
            index,
        ),
        payload,
    })
}

struct Slot {
    id: Id,
    first: u64,
    offset: u64,
    size: usize,
}

/// Called on the WAL owner thread. Byte counts exclude hard state.
pub trait WalObserver: Send + Sync {
    fn usage(&self, bytes: u64);
    fn batch_size(&self, _entries: usize) {}
    fn flushed(&self, frame_bytes: u64, elapsed: Duration);
}

// The shard identity, path and exclusive lock travel together. A caller
// cannot accidentally attach a snapshot builder to a different volume.
struct Volume<D: WalIo> {
    shard: ShardId,
    dir: PathBuf,
    _lock: D::File,
}

impl<D: WalIo> Volume<D> {
    fn open(d: &D, root: &Path, identity: &[u8], shard: ShardId) -> io::Result<(Self, [u8; 32])> {
        d.create_dir(root)?;
        let name = if shard.0 == 1 {
            "node.lock".to_owned()
        } else {
            format!("node-{}.lock", shard.0)
        };
        let mut lock = d.open_or_create(&root.join(name))?;
        lock.try_lock().map_err(disk)?;
        let token = encode(&("takt-ha-v1", identity))?;
        // A compiled budget may exceed 64 KiB. Bound the read by the local
        // expected encoding, never by an untrusted length from the volume.
        if lock.is_empty()? {
            lock.write_vectored_all(&[IoSlice::new(&token)])?;
            lock.sync_data()?;
            d.sync_dir(root)?;
        } else if read_file(&lock, token.len() as u64).map_err(disk)? != token {
            return Err(bad());
        }
        let dir = super::directory(root, shard);
        for path in [
            root.join("shards"),
            dir.clone(),
            dir.join("wal"),
            dir.join("snapshots"),
        ] {
            d.create_dir(&path)?;
        }
        use sha2::Digest;
        let identity: [u8; 32] = sha2::Sha256::digest(&token).into();
        Ok((
            Self {
                shard,
                dir,
                _lock: lock,
            },
            identity,
        ))
    }
}

struct Journal<D: WalIo> {
    volume: Arc<Volume<D>>,
    commits: Option<CommitLog>,
    used: u64,
    observer: Option<Arc<dyn WalObserver>>,
    disk: D,
    hard: HardState,
    limit: u64,
    slots: BTreeMap<u64, Slot>,
    segments: BTreeMap<u64, u64>,
    active: Option<D::File>,
}

impl<D: WalIo> Journal<D> {
    fn open(
        d: D,
        root: &Path,
        identity: &[u8],
        limit: u64,
        shard: ShardId,
        commits: Option<CommitLog>,
    ) -> io::Result<Self> {
        if !(512..=1 << 30).contains(&limit) {
            return Err(bad());
        }
        let (volume, identity) = Volume::open(&d, root, identity, shard)?;
        let dir = volume.dir.as_path();
        if d.list_dir(dir)?.iter().any(|s| s == "shard.meta.pending") {
            d.remove(&dir.join("shard.meta.pending"))?;
            d.sync_dir(dir)?;
        }
        let mut hard = match d.open(&dir.join("shard.meta")) {
            Ok(f) => checked(&read_file(&f, 65536).map_err(disk)?)?,
            Err(e)
                if e.kind() == io::ErrorKind::NotFound
                    && d.list_dir(&dir.join("wal"))?.is_empty()
                    && d.list_dir(&dir.join("snapshots"))?.is_empty() =>
            {
                let state = HardState {
                    identity,
                    ..Default::default()
                };
                atomic(&d, dir, "shard.meta", &encode(&state)?).map_err(disk)?;
                state
            }
            Err(e) => return Err(e),
        };
        if hard.identity != identity {
            return Err(bad());
        }
        if let Some(id) = commits.as_ref().and_then(|c| c.initial(&identity)) {
            hard.committed = hard.committed.max(Some(id));
        }
        let mut j = Self {
            commits,
            volume: Arc::new(volume),
            used: 0,
            observer: None,
            disk: d,
            hard,
            limit,
            slots: BTreeMap::new(),
            segments: BTreeMap::new(),
            active: None,
        };
        j.recover()?;
        Ok(j)
    }

    fn resize(&mut self, first: u64, len: u64) {
        let previous = self.segments.insert(first, len).unwrap_or_default();
        self.used = self.used - previous + len;
    }

    fn report_usage(&self) {
        if let Some(o) = &self.observer {
            o.usage(self.used);
        }
    }

    fn flush(&self, file: &mut D::File, written: u64, entries: usize) -> io::Result<()> {
        let start = Instant::now();
        file.sync_data()?;
        crate::observe_sync(start.elapsed(), entries);
        if let Some(o) = &self.observer {
            o.flushed(written, start.elapsed());
            o.batch_size(entries);
            o.usage(self.used);
        }
        Ok(())
    }

    fn path(&self, first: u64) -> PathBuf {
        self.volume.dir.join("wal").join(format!("{first:016}.seg"))
    }

    fn save(&self) -> io::Result<()> {
        atomic(
            &self.disk,
            &self.volume.dir,
            "shard.meta",
            &encode(&self.hard)?,
        )
        .map_err(disk)
    }

    fn last(&self) -> Option<Id> {
        self.slots
            .last_key_value()
            .map(|(_, v)| v.id)
            .or(self.hard.purged)
    }

    fn next(&self) -> u64 {
        self.last().map_or(0, |v| v.index.saturating_add(1))
    }

    fn recover(&mut self) -> io::Result<()> {
        let dir = self.volume.dir.join("wal");
        let mut files = vec![];
        for file in self.disk.list_dir(&dir)? {
            if file.ends_with(".pending") {
                self.disk.remove(&dir.join(file))?;
                self.disk.sync_dir(&dir)?;
                continue;
            }
            let first = file
                .strip_suffix(".seg")
                .ok_or_else(bad)?
                .parse::<u64>()
                .map_err(|_| bad())?;
            files.push(first);
        }
        files.sort_unstable();
        for (i, &first) in files.iter().enumerate() {
            let mut f = self.disk.open(&self.path(first))?;
            let b = read_file(&f, 1 << 30).map_err(disk)?;
            if b.get(..32)
                != Some(
                    wal::segment(self.volume.shard, first, wal::u64_at(&b, 24).map_err(disk)?)
                        .as_slice(),
                )
            {
                return Err(bad());
            }
            let mut at = 32;
            let mut index = first;
            while let Some(rest) = b.get(at..).filter(|b| !b.is_empty()) {
                let Some((size, body)) = valid(rest) else {
                    if self.hard.committed.is_some_and(|c| index <= c.index)
                        || i + 1 != files.len()
                        || rest.len() > (4 << 20) + 24
                        || wal::later_frame(rest)
                    {
                        return Err(bad());
                    }
                    f.truncate(at as u64)?;
                    f.sync_data()?;
                    break;
                };
                if wal::u64_at(rest, 8).map_err(disk)? != index {
                    return Err(bad());
                }
                if self.hard.purged.is_none_or(|v| index > v.index) {
                    if index != self.next() {
                        return Err(bad());
                    }
                    let id = parse(index, body)?.log_id;
                    self.slots.insert(
                        index,
                        Slot {
                            id,
                            first,
                            offset: at as u64,
                            size,
                        },
                    );
                }
                at += size;
                index = index.checked_add(1).ok_or_else(bad)?;
            }
            self.resize(first, at as u64);
        }
        if self.hard.committed.is_some_and(|id| {
            id.index >= self.next() || self.slots.get(&id.index).is_some_and(|s| s.id != id)
        }) {
            return Err(bad());
        }
        // A crash between durable purge and unlink must never cause the next
        // entry after a snapshot to be appended across an index gap.
        if let Some(id) = self.hard.purged {
            self.cleanup(id)?;
        }
        Ok(())
    }

    fn append(&mut self, entries: Vec<Entry>) -> io::Result<()> {
        let mut active = self.active.take();
        let mut written = 0;
        let mut count = 0;
        for e in entries {
            let id = e.log_id;
            if id.index != self.next() {
                return Err(bad());
            }
            let b = frame(e)?;
            let size = b.len();
            let (first, offset) = match self.segments.last_key_value() {
                Some((&first, &len)) if len + size as u64 <= self.limit && first <= id.index => {
                    (first, len)
                }
                _ => {
                    if let Some(mut f) = active.take()
                        && count > 0
                    {
                        self.flush(&mut f, written, count)?;
                        count = 0;
                        written = 0;
                    }
                    let path = self.path(id.index);
                    let name = path.file_name().and_then(|s| s.to_str()).ok_or_else(bad)?;
                    atomic(
                        &self.disk,
                        &self.volume.dir.join("wal"),
                        name,
                        &wal::segment(self.volume.shard, id.index, 0),
                    )
                    .map_err(disk)?;
                    (id.index, 32)
                }
            };
            if active.is_none() {
                active = Some(self.disk.open(&self.path(first))?);
            }
            let f = active.as_mut().ok_or_else(bad)?;
            f.write_vectored_all(&[IoSlice::new(&b)])?;
            count += 1;
            written += size as u64;
            self.resize(first, offset + size as u64);
            self.slots.insert(
                id.index,
                Slot {
                    id,
                    first,
                    offset,
                    size,
                },
            );
        }
        if let Some(mut file) = active {
            if count > 0 {
                self.flush(&mut file, written, count)?;
            }
            self.active = Some(file);
        }
        Ok(())
    }

    fn read(&self, s: &Slot) -> io::Result<Entry> {
        let f = self.disk.open(&self.path(s.first))?;
        let mut b = vec![0; s.size];
        std::io::Read::read_exact(&mut wal::Reader(&f, s.offset), &mut b)?;
        let (_, body) = valid(&b).ok_or_else(bad)?;
        if wal::u64_at(&b, 8).map_err(disk)? != s.id.index {
            return Err(bad());
        }
        let e = parse(s.id.index, body)?;
        if e.log_id != s.id {
            return Err(bad());
        }
        Ok(e)
    }

    fn remove(&mut self, first: u64) -> io::Result<()> {
        if self
            .segments
            .last_key_value()
            .is_some_and(|(&id, _)| id == first)
        {
            self.active = None;
        }
        self.disk.remove(&self.path(first))?;
        self.disk.sync_dir(&self.volume.dir.join("wal"))?;
        self.used -= self.segments.remove(&first).ok_or_else(bad)?;
        self.report_usage();
        Ok(())
    }

    fn truncate(&mut self, keep: Option<Id>) -> io::Result<()> {
        self.active = None;
        let from = keep.map_or(0, |l| l.index.saturating_add(1));
        if self.hard.committed.is_some_and(|v| v.index >= from) {
            return Err(bad());
        }
        while let Some((&f, _)) = self.segments.last_key_value().filter(|(i, _)| **i >= from) {
            self.remove(f)?;
        }
        if let Some(s) = self.slots.get(&from)
            && s.first < from
        {
            let mut f = self.disk.open(&self.path(s.first))?;
            f.truncate(s.offset)?;
            f.sync_data()?;
            self.resize(s.first, s.offset);
            self.report_usage();
        }
        self.slots.split_off(&from);
        Ok(())
    }

    fn purge(&mut self, id: Id) -> io::Result<()> {
        if self.hard.purged.is_some_and(|v| v.index >= id.index) {
            return Ok(());
        }
        self.hard.purged = Some(id);
        self.save()?;
        self.slots = self.slots.split_off(&id.index.saturating_add(1));
        self.cleanup(id)
    }

    fn cleanup(&mut self, id: Id) -> io::Result<()> {
        let keep = self.slots.first_key_value().map(|(_, s)| s.first);
        while let Some((&f, _)) = self
            .segments
            .first_key_value()
            .filter(|(i, _)| Some(**i) != keep && **i <= id.index)
        {
            self.remove(f)?;
        }
        Ok(())
    }
}

fn valid(b: &[u8]) -> Option<(usize, &[u8])> {
    if !wal::valid_header(b) {
        return None;
    }
    let size = wal::u32_at(b, 4).ok()? as usize;
    if size > 4 << 20 {
        return None;
    }
    let body = b.get(24..24 + size)?;
    (crc32c::crc32c(body) == wal::u32_at(b, 20).ok()?).then_some((24 + size, body))
}

// Dropping any queued callback (including a send to a failed writer) must
// notify Raft. A failed sync cannot be acknowledged as durable.
struct PendingFlush(Option<IOFlushed<Types>>);

impl Drop for PendingFlush {
    fn drop(&mut self) {
        if let Some(callback) = self.0.take() {
            callback.io_completed(Err(io::Error::other("WAL unavailable")));
        }
    }
}

type Barrier<D> = Box<dyn FnOnce(&mut Journal<D>) -> io::Result<()> + Send>;

enum Request<D: WalIo> {
    Append(Vec<Entry>, PendingFlush),
    Barrier(Barrier<D>),
}

impl<D: WalIo> Journal<D> {
    fn run(mut self, mut rx: mpsc::Receiver<Request<D>>) -> io::Result<()> {
        let mut callbacks = Vec::new();
        while let Some(request) = rx.blocking_recv() {
            let (mut entries, first) = match request {
                Request::Barrier(call) => {
                    call(&mut self)?;
                    continue;
                }
                Request::Append(entries, first) => (entries, first),
            };
            callbacks.push(first);
            let mut barrier = None;
            while entries.len() < 128 && callbacks.len() < QUEUE_DEPTH {
                match rx.try_recv() {
                    Ok(Request::Append(more, callback)) => {
                        entries.extend(more);
                        callbacks.push(callback);
                    }
                    Ok(Request::Barrier(call)) => {
                        barrier = Some(call);
                        break;
                    }
                    Err(_) => break,
                }
            }
            self.append(entries)?;
            for mut pending in callbacks.drain(..) {
                if let Some(callback) = pending.0.take() {
                    callback.io_completed(Ok(()));
                }
            }
            if let Some(call) = barrier {
                call(&mut self)?;
            }
        }
        Ok(())
    }
}

pub struct TaktLogStore<D: WalIo> {
    volume: Arc<Volume<D>>,
    tx: mpsc::Sender<Request<D>>,
    worker: Option<IoThread>,
}

impl<D: WalIo> Clone for TaktLogStore<D> {
    fn clone(&self) -> Self {
        Self {
            tx: self.tx.clone(),
            volume: self.volume.clone(),
            worker: None,
        }
    }
}

impl TaktLogStore<crate::LocalDisk> {
    pub(super) fn snapshot_location(&self) -> io::Result<(ShardId, PathBuf)> {
        Ok((
            self.volume.shard,
            std::path::absolute(self.volume.dir.join("snapshots"))?,
        ))
    }
}

impl<D: WalIo> TaktLogStore<D> {
    pub fn open(d: D, root: &Path, identity: &[u8], segment_bytes: u64) -> io::Result<Self> {
        Self::open_with_observer(d, root, identity, segment_bytes, None)
    }

    pub fn open_with_observer(
        d: D,
        root: &Path,
        identity: &[u8],
        segment_bytes: u64,
        observer: Option<Arc<dyn WalObserver>>,
    ) -> io::Result<Self> {
        Self::open_shard(d, root, identity, segment_bytes, observer, ShardId(1), None)
    }

    pub fn open_shard(
        d: D,
        root: &Path,
        identity: &[u8],
        segment_bytes: u64,
        observer: Option<Arc<dyn WalObserver>>,
        shard: ShardId,
        commits: Option<CommitLog>,
    ) -> io::Result<Self> {
        let mut journal = Journal::open(d, root, identity, segment_bytes, shard, commits)?;
        journal.observer = observer;
        journal.report_usage();
        let (tx, rx) = mpsc::channel(QUEUE_DEPTH);
        let volume = journal.volume.clone();
        let worker = IoThread::spawn("takt-raft-wal", move || journal.run(rx))?;
        Ok(Self {
            tx,
            worker: Some(worker),
            volume,
        })
    }

    /// Take before passing the store to OpenRaft. Reader clones have no thread.
    pub fn take_worker(&mut self) -> Option<IoThread> {
        self.worker.take()
    }

    async fn call<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Journal<D>) -> io::Result<T> + Send + 'static,
    ) -> io::Result<T> {
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(Request::Barrier(Box::new(move |j| {
                let result = f(j);
                let status = result
                    .as_ref()
                    .map(|_| ())
                    .map_err(|e| io::Error::from(e.kind()));
                let _ = tx.send(result);
                status
            })))
            .await
            .map_err(|_| bad())?;
        rx.await.map_err(|_| bad())?
    }
}

impl<D: WalIo> RaftLogReader<Types> for TaktLogStore<D> {
    async fn read_vote(&mut self) -> io::Result<Option<Vote>> {
        self.call(|j| Ok(j.hard.vote)).await
    }

    async fn try_get_log_entries<R: RangeBounds<u64> + Clone + fmt::Debug + Send>(
        &mut self,
        range: R,
    ) -> io::Result<Vec<Entry>> {
        let bounds: (Bound<u64>, Bound<u64>) =
            (range.start_bound().cloned(), range.end_bound().cloned());
        self.call(move |j| j.slots.range(bounds).map(|(_, s)| j.read(s)).collect())
            .await
    }
}

impl<D: WalIo> RaftLogStorage<Types> for TaktLogStore<D> {
    type LogReader = Self;
    async fn get_log_reader(&mut self) -> Self {
        self.clone()
    }

    async fn get_log_state(&mut self) -> io::Result<LogState<Types>> {
        self.call(|j| {
            Ok(LogState {
                last_purged_log_id: j.hard.purged,
                last_log_id: j.last(),
            })
        })
        .await
    }

    async fn save_vote(&mut self, v: &Vote) -> io::Result<()> {
        let vote = *v;
        self.call(move |j| {
            j.hard.vote = Some(vote);
            j.save()
        })
        .await
    }

    async fn save_committed(&mut self, c: Option<Id>) -> io::Result<()> {
        self.call(move |j| {
            if j.hard.committed == c {
                return Ok(());
            }
            j.hard.committed = c;
            if let (Some(commits), Some(id)) = (&j.commits, c) {
                commits.save(j.hard.identity, id)
            } else {
                j.save()
            }
        })
        .await
    }

    async fn read_committed(&mut self) -> io::Result<Option<Id>> {
        self.call(|j| Ok(j.hard.committed)).await
    }

    async fn append<I>(&mut self, entries: I, callback: IOFlushed<Types>) -> io::Result<()>
    where
        I: IntoIterator<Item = Entry> + Send,
        I::IntoIter: Send,
    {
        let flush = PendingFlush(Some(callback));
        let permit = self.tx.reserve().await.map_err(|_| bad())?;
        permit.send(Request::Append(entries.into_iter().collect(), flush));
        Ok(())
    }

    async fn truncate_after(&mut self, last: Option<Id>) -> io::Result<()> {
        self.call(move |j| j.truncate(last)).await
    }

    async fn purge(&mut self, id: Id) -> io::Result<()> {
        self.call(move |j| j.purge(id)).await
    }
}

pub(crate) fn seed_raft_log(
    root: &Path,
    identity: &[u8],
    shard: ShardId,
    log_id: Id,
    bootstrap_node: u64,
) -> io::Result<()> {
    let d = crate::LocalDisk;
    let (volume, identity) = Volume::open(&d, root, identity, shard)?;
    let dir = volume.dir.as_path();
    if d.open(&dir.join("shard.meta")).is_ok()
        || !d.list_dir(&dir.join("wal"))?.is_empty()
        || !d.list_dir(&dir.join("snapshots"))?.is_empty()
    {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "target shard already initialized",
        ));
    }
    let state = HardState {
        identity,
        vote: Some(Vote::new_committed(log_id.leader_id.term, bootstrap_node)),
        committed: Some(log_id),
        purged: Some(log_id),
    };
    atomic(&d, dir, "shard.meta", &encode(&state)?).map_err(disk)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use crate::SimDisk;

    fn entry(index: u64, term: u64) -> Entry {
        Entry {
            log_id: Id::new(
                openraft::alias::CommittedLeaderIdOf::<Types>::new(term),
                index,
            ),
            payload: EntryPayload::Blank,
        }
    }

    fn open(d: SimDisk) -> io::Result<Journal<SimDisk>> {
        Journal::open(d, Path::new("replica"), b"test", 512, ShardId(1), None)
    }

    #[test]
    fn large_volume_identity_survives_import_and_reopen() {
        let root = tempfile::tempdir().unwrap();
        let shard = ShardId(1);
        let id = entry(1, 1).log_id;
        let mut identity = vec![7; (64 << 10) + 1];
        let open = |identity: &[u8]| {
            Journal::open(crate::LocalDisk, root.path(), identity, 512, shard, None)
        };
        seed_raft_log(root.path(), &identity, shard, id, 1).unwrap();
        for _ in 0..2 {
            let journal = open(&identity).unwrap();
            assert_eq!(journal.hard.committed, Some(id));
        }
        assert_eq!(
            seed_raft_log(root.path(), &identity, shard, id, 1)
                .unwrap_err()
                .kind(),
            io::ErrorKind::AlreadyExists
        );
        *identity.last_mut().unwrap() = 8;
        assert!(open(&identity).is_err());
        identity.truncate(8);
        assert!(open(&identity).is_err());
    }

    #[test]
    fn durable_vote_segment_rotation_conflict_and_install_gap() {
        let d = SimDisk::default();
        let mut j = open(d.clone()).unwrap();
        j.hard.vote = Some(Vote::new(4, 1));
        j.save().unwrap();
        j.append((0..60).map(|i| entry(i, 3)).collect()).unwrap();
        assert!(j.segments.len() > 1);
        assert_eq!(j.used, j.segments.values().sum::<u64>());
        j.hard.committed = Some(entry(21, 3).log_id);
        j.save().unwrap();
        assert!(j.truncate(Some(entry(20, 3).log_id)).is_err());
        j.truncate(Some(entry(25, 3).log_id)).unwrap();
        assert_eq!(j.used, j.segments.values().sum::<u64>());
        j.append(vec![entry(26, 4)]).unwrap();
        j.purge(entry(20, 3).log_id).unwrap();
        let mut j = open(d.durable_image()).unwrap();
        assert_eq!(j.slots.len(), 6);
        assert_eq!(j.used, j.segments.values().sum::<u64>());
        assert_eq!(j.last(), Some(entry(26, 4).log_id));
        assert_eq!(j.hard.vote, Some(Vote::new(4, 1)));
        // A snapshot can skip the entire local log. Crash after the metadata
        // barrier, before deleting the now-obsolete segments.
        j.hard.purged = Some(entry(100, 4).log_id);
        j.save().unwrap();
        let mut j = open(j.disk.durable_image()).unwrap();
        assert!(j.segments.is_empty());
        assert_eq!(j.used, 0);
        j.append(vec![entry(101, 4)]).unwrap();
        assert_eq!(
            open(j.disk.durable_image()).unwrap().last(),
            Some(entry(101, 4).log_id)
        );
    }
    #[test]
    fn committed_crc_corruption_is_never_a_torn_tail() {
        let d = SimDisk::default();
        let mut j = open(d.clone()).unwrap();
        j.append(vec![entry(0, 0), entry(1, 1)]).unwrap();
        j.hard.committed = j.last();
        j.save().unwrap();
        let img = d.durable_image();
        img.flip(&j.path(0), j.slots.get(&1).unwrap().offset as usize + 24)
            .unwrap();
        assert!(open(img).is_err());
        let img = d.durable_image();
        img.flip(&j.volume.dir.join("shard.meta"), 0).unwrap();
        assert!(open(img).is_err());
    }

    #[tokio::test]
    async fn failed_sync_fails_the_entire_queued_group() {
        use openraft::type_config::TypeConfigExt;
        let disk = SimDisk::default();
        let mut journal = open(disk.clone()).unwrap();
        journal.append(vec![entry(0, 1)]).unwrap();
        disk.fail_next_sync();
        let (tx, rx) = mpsc::channel(QUEUE_DEPTH);
        let mut replies = Vec::new();
        for index in 1..=3 {
            let (done, reply) = Types::oneshot();
            replies.push(reply);
            let callback = PendingFlush(Some(IOFlushed::signal(done)));
            assert!(
                tx.try_send(Request::Append(vec![entry(index, 1)], callback))
                    .is_ok()
            );
        }
        drop(tx);
        assert!(
            tokio::task::spawn_blocking(move || journal.run(rx))
                .await
                .unwrap()
                .is_err()
        );
        for reply in replies {
            assert!(reply.await.unwrap().is_err());
        }
        assert_eq!(
            open(disk.durable_image()).unwrap().last(),
            Some(entry(0, 1).log_id)
        );
    }

    #[tokio::test]
    async fn cancelling_admission_to_a_full_wal_fails_only_the_waiting_callback() {
        use openraft::type_config::TypeConfigExt;
        let journal = open(SimDisk::default()).unwrap();
        let (tx, mut rx) = mpsc::channel(1);
        let mut log = TaktLogStore::<SimDisk> {
            tx,
            volume: journal.volume.clone(),
            worker: None,
        };
        let (first, mut queued) = Types::oneshot();
        log.append([entry(0, 1)], IOFlushed::signal(first))
            .await
            .unwrap();
        let (second, cancelled) = Types::oneshot();
        let waiting = log.append([entry(1, 1)], IOFlushed::signal(second));
        assert!(futures_util::FutureExt::now_or_never(waiting).is_none());
        assert!(cancelled.await.unwrap().is_err());
        assert!(futures_util::FutureExt::now_or_never(&mut queued).is_none());
        drop(log);
        let only = rx.recv().await.unwrap();
        assert!(rx.recv().await.is_none());
        drop(only);
        assert!(queued.await.unwrap().is_err());
    }
}
