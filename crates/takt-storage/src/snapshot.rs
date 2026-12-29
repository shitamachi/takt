use crate::{
    io::{atomic, read_file},
    wal::{Reader, segments},
    *,
};
use StorageError::*;
use sha2::{Digest, Sha256};
use std::{
    io::{IoSlice, Read, Write},
    sync::mpsc::{self, Receiver, SyncSender, TrySendError},
    thread,
};
use takt_core::{CutHeader, Restore, SnapshotChunk};

const MAGIC: &[u8; 6] = b"TKSN\x01\x00";
const LIMIT: usize = 128 << 20;
fn name(term: u64, index: u64) -> String {
    format!("snap-{term:016x}-{index:016x}.zst")
}
fn pack<T: serde::Serialize>(v: &T) -> Result<Vec<u8>> {
    postcard::to_stdvec(v).map_err(|_| TooLarge)
}

pub(crate) struct Sink<F> {
    pub(crate) file: F,
    pub(crate) hash: Sha256,
    pub(crate) len: u64,
}
impl<F: WalFile> Write for Sink<F> {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        self.file.write_vectored_all(&[IoSlice::new(b)])?;
        self.hash.update(b);
        self.len += b.len() as u64;
        Ok(b.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SnapshotProgress {
    Idle,
    Capturing,
    Backpressure,
    Publishing,
    Published(u64),
}
pub(crate) enum Part {
    Chunk(SnapshotChunk),
    End,
}
pub(crate) struct Task {
    send: Option<SyncSender<Part>>,
    pending: Option<Part>,
    result: Receiver<Result<u64>>,
}
struct Start {
    header: CutHeader,
    input: Receiver<Part>,
    before: u64,
    reply: mpsc::Sender<Result<u64>>,
}
/// Keep thread creation and teardown out of the cooperative actor turns.
pub(crate) struct Encoder {
    sender: Option<SyncSender<Start>>,
    join: Option<thread::JoinHandle<()>>,
}
impl Encoder {
    pub(crate) fn new<D: WalIo>(shared: Arc<Shared<D>>) -> Result<Self> {
        let (sender, rx) = mpsc::sync_channel::<Start>(1);
        let join = thread::Builder::new()
            .name(format!("takt-snapshot-{}", shared.shard.0))
            .spawn(move || {
                while let Ok(task) = rx.recv() {
                    let result = write(shared.clone(), task.header, task.input, task.before);
                    let _ = task.reply.send(result);
                }
            })?;
        Ok(Self {
            sender: Some(sender),
            join: Some(join),
        })
    }
}
impl Drop for Encoder {
    fn drop(&mut self) {
        self.sender.take();
        if let Some(h) = self.join.take() {
            let _ = h.join();
        }
    }
}
impl<D: WalIo> Storage<D> {
    pub fn start_snapshot(&mut self, state: &mut ShardState) -> Result<()> {
        if self.snapshot.is_some() {
            return Err(Busy);
        }
        if state.shard() != self.shared.shard
            || state.index() > self.durable_index()
            || state.index() <= self.shared.cut.load(Ordering::Acquire)
        {
            return Err(Invalid);
        }
        self.shared.capture_ns.store(0, Ordering::Release);
        let header = state.begin_cut().map_err(|_| Busy)?;
        let (send, rx) = mpsc::sync_channel(3);
        let before = self.shared.unsnapped.load(Ordering::Acquire);
        let (reply, result) = mpsc::channel();
        let start = Start {
            header,
            input: rx,
            before,
            reply,
        };
        if self
            .encoder
            .sender
            .as_ref()
            .is_none_or(|tx| tx.try_send(start).is_err())
        {
            state.abort_cut();
            return Err(Interrupted);
        }
        self.snapshot = Some(Task {
            send: Some(send),
            pending: None,
            result,
        });
        Ok(())
    }
    /// Call between actor turns. A full channel retains a single chunk and
    /// yields immediately. The actor never waits for compression or fsync.
    pub fn pump(&mut self, state: &mut ShardState) -> Result<SnapshotProgress> {
        use SnapshotProgress::*;
        if self.snapshot.is_none() {
            if !self.snapshot_due() {
                return Ok(Idle);
            }
            self.start_snapshot(state)?;
        }
        let task = self.snapshot.as_mut().ok_or(Interrupted)?;
        match task.result.try_recv() {
            Err(mpsc::TryRecvError::Empty) => (),
            result => {
                self.snapshot = None;
                state.abort_cut();
                return result.unwrap_or(Err(Interrupted)).map(Published);
            }
        }
        let Some(send) = &task.send else {
            return Ok(Publishing);
        };
        let part = task.pending.take().unwrap_or_else(|| {
            let start = std::time::Instant::now();
            let part = state.capture(128).map_or(Part::End, Part::Chunk);
            self.shared
                .capture_ns
                .fetch_add(start.elapsed().as_nanos() as u64, Ordering::Release);
            part
        });
        let end = matches!(part, Part::End);
        match send.try_send(part) {
            Ok(()) if end => {
                task.send = None;
                Ok(Publishing)
            }
            Ok(()) => Ok(Capturing),
            Err(TrySendError::Full(p)) => {
                task.pending = Some(p);
                Ok(Backpressure)
            }
            Err(TrySendError::Disconnected(_)) => {
                task.send = None;
                Ok(Publishing)
            }
        }
    }
}
fn write<D: WalIo>(
    s: Arc<Shared<D>>,
    h: CutHeader,
    rx: Receiver<Part>,
    before: u64,
) -> Result<u64> {
    let dir = s.dir.join("snapshots");
    let path = dir.join(name(h.term, h.index));
    let tmp = path.with_extension("pending");
    let mut file = s.disk.open_or_create(&tmp)?;
    file.truncate(0)?;
    let start = std::time::Instant::now();
    let (mut sink, plain) = compress(file, &h, || rx.recv().map_err(|_| Interrupted), &[])?;

    s.compress_ns
        .store(start.elapsed().as_nanos() as u64, Ordering::Release);
    let publish = std::time::Instant::now();
    sink.file.sync_data()?;
    s.disk.rename(&tmp, &path)?;
    s.disk.sync_dir(&dir)?;
    let mut manifest = b"TKMF\x01\x00".to_vec();
    manifest.extend(h.term.to_le_bytes());
    manifest.extend(h.index.to_le_bytes());
    manifest.extend(sink.len.to_le_bytes());
    manifest.extend(sink.hash.finalize());
    manifest.extend(plain);
    manifest.extend(crc32c::crc32c(&manifest).to_le_bytes());
    atomic(&s.disk, &dir, "manifest.bin", &manifest)?;
    s.cut.store(h.index, Ordering::Release);
    s.unsnapped.fetch_sub(before, Ordering::Release);
    // Segment n is sealed when its successor has a durable header.
    let wal = s.dir.join("wal");
    let files = segments(&s)?;
    for ((_, p), (next, _)) in files.iter().zip(files.iter().skip(1)) {
        if *next > h.index.saturating_add(1) {
            break;
        }
        let len = s.disk.open(p)?.len()?;
        s.disk.remove(p)?;
        s.used.fetch_sub(len, Ordering::Release);
    }
    s.disk.sync_dir(&wal)?;
    for old in s.disk.list_dir(&dir)? {
        if old.starts_with("snap-") && old.ends_with(".zst") && dir.join(&old) != path {
            s.disk.remove(&dir.join(old))?;
        }
    }
    s.disk.sync_dir(&dir)?;
    s.publish_ns
        .store(publish.elapsed().as_nanos() as u64, Ordering::Release);
    Ok(h.index)
}
/// Hash the compressed bytes as the decoder consumes the snapshot.
struct HashingReader<R> {
    inner: R,
    hash: Sha256,
}
impl<R: Read> Read for HashingReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(buf)?;
        self.hash
            .update(buf.get(..n).ok_or(std::io::ErrorKind::InvalidData)?);
        Ok(n)
    }
}

fn take<const N: usize>(r: &mut impl Read) -> Result<[u8; N]> {
    let mut b = [0; N];
    r.read_exact(&mut b).map_err(|_| Corrupted)?;
    Ok(b)
}
fn block(r: &mut impl Read, hash: &mut Sha256, b: &mut Vec<u8>) -> Result<bool> {
    let len = take::<4>(r)?;
    hash.update(len);
    let n = u32::from_le_bytes(len) as usize;
    if n > LIMIT {
        return Err(Corrupted);
    }
    b.resize(n, 0);
    r.read_exact(b).map_err(|_| Corrupted)?;
    hash.update(b);
    Ok(n != 0)
}
pub(crate) fn recover<D: WalIo>(s: &Shared<D>) -> Result<ShardState> {
    let dir = s.dir.join("snapshots");
    let mf = match s.disk.open(&dir.join("manifest.bin")) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return ShardState::new(s.shard, s.config.budget.clone()).map_err(|_| Invalid);
        }
        Err(e) => return Err(e.into()),
    };
    let data = read_file(&mf, 98)?;
    let mut m = data.as_slice();
    if take::<6>(&mut m)? != *b"TKMF\x01\x00" {
        return Err(Corrupted);
    }
    let term = u64::from_le_bytes(take(&mut m)?);
    let index = u64::from_le_bytes(take(&mut m)?);
    let len = u64::from_le_bytes(take(&mut m)?);
    let compressed = take::<32>(&mut m)?;
    let plain = take::<32>(&mut m)?;
    if crc32c::crc32c(data.get(..94).ok_or(Corrupted)?) != u32::from_le_bytes(take(&mut m)?) {
        return Err(Corrupted);
    }
    let file = s
        .disk
        .open(&dir.join(name(term, index)))
        .map_err(|_| Corrupted)?;
    restore(&file, s.shard, term, index, (len, compressed, plain), &[])
}
pub(crate) fn restore(
    file: &impl WalFile,
    shard: ShardId,
    term: u64,
    index: u64,
    checks: (u64, [u8; 32], [u8; 32]),
    membership: &[u8],
) -> Result<ShardState> {
    let (len, compressed, plain) = checks;
    if file.len()? != len {
        return Err(Corrupted);
    }
    let mut dec = zstd_native::Decoder::new(HashingReader {
        inner: Reader(file, 0),
        hash: Sha256::new(),
    });
    let prefix = take::<30>(&mut dec)?;
    let mut p = prefix.as_slice();
    if take::<6>(&mut p)? != *MAGIC
        || u32::from_le_bytes(take(&mut p)?) != shard.0
        || u64::from_le_bytes(take(&mut p)?) != term
        || u64::from_le_bytes(take(&mut p)?) != index
        || u32::from_le_bytes(take(&mut p)?) as usize != membership.len()
    {
        return Err(Corrupted);
    }
    let mut hash = Sha256::new();
    hash.update(prefix);
    let mut actual = vec![0; membership.len()];
    dec.read_exact(&mut actual)?;
    if actual != membership {
        return Err(Corrupted);
    }
    hash.update(actual);
    let mut b = Vec::new();
    block(&mut dec, &mut hash, &mut b)?;
    let h: CutHeader = decode(&b)?;
    if h.shard != shard || h.index != index || h.term != term {
        return Err(Corrupted);
    }
    let count = h.monitors;
    let mut remaining = h.records;
    let mut restore = Restore::new(h).map_err(|_| Corrupted)?;
    while block(&mut dec, &mut hash, &mut b)? {
        let chunk: SnapshotChunk = decode(&b)?;
        remaining = remaining.checked_sub(chunk.len()).ok_or(Corrupted)?;
        restore.extend(chunk);
    }
    if hash.finalize().as_slice() != plain
        || take::<32>(&mut dec)? != plain
        || dec.read(&mut [0]).map_err(|_| Corrupted)? != 0
    {
        return Err(Corrupted);
    }
    // EOF, both hashes and the exact input length must agree before publishing.
    let reader = dec.into_inner().into_inner();
    if reader.inner.1 != len || reader.hash.finalize().as_slice() != compressed {
        return Err(Corrupted);
    }
    let state = restore.finish();
    if state.monitors().len() != count || remaining != 0 {
        return Err(Corrupted);
    }
    Ok(state)
}

pub(crate) fn compress<F: WalFile>(
    file: F,
    h: &CutHeader,
    mut next: impl FnMut() -> Result<Part>,
    membership: &[u8],
) -> Result<(Sink<F>, [u8; 32])> {
    let mut enc = zstd_native::Encoder::new(
        Sink {
            file,
            hash: Sha256::new(),
            len: 0,
        },
        3,
    );
    let mut hash = Sha256::new();
    let mut bytes = MAGIC.to_vec();
    bytes.extend(h.shard.0.to_le_bytes());
    bytes.extend(h.term.to_le_bytes());
    bytes.extend(h.index.to_le_bytes());
    bytes.extend((membership.len() as u32).to_le_bytes());
    bytes.extend(membership);
    let header = pack(h)?;
    bytes.extend((header.len() as u32).to_le_bytes());
    bytes.extend(header);
    hash.update(&bytes);
    enc.write_all(&bytes)?;
    let mut remaining = h.records;
    while let Part::Chunk(chunk) = next()? {
        remaining = remaining.checked_sub(chunk.len()).ok_or(Interrupted)?;
        bytes.clear();
        postcard::to_io(&chunk, &mut bytes).map_err(|_| TooLarge)?;
        if bytes.len() > LIMIT {
            return Err(TooLarge);
        }
        let size = (bytes.len() as u32).to_le_bytes();
        hash.update(size);
        hash.update(&bytes);
        enc.write_all(&size)?;
        enc.write_all(&bytes)?;
    }
    if remaining != 0 {
        return Err(Interrupted);
    }
    hash.update([0; 4]);
    enc.write_all(&[0; 4])?;
    let plain = hash.finalize();
    enc.write_all(&plain)?;
    Ok((enc.finish()?, plain.into()))
}

pub(crate) fn seed_standalone(
    root: &Path,
    node_id: [u8; 16],
    shard: ShardId,
    state: &mut ShardState,
) -> Result<()> {
    if state.shard() != shard || state.term() == 0 || state.index() == 0 {
        return Err(Invalid);
    }
    let disk = LocalDisk;
    disk.create_dir(root)?;
    let mut lock = disk.open_or_create(&root.join("node.lock"))?;
    WalFile::try_lock(&mut lock)?;
    if lock.is_empty()? {
        lock.write_vectored_all(&[IoSlice::new(&node_id)])?;
        lock.sync_data()?;
        disk.sync_dir(root)?;
    } else if read_file(&lock, 16)? != node_id {
        return Err(Identity);
    }
    let shards = root.join("shards");
    let dir = shards.join(format!("shard-{:08x}", shard.0));
    let wal_dir = dir.join("wal");
    let snap_dir = dir.join("snapshots");
    for p in [&shards, &dir, &wal_dir, &snap_dir] {
        disk.create_dir(p)?;
    }
    if disk.open(&dir.join("shard.meta")).is_ok()
        || !disk.list_dir(&wal_dir)?.is_empty()
        || !disk.list_dir(&snap_dir)?.is_empty()
    {
        return Err(Busy);
    }
    let mut meta = b"TKMT\x01\x00".to_vec();
    meta.extend(node_id);
    meta.extend(shard.0.to_le_bytes());
    meta.extend(crc32c::crc32c(&meta).to_le_bytes());
    atomic(&disk, &dir, "shard.meta", &meta)?;

    let header = state.begin_cut().map_err(|_| Busy)?;
    let path = snap_dir.join(name(header.term, header.index));
    let tmp = path.with_extension("pending");
    let mut file = disk.open_or_create(&tmp)?;
    file.truncate(0)?;
    let compressed = compress(
        file,
        &header,
        || Ok(state.capture(128).map_or(Part::End, Part::Chunk)),
        &[],
    );
    state.abort_cut();
    let (sink, plain) = compressed?;
    sink.file.sync_data()?;
    disk.rename(&tmp, &path)?;
    disk.sync_dir(&snap_dir)?;
    let mut manifest = b"TKMF\x01\x00".to_vec();
    manifest.extend(header.term.to_le_bytes());
    manifest.extend(header.index.to_le_bytes());
    manifest.extend(sink.len.to_le_bytes());
    manifest.extend(sink.hash.finalize());
    manifest.extend(plain);
    manifest.extend(crc32c::crc32c(&manifest).to_le_bytes());
    atomic(&disk, &snap_dir, "manifest.bin", &manifest)?;
    Ok(())
}

pub(crate) fn verify_standalone(root: &Path, shard: ShardId) -> Result<Option<ShardState>> {
    let dir = root
        .join("shards")
        .join(format!("shard-{:08x}", shard.0))
        .join("snapshots");
    let disk = LocalDisk;
    let mf = match disk.open(&dir.join("manifest.bin")) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let data = read_file(&mf, 98)?;
    let mut m = data.as_slice();
    if take::<6>(&mut m)? != *b"TKMF\x01\x00" {
        return Err(Corrupted);
    }
    let term = u64::from_le_bytes(take(&mut m)?);
    let index = u64::from_le_bytes(take(&mut m)?);
    let len = u64::from_le_bytes(take(&mut m)?);
    let compressed = take::<32>(&mut m)?;
    let plain = take::<32>(&mut m)?;
    if crc32c::crc32c(data.get(..94).ok_or(Corrupted)?) != u32::from_le_bytes(take(&mut m)?) {
        return Err(Corrupted);
    }
    let file = disk
        .open(&dir.join(name(term, index)))
        .map_err(|_| Corrupted)?;
    restore(&file, shard, term, index, (len, compressed, plain), &[]).map(Some)
}
