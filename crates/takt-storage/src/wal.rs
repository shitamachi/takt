use crate::{io::atomic, *};
use StorageError::*;
use crc32c::crc32c;
use std::{
    io::{BufReader, IoSlice, Read},
    sync::mpsc::{self, Receiver, SyncSender, TryRecvError, TrySendError},
    thread,
};
use takt_core::CommittedDelta;

const MAX: usize = 4 << 20;
const GROUP: usize = 2 << 20;
const ENTRIES: usize = 128;
const HEADER: usize = 24;

pub(crate) struct Reader<'a, F>(pub &'a F, pub u64);
impl<F: WalFile> Read for Reader<'_, F> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.0.read_at(self.1, buf)?;
        self.1 += n as u64;
        Ok(n)
    }
}
fn field<const N: usize>(b: &[u8], start: usize) -> Result<[u8; N]> {
    b.get(start..start + N)
        .and_then(|s| s.try_into().ok())
        .ok_or(Corrupted)
}
pub(crate) fn u32_at(b: &[u8], off: usize) -> Result<u32> {
    Ok(u32::from_le_bytes(field(b, off)?))
}
pub(crate) fn u64_at(b: &[u8], off: usize) -> Result<u64> {
    Ok(u64::from_le_bytes(field(b, off)?))
}
pub(crate) fn segment(shard: ShardId, index: u64, created: u64) -> Vec<u8> {
    let mut h = b"TKSG\x01\x00\x00\x00".to_vec();
    h.extend(shard.0.to_le_bytes());
    let mut suffix = index.to_le_bytes().to_vec();
    suffix.extend(created.to_le_bytes());
    h.extend(crc32c::crc32c_append(crc32c(&h), &suffix).to_le_bytes());
    h.extend(suffix);
    h
}
pub(crate) fn segments<D: WalIo>(s: &Shared<D>) -> Result<Vec<(u64, PathBuf)>> {
    let dir = s.dir.join("wal");
    let mut list = Vec::new();
    for name in s.disk.list_dir(&dir)? {
        if let Some(stem) = name.strip_suffix(".seg") {
            let index = stem.parse::<u64>().map_err(|_| Corrupted)?;
            if index == 0 || name != format!("{index:016}.seg") {
                return Err(Corrupted);
            }
            list.push((index, dir.join(name)));
        }
    }
    list.sort_unstable();
    Ok(list)
}
fn create<D: WalIo>(s: &Shared<D>, index: u64) -> Result<D::File> {
    let dir = s.dir.join("wal");
    let name = format!("{index:016}.seg");
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;
    atomic(&s.disk, &dir, &name, &segment(s.shard, index, stamp))?;
    s.used.fetch_add(32, Ordering::Release);
    Ok(s.disk.open(&dir.join(name))?)
}

#[derive(serde::Serialize)]
enum EntryRef<'a> {
    Normal(&'a CommittedDelta),
}
#[derive(serde::Deserialize)]
enum Entry {
    Normal(CommittedDelta),
    Membership(Vec<u8>),
    Blank,
}
fn encode(d: &CommittedDelta, out: &mut Vec<u8>) -> Result<()> {
    let start = out.len();
    out.resize(start + HEADER, 0);
    postcard::to_io(&(d.term(), EntryRef::Normal(d)), &mut *out).map_err(|_| TooLarge)?;
    finalize(out, start, d.index())
}
pub(crate) fn finalize(out: &mut [u8], start: usize, index: u64) -> Result<()> {
    let body = out.get(start + HEADER..).ok_or(Invalid)?;
    if body.len() > MAX {
        return Err(TooLarge);
    }
    let n = body.len() as u32;
    let payload_crc = crc32c(body);
    let mut prefix = *b"TKFR\0\0\0\0\0\0\0\0\0\0\0\0";
    prefix
        .get_mut(4..8)
        .ok_or(Invalid)?
        .copy_from_slice(&n.to_le_bytes());
    prefix
        .get_mut(8..)
        .ok_or(Invalid)?
        .copy_from_slice(&index.to_le_bytes());
    let mut h = out.get_mut(start..start + HEADER).ok_or(Invalid)?;
    use std::io::Write;
    h.write_all(&prefix)?;
    h.write_all(&crc32c(&prefix).to_le_bytes())?;
    h.write_all(&payload_crc.to_le_bytes())?;
    Ok(())
}

pub(crate) fn valid_header(h: &[u8]) -> bool {
    h.starts_with(b"TKFR") && h.get(..16).is_some_and(|b| Ok(crc32c(b)) == u32_at(h, 16))
}
// Search across the damaged region too: a corrupted length can swallow later frames.
pub(crate) fn later_frame(bytes: &[u8]) -> bool {
    bytes.windows(HEADER).enumerate().skip(1).any(|(i, h)| {
        if !valid_header(h) {
            return false;
        }
        let Ok(n) = u32_at(h, 4) else { return false };
        n as usize <= MAX
            && bytes
                .get(i + HEADER..i + HEADER + n as usize)
                .is_some_and(|b| Ok(crc32c(b)) == u32_at(h, 20))
    })
}
fn recover_segment<F: WalFile>(
    f: &mut F,
    first: u64,
    last: bool,
    state: &mut ShardState,
) -> Result<(u64, u64)> {
    let len = f.len()?;
    let mut input = BufReader::with_capacity(128 << 10, Reader(f, 0));
    let mut head = [0; 32];
    if len < 32 {
        return Err(Corrupted);
    }
    input.read_exact(&mut head)?;
    if segment(state.shard(), first, u64_at(&head, 24)?) != head {
        return Err(Corrupted);
    }
    let mut offset = 32;
    let mut index = first;
    let mut tail = 0;
    let mut payload = Vec::new();
    while offset < len {
        let remaining = len - offset;
        if remaining < HEADER as u64 {
            break;
        }
        let mut h = [0; HEADER];
        input.read_exact(&mut h)?;
        // The length is just as suspect as the magic until the CRC passes.
        if !valid_header(&h) {
            break;
        }
        let size = u32_at(&h, 4)? as usize;
        if size > MAX || u64_at(&h, 8)? != index {
            return Err(Corrupted);
        }
        let frame = (size + HEADER) as u64;
        if frame > remaining {
            break;
        }
        payload.resize(size, 0);
        input.read_exact(&mut payload)?;
        if crc32c(&payload) != u32_at(&h, 20)? {
            // A single interrupted group write may leave more torn frames.
            break;
        }
        if index > state.index() {
            if Some(index) != state.index().checked_add(1) {
                return Err(Corrupted);
            }
            let (term, entry): (u64, Entry) = decode(&payload)?;
            let d = match entry {
                Entry::Normal(v) => v,
                Entry::Membership(bytes) => {
                    drop(bytes);
                    return Err(Corrupted);
                }
                Entry::Blank => return Err(Corrupted),
            };
            if d.shard() != state.shard()
                || d.index() != index
                || d.term() != term
                || term == 0
                || term < state.term()
            {
                return Err(Corrupted);
            }
            state.apply_batch(&d);
            tail += frame;
        }
        offset += frame;
        index = index.checked_add(1).ok_or(Corrupted)?;
    }
    if offset < len {
        if !last || len - offset > (GROUP.max(MAX) + HEADER) as u64 {
            return Err(Corrupted);
        }
        let mut bytes = Vec::new();
        Reader(f, offset).read_to_end(&mut bytes)?;
        if later_frame(&bytes) {
            return Err(Corrupted);
        }
        f.truncate(offset)?;
        f.sync_data()?;
    }
    Ok((index, tail))
}

enum Reply {
    Blocking(mpsc::Sender<Result<()>>),
    Async(tokio::sync::oneshot::Sender<Result<()>>),
}

impl Reply {
    fn send(self, result: Result<()>) {
        match self {
            Self::Blocking(tx) => {
                let _ = tx.send(result);
            }
            Self::Async(tx) => {
                let _ = tx.send(result);
            }
        }
    }
}
struct Request {
    delta: Arc<CommittedDelta>,
    reply: Reply,
}
pub struct Ack(Receiver<Result<()>>);
impl Ack {
    pub fn wait(self) -> Result<()> {
        self.0.recv().unwrap_or(Err(Fenced))
    }
    pub fn poll(&self) -> Result<bool> {
        match self.0.try_recv() {
            Ok(r) => r.map(|()| true),
            Err(TryRecvError::Empty) => Ok(false),
            Err(TryRecvError::Disconnected) => Err(Fenced),
        }
    }
}
pub struct WalWriter {
    sender: Option<SyncSender<Request>>,
    join: Option<thread::JoinHandle<()>>,
    fenced: Arc<std::sync::atomic::AtomicBool>,
}
impl WalWriter {
    pub fn submit(&self, delta: Arc<CommittedDelta>) -> Result<Ack> {
        let (reply, rx) = mpsc::channel();
        self.enqueue(delta, Reply::Blocking(reply))?;
        Ok(Ack(rx))
    }

    /// Suspend until the WAL owner has synced the entire group.
    pub async fn append(&self, delta: Arc<CommittedDelta>) -> Result<()> {
        let (reply, rx) = tokio::sync::oneshot::channel();
        self.enqueue(delta, Reply::Async(reply))?;
        rx.await.map_err(|_| Fenced)?
    }

    fn enqueue(&self, delta: Arc<CommittedDelta>, reply: Reply) -> Result<()> {
        if self.fenced.load(Ordering::Acquire) {
            return Err(Fenced);
        }
        self.sender
            .as_ref()
            .ok_or(Fenced)?
            .try_send(Request { delta, reply })
            .map_err(|e| match e {
                TrySendError::Full(_) => Busy,
                TrySendError::Disconnected(_) => Fenced,
            })
    }
}
impl Drop for WalWriter {
    fn drop(&mut self) {
        self.sender.take();
        if let Some(h) = self.join.take() {
            let _ = h.join();
        }
    }
}
pub(crate) fn start<D: WalIo>(s: Arc<Shared<D>>, state: &mut ShardState) -> Result<WalWriter> {
    let files = segments(&s)?;
    let mut expected = None;
    let mut active = None;
    for (i, (first, path)) in files.iter().enumerate() {
        if expected.is_some_and(|n| n != *first) || *first > state.index().saturating_add(1) {
            return Err(Corrupted);
        }
        let mut f = s.disk.open(path)?;
        let (next, bytes) = recover_segment(&mut f, *first, i + 1 == files.len(), state)?;
        s.used.fetch_add(f.len()?, Ordering::Release);
        s.unsnapped.fetch_add(bytes, Ordering::Release);
        expected = Some(next);
        active = Some(f);
    }
    let index = state.index().checked_add(1).ok_or(Corrupted)?;
    let file = match active {
        Some(f) if expected == Some(index) => f,
        _ => create(&s, index)?,
    };
    s.durable.store(state.index(), Ordering::Release);
    let (tx, rx) = mpsc::sync_channel(s.config.queue_depth);
    let fenced = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let flag = fenced.clone();
    let mut worker = Worker {
        len: file.len()?,
        file,
        s,
        index,
        term: state.term(),
        buffer: Vec::new(),
        pending: None,
    };
    let join = thread::Builder::new()
        .name(format!("takt-wal-{}", state.shard().0))
        .spawn(move || {
            while let Some(req) = worker.pending.take().or_else(|| rx.recv().ok()) {
                if worker.group(req, &rx).is_err() {
                    flag.store(true, Ordering::Release);
                    break;
                }
            }
        })?;
    Ok(WalWriter {
        sender: Some(tx),
        join: Some(join),
        fenced,
    })
}
struct Worker<D: WalIo> {
    s: Arc<Shared<D>>,
    file: D::File,
    len: u64,
    index: u64,
    term: u64,
    buffer: Vec<u8>,
    pending: Option<Request>,
}
impl<D: WalIo> Worker<D> {
    fn group(&mut self, first: Request, rx: &Receiver<Request>) -> Result<()> {
        let mut replies = Vec::with_capacity(ENTRIES);
        let mut req = Some(first);
        // A frame carried from the previous drain is already encoded.
        let mut encoded = !self.buffer.is_empty();
        let mut end = 0usize;
        let mut rotate = false;
        let cfg = &self.s.config;
        while let Some(r) = req.take() {
            let d = &r.delta;
            let result = if d.shard() != self.s.shard
                || d.index() != self.index
                || d.term() < self.term
                || self.index == u64::MAX
            {
                Err(Invalid)
            } else if encoded {
                Ok(())
            } else {
                encode(d, &mut self.buffer)
            };
            encoded = false;
            let size = self.buffer.len() as u64;
            let rollover = self.len + size > cfg.segment_bytes;
            if let Err(e) = result {
                self.buffer.truncate(end);
                r.reply.send(Err(e));
                break;
            }
            if size - end as u64 + 32 > cfg.segment_bytes {
                self.buffer.truncate(end);
                r.reply.send(Err(TooLarge));
                break;
            }
            if end != 0 && (size > GROUP as u64 || rollover) {
                self.pending = Some(r);
                break;
            }
            rotate = rollover;
            let used = self.s.used.load(Ordering::Acquire);
            let projected = used
                .saturating_add(size)
                .saturating_add(if rotate { 32 } else { 0 });
            if projected > cfg.max_wal_bytes
                || d.admits() && projected > cfg.max_wal_bytes - cfg.max_wal_bytes / 4
            {
                self.buffer.truncate(end);
                r.reply.send(Err(StoragePressure));
                break;
            }
            self.term = d.term();
            self.index += 1;
            end = self.buffer.len();
            replies.push(r.reply);
            if replies.len() == ENTRIES || end >= GROUP {
                break;
            }
            req = rx.try_recv().ok();
        }
        if end == 0 {
            return Ok(());
        }
        if rotate {
            self.file = create(&self.s, self.index - replies.len() as u64)?;
            self.len = 32;
        }
        self.file
            .write_vectored_all(&[IoSlice::new(self.buffer.get(..end).ok_or(Invalid)?)])?;
        let start = std::time::Instant::now();
        self.file.sync_data()?;
        crate::observe_sync(start.elapsed(), replies.len());
        self.s
            .sync_ns
            .store(start.elapsed().as_nanos() as u64, Ordering::Release);
        self.s.batch.store(replies.len() as u64, Ordering::Release);
        self.s.written.fetch_add(end as u64, Ordering::Release);
        self.len += end as u64;
        self.s.used.fetch_add(end as u64, Ordering::Release);
        self.s.unsnapped.fetch_add(end as u64, Ordering::Release);
        self.s.durable.store(self.index - 1, Ordering::Release);
        self.buffer.drain(..end);
        for reply in replies {
            reply.send(Ok(()));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use takt_core::{Command, Timestamp, TxOverlay};

    #[test]
    fn queued_requests_use_one_barrier_per_128_frames()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let disk = SimDisk::default();
        let (store, mut source) = Storage::open(
            disk.clone(),
            Path::new("test"),
            [0; 16],
            ShardId(1),
            Config::default(),
        )?;
        let file = disk.open(&store.shared.dir.join("wal/0000000000000001.seg"))?;
        let mut worker = Worker {
            file,
            s: store.shared.clone(),
            len: 32,
            index: 1,
            term: 0,
            buffer: Vec::new(),
            pending: None,
        };
        let (tx, rx) = mpsc::sync_channel(129);
        let mut receipts = Vec::new();
        for i in 0..129 {
            let mut overlay = TxOverlay::new(&source, 1, Timestamp(i))?;
            overlay.stage(Command::InternKind(format!("k{i}")))?;
            let delta = Arc::new(overlay.into_delta_batch());
            source.apply_batch(&delta);
            let (reply, result) = mpsc::channel();
            tx.send(Request {
                delta,
                reply: Reply::Blocking(reply),
            })
            .map_err(|_| Busy)?;
            receipts.push(Ack(result));
        }
        let before = disk.sync_count();
        worker.group(rx.recv()?, &rx)?;
        assert_eq!(disk.sync_count() - before, 1);
        assert_eq!(store.durable_index(), 128);
        assert!(!receipts.last().ok_or(Invalid)?.poll()?);
        worker.group(rx.recv()?, &rx)?;
        for receipt in receipts {
            receipt.wait()?;
        }
        assert_eq!(disk.sync_count() - before, 2);
        assert_eq!(store.durable_index(), 129);
        Ok(())
    }

    #[test]
    fn torn_first_payload_and_partial_second_frame_are_one_unsynced_tail()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let disk = SimDisk::default();
        let root = Path::new("torn");
        let (store, mut source) =
            Storage::open(disk.clone(), root, [1; 16], ShardId(1), Config::default())?;
        let mut tx = TxOverlay::new(&source, 1, Timestamp(0))?;
        tx.stage(Command::InternKind("durable".into()))?;
        let prefix = Arc::new(tx.into_delta_batch());
        store.writer.submit(prefix.clone())?.wait()?;
        source.apply_batch(&prefix);
        let len = store.used_wal_bytes();
        let path = store.shared.dir.join("wal/0000000000000001.seg");
        let mut worker = Worker {
            file: disk.open(&path)?,
            s: store.shared.clone(),
            len,
            index: 2,
            term: 1,
            buffer: Vec::new(),
            pending: None,
        };
        let (tx, rx) = mpsc::sync_channel(2);
        let mut replies = Vec::new();
        let mut first = Vec::new();
        for i in 2..=3 {
            let mut overlay = TxOverlay::new(&source, 1, Timestamp(i))?;
            overlay.stage(Command::InternKind(format!("k{i}")))?;
            let delta = Arc::new(overlay.into_delta_batch());
            if i == 2 {
                encode(&delta, &mut first)?;
            }
            source.apply_batch(&delta);
            let (reply, result) = mpsc::channel();
            tx.send(Request {
                delta,
                reply: Reply::Blocking(reply),
            })
            .map_err(|_| Busy)?;
            replies.push(Ack(result));
        }
        let syncs = disk.sync_count();
        // The write reached a partial second frame. A sector in the first
        // payload also tore. Neither request reached the sync barrier.
        disk.power_cut_after(first.len() + HEADER + 1);
        assert!(worker.group(rx.recv()?, &rx).is_err());
        assert_eq!(disk.sync_count(), syncs);
        assert_eq!(worker.file.len()?, len + (first.len() + HEADER + 1) as u64);
        disk.flip(&path, len as usize + HEADER)?;
        drop(worker);
        drop(store);
        for reply in replies {
            assert_eq!(reply.wait(), Err(Fenced));
        }
        disk.crash();
        let (store, r) = Storage::open(disk, root, [1; 16], ShardId(1), Config::default())?;
        assert_eq!(store.used_wal_bytes(), len);
        assert_eq!(r.index(), 1);
        assert_eq!(r.kind("durable"), Some(takt_core::KindId(0)));
        assert!(r.kind("k2").is_none());
        Ok(())
    }
}
