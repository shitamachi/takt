//! Deterministic in-memory file system. Data and directory barriers commit
//! independently. Scripted latencies advance virtual time without sleeping.
use crate::{Result, StorageError, WalFile, WalIo};
use std::{
    collections::{BTreeMap, VecDeque},
    io::{self, IoSlice},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, MutexGuard},
};

#[derive(Default)]
struct Inode {
    data: Vec<u8>,
    stable: Vec<u8>,
    locked: bool,
    bytes_read: u64,
}
type Node = Arc<Mutex<Inode>>;
fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

#[derive(Default)]
struct Fs {
    live: BTreeMap<PathBuf, Node>,
    stable: BTreeMap<PathBuf, Node>,
    available: Option<usize>,
    tear: Option<usize>,
    fail_sync: bool,
    fail_dir: bool,
    write_delay: VecDeque<u64>,
    sync_delay: VecDeque<u64>,
    clock: u64,
    syncs: u64,
}
#[derive(Clone, Default)]
pub struct SimDisk(Arc<Mutex<Fs>>);
impl SimDisk {
    /// Independent power-loss image for replay checks without disturbing the live writer.
    pub fn durable_image(&self) -> Self {
        let stable = lock(&self.0)
            .stable
            .iter()
            .map(|(path, node)| {
                let bytes = lock(node).stable.clone();
                (
                    path.clone(),
                    Arc::new(Mutex::new(Inode {
                        stable: bytes.clone(),
                        data: bytes,
                        ..Default::default()
                    })),
                )
            })
            .collect::<BTreeMap<_, _>>();
        Self(Arc::new(Mutex::new(Fs {
            live: stable.clone(),
            stable,
            ..Default::default()
        })))
    }
    pub fn crash(&self) {
        let mut fs = lock(&self.0);
        fs.live = fs.stable.clone();
        for node in fs.live.values() {
            let mut n = lock(node);
            n.data = n.stable.clone();
        }
        fs.available = None;
        fs.tear = None;
        fs.fail_sync = false;
        fs.fail_dir = false;
    }
    pub fn power_cut_after(&self, bytes: usize) {
        lock(&self.0).tear = Some(bytes);
    }
    pub fn enospc_after(&self, bytes: usize) {
        lock(&self.0).available = Some(bytes);
    }
    pub fn fail_next_sync(&self) {
        lock(&self.0).fail_sync = true;
    }
    pub fn fail_next_dir_sync(&self) {
        lock(&self.0).fail_dir = true;
    }
    pub fn latencies(&self, writes: Vec<u64>, syncs: Vec<u64>) {
        let mut fs = lock(&self.0);
        fs.write_delay = writes.into();
        fs.sync_delay = syncs.into();
    }
    pub fn elapsed_micros(&self) -> u64 {
        lock(&self.0).clock
    }
    pub fn sync_count(&self) -> u64 {
        lock(&self.0).syncs
    }
    pub fn bytes_read(&self, p: &Path) -> io::Result<u64> {
        let fs = lock(&self.0);
        Ok(lock(fs.live.get(p).ok_or(io::ErrorKind::NotFound)?).bytes_read)
    }
    pub fn flip(&self, p: &Path, offset: usize) -> io::Result<()> {
        let fs = lock(&self.0);
        let mut n = lock(fs.live.get(p).ok_or(io::ErrorKind::NotFound)?);
        *n.data.get_mut(offset).ok_or(io::ErrorKind::InvalidInput)? ^= 1;
        n.stable = n.data.clone();
        Ok(())
    }
    fn handle(&self, node: Node) -> SimFile {
        SimFile {
            disk: self.clone(),
            node,
            owns_lock: false,
        }
    }
}
impl WalIo for SimDisk {
    type File = SimFile;
    fn create_dir(&self, _: &Path) -> io::Result<()> {
        Ok(())
    }
    fn open_or_create(&self, p: &Path) -> io::Result<SimFile> {
        Ok(self.handle(lock(&self.0).live.entry(p.into()).or_default().clone()))
    }
    fn open(&self, p: &Path) -> io::Result<SimFile> {
        Ok(self.handle(
            lock(&self.0)
                .live
                .get(p)
                .ok_or(io::ErrorKind::NotFound)?
                .clone(),
        ))
    }
    fn rename(&self, a: &Path, b: &Path) -> io::Result<()> {
        let mut fs = lock(&self.0);
        let n = fs.live.remove(a).ok_or(io::ErrorKind::NotFound)?;
        fs.live.insert(b.into(), n);
        Ok(())
    }
    fn remove(&self, p: &Path) -> io::Result<()> {
        lock(&self.0)
            .live
            .remove(p)
            .ok_or(io::ErrorKind::NotFound)?;
        Ok(())
    }
    fn sync_dir(&self, p: &Path) -> io::Result<()> {
        let mut fs = lock(&self.0);
        if std::mem::take(&mut fs.fail_dir) {
            return Err(io::ErrorKind::Other.into());
        }
        let Fs { stable, live, .. } = &mut *fs;
        stable.retain(|k, _| k.parent() != Some(p));
        stable.extend(
            live.iter()
                .filter(|(k, _)| k.parent() == Some(p))
                .map(|(k, v)| (k.clone(), v.clone())),
        );
        Ok(())
    }
    fn list_dir(&self, p: &Path) -> io::Result<Vec<String>> {
        Ok(lock(&self.0)
            .live
            .keys()
            .filter(|k| k.parent() == Some(p))
            .filter_map(|k| Some(k.file_name()?.to_str()?.into()))
            .collect())
    }
}
pub struct SimFile {
    disk: SimDisk,
    node: Node,
    owns_lock: bool,
}
impl Drop for SimFile {
    fn drop(&mut self) {
        if self.owns_lock {
            lock(&self.node).locked = false;
        }
    }
}
impl WalFile for SimFile {
    fn try_lock(&mut self) -> Result<()> {
        let mut n = lock(&self.node);
        if n.locked {
            return Err(StorageError::Locked);
        }
        n.locked = true;
        self.owns_lock = true;
        Ok(())
    }
    fn write_vectored_all(&mut self, bufs: &[IoSlice<'_>]) -> io::Result<()> {
        let mut fs = lock(&self.disk.0);
        let d = fs.write_delay.pop_front().unwrap_or(0);
        fs.clock = fs.clock.saturating_add(d);
        let mut n = lock(&self.node);
        for b in bufs {
            let count = b
                .len()
                .min(fs.available.unwrap_or(usize::MAX))
                .min(fs.tear.unwrap_or(usize::MAX));
            n.data
                .extend_from_slice(b.get(..count).ok_or(io::ErrorKind::InvalidData)?);
            if let Some(v) = &mut fs.available {
                *v -= count;
            }
            if let Some(v) = &mut fs.tear {
                *v -= count;
                if *v == 0 {
                    n.stable = n.data.clone();
                    return Err(io::ErrorKind::BrokenPipe.into());
                }
            }
            if count < b.len() {
                return Err(io::ErrorKind::StorageFull.into());
            }
        }
        Ok(())
    }
    fn sync_data(&mut self) -> io::Result<()> {
        let mut fs = lock(&self.disk.0);
        let d = fs.sync_delay.pop_front().unwrap_or(0);
        fs.clock = fs.clock.saturating_add(d);
        fs.syncs += 1;
        if std::mem::take(&mut fs.fail_sync) {
            return Err(io::ErrorKind::Other.into());
        }
        let mut n = lock(&self.node);
        n.stable = n.data.clone();
        Ok(())
    }
    fn truncate(&mut self, n: u64) -> io::Result<()> {
        lock(&self.node).data.truncate(n as usize);
        Ok(())
    }
    fn read_at(&self, offset: u64, mut buf: &mut [u8]) -> io::Result<usize> {
        let mut n = lock(&self.node);
        let read =
            std::io::Write::write(&mut buf, n.data.get(offset as usize..).unwrap_or_default())?;
        n.bytes_read = n.bytes_read.saturating_add(read as u64);
        Ok(read)
    }
    fn len(&self) -> io::Result<u64> {
        Ok(lock(&self.node).data.len() as u64)
    }
}
