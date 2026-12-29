//! Per-volume group commit for Raft commit indices. Data entries remain
//! in each replica's WAL and reach stable storage before these markers.
use super::*;
use crate::{
    WalFile, WalIo,
    io::{atomic, read_file},
};
use std::{collections::BTreeMap, io::IoSlice, path::Path, sync::mpsc};
type Identity = [u8; 32];
type Record = (Identity, u64, u64);
type Write = (Record, mpsc::Sender<()>);
const FILE: &str = "commits.log";
const WIDTH: usize = 52;
const LIMIT: usize = 8192;
pub struct CommitLog {
    worker: Option<IoThread>,
    initial: Arc<BTreeMap<Identity, Id>>,
    tx: mpsc::Sender<Write>,
}
impl Clone for CommitLog {
    fn clone(&self) -> Self {
        Self {
            initial: self.initial.clone(),
            tx: self.tx.clone(),
            worker: None,
        }
    }
}

fn append(buf: &mut Vec<u8>, (identity, term, index): Record) {
    let from = buf.len();
    buf.extend(identity);
    buf.extend(term.to_le_bytes());
    buf.extend(index.to_le_bytes());
    let crc = crc32c::crc32c(buf.get(from..).unwrap_or_default());
    buf.extend(crc.to_le_bytes());
}
fn parse(row: &[u8]) -> io::Result<Record> {
    let mut r = row;
    use std::io::Read;
    let mut id = [0; 32];
    let mut term = [0; 8];
    let mut index = [0; 8];
    r.read_exact(&mut id)?;
    r.read_exact(&mut term)?;
    r.read_exact(&mut index)?;
    if crc32c::crc32c(row.get(..48).ok_or_else(bad)?).to_le_bytes() != r {
        return Err(bad());
    }
    Ok((id, u64::from_le_bytes(term), u64::from_le_bytes(index)))
}
fn log_id(term: u64, index: u64) -> Id {
    Id::new(CommittedLeaderIdOf::<Types>::new(term), index)
}
impl CommitLog {
    pub fn open<D: WalIo>(disk: D, root: &Path) -> io::Result<Self> {
        disk.create_dir(root)?;
        let mut lock = disk.open_or_create(&root.join("commits.lock"))?;
        lock.try_lock().map_err(super::disk)?;
        let mut file = disk.open_or_create(&root.join(FILE))?;
        disk.sync_dir(root)?;
        let raw = read_file(&file, (WIDTH * (LIMIT + 512)) as u64).map_err(super::disk)?;
        let mut positions = BTreeMap::new();
        let mut count = 0;
        for row in raw.as_chunks::<WIDTH>().0 {
            let (identity, t, i) = parse(row)?;
            positions.insert(identity, log_id(t, i));
            count += 1;
        }
        if raw.len() != count * WIDTH {
            file.truncate((count * WIDTH) as u64)?;
            file.sync_data()?;
        }
        let initial = Arc::new(positions.clone());
        let (tx, rx) = mpsc::channel::<Write>();
        let root = root.to_owned();
        let worker = IoThread::spawn("takt-raft-commits", move || -> io::Result<()> {
            let _lock = lock;
            let mut buf = Vec::new();
            let mut batch = Vec::new();
            while let Ok(first) = rx.recv() {
                batch.push(first);
                batch.extend(rx.try_iter().take(255));
                buf.clear();
                for &(record, _) in &batch {
                    let (identity, t, i) = record;
                    positions.insert(identity, log_id(t, i));
                    append(&mut buf, record);
                }
                count += batch.len();
                if count >= LIMIT {
                    buf.clear();
                    for (&identity, id) in &positions {
                        append(&mut buf, (identity, id.leader_id.term, id.index));
                    }
                    atomic(&disk, &root, FILE, &buf).map_err(super::disk)?;
                    file = disk.open(&root.join(FILE))?;
                    count = positions.len();
                } else {
                    file.write_vectored_all(&[IoSlice::new(&buf)])?;
                    file.sync_data()?;
                }
                for (_, reply) in batch.drain(..) {
                    let _ = reply.send(());
                }
            }
            Ok(())
        })?;
        Ok(Self {
            initial,
            tx,
            worker: Some(worker),
        })
    }

    /// Only the original owner can transfer the thread to a supervisor.
    pub fn take_worker(&mut self) -> Option<IoThread> {
        self.worker.take()
    }
    pub(super) fn initial(&self, id: &Identity) -> Option<Id> {
        self.initial.get(id).copied()
    }
    pub(super) fn save(&self, identity: Identity, id: Id) -> io::Result<()> {
        let (tx, rx) = mpsc::channel();
        self.tx
            .send(((identity, id.leader_id.term, id.index), tx))
            .map_err(|_| bad())?;
        rx.recv().map_err(|_| bad())
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    #[test]
    fn torn_position_does_not_hide_other_groups() {
        for offset in 1..WIDTH {
            let d = crate::SimDisk::default();
            let root = Path::new("group");
            let c = CommitLog::open(d.clone(), root).unwrap();
            c.save([1; 32], log_id(1, 3)).unwrap();
            d.power_cut_after(offset);
            assert!(c.save([2; 32], log_id(2, 5)).is_err());
            let next = CommitLog::open(d.durable_image(), root).unwrap();
            assert_eq!(next.initial(&[1; 32]), Some(log_id(1, 3)));
            assert_eq!(next.initial(&[2; 32]), None);
        }
    }
    #[test]
    fn recovered_positions_and_failed_sync() {
        let d = crate::SimDisk::default();
        let root = Path::new("group");
        let c = CommitLog::open(d.clone(), root).unwrap();
        c.save([1; 32], log_id(1, 3)).unwrap();
        c.save([2; 32], log_id(4, 10)).unwrap();
        d.fail_next_sync();
        assert!(c.save([1; 32], log_id(1, 4)).is_err());
        let next = CommitLog::open(d.durable_image(), root).unwrap();
        assert_eq!(next.initial(&[1; 32]), Some(log_id(1, 3)));
        assert_eq!(next.initial(&[2; 32]), Some(log_id(4, 10)));
        let corrupt = d.durable_image();
        corrupt.flip(&root.join(FILE), 2).unwrap();
        assert!(CommitLog::open(corrupt, root).is_err());
    }
}
