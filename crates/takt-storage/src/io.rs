use crate::{Result, StorageError};
use std::{
    fs::{self, File},
    io::{self, IoSlice, Write},
    path::Path,
};

pub trait WalIo: Clone + Send + Sync + 'static {
    type File: WalFile;
    fn create_dir(&self, path: &Path) -> io::Result<()>;
    fn open_or_create(&self, path: &Path) -> io::Result<Self::File>;
    fn open(&self, path: &Path) -> io::Result<Self::File>;
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()>;
    fn remove(&self, path: &Path) -> io::Result<()>;
    fn sync_dir(&self, path: &Path) -> io::Result<()>;
    fn list_dir(&self, path: &Path) -> io::Result<Vec<String>>;
}
pub trait WalFile: Send + Sync + 'static {
    fn try_lock(&mut self) -> Result<()>;
    fn write_vectored_all(&mut self, bufs: &[IoSlice<'_>]) -> io::Result<()>;
    fn sync_data(&mut self) -> io::Result<()>;
    fn truncate(&mut self, len: u64) -> io::Result<()>;
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<usize>;
    fn len(&self) -> io::Result<u64>;
    fn is_empty(&self) -> io::Result<bool> {
        Ok(self.len()? == 0)
    }
}
#[derive(Clone, Copy)]
pub struct LocalDisk;
impl WalIo for LocalDisk {
    type File = File;
    fn create_dir(&self, p: &Path) -> io::Result<()> {
        fs::create_dir_all(p)?;
        if let Some(parent) = p.parent().filter(|p| !p.as_os_str().is_empty()) {
            self.sync_dir(parent)?;
        }
        Ok(())
    }
    fn open_or_create(&self, p: &Path) -> io::Result<File> {
        File::options().read(true).append(true).create(true).open(p)
    }
    fn open(&self, p: &Path) -> io::Result<File> {
        File::options().read(true).append(true).open(p)
    }
    fn rename(&self, a: &Path, b: &Path) -> io::Result<()> {
        fs::rename(a, b)
    }
    fn remove(&self, p: &Path) -> io::Result<()> {
        fs::remove_file(p)
    }
    fn sync_dir(&self, p: &Path) -> io::Result<()> {
        File::open(p)?.sync_all()
    }
    fn list_dir(&self, p: &Path) -> io::Result<Vec<String>> {
        fs::read_dir(p)?
            .map(|e| Ok(e?.file_name().to_string_lossy().into_owned()))
            .collect()
    }
}
impl WalFile for File {
    fn try_lock(&mut self) -> Result<()> {
        File::try_lock(self).map_err(|e| match e {
            fs::TryLockError::WouldBlock => StorageError::Locked,
            fs::TryLockError::Error(e) => e.into(),
        })
    }
    fn write_vectored_all(&mut self, bufs: &[IoSlice<'_>]) -> io::Result<()> {
        let mut rest = bufs;
        while let Some((first, next)) = rest.split_first() {
            if first.is_empty() {
                rest = next;
                continue;
            }
            let mut n = match self.write_vectored(rest) {
                Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                r => r?,
            };
            while let Some((b, tail)) = rest.split_first() {
                rest = tail;
                if n < b.len() {
                    self.write_all(b.get(n..).ok_or(io::ErrorKind::InvalidData)?)?;
                    break;
                }
                n -= b.len();
                if n == 0 {
                    break;
                }
            }
        }
        Ok(())
    }
    fn sync_data(&mut self) -> io::Result<()> {
        #[cfg(target_os = "macos")]
        {
            self.sync_all()
        }
        #[cfg(not(target_os = "macos"))]
        {
            File::sync_data(self)
        }
    }
    fn truncate(&mut self, n: u64) -> io::Result<()> {
        self.set_len(n)
    }
    #[cfg(unix)]
    fn read_at(&self, off: u64, b: &mut [u8]) -> io::Result<usize> {
        std::os::unix::fs::FileExt::read_at(self, b, off)
    }
    #[cfg(windows)]
    fn read_at(&self, off: u64, b: &mut [u8]) -> io::Result<usize> {
        std::os::windows::fs::FileExt::seek_read(self, b, off)
    }
    fn len(&self) -> io::Result<u64> {
        Ok(self.metadata()?.len())
    }
}
pub(crate) fn read_file(f: &impl WalFile, max: u64) -> Result<Vec<u8>> {
    let n = f.len()?;
    if n > max {
        return Err(StorageError::Corrupted);
    }
    let mut v = vec![0; usize::try_from(n).map_err(|_| StorageError::Corrupted)?];
    let mut off = 0;
    while let Some(buf) = v.get_mut(off..).filter(|b| !b.is_empty()) {
        let count = f.read_at(off as u64, buf)?;
        if count == 0 {
            return Err(StorageError::Corrupted);
        }
        off += count;
    }
    Ok(v)
}
pub(crate) fn atomic<D: WalIo>(disk: &D, dir: &Path, name: &str, bytes: &[u8]) -> Result<()> {
    let tmp = dir.join(format!("{name}.pending"));
    let mut f = disk.open_or_create(&tmp)?;
    f.truncate(0)?;
    f.write_vectored_all(&[IoSlice::new(bytes)])?;
    f.sync_data()?;
    disk.rename(&tmp, &dir.join(name))?;
    disk.sync_dir(dir)?;
    Ok(())
}
