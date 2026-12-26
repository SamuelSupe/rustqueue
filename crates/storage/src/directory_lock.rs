use std::fs::{self, File, OpenOptions};
use std::io::{self, Seek, SeekFrom, Write};
use std::os::fd::AsRawFd;
use std::path::Path;

pub struct DataDirectoryLock {
    file: File,
}

impl DataDirectoryLock {
    pub fn acquire(directory: &Path) -> io::Result<Self> {
        fs::create_dir_all(directory)?;
        let lock_path = directory.join(".rustqueue.lock");
        let existed = lock_path.exists();
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&lock_path)?;
        acquire_flock(&file)?;
        // Overwrite in place before shrinking so an existing disk block is not
        // freed and reallocated on a 100%-full filesystem during recovery boot.
        let pid = format!("{}\n", std::process::id());
        file.seek(SeekFrom::Start(0))?;
        file.write_all(pid.as_bytes())?;
        file.set_len(pid.len() as u64)?;
        file.sync_all()?;
        if !existed {
            File::open(directory)?.sync_all()?;
        }
        Ok(Self { file })
    }
}

fn acquire_flock(file: &File) -> io::Result<()> {
    loop {
        // SAFETY: flock only reads the valid file descriptor and does not keep
        // a pointer into Rust-owned memory.
        if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0 {
            return Ok(());
        }
        let error = io::Error::last_os_error();
        if error.kind() == io::ErrorKind::Interrupted {
            continue;
        }
        return Err(classify_flock_error(error));
    }
}

fn classify_flock_error(error: io::Error) -> io::Error {
    if error.kind() == io::ErrorKind::WouldBlock
        || error.raw_os_error() == Some(libc::EWOULDBLOCK)
        || error.raw_os_error() == Some(libc::EAGAIN)
    {
        io::Error::new(
            io::ErrorKind::WouldBlock,
            "RustQueue data directory is in use; stop the broker first",
        )
    } else {
        error
    }
}

impl Drop for DataDirectoryLock {
    fn drop(&mut self) {
        // SAFETY: the descriptor remains valid until the File field is dropped.
        let _ = unsafe { libc::flock(self.file.as_raw_fd(), libc::LOCK_UN) };
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn rejects_a_second_owner() {
        let directory = tempdir().unwrap();
        let _first = DataDirectoryLock::acquire(directory.path()).unwrap();
        assert_eq!(
            DataDirectoryLock::acquire(directory.path())
                .err()
                .unwrap()
                .kind(),
            io::ErrorKind::WouldBlock
        );
    }

    #[test]
    fn preserves_non_contention_flock_errors() {
        let contended = classify_flock_error(io::Error::from_raw_os_error(libc::EWOULDBLOCK));
        assert_eq!(contended.kind(), io::ErrorKind::WouldBlock);
        let unsupported = classify_flock_error(io::Error::from_raw_os_error(libc::EOPNOTSUPP));
        assert_eq!(unsupported.raw_os_error(), Some(libc::EOPNOTSUPP));
        assert_ne!(unsupported.kind(), io::ErrorKind::WouldBlock);
    }

    #[test]
    fn overwrites_stale_longer_pid_without_leaving_trailing_bytes() {
        let directory = tempdir().unwrap();
        let lock_path = directory.path().join(".rustqueue.lock");
        fs::write(&lock_path, b"99999999999999999999\n").unwrap();
        let _guard = DataDirectoryLock::acquire(directory.path()).unwrap();
        assert_eq!(
            fs::read_to_string(&lock_path).unwrap(),
            format!("{}\n", std::process::id())
        );
    }
}
