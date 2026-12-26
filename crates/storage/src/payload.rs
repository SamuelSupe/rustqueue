use serde::{Deserialize, Serialize};
use std::fs::File;
use std::io;
#[cfg(not(unix))]
use std::io::{Read, Seek, SeekFrom};
#[cfg(unix)]
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::sync::Arc;

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq, Hash)]
pub struct PayloadRef {
    pub path: Arc<PathBuf>,
    pub offset: u64,
    pub len: u32,
    pub crc32c: u32,
}

impl PayloadRef {
    pub fn read_verified(&self) -> io::Result<Vec<u8>> {
        let file = File::open(self.path.as_ref())?;
        self.read_verified_from(&file)
    }

    pub fn read_verified_from(&self, file: &File) -> io::Result<Vec<u8>> {
        let len = self.len as usize;
        if len > crate::MAX_RECORD_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "payload length {len} exceeds storage limit at {}",
                    self.path.display()
                ),
            ));
        }
        let end = self.offset.checked_add(self.len as u64).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("payload offset overflow at {}", self.path.display()),
            )
        })?;
        if file.metadata()?.len() < end {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                format!("payload extends past end of {}", self.path.display()),
            ));
        }
        let mut body = vec![0; len];
        #[cfg(unix)]
        file.read_exact_at(&mut body, self.offset)?;
        #[cfg(not(unix))]
        {
            let mut file = file.try_clone()?;
            file.seek(SeekFrom::Start(self.offset))?;
            file.read_exact(&mut body)?;
        }
        if crc32c::crc32c(&body) != self.crc32c {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("payload checksum mismatch at {}", self.path.display()),
            ));
        }
        Ok(body)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use tempfile::NamedTempFile;

    #[test]
    fn rejects_oversized_and_overflowing_payload_refs_before_allocating() {
        let mut file = NamedTempFile::new().unwrap();
        file.write_all(b"hello").unwrap();
        let path = Arc::new(file.path().to_path_buf());

        let oversized = PayloadRef {
            path: Arc::clone(&path),
            offset: 0,
            len: u32::MAX,
            crc32c: 0,
        };
        assert_eq!(
            oversized.read_verified().unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );

        let overflowing = PayloadRef {
            path: Arc::clone(&path),
            offset: u64::MAX - 2,
            len: 4,
            crc32c: 0,
        };
        assert_eq!(
            overflowing.read_verified().unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );

        let past_eof = PayloadRef {
            path,
            offset: 0,
            len: 1024,
            crc32c: 0,
        };
        assert_eq!(
            past_eof.read_verified().unwrap_err().kind(),
            io::ErrorKind::UnexpectedEof
        );
    }
}
