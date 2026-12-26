use serde::{Deserialize, Serialize};
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

pub const DATA_FORMAT_VERSION: u32 = 7;
const FORMAT_FILE: &str = "FORMAT";
const MAX_MARKER_BYTES: u64 = 64 * 1024;

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct DataFormat {
    pub version: u32,
}

pub fn ensure_data_format(root: &Path) -> io::Result<DataFormat> {
    fs::create_dir_all(root)?;
    let path = root.join(FORMAT_FILE);
    match read_marker(&path) {
        Ok(bytes) => {
            let format: DataFormat = serde_json::from_slice(&bytes).map_err(io::Error::other)?;
            if format.version != DATA_FORMAT_VERSION {
                return Err(incompatible(format.version));
            }
            Ok(format)
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            if contains_legacy_layout(root)? {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "RustQueue requires an empty format-v7 data directory; pre-v7 data cannot be migrated in place",
                ));
            }
            let format = DataFormat {
                version: DATA_FORMAT_VERSION,
            };
            write_atomic(
                &path,
                &serde_json::to_vec_pretty(&format).map_err(io::Error::other)?,
            )?;
            Ok(format)
        }
        Err(error) => Err(error),
    }
}

pub fn read_data_format(root: &Path) -> io::Result<Option<DataFormat>> {
    let path = root.join(FORMAT_FILE);
    match read_marker(&path) {
        Ok(bytes) => serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(io::Error::other),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

fn contains_legacy_layout(root: &Path) -> io::Result<bool> {
    let legacy = [
        "rustqueue-format.json",
        "broker.meta",
        "catalog.json",
        "topics",
        "consensus",
    ];
    Ok(legacy.iter().any(|name| root.join(name).exists()))
}

fn incompatible(actual: u32) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("unsupported RustQueue data format {actual}; expected {DATA_FORMAT_VERSION}"),
    )
}

pub(crate) fn write_atomic(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let parent = match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        Some(_) => Path::new("."),
        None => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "storage marker path has no parent",
            ));
        }
    };
    let file_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "storage marker path has no filename",
            )
        })?;
    let temporary: PathBuf = parent.join(format!(".{file_name}.tmp"));
    let result = (|| -> io::Result<()> {
        let mut file = File::create(&temporary)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        fs::rename(&temporary, path)?;
        File::open(parent)?.sync_all()
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temporary);
    }
    result
}

pub(crate) fn read_marker(path: &Path) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    File::open(path)?
        .take(MAX_MARKER_BYTES + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MAX_MARKER_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "storage marker exceeds the maximum size",
        ));
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn initializes_and_reopens_v7() {
        let directory = tempdir().unwrap();
        assert_eq!(
            ensure_data_format(directory.path()).unwrap().version,
            DATA_FORMAT_VERSION
        );
        assert_eq!(
            read_data_format(directory.path()).unwrap().unwrap().version,
            DATA_FORMAT_VERSION
        );
    }

    #[test]
    fn refuses_legacy_layout_without_marker() {
        let directory = tempdir().unwrap();
        fs::write(directory.path().join("catalog.json"), b"{}").unwrap();
        let error = ensure_data_format(directory.path()).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn refuses_pre_v7_format() {
        let directory = tempdir().unwrap();
        fs::write(directory.path().join(FORMAT_FILE), br#"{"version":2}"#).unwrap();
        let error = ensure_data_format(directory.path()).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert!(error.to_string().contains("expected 7"));
    }

    #[test]
    fn refuses_an_oversized_format_marker_without_reading_it_all() {
        let directory = tempdir().unwrap();
        let file = File::create(directory.path().join(FORMAT_FILE)).unwrap();
        file.set_len(MAX_MARKER_BYTES + 1).unwrap();
        let error = ensure_data_format(directory.path()).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert!(error.to_string().contains("maximum size"));
    }

    #[test]
    fn write_atomic_uses_distinct_temp_name_and_cleans_up_on_rename_error() {
        let directory = tempdir().unwrap();
        let target_dir = directory.path().join("COMPATIBILITY");
        fs::create_dir(&target_dir).unwrap();
        // Renaming a regular file onto a directory fails; the temp file must be cleaned up
        // and must not collide with `.FORMAT.tmp`.
        let sentinel = directory.path().join(".FORMAT.tmp");
        fs::write(&sentinel, b"sentinel").unwrap();
        assert!(write_atomic(&target_dir, b"{}").is_err());
        assert!(!directory.path().join(".COMPATIBILITY.tmp").exists());
        assert_eq!(fs::read(&sentinel).unwrap(), b"sentinel");
    }
}
