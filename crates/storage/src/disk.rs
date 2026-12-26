use std::ffi::CString;
use std::io;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DiskSpace {
    pub total_bytes: u64,
    pub available_bytes: u64,
    pub used_percent: u8,
}

pub fn disk_space(path: &Path) -> io::Result<DiskSpace> {
    let path = CString::new(path.as_os_str().as_bytes())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "disk path contains NUL"))?;
    let mut stats = std::mem::MaybeUninit::<libc::statvfs>::uninit();
    // SAFETY: `path` is a valid NUL-terminated string and `stats` points to
    // writable storage for one statvfs result.
    if unsafe { libc::statvfs(path.as_ptr(), stats.as_mut_ptr()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: statvfs returned success and initialized the output structure.
    let stats = unsafe { stats.assume_init() };
    disk_space_from_counts(
        u128::from(stats.f_frsize),
        u128::from(stats.f_bsize),
        u128::from(stats.f_blocks),
        u128::from(stats.f_bavail),
    )
}

fn disk_space_from_counts(
    f_frsize: u128,
    f_bsize: u128,
    f_blocks: u128,
    f_bavail: u128,
) -> io::Result<DiskSpace> {
    let block_size = if f_frsize > 0 { f_frsize } else { f_bsize };
    let total = f_blocks.saturating_mul(block_size);
    if total == 0 {
        return Err(io::Error::other("statvfs reported zero filesystem size"));
    }
    let available = f_bavail.saturating_mul(block_size);
    let used = total.saturating_sub(available);
    let used_percent = used
        .saturating_mul(100)
        .checked_div(total)
        .unwrap_or(100)
        .min(100) as u8;
    Ok(DiskSpace {
        total_bytes: total.min(u64::MAX as u128) as u64,
        available_bytes: available.min(u64::MAX as u128) as u64,
        used_percent,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reports_sane_space_for_a_real_directory() {
        let root = tempfile::tempdir().unwrap();
        let space = disk_space(root.path()).unwrap();
        assert!(space.total_bytes > 0);
        assert!(space.available_bytes <= space.total_bytes);
        assert!(space.used_percent <= 100);
    }

    #[test]
    fn falls_back_to_f_bsize_when_f_frsize_is_zero() {
        let space = disk_space_from_counts(0, 4096, 1000, 400).unwrap();
        assert_eq!(space.total_bytes, 4_096_000);
        assert_eq!(space.available_bytes, 1_638_400);
        assert_eq!(space.used_percent, 60);
    }

    #[test]
    fn rejects_zero_total_filesystem_size() {
        assert!(disk_space_from_counts(0, 0, 1000, 400).is_err());
        assert!(disk_space_from_counts(4096, 4096, 0, 0).is_err());
    }
}
