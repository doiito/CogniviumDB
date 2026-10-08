use std::path::Path;

use cognivium_common::{Result, StableError};
use serde::Serialize;

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
pub struct FilesystemCapacity {
    pub available_bytes: u64,
    pub allocation_unit_bytes: u64,
}

/// Observes the writer-visible free bytes and allocation unit on the
/// filesystem containing `path`. Callers must bind the path to an already
/// validated device identity. This is one observation, not a quota or a
/// promise that a later sample has the same available bytes.
pub fn filesystem_capacity(path: &Path) -> Result<FilesystemCapacity> {
    let statistics = rustix::fs::statvfs(path).map_err(|error| {
        StableError::new(
            "DEVICE_CAPACITY_OBSERVATION",
            format!("filesystem capacity observation failed: {error}"),
        )
    })?;
    capacity_from_blocks(statistics.f_bavail, statistics.f_frsize)
}

fn capacity_from_blocks(
    available_blocks: u64,
    allocation_unit_bytes: u64,
) -> Result<FilesystemCapacity> {
    if allocation_unit_bytes == 0 {
        return Err(StableError::new(
            "DEVICE_CAPACITY_OBSERVATION",
            "filesystem allocation unit is zero",
        ));
    }
    let available_bytes = available_blocks
        .checked_mul(allocation_unit_bytes)
        .ok_or_else(|| {
            StableError::new(
                "DEVICE_CAPACITY_OBSERVATION",
                "filesystem available byte count overflow",
            )
        })?;
    Ok(FilesystemCapacity {
        available_bytes,
        allocation_unit_bytes,
    })
}

/// Returns bytes available to an unprivileged writer on the filesystem that
/// contains `path`. This performs a fresh observation, not a projection of a
/// previous caller's sample. Callers must bind `path` to their validated device.
pub fn filesystem_available_bytes(path: &Path) -> Result<u64> {
    Ok(filesystem_capacity(path)?.available_bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn existing_directory_reports_available_bytes_and_absent_path_fails_closed() {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let capacity = filesystem_capacity(root.path()).unwrap();
        assert!(capacity.allocation_unit_bytes > 0);
        assert_eq!(capacity.available_bytes % capacity.allocation_unit_bytes, 0);
        // This is a separate real statvfs. Concurrent writers may change free
        // bytes, so cross-sample equality is not a filesystem invariant.
        filesystem_available_bytes(root.path()).unwrap();
        let capacity_error = filesystem_capacity(&root.path().join("absent")).unwrap_err();
        assert_eq!(capacity_error.code, "DEVICE_CAPACITY_OBSERVATION");
        assert!(!capacity_error.retryable);
        let error = filesystem_available_bytes(&root.path().join("absent")).unwrap_err();
        assert_eq!(error.code, "DEVICE_CAPACITY_OBSERVATION");
        assert!(!error.retryable);
    }

    #[test]
    fn one_sample_uses_exact_writer_visible_blocks_and_its_own_unit() {
        assert_eq!(
            capacity_from_blocks(37, 4096).unwrap(),
            FilesystemCapacity {
                available_bytes: 151_552,
                allocation_unit_bytes: 4096,
            }
        );
        assert_eq!(capacity_from_blocks(3, 513).unwrap().available_bytes, 1539);
        assert_eq!(capacity_from_blocks(0, 4096).unwrap().available_bytes, 0);
        assert_eq!(
            capacity_from_blocks(u64::MAX, 1).unwrap().available_bytes,
            u64::MAX
        );
        let first = capacity_from_blocks(37, 4096).unwrap();
        let later = capacity_from_blocks(36, 4096).unwrap();
        assert_eq!(first.available_bytes - later.available_bytes, 4096);
    }

    #[test]
    fn zero_allocation_unit_and_byte_count_overflow_fail_closed() {
        for (blocks, unit) in [(0, 0), (1, 0), (u64::MAX, 4096), (2, u64::MAX)] {
            let error = capacity_from_blocks(blocks, unit).unwrap_err();
            assert_eq!(error.code, "DEVICE_CAPACITY_OBSERVATION");
            assert!(!error.retryable);
        }
    }
}
