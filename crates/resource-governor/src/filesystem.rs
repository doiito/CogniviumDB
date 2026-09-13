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
/// validated device identity.
pub fn filesystem_capacity(path: &Path) -> Result<FilesystemCapacity> {
    let statistics = rustix::fs::statvfs(path).map_err(|error| {
        StableError::new(
            "DEVICE_CAPACITY_OBSERVATION",
            format!("filesystem capacity observation failed: {error}"),
        )
    })?;
    let allocation_unit_bytes = statistics.f_frsize;
    if allocation_unit_bytes == 0 {
        return Err(StableError::new(
            "DEVICE_CAPACITY_OBSERVATION",
            "filesystem allocation unit is zero",
        ));
    }
    let available_bytes = statistics
        .f_bavail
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
/// contains `path`. Callers must bind `path` to their already-validated device.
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
        assert!(capacity.available_bytes > 0);
        assert!(capacity.allocation_unit_bytes > 0);
        assert_eq!(
            filesystem_available_bytes(root.path()).unwrap(),
            capacity.available_bytes
        );
        let error = filesystem_available_bytes(&root.path().join("absent")).unwrap_err();
        assert_eq!(error.code, "DEVICE_CAPACITY_OBSERVATION");
        assert!(!error.retryable);
    }
}
