use std::path::Path;

use cognivium_common::{Result, StableError};

/// Returns bytes available to an unprivileged writer on the filesystem that
/// contains `path`. Callers must bind `path` to their already-validated device.
pub fn filesystem_available_bytes(path: &Path) -> Result<u64> {
    let statistics = rustix::fs::statvfs(path).map_err(|error| {
        StableError::new(
            "DEVICE_CAPACITY_OBSERVATION",
            format!("filesystem capacity observation failed: {error}"),
        )
    })?;
    statistics
        .f_bavail
        .checked_mul(statistics.f_frsize)
        .ok_or_else(|| {
            StableError::new(
                "DEVICE_CAPACITY_OBSERVATION",
                "filesystem available byte count overflow",
            )
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn existing_directory_reports_available_bytes_and_absent_path_fails_closed() {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        assert!(filesystem_available_bytes(root.path()).unwrap() > 0);
        let error = filesystem_available_bytes(&root.path().join("absent")).unwrap_err();
        assert_eq!(error.code, "DEVICE_CAPACITY_OBSERVATION");
        assert!(!error.retryable);
    }
}
