use std::{
    fs::{File, TryLockError},
    path::Path,
};

use cognivium_common::Result;
use cognivium_file_lock::{FileLockMode, OwnedFileLock};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};

use crate::{corrupt, error, io};

#[derive(Debug)]
pub(super) struct DatabaseLease {
    _lock: OwnedFileLock,
}

impl DatabaseLease {
    pub(super) fn acquire_shared(
        path: &Path,
        governor: &DeviceIoGovernor,
        context: IoContext,
    ) -> Result<Self> {
        let file = io::open_regular(path, governor, context)?;
        let lock = match OwnedFileLock::try_acquire(file, FileLockMode::Shared) {
            Ok(lock) => lock,
            Err(TryLockError::WouldBlock) => {
                return Err(error(
                    "REPLICA_DATABASE_LEASE_BUSY",
                    "replica generation database is exclusively leased",
                ));
            }
            Err(TryLockError::Error(value)) => return Err(crate::io_error(value)),
        };
        let lease = Self { _lock: lock };
        validate_identity(path, lease._lock.as_file())?;
        Ok(lease)
    }

    pub(super) fn try_acquire_exclusive(
        path: &Path,
        governor: &DeviceIoGovernor,
        context: IoContext,
    ) -> Result<Option<Self>> {
        let file = io::open_read_write_regular(path, governor, context)?;
        let lock = match OwnedFileLock::try_acquire(file, FileLockMode::Exclusive) {
            Ok(lock) => lock,
            Err(TryLockError::WouldBlock) => return Ok(None),
            Err(TryLockError::Error(value)) => return Err(crate::io_error(value)),
        };
        let lease = Self { _lock: lock };
        validate_identity(path, lease._lock.as_file())?;
        Ok(Some(lease))
    }
}

#[cfg(unix)]
fn validate_identity(path: &Path, file: &File) -> Result<()> {
    use std::os::unix::fs::MetadataExt;

    let handle = file.metadata().map_err(crate::io_error)?;
    let named = std::fs::symlink_metadata(path).map_err(crate::io_error)?;
    if !named.file_type().is_file()
        || named.file_type().is_symlink()
        || (handle.dev(), handle.ino()) != (named.dev(), named.ino())
    {
        return Err(corrupt(
            "replica generation database lock identity changed while opening",
        ));
    }
    Ok(())
}

#[cfg(not(unix))]
fn validate_identity(path: &Path, _file: &File) -> Result<()> {
    let metadata = std::fs::symlink_metadata(path).map_err(crate::io_error)?;
    if !metadata.file_type().is_file() || metadata.file_type().is_symlink() {
        return Err(corrupt(
            "replica generation database lock identity changed while opening",
        ));
    }
    Ok(())
}
