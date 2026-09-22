use std::fs::{self, File, TryLockError};
use std::path::Path;

use cognivium_common::Result;
use cognivium_file_lock::{FileLockMode, OwnedFileLock};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};

use crate::{corrupt, error, io};

#[derive(Debug)]
pub(super) struct DownloadLock {
    _lock: OwnedFileLock,
}

impl DownloadLock {
    pub(super) fn acquire(
        root: &Path,
        governor: &DeviceIoGovernor,
        context: IoContext,
    ) -> Result<Self> {
        io::require_real_directory(root, governor, context)?;
        let path = root.join(super::LOCK_FILE);
        match fs::symlink_metadata(&path) {
            Ok(metadata)
                if !metadata.file_type().is_file() || metadata.file_type().is_symlink() =>
            {
                return Err(corrupt(
                    "replication download lock is not a real regular file",
                ));
            }
            Err(value) if value.kind() != std::io::ErrorKind::NotFound => {
                return Err(crate::io_error(value));
            }
            _ => {}
        }
        let file = io::open_lock_file(&path, governor, context)?;
        let lock = match OwnedFileLock::try_acquire(file, FileLockMode::Exclusive) {
            Ok(lock) => lock,
            Err(TryLockError::WouldBlock) => {
                return Err(error(
                    "REPLICATION_DOWNLOAD_BUSY",
                    "another replication download writer owns this store",
                ));
            }
            Err(TryLockError::Error(value)) => return Err(crate::io_error(value)),
        };
        let owner = Self { _lock: lock };
        validate_identity(&path, owner._lock.as_file())?;
        Ok(owner)
    }
}

#[cfg(unix)]
fn validate_identity(path: &Path, file: &File) -> Result<()> {
    use std::os::unix::fs::MetadataExt;

    let handle = file.metadata().map_err(crate::io_error)?;
    let named = fs::symlink_metadata(path).map_err(crate::io_error)?;
    if !named.file_type().is_file()
        || named.file_type().is_symlink()
        || (handle.dev(), handle.ino()) != (named.dev(), named.ino())
    {
        return Err(corrupt(
            "replication download lock identity changed while opening",
        ));
    }
    Ok(())
}

#[cfg(not(unix))]
fn validate_identity(path: &Path, _file: &File) -> Result<()> {
    let metadata = fs::symlink_metadata(path).map_err(crate::io_error)?;
    if !metadata.file_type().is_file() || metadata.file_type().is_symlink() {
        return Err(corrupt(
            "replication download lock identity changed while opening",
        ));
    }
    Ok(())
}
