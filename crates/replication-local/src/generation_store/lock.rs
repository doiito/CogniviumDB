use std::{
    fs::{self, File, TryLockError},
    io::{Seek, SeekFrom},
    path::Path,
};

use cognivium_common::Result;
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};

use crate::{corrupt, error, io};

#[derive(Debug)]
pub(super) struct ReplicaRootLock {
    // Never unlink this file: every process must lock the same stable inode.
    _file: File,
}

/// Pins a managed root for a strictly read-only, one-shot verification.
/// Installers and reclaimers take the exclusive lock on the same inode.
#[derive(Debug)]
pub(super) struct ReplicaRootReadLease {
    _file: File,
}

impl ReplicaRootReadLease {
    pub(super) fn acquire(
        root: &Path,
        governor: &DeviceIoGovernor,
        context: IoContext,
    ) -> Result<Self> {
        io::require_real_directory(root, governor, context)?;
        let path = root.join(super::LOCK_FILE);
        let file = io::open_regular(&path, governor, context)?;
        match file.try_lock_shared() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => {
                return Err(error(
                    "REPLICA_ALREADY_OPEN",
                    "replica root is exclusively held by an installer or reclaimer",
                ));
            }
            Err(TryLockError::Error(value)) => return Err(crate::io_error(value)),
        }
        validate_identity(&path, &file)?;
        Ok(Self { _file: file })
    }
}

impl ReplicaRootLock {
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
                return Err(corrupt("replica root lock is not a real regular file"));
            }
            Err(value) if value.kind() != std::io::ErrorKind::NotFound => {
                return Err(crate::io_error(value));
            }
            _ => {}
        }
        let mut file = io::open_lock_file(&path, governor, context)?;
        match file.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => {
                return Err(error(
                    "REPLICA_ALREADY_OPEN",
                    "replica root is already held by another service or installer",
                ));
            }
            Err(TryLockError::Error(value)) => return Err(crate::io_error(value)),
        }
        validate_identity(&path, &file)?;
        io::truncate_file(&file, governor, context)?;
        file.seek(SeekFrom::Start(0)).map_err(crate::io_error)?;
        io::write_bytes(
            &mut file,
            format!("{}\n", std::process::id()).as_bytes(),
            governor,
            context,
        )?;
        io::sync_file(&file, governor, context)?;
        Ok(Self { _file: file })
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
        return Err(corrupt("replica root lock identity changed while opening"));
    }
    Ok(())
}

#[cfg(not(unix))]
fn validate_identity(path: &Path, _file: &File) -> Result<()> {
    let metadata = fs::symlink_metadata(path).map_err(crate::io_error)?;
    if !metadata.file_type().is_file() || metadata.file_type().is_symlink() {
        return Err(corrupt("replica root lock identity changed while opening"));
    }
    Ok(())
}
