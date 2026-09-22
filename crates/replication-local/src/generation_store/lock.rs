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

impl Drop for ReplicaRootLock {
    fn drop(&mut self) {
        // A fork or duplicated descriptor can outlive this logical owner.
        // Explicitly release its flock before the final OS descriptor closes.
        let _ = self._file.unlock();
    }
}

impl Drop for ReplicaRootReadLease {
    fn drop(&mut self) {
        let _ = self._file.unlock();
    }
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
        let lease = Self { _file: file };
        validate_identity(&path, &lease._file)?;
        Ok(lease)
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
        let file = io::open_lock_file(&path, governor, context)?;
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
        let mut owner = Self { _file: file };
        validate_identity(&path, &owner._file)?;
        io::truncate_file(&owner._file, governor, context)?;
        owner
            ._file
            .seek(SeekFrom::Start(0))
            .map_err(crate::io_error)?;
        io::write_bytes(
            &mut owner._file,
            format!("{}\n", std::process::id()).as_bytes(),
            governor,
            context,
        )?;
        io::sync_file(&owner._file, governor, context)?;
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

#[cfg(test)]
mod tests {
    use cognivium_resource_governor::IoGovernorConfig;

    use super::*;

    fn fixture() -> (tempfile::TempDir, DeviceIoGovernor) {
        (
            tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap(),
            DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
        )
    }

    #[test]
    fn exclusive_owner_drop_unlocks_even_with_duplicate_descriptor_alive() {
        let (directory, governor) = fixture();
        let context = IoContext::maintenance();
        let owner = ReplicaRootLock::acquire(directory.path(), &governor, context).unwrap();
        let duplicate = owner._file.try_clone().unwrap();
        assert_eq!(
            ReplicaRootLock::acquire(directory.path(), &governor, context)
                .unwrap_err()
                .code,
            "REPLICA_ALREADY_OPEN"
        );
        drop(owner);
        let reopened = ReplicaRootLock::acquire(directory.path(), &governor, context).unwrap();
        drop(reopened);
        drop(duplicate);
    }

    #[test]
    fn shared_owner_drop_unlocks_even_with_duplicate_descriptor_alive() {
        let (directory, governor) = fixture();
        let context = IoContext::maintenance();
        drop(ReplicaRootLock::acquire(directory.path(), &governor, context).unwrap());
        let reader = ReplicaRootReadLease::acquire(directory.path(), &governor, context).unwrap();
        let duplicate = reader._file.try_clone().unwrap();
        assert!(ReplicaRootReadLease::acquire(directory.path(), &governor, context).is_ok());
        assert_eq!(
            ReplicaRootLock::acquire(directory.path(), &governor, context)
                .unwrap_err()
                .code,
            "REPLICA_ALREADY_OPEN"
        );
        drop(reader);
        let writer = ReplicaRootLock::acquire(directory.path(), &governor, context).unwrap();
        drop(writer);
        drop(duplicate);
    }
}
