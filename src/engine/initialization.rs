//! Kernel-owned exclusion and root metadata publication after proven-empty WAL init.
use super::*;
use cognivium_file_lock::{FileLockMode, OwnedFileLock};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};

#[path = "initialization/database_lock_owner.rs"]
mod database_lock_owner;
use database_lock_owner::{DatabaseLockOwner, DatabaseRootLease};
mod root_directory;
use root_directory::RootDirectory;
mod io;
#[cfg(unix)]
mod root_metadata;
// Keep the encrypted physical boundary local while the public owner exposes
// only operations whose complete persistent-owner chain is encrypted.
#[allow(dead_code)] // Later encrypted backup and management slices remain private.
mod encrypted_bootstrap;
#[cfg(test)]
pub(in crate::engine) use encrypted_bootstrap::EncryptedCheckpointExecutionResult;
#[cfg(unix)]
pub(in crate::engine) use encrypted_bootstrap::{
    DurableRetentionWal, EncryptedRetentionBuildFault, EncryptedRetentionBuildRequest,
    EncryptedRetentionCandidate, ReservedRetentionWal, RetentionRootCommit,
};
pub(in crate::engine) use encrypted_bootstrap::{
    EncryptedBootstrap, EncryptedBootstrapResources, EncryptedBootstrapRoot,
    EncryptedCheckpointExecutionResources, EncryptedCheckpointRetirementReport,
    EncryptedCheckpointRetirementState, EncryptedDatabaseRuntime, EncryptedIndexRuntimeResources,
    EncryptedReadOnlyRuntime, EncryptedReplayResources, encrypted_index_artifact_error,
    encrypted_index_artifact_physical_binding, validate_encrypted_index_artifact_binding,
};
#[allow(dead_code)] // Public encrypted backup/history operations follow this owner proof.
mod encrypted_history;
#[allow(dead_code)] // The broad Database::open path remains plaintext-only.
mod encrypted_replay;
#[allow(dead_code)]
mod encrypted_root;
#[allow(dead_code)] // Candidate evidence is private until durable settlement exists.
mod encrypted_unresolved;

/// Identity of the exact root FORMAT bytes used by both initialization and open.
/// This does not describe every nested WAL, storage or index artifact format.
pub fn database_root_format_digest() -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium-database-root-format-v1\0");
    hasher.update(FORMAT_CONTENT.as_bytes());
    *hasher.finalize().as_bytes()
}

#[derive(Debug)]
pub(super) struct DatabaseLock {
    // Never unlink LOCK: contenders must always lock the same stable inode.
    _lock: DatabaseLockOwner,
}

#[cfg(test)]
#[path = "initialization/root_lease_tests.rs"]
mod root_lease_tests;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DatabaseLockMode {
    WritableOwner,
    ExistingReadOnly,
}

impl DatabaseLock {
    #[cfg(unix)]
    fn borrow_exclusive_directory(
        &self,
    ) -> Result<database_lock_owner::ExclusiveRootDirectoryRef<'_>> {
        self._lock.borrow_exclusive_directory()
    }

    // The owned backup composition supplies its original catalog account.
    pub(super) fn capture_owned(
        &mut self,
        original_memory: &cognivium_common::SharedMemoryBudget,
        deadline: Deadline,
    ) -> Result<DatabaseRootLease> {
        self._lock.capture(original_memory, deadline)
    }

    #[cfg(unix)]
    pub(super) fn capture_exclusive_owned(
        &mut self,
        original_memory: &cognivium_common::SharedMemoryBudget,
        deadline: Deadline,
    ) -> Result<database_lock_owner::ExclusiveDatabaseRootLease> {
        self._lock.capture_exclusive(original_memory, deadline)
    }

    #[cfg(test)]
    pub(super) fn acquire(
        data_dir: &Path,
        governor: &DeviceIoGovernor,
        context: IoContext,
    ) -> Result<Self> {
        Self::acquire_with_mode(data_dir, governor, context, DatabaseLockMode::WritableOwner)
    }

    pub(super) fn acquire_with_mode(
        data_dir: &Path,
        governor: &DeviceIoGovernor,
        context: IoContext,
        mode: DatabaseLockMode,
    ) -> Result<Self> {
        if !fs::symlink_metadata(data_dir)?.file_type().is_dir() {
            return Err(Error::InvalidInput(
                "database path must be a real directory".into(),
            ));
        }
        let directory = RootDirectory::open(data_dir, governor, context)?;
        let path = data_dir.join("LOCK");
        match fs::symlink_metadata(&path) {
            Ok(metadata) if !metadata.file_type().is_file() => {
                return Err(Error::InvalidInput(
                    "database lock must be a regular file".into(),
                ));
            }
            Err(error)
                if error.kind() == std::io::ErrorKind::NotFound
                    && matches!(mode, DatabaseLockMode::ExistingReadOnly) =>
            {
                return Err(Error::IncompatibleFormat(
                    "managed replica database lock file is absent".into(),
                ));
            }
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => return Err(error.into()),
            _ => {}
        }
        let file = directory.open_lock(&path, mode, governor, context)?;
        directory.require_lock(&file, governor, context)?;
        let lock_mode = match mode {
            DatabaseLockMode::WritableOwner => FileLockMode::Exclusive,
            DatabaseLockMode::ExistingReadOnly => FileLockMode::Shared,
        };
        let lock = match OwnedFileLock::try_acquire(file, lock_mode) {
            Ok(lock) => lock,
            Err(fs::TryLockError::WouldBlock) => {
                return Err(Error::AlreadyOpen(path.display().to_string()));
            }
            Err(fs::TryLockError::Error(error)) => return Err(error.into()),
        };
        let mut owner = Self {
            _lock: DatabaseLockOwner::new(lock, directory, mode),
        };
        let handle = owner._lock.as_file().metadata()?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let named = fs::symlink_metadata(&path)?;
            if !named.file_type().is_file()
                || (handle.dev(), handle.ino()) != (named.dev(), named.ino())
            {
                return Err(Error::Conflict("database lock identity changed".into()));
            }
        }
        owner._lock.require_directory(data_dir, governor, context)?;
        if matches!(mode, DatabaseLockMode::WritableOwner) {
            io::refresh_lock_marker(owner._lock.as_file_mut()?, handle.len(), governor, context)?;
        }
        Ok(owner)
    }
}

pub(super) fn create_data_directory(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    io::create_directory_all(path, governor, context)
}

pub(super) fn require_existing_replica_directory(path: &Path) -> Result<()> {
    let metadata = fs::symlink_metadata(path).map_err(|error| {
        if error.kind() == std::io::ErrorKind::NotFound {
            Error::InvalidInput("read-only replica requires an existing database directory".into())
        } else {
            error.into()
        }
    })?;
    if !metadata.file_type().is_dir() || !format_present(path)? {
        return Err(Error::InvalidInput(
            "read-only replica requires an existing formatted database".into(),
        ));
    }
    Ok(())
}

pub(super) fn initialize_directory(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    // The caller holds DatabaseLock and has already initialized a proven-empty WAL.
    if format_present(path)? {
        return validate_format(path, governor, context);
    }
    publish_root_file(path, "CURRENT", b"wal/MANIFEST.json\n", governor, context)?;
    publish_root_file(path, "FORMAT", FORMAT_CONTENT.as_bytes(), governor, context)?;
    Ok(())
}

pub(super) fn format_present(path: &Path) -> Result<bool> {
    match fs::symlink_metadata(path.join("FORMAT")) {
        Ok(_) => Ok(true), // Including dangling links: validate_format must reject them.
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error.into()),
    }
}

fn publish_root_file(
    path: &Path,
    name: &str,
    bytes: &[u8],
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    let final_path = path.join(name);
    match fs::symlink_metadata(&final_path) {
        Ok(_) => return io::validate_exact_file(&final_path, bytes, governor, context),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    let temporary = path.join(format!(".{name}.tmp-{}", Uuid::now_v7()));
    let result = (|| {
        let mut file = io::create_new(&temporary, governor, context)?;
        io::write_all(&mut file, bytes, governor, context)?;
        io::sync_file(&file, governor, context)?;
        io::link(&temporary, &final_path, governor, context)?;
        io::remove_file(&temporary, governor, context)?;
        io::sync_directory(path, governor, context)
    })();
    if result.is_err() && temporary.exists() {
        let _ = io::remove_file(&temporary, governor, context);
    }
    result
}

pub(super) fn validate_format(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    for (name, expected) in [
        ("FORMAT", FORMAT_CONTENT),
        ("CURRENT", "wal/MANIFEST.json\n"),
    ] {
        io::validate_exact_file(&path.join(name), expected.as_bytes(), governor, context)?;
    }
    Ok(())
}

#[cfg(test)]
pub(in crate::engine) use encrypted_bootstrap::test_bootstrap_resources;

#[cfg(test)]
pub(in crate::engine) use encrypted_bootstrap::test_open_empty_bootstrap;

#[cfg(test)]
pub(in crate::engine) use encrypted_bootstrap::{
    test_retention_read_only, test_retention_registration_durable,
};
