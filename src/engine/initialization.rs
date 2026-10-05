//! Kernel-owned exclusion and root metadata publication after proven-empty WAL init.
use super::*;
use cognivium_file_lock::{FileLockMode, OwnedFileLock};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};

mod io;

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
    _lock: OwnedFileLock,
}

#[derive(Debug, Clone, Copy)]
pub(super) enum DatabaseLockMode {
    WritableOwner,
    ExistingReadOnly,
}

impl DatabaseLock {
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
        let file = match mode {
            DatabaseLockMode::WritableOwner => io::open_lock_file(&path, governor, context)?,
            DatabaseLockMode::ExistingReadOnly => {
                io::open_existing_lock_file(&path, governor, context)?
            }
        };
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
        let mut owner = Self { _lock: lock };
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let handle = owner._lock.as_file().metadata()?;
            let named = fs::symlink_metadata(&path)?;
            if !named.file_type().is_file()
                || (handle.dev(), handle.ino()) != (named.dev(), named.ino())
            {
                return Err(Error::Conflict("database lock identity changed".into()));
            }
        }
        if matches!(mode, DatabaseLockMode::WritableOwner) {
            io::truncate(owner._lock.as_file(), governor, context)?;
            io::write_all(
                owner._lock.as_file_mut(),
                format!("{}\n", std::process::id()).as_bytes(),
                governor,
                context,
            )?;
            io::sync_file(owner._lock.as_file(), governor, context)?;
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
