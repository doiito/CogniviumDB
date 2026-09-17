use std::{
    fs::{self, File, TryLockError},
    io::{Seek, SeekFrom},
    path::{Path, PathBuf},
};

use cognivium_common::Result;
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};

use super::{
    FORMAT_CONTENT, FORMAT_FILE, GENERATIONS_DIRECTORY, InstalledGeneration, SERVICE_LOCK_FILE,
    STAGING_DIRECTORY, current_generation, current_generation_name, validate_exact_file,
    validate_root_layout,
};
use crate::{LocalReplicationConfig, corrupt, error, io};

/// Exclusive online-service authority with read-only access to immutable generations.
#[derive(Debug)]
pub struct LocalGenerationReader {
    root: PathBuf,
    generations: PathBuf,
    governor: DeviceIoGovernor,
    context: IoContext,
    config: LocalReplicationConfig,
    _lock: ReplicaServiceLock,
}

impl LocalGenerationReader {
    pub fn open(
        root: impl AsRef<Path>,
        governor: DeviceIoGovernor,
        config: LocalReplicationConfig,
    ) -> Result<Self> {
        let root = root.as_ref().to_path_buf();
        let context = IoContext::maintenance();
        let config = config.validate()?;
        io::require_real_directory(&root, &governor, context)?;
        validate_exact_file(
            &root.join(FORMAT_FILE),
            FORMAT_CONTENT,
            config.max_control_bytes,
            &governor,
            context,
        )?;
        let generations = root.join(GENERATIONS_DIRECTORY);
        let staging = root.join(STAGING_DIRECTORY);
        io::require_real_directory(&generations, &governor, context)?;
        io::require_real_directory(&staging, &governor, context)?;
        let service_lock = ReplicaServiceLock::acquire(&root, &governor, context)?;
        validate_root_layout(&root, &generations, &staging, &governor, context, config)?;
        Ok(Self {
            root,
            generations,
            governor,
            context,
            config,
            _lock: service_lock,
        })
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn current(&self) -> Result<Option<InstalledGeneration>> {
        current_generation(
            &self.root,
            &self.generations,
            &self.governor,
            self.context,
            self.config,
        )
    }

    /// Reads only the bounded atomic CURRENT pointer. The returned name is
    /// syntactically validated but its generation is not opened or hashed.
    pub fn current_name(&self) -> Result<Option<String>> {
        current_generation_name(&self.root, &self.governor, self.context, self.config)
    }
}

#[derive(Debug)]
struct ReplicaServiceLock {
    // Never unlink: all service processes must contend on the same inode.
    _file: File,
}

impl ReplicaServiceLock {
    fn acquire(root: &Path, governor: &DeviceIoGovernor, context: IoContext) -> Result<Self> {
        let path = root.join(SERVICE_LOCK_FILE);
        match fs::symlink_metadata(&path) {
            Ok(metadata)
                if !metadata.file_type().is_file() || metadata.file_type().is_symlink() =>
            {
                return Err(corrupt("replica service lock is not a real regular file"));
            }
            Err(value) if value.kind() != std::io::ErrorKind::NotFound => {
                return Err(crate::io_error(value));
            }
            _ => {}
        }
        let existed = path.exists();
        let mut file = io::open_lock_file(&path, governor, context)?;
        match file.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => {
                return Err(error(
                    "REPLICA_SERVICE_ALREADY_OPEN",
                    "replica root is already held by another online service",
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
        if !existed {
            io::sync_directory(root, governor, context)?;
        }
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
        return Err(corrupt(
            "replica service lock identity changed while opening",
        ));
    }
    Ok(())
}

#[cfg(not(unix))]
fn validate_identity(path: &Path, _file: &File) -> Result<()> {
    let metadata = fs::symlink_metadata(path).map_err(crate::io_error)?;
    if !metadata.file_type().is_file() || metadata.file_type().is_symlink() {
        return Err(corrupt(
            "replica service lock identity changed while opening",
        ));
    }
    Ok(())
}
