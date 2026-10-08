//! Shared physical protection across Store handles and cooperating processes.
use std::fs::{self, File, TryLockError};
use std::mem::size_of;
use std::path::Path;
use std::sync::Arc;

use cognivium_common::Result;
use cognivium_file_lock::{FileLockMode, OwnedFileLock};
use cognivium_resource_governor::IoContext;

use crate::{LocalArtifactStore, error, io, io_error, memory::ArtifactLoadReservation};

#[derive(Debug)]
pub(crate) struct GenerationProtection {
    _lock: OwnedFileLock,
    _memory: ArtifactLoadReservation,
}

impl GenerationProtection {
    pub(crate) fn charge(directory: &Path) -> Result<usize> {
        // Includes the Arc header, owned lock, reservation and bounded path/
        // metadata working space. No per-generation global table is allocated.
        Self::charge_path_bytes(directory.as_os_str().len())
    }

    pub(crate) fn charge_path_bytes(bytes: usize) -> Result<usize> {
        bytes
            .checked_mul(2)
            .and_then(|bytes| bytes.checked_add(size_of::<Self>() + 512))
            .ok_or_else(|| error("ARTIFACT_MEMORY_SIZE", "generation guard charge overflows"))
    }

    pub(crate) fn acquire(
        store: &LocalArtifactStore,
        directory: &Path,
        mode: FileLockMode,
        context: IoContext,
    ) -> Result<Arc<Self>> {
        // Admission must precede every filesystem/locking operation.
        let memory = store
            .load_memory
            .reserve_generation_guard(Self::charge(directory)?)?;
        Self::acquire_prepaid(store, directory, mode, context, memory)
    }

    pub(crate) fn acquire_prepaid(
        store: &LocalArtifactStore,
        directory: &Path,
        mode: FileLockMode,
        context: IoContext,
        memory: ArtifactLoadReservation,
    ) -> Result<Arc<Self>> {
        if memory.bytes() < Self::charge(directory)? {
            return Err(error(
                "ARTIFACT_MEMORY",
                "prepaid generation guard is insufficient",
            ));
        }
        let named = io::metadata(&store.device_io, context, || {
            fs::symlink_metadata(directory)
        })?;
        if !named.is_dir() || named.file_type().is_symlink() {
            return Err(error(
                "ARTIFACT_CORRUPT",
                "artifact protection requires a regular directory",
            ));
        }
        let file = io::metadata(&store.device_io, context, || open_directory(directory))?;
        let lock = io::metadata_result(&store.device_io, context, || {
            OwnedFileLock::try_acquire(file, mode).map_err(|value| match value {
                TryLockError::WouldBlock => cognivium_common::StableError {
                    code: "ARTIFACT_GENERATION_BUSY".into(),
                    message: "artifact generation has conflicting read or reclamation protection"
                        .into(),
                    retryable: true,
                },
                TryLockError::Error(value) => io_error(value),
            })
        })?;
        Self::validate_path(store, directory, &lock, context)?;
        Ok(Arc::new(Self {
            _lock: lock,
            _memory: memory,
        }))
    }

    fn validate_path(
        store: &LocalArtifactStore,
        directory: &Path,
        lock: &OwnedFileLock,
        context: IoContext,
    ) -> Result<()> {
        let opened = io::metadata(&store.device_io, context, || lock.as_file().metadata())?;
        let named = io::metadata(&store.device_io, context, || {
            fs::symlink_metadata(directory)
        })?;
        if !same_directory(&opened, &named) {
            return Err(error(
                "ARTIFACT_GENERATION_CHANGED",
                "artifact generation directory identity changed",
            ));
        }
        Ok(())
    }
}

#[cfg(unix)]
fn open_directory(path: &Path) -> std::io::Result<File> {
    rustix::fs::open(
        path,
        rustix::fs::OFlags::RDONLY
            | rustix::fs::OFlags::DIRECTORY
            | rustix::fs::OFlags::NOFOLLOW
            | rustix::fs::OFlags::CLOEXEC,
        rustix::fs::Mode::empty(),
    )
    .map(File::from)
    .map_err(std::io::Error::from)
}

#[cfg(not(unix))]
fn open_directory(_path: &Path) -> std::io::Result<File> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "artifact generation directory protection is unsupported",
    ))
}

#[cfg(unix)]
fn same_directory(opened: &fs::Metadata, named: &fs::Metadata) -> bool {
    use std::os::unix::fs::MetadataExt;
    opened.is_dir()
        && named.is_dir()
        && !named.file_type().is_symlink()
        && opened.dev() == named.dev()
        && opened.ino() == named.ino()
}

#[cfg(not(unix))]
fn same_directory(_opened: &fs::Metadata, _named: &fs::Metadata) -> bool {
    false
}

#[cfg(test)]
mod tests;
