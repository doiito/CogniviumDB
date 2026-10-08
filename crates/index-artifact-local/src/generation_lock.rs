//! Shared physical protection across Store handles and cooperating processes.
use std::fs::{self, File, TryLockError};
use std::mem::size_of;
use std::path::Path;
use std::sync::Arc;

use cognivium_common::{Deadline, Result};
use cognivium_file_lock::{FileLockMode, OwnedFileLock};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};

use crate::{LocalArtifactStore, error, io, io_error, memory::ArtifactLoadReservation};

#[derive(Debug)]
pub(crate) struct GenerationProtection {
    _lock: OwnedFileLock,
    _memory: ArtifactLoadReservation,
    mode: FileLockMode,
    deadline: Option<Deadline>,
    device_io: DeviceIoGovernor,
    context: IoContext,
}

impl GenerationProtection {
    pub(crate) fn path_bytes_bound(store: &LocalArtifactStore) -> Result<usize> {
        store
            .root
            .as_os_str()
            .len()
            .checked_add("/generations/i-".len() + 64 + "-g-".len() + 20)
            .ok_or_else(|| error("ARTIFACT_MEMORY_SIZE", "generation path bound overflows"))
    }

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
        Self::acquire_prepaid_impl(store, directory, mode, context, memory, None)
    }

    pub(crate) fn acquire_prepaid_until(
        store: &LocalArtifactStore,
        directory: &Path,
        mode: FileLockMode,
        context: IoContext,
        memory: ArtifactLoadReservation,
        deadline: Deadline,
    ) -> Result<Arc<Self>> {
        Self::acquire_prepaid_impl(store, directory, mode, context, memory, Some(deadline))
    }

    fn acquire_prepaid_impl(
        store: &LocalArtifactStore,
        directory: &Path,
        mode: FileLockMode,
        context: IoContext,
        memory: ArtifactLoadReservation,
        deadline: Option<Deadline>,
    ) -> Result<Arc<Self>> {
        if memory.bytes() < Self::charge(directory)? {
            return Err(error(
                "ARTIFACT_MEMORY",
                "prepaid generation guard is insufficient",
            ));
        }
        let device_io = match mode {
            FileLockMode::Exclusive => store.device_io.capture_write_operation()?,
            FileLockMode::Shared => store.device_io.clone(),
        };
        let named = io::metadata_with_deadline(&device_io, context, deadline, || {
            fs::symlink_metadata(directory)
        })?;
        if !named.is_dir() || named.file_type().is_symlink() {
            return Err(error(
                "ARTIFACT_CORRUPT",
                "artifact protection requires a regular directory",
            ));
        }
        let file = io::metadata_with_deadline(&device_io, context, deadline, || {
            open_directory(directory)
        })?;
        let lock = io::metadata_result_with_deadline(&device_io, context, deadline, || {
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
        Self::validate_path_impl(&device_io, directory, &lock, context, deadline)?;
        Ok(Arc::new(Self {
            _lock: lock,
            _memory: memory,
            mode,
            deadline,
            device_io,
            context,
        }))
    }

    #[cfg(test)]
    fn validate_path(
        store: &LocalArtifactStore,
        directory: &Path,
        lock: &OwnedFileLock,
        context: IoContext,
    ) -> Result<()> {
        Self::validate_path_impl(&store.device_io, directory, lock, context, None)
    }

    pub(crate) fn revalidate_exclusive(&self, directory: &Path) -> Result<()> {
        if self.mode != FileLockMode::Exclusive {
            return Err(error(
                "ARTIFACT_CLAIM_MODE",
                "quarantine requires an exclusive directory claim",
            ));
        }
        Self::validate_path_impl(
            &self.device_io,
            directory,
            &self._lock,
            self.context,
            self.deadline,
        )
    }

    pub(crate) fn deadline(&self) -> Option<Deadline> {
        self.deadline
    }

    pub(crate) fn device_io(&self) -> &DeviceIoGovernor {
        &self.device_io
    }

    pub(crate) fn context(&self) -> IoContext {
        self.context
    }

    pub(crate) fn reserved_memory_bytes(&self) -> usize {
        self._memory.bytes()
    }

    fn validate_path_impl(
        device_io: &DeviceIoGovernor,
        directory: &Path,
        lock: &OwnedFileLock,
        context: IoContext,
        deadline: Option<Deadline>,
    ) -> Result<()> {
        let opened =
            io::metadata_with_deadline(device_io, context, deadline, || lock.as_file().metadata())?;
        let named = io::metadata_with_deadline(device_io, context, deadline, || {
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
