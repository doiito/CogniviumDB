//! Shared physical protection across Store handles and cooperating processes.
use std::fs::{self, TryLockError};
use std::mem::size_of;
use std::path::Path;
use std::sync::Arc;

use cognivium_common::{Deadline, Result};
use cognivium_file_lock::{FileLockMode, OwnedFileLock};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};

use crate::protected_directory::{DirectoryIdentity, open as open_directory};
use crate::{LocalArtifactStore, error, io, io_error, memory::ArtifactLoadReservation};

#[derive(Debug)]
pub(crate) struct GenerationProtection {
    _lock: OwnedFileLock,
    _memory: ArtifactLoadReservation,
    mode: FileLockMode,
    deadline: Option<Deadline>,
    device_io: DeviceIoGovernor,
    context: IoContext,
    identity: DirectoryIdentity,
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

    pub(crate) fn charge_exclusive_path_bytes(bytes: usize) -> Result<usize> {
        Self::charge_path_bytes(bytes)?
            .checked_add(
                crate::quarantine_namespace::QuarantineNamespace::charge_path_bytes(bytes)?,
            )
            .ok_or_else(|| error("ARTIFACT_MEMORY_SIZE", "exclusive control charge overflows"))
    }

    fn charge_mode(directory: &Path, mode: FileLockMode) -> Result<usize> {
        match mode {
            FileLockMode::Shared => Self::charge(directory),
            FileLockMode::Exclusive => {
                Self::charge_exclusive_path_bytes(directory.as_os_str().len())
            }
        }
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
            .reserve_generation_guard(Self::charge_mode(directory, mode)?)?;
        Self::acquire_prepaid(store, directory, mode, context, memory)
    }

    pub(crate) fn acquire_prepaid(
        store: &LocalArtifactStore,
        directory: &Path,
        mode: FileLockMode,
        context: IoContext,
        memory: ArtifactLoadReservation,
    ) -> Result<Arc<Self>> {
        Self::acquire_prepaid_with_io(
            directory,
            mode,
            memory,
            io::OperationIo {
                governor: &store.device_io,
                context,
                deadline: None,
            },
        )
    }

    pub(crate) fn acquire_prepaid_with_io(
        directory: &Path,
        mode: FileLockMode,
        memory: ArtifactLoadReservation,
        operation: io::OperationIo<'_>,
    ) -> Result<Arc<Self>> {
        if memory.bytes() < Self::charge_mode(directory, mode)? {
            return Err(error(
                "ARTIFACT_MEMORY",
                "prepaid generation guard is insufficient",
            ));
        }
        let context = operation.context;
        let deadline = operation.deadline;
        let device_io = match mode {
            FileLockMode::Exclusive => operation.governor.capture_write_operation()?,
            FileLockMode::Shared => operation.governor.clone(),
        };
        let (lock, identity) = Self::open_lock(
            directory,
            mode,
            io::OperationIo {
                governor: &device_io,
                context,
                deadline,
            },
        )?;
        Ok(Arc::new(Self {
            _lock: lock,
            _memory: memory,
            mode,
            deadline,
            device_io,
            context,
            identity,
        }))
    }

    /// Internal primitive only. A readonly probe never constructs the
    /// GenerationProtection capability required by namespace mutation.
    pub(crate) fn open_lock(
        directory: &Path,
        mode: FileLockMode,
        operation: io::OperationIo<'_>,
    ) -> Result<(OwnedFileLock, DirectoryIdentity)> {
        let device_io = operation.governor;
        let context = operation.context;
        let deadline = operation.deadline;
        let named = io::metadata_with_deadline(device_io, context, deadline, || {
            fs::symlink_metadata(directory)
        })?;
        if !named.is_dir() || named.file_type().is_symlink() {
            return Err(error(
                "ARTIFACT_CORRUPT",
                "artifact protection requires a regular directory",
            ));
        }
        let file =
            io::metadata_with_deadline(device_io, context, deadline, || open_directory(directory))?;
        let lock = io::metadata_result_with_deadline(device_io, context, deadline, || {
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
        let identity = Self::validate_path_impl(device_io, directory, &lock, context, deadline)?;
        Ok((lock, identity))
    }

    #[cfg(test)]
    fn validate_path(
        store: &LocalArtifactStore,
        directory: &Path,
        lock: &OwnedFileLock,
        context: IoContext,
    ) -> Result<()> {
        Self::validate_path_impl(&store.device_io, directory, lock, context, None).map(|_| ())
    }

    pub(crate) fn require_exclusive_mode(&self) -> Result<()> {
        if self.mode != FileLockMode::Exclusive {
            return Err(error(
                "ARTIFACT_CLAIM_MODE",
                "quarantine requires an exclusive directory claim",
            ));
        }
        Ok(())
    }

    pub(crate) fn revalidate_exclusive(&self, directory: &Path) -> Result<()> {
        self.require_exclusive_mode()?;
        Self::validate_path_impl(
            &self.device_io,
            directory,
            &self._lock,
            self.context,
            self.deadline,
        )
        .map(|_| ())
    }

    /// Pure identity of the protected inode; does not renew its I/O deadline.
    pub(crate) fn directory_identity(&self) -> DirectoryIdentity {
        self.identity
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

    pub(crate) fn validate_path_impl(
        device_io: &DeviceIoGovernor,
        directory: &Path,
        lock: &OwnedFileLock,
        context: IoContext,
        deadline: Option<Deadline>,
    ) -> Result<DirectoryIdentity> {
        let opened =
            io::metadata_with_deadline(device_io, context, deadline, || lock.as_file().metadata())?;
        let named = io::metadata_with_deadline(device_io, context, deadline, || {
            fs::symlink_metadata(directory)
        })?;
        DirectoryIdentity::from_opened(&opened)
            .filter(|identity| identity.matches(&named))
            .ok_or_else(|| {
                error(
                    "ARTIFACT_GENERATION_CHANGED",
                    "artifact generation directory identity changed",
                )
            })
    }
}

#[cfg(test)]
mod tests;
