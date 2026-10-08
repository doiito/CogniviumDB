//! One protected two-parent barrier, without a namespace scan or sidecar log.
use crate::{
    LocalArtifactStore, error,
    io::{self, OperationIo},
    io_error, protected_directory,
};
use cognivium_common::{Deadline, Result, StableError};
use cognivium_file_lock::{FileLockMode, OwnedFileLock};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};
use std::{
    fs::{self, File, TryLockError},
    mem::size_of,
    path::PathBuf,
};

#[derive(Debug)]
pub(crate) struct QuarantineNamespace {
    quarantine: OwnedFileLock,
    generations: File,
    identities: [protected_directory::DirectoryIdentity; 2],
    quarantine_path: PathBuf,
    generations_path: PathBuf,
    device_io: DeviceIoGovernor,
    context: IoContext,
    deadline: Option<Deadline>,
}

impl QuarantineNamespace {
    pub(crate) fn charge(store: &LocalArtifactStore) -> Result<usize> {
        Self::charge_path_bytes(
            store
                .root
                .as_os_str()
                .len()
                .checked_add(128)
                .ok_or_else(|| error("ARTIFACT_MEMORY_SIZE", "namespace path charge overflows"))?,
        )
    }

    pub(crate) fn charge_path_bytes(bytes: usize) -> Result<usize> {
        bytes
            .checked_mul(4)
            .and_then(|bytes| bytes.checked_add(size_of::<Self>() + 1024))
            .ok_or_else(|| error("ARTIFACT_MEMORY_SIZE", "namespace charge overflows"))
    }

    /// Caller retains its prepaid reservation until this stack/field owner has
    /// dropped. Internal callers cannot expose a free-standing uncharged guard.
    pub(crate) fn acquire(
        store: &LocalArtifactStore,
        operation: OperationIo<'_>,
        prepaid_bytes: usize,
    ) -> Result<Self> {
        if prepaid_bytes < Self::charge(store)? {
            return Err(error(
                "ARTIFACT_MEMORY",
                "namespace control was not prepaid",
            ));
        }
        let device_io = operation.governor.capture_write_operation()?;
        let quarantine_path = store.root.join("quarantine");
        let generations_path = store.root.join("generations");
        let file =
            io::metadata_with_deadline(&device_io, operation.context, operation.deadline, || {
                protected_directory::open(&quarantine_path)
            })?;
        let quarantine = io::metadata_result_with_deadline(
            &device_io,
            operation.context,
            operation.deadline,
            || {
                OwnedFileLock::try_acquire(file, FileLockMode::Exclusive).map_err(|error| match error {
                TryLockError::WouldBlock => StableError { code: "ARTIFACT_NAMESPACE_BUSY".into(),
                    message: "artifact quarantine namespace has conflicting maintenance protection".into(), retryable: true },
                TryLockError::Error(error) => io_error(error),
            })
            },
        )?;
        let generations =
            io::metadata_with_deadline(&device_io, operation.context, operation.deadline, || {
                protected_directory::open(&generations_path)
            })?;
        let capture = |file: &File| -> Result<_> {
            let metadata = io::metadata_with_deadline(
                &device_io,
                operation.context,
                operation.deadline,
                || file.metadata(),
            )?;
            protected_directory::DirectoryIdentity::from_opened(&metadata).ok_or_else(|| {
                error(
                    "ARTIFACT_CORRUPT",
                    "namespace protection requires real directories",
                )
            })
        };
        let identities = [capture(quarantine.as_file())?, capture(&generations)?];
        let namespace = Self {
            quarantine,
            generations,
            identities,
            quarantine_path,
            generations_path,
            device_io,
            context: operation.context,
            deadline: operation.deadline,
        };
        namespace.revalidate()?;
        Ok(namespace)
    }

    pub(crate) fn operation(&self) -> OperationIo<'_> {
        OperationIo {
            governor: &self.device_io,
            context: self.context,
            deadline: self.deadline,
        }
    }

    pub(crate) fn quarantine_identity(&self) -> protected_directory::DirectoryIdentity {
        self.identities[0]
    }

    pub(crate) fn revalidate(&self) -> Result<()> {
        self.device_io
            .write_operation_deadline(self.deadline.unwrap_or(Deadline::unbounded()))?;
        for (identity, path) in [
            (self.identities[0], &self.quarantine_path),
            (self.identities[1], &self.generations_path),
        ] {
            let named =
                io::metadata_with_deadline(&self.device_io, self.context, self.deadline, || {
                    fs::symlink_metadata(path)
                })?;
            if !identity.matches(&named) {
                return Err(error(
                    "ARTIFACT_NAMESPACE_CHANGED",
                    "artifact parent directory identity changed",
                ));
            }
        }
        Ok(())
    }

    pub(crate) fn sync_both(&self, store: &LocalArtifactStore) -> Result<()> {
        self.revalidate()?;
        io::metadata_result_with_deadline(&self.device_io, self.context, self.deadline, || {
            #[cfg(any(test, feature = "fault-injection"))]
            store.hit_reclamation_fault(crate::ReclamationFaultPoint::BeforeGenerationsSync)?;
            self.generations.sync_all().map_err(io_error)
        })?;
        #[cfg(any(test, feature = "fault-injection"))]
        store.hit_reclamation_fault(crate::ReclamationFaultPoint::GenerationsSynced)?;
        self.sync_quarantine(store)
    }

    pub(crate) fn sync_quarantine(&self, _store: &LocalArtifactStore) -> Result<()> {
        self.revalidate()?;
        io::metadata_result_with_deadline(&self.device_io, self.context, self.deadline, || {
            #[cfg(any(test, feature = "fault-injection"))]
            _store.hit_reclamation_fault(crate::ReclamationFaultPoint::BeforeQuarantineSync)?;
            self.quarantine.as_file().sync_all().map_err(io_error)
        })?;
        #[cfg(any(test, feature = "fault-injection"))]
        _store.hit_reclamation_fault(crate::ReclamationFaultPoint::QuarantineSynced)?;
        Ok(())
    }
}
