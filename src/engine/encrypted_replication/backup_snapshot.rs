//! Root bridge for one original Source operation, independent of its producer locks.
use super::*;
use cognivium_backup_local::{
    BackupPlan, BackupReadSource, BackupSource, BackupSourceExtent, EncryptedReplicationBackup,
};
use cognivium_common::{MemoryReservation, positioned_io::PositionedRead};
use cognivium_replication_encrypted_local::{
    EncryptedSourceBackupInput, EncryptedSourceBackupMode, EncryptedSourceBackupSnapshot,
    EncryptedSourceCatalogSnapshot,
};
use cognivium_resource_governor::DeviceIoOperationObserver;
use std::{fmt, io, mem::size_of, sync::TryLockError};

pub(in crate::engine) struct CapturedEncryptedSourceBackup {
    catalog: EncryptedSourceCatalogSnapshot,
    io: DeviceIoGovernor,
    observer: DeviceIoOperationObserver,
    deadline: Deadline,
    scratch: SharedMemoryBudget,
    memory: MemoryReservation,
}
pub(in crate::engine) struct PreparedEncryptedSourceBackup {
    snapshot: EncryptedSourceBackupSnapshot,
    io: DeviceIoGovernor,
    _observer: DeviceIoOperationObserver,
    deadline: Deadline,
    memory: MemoryReservation,
}
struct Input {
    source: Arc<EncryptedSourceBackupInput>,
    _owner: Arc<PreparedEncryptedSourceBackup>,
}

impl EncryptedReplicationRuntime {
    pub(in crate::engine) fn capture_backup_snapshot(
        &self,
        root_head: u64,
        requested: Deadline,
        sponsor: &SharedMemoryBudget,
    ) -> Result<Option<CapturedEncryptedSourceBackup>> {
        let state = self.state.try_lock().map_err(|error| match error {
            TryLockError::WouldBlock => Error::Backpressure {
                code: "REPLICATION_SOURCE_SNAPSHOT_BUSY".into(),
                message: "encrypted source capture is busy".into(),
            },
            TryLockError::Poisoned(_) => Error::RecoveryRequired {
                code: "ENCRYPTED_REPLICATION_RUNTIME_POISONED".into(),
                message: "encrypted replication requires authenticated reopen".into(),
            },
        })?;
        let EncryptedReplicationOwnerState::Configured(source) = &*state else {
            return Ok(None);
        };
        let owner_deadline = self.config.owner_deadline();
        let requested = if requested.expires_within(owner_deadline, Duration::ZERO) {
            requested
        } else {
            owner_deadline
        };
        let deadline = self
            .governor
            .operation_deadline(requested)
            .map_err(replication_error)?;
        let memory = sponsor
            .reserve(
                size_of::<CapturedEncryptedSourceBackup>()
                    .max(size_of::<PreparedEncryptedSourceBackup>())
                    + 128,
            )
            .map_err(replication_error)?;
        let (io, observer) = self
            .governor
            .observe_operation(
                &self.backup_memory,
                self.config.operation_io_limits,
                deadline,
            )
            .map_err(replication_error)?;
        // Capture the active caller as well; a different explicit/TLS account
        // refuses instead of silently replacing its authority with this child.
        let io = io.for_source_operation(&io).map_err(replication_error)?;
        let catalog = source
            .capture_catalog_snapshot(EncryptedSourceBackupMode::RetainedInventory, deadline)
            .map_err(replication_error)?;
        catalog.require_owner(source).map_err(replication_error)?;
        validate_source_head(catalog.state(), root_head)?;
        Ok(Some(CapturedEncryptedSourceBackup {
            catalog,
            io,
            observer,
            deadline,
            scratch: self.backup_memory.clone(),
            memory,
        }))
    }
}

impl CapturedEncryptedSourceBackup {
    #[cfg(test)]
    pub(in crate::engine) fn receipt(
        &self,
    ) -> cognivium_common::Result<cognivium_resource_governor::DeviceIoOperationReceipt> {
        self.observer.receipt()
    }
    pub(in crate::engine) fn deadline(&self) -> Deadline {
        self.deadline
    }
    pub(in crate::engine) fn prepare(self) -> Result<PreparedEncryptedSourceBackup> {
        let Self {
            catalog,
            io,
            observer,
            deadline,
            scratch,
            memory,
        } = self;
        let snapshot = catalog
            .prepare_backup_with_resources(&io, &scratch, deadline)
            .map_err(replication_error)?;
        Ok(PreparedEncryptedSourceBackup {
            snapshot,
            io,
            _observer: observer,
            deadline,
            memory,
        })
    }
}

#[cfg(test)]
impl EncryptedReplicationRuntime {
    pub(in crate::engine) fn backup_memory_for_test(&self) -> SharedMemoryBudget {
        self.backup_memory.clone()
    }
}

impl PreparedEncryptedSourceBackup {
    pub(in crate::engine) fn file_count(&self) -> usize {
        self.snapshot.files().len()
    }
    pub(in crate::engine) fn metadata(&self) -> EncryptedReplicationBackup {
        match self.snapshot.mode() {
            EncryptedSourceBackupMode::TailOnly => {
                EncryptedReplicationBackup::tail_only(self.snapshot.available_after())
            }
            EncryptedSourceBackupMode::RetainedInventory => {
                EncryptedReplicationBackup::retained_inventory(self.snapshot.available_after())
            }
        }
    }
    pub(in crate::engine) fn add_to_plan(
        mut self,
        plan: BackupPlan,
        nodes_bytes: usize,
    ) -> Result<BackupPlan> {
        self.io
            .operation_deadline(self.deadline)
            .map_err(replication_error)?;
        let mut plan = plan
            .with_encrypted_replication(self.metadata())
            .map_err(backup::backup_error)?;
        let mut bytes = nodes_bytes;
        for file in self.snapshot.files() {
            bytes = add(
                bytes,
                add(
                    mul(file.source().as_os_str().len(), 2)?,
                    mul(
                        file.relative_path().len() + "replication-encrypted/".len(),
                        2,
                    )?,
                )?,
            )?;
            bytes = add(
                bytes,
                2 * (file.digest().algorithm.len() + file.digest().value.len()) + 256,
            )?;
            if self.snapshot.input(file.relative_path()).is_some() {
                bytes = add(bytes, size_of::<Input>() + 128)?;
            }
        }
        self.memory.grow(bytes).map_err(replication_error)?;
        let owner = Arc::new(self);
        plan.retain_source_owner(owner.clone())
            .map_err(backup::backup_error)?;
        for file in owner.snapshot.files() {
            owner.deadline.check().map_err(replication_error)?;
            let name = format!("replication-encrypted/{}", file.relative_path());
            let source = BackupSource {
                source: file.source().to_path_buf(),
                bytes: file.bytes(),
                expected_digest: Some(file.digest().clone()),
            };
            if let Some(input) = owner.snapshot.input(file.relative_path()) {
                plan.add_pinned(
                    name.clone(),
                    source,
                    Arc::new(Input {
                        source: input,
                        _owner: owner.clone(),
                    }),
                    BackupSourceExtent::Complete,
                )
                .map_err(backup::backup_error)?;
            } else {
                plan.add(name.clone(), source)
                    .map_err(backup::backup_error)?;
            }
            plan.bind_source_io(&name, &owner.io)
                .map_err(backup::backup_error)?;
        }
        Ok(plan)
    }
}

impl PositionedRead for Input {
    fn read_at(&self, output: &mut [u8], offset: u64) -> io::Result<usize> {
        self.source.read_at(output, offset)
    }
    fn physical_len(&self) -> io::Result<u64> {
        self.source.physical_bytes()
    }
}
impl BackupReadSource for Input {
    fn physical_bytes(&self) -> io::Result<u64> {
        self.physical_len()
    }
}
impl fmt::Debug for CapturedEncryptedSourceBackup {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CapturedEncryptedSourceBackup")
            .field("entries", &self.catalog.entry_count())
            .finish_non_exhaustive()
    }
}
impl fmt::Debug for PreparedEncryptedSourceBackup {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PreparedEncryptedSourceBackup")
            .field("files", &self.snapshot.files().len())
            .finish_non_exhaustive()
    }
}
impl fmt::Debug for Input {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OriginalEncryptedSourceInput")
            .finish_non_exhaustive()
    }
}
fn overflow() -> Error {
    Error::Backpressure {
        code: "ENCRYPTED_SOURCE_BACKUP_MEMORY".into(),
        message: "original Source bridge metadata overflows".into(),
    }
}
fn add(a: usize, b: usize) -> Result<usize> {
    a.checked_add(b).ok_or_else(overflow)
}
fn mul(a: usize, b: usize) -> Result<usize> {
    a.checked_mul(b).ok_or_else(overflow)
}
