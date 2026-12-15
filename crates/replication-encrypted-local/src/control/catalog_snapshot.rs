//! Owned immutable catalog inputs with parent-sponsored physical range leases.
use std::sync::{Arc, TryLockError};

use cognivium_common::{Deadline, MemoryReservation, Result, SharedMemoryBudget, StableError};
use cognivium_replication_api::{ReplicationRetentionState, ReplicationSourceState};
use cognivium_resource_governor::DeviceIoGovernor;

use super::{
    ControlStorage, EncryptedSourceControl, EncryptedSourceControlSnapshot, ResidentCatalog,
    ResidentCatalogEntry, ResidentCatalogRecord, RuntimeOwner, allocation, corrupt,
};
use crate::{EncryptedSourceBackupMode, source::EncryptedPackageSource};

mod backup;
pub use backup::{EncryptedSourceBackupInput, EncryptedSourceBackupSnapshot};

enum CapturedCatalog {
    Tail(Option<Arc<ResidentCatalogEntry>>),
    Retained(Arc<ResidentCatalog>),
}

impl CapturedCatalog {
    fn len(&self) -> usize {
        match self {
            Self::Tail(tail) => usize::from(tail.is_some()),
            Self::Retained(root) => root.entries,
        }
    }
    fn records(&self) -> CatalogRecords<'_> {
        match self {
            Self::Tail(entry) => CatalogRecords {
                single: entry.as_deref(),
                next: None,
                remaining: usize::from(entry.is_some()),
            },
            Self::Retained(root) => CatalogRecords {
                single: None,
                next: root.tail.as_deref(),
                remaining: root.entries,
            },
        }
    }
}

struct CatalogRecords<'a> {
    single: Option<&'a ResidentCatalogEntry>,
    next: Option<&'a ResidentCatalogRecord>,
    remaining: usize,
}

impl<'a> Iterator for CatalogRecords<'a> {
    type Item = &'a ResidentCatalogEntry;
    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return None;
        }
        self.remaining -= 1;
        if let Some(single) = self.single.take() {
            return Some(single);
        }
        let node = self.next?;
        self.next = node.previous.as_deref();
        Some(&node.data)
    }
}

struct CatalogSnapshotOwner {
    runtime: Arc<RuntimeOwner>,
    controls: Option<EncryptedSourceControlSnapshot>,
    catalog: Option<CapturedCatalog>,
    storage: ControlStorage,
    mode: EncryptedSourceBackupMode,
    pin: Option<super::snapshot::CatalogRangeToken>,
    _root: Arc<crate::store::PackageRootOwner>,
    _memory: MemoryReservation,
}

/// Owned catalog authority captured together with the original fixed Controls.
/// This input is groundwork for an independent backup inventory and anchor.
#[derive(Clone)]
pub struct EncryptedSourceCatalogSnapshot(Arc<CatalogSnapshotOwner>);

impl std::fmt::Debug for EncryptedSourceCatalogSnapshot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EncryptedSourceCatalogSnapshot")
            .field("entries", &self.entry_count())
            .field("mode", &self.0.mode)
            .finish_non_exhaustive()
    }
}

impl EncryptedSourceControl {
    pub fn capture_catalog_snapshot(
        &self,
        mode: EncryptedSourceBackupMode,
        requested: Deadline,
    ) -> Result<EncryptedSourceCatalogSnapshot> {
        requested.check()?;
        let memory = self
            .storage
            .store
            .memory
            .reserve(metadata_bytes(&self.storage)?)?;
        let controls_memory =
            self.storage
                .store
                .memory
                .reserve(super::snapshot::snapshot_memory_bytes(
                    self.storage.allowed_key_ids.len(),
                )?)?;
        let _operation = self.runtime.operation.try_lock().map_err(capture_busy)?;
        let runtime = self.runtime.try_lock().map_err(capture_busy)?;
        runtime.ensure_healthy()?;
        if usize::try_from(runtime.state.0.head.catalog_entries()).ok()
            != Some(runtime.catalog.entries)
        {
            return Err(corrupt(
                "encrypted catalog capture differs from source authority",
            ));
        }
        let catalog = match mode {
            EncryptedSourceBackupMode::TailOnly => {
                CapturedCatalog::Tail(runtime.catalog.tail.as_ref().map(|tail| tail.data.clone()))
            }
            EncryptedSourceBackupMode::RetainedInventory => {
                CapturedCatalog::Retained(runtime.catalog.clone())
            }
        };
        let controls =
            self.capture_control_snapshot_locked(&runtime, controls_memory, requested)?;
        let bounds = match &catalog {
            CapturedCatalog::Tail(Some(entry)) => Some((
                entry.entry.reference().batch().first_commit_seq,
                entry.entry.reference().batch().last_commit_seq,
                super::catalog::entry_uses_historical_key(
                    &entry.entry,
                    &entry.descriptor,
                    &self.storage.store.active_key_id,
                ),
            )),
            CapturedCatalog::Retained(root) if root.entries > 0 => Some((
                runtime
                    .state
                    .0
                    .head
                    .retained_through()
                    .checked_add(1)
                    .ok_or_else(|| corrupt("encrypted catalog lease floor overflows"))?,
                runtime.state.exported_head,
                root.historical_records > 0,
            )),
            _ => None,
        };
        let pin = bounds
            .map(|(first, last, historical)| {
                self.runtime.register_catalog_range(
                    first,
                    last,
                    historical,
                    &self.storage.store.memory,
                )
            })
            .transpose()?;
        let captured = EncryptedSourceCatalogSnapshot(Arc::new(CatalogSnapshotOwner {
            runtime: self.runtime.clone(),
            controls: Some(controls),
            catalog: Some(catalog),
            storage: self.storage.clone(),
            mode,
            pin,
            _root: self.storage.store.root_owner(),
            _memory: memory,
        }));
        drop(runtime);
        drop(_operation);
        requested.check()?;
        Ok(captured)
    }
}

impl Drop for CatalogSnapshotOwner {
    fn drop(&mut self) {
        // Potentially long model teardown and the child Control registry/drop
        // happen without the range registry or source runtime/operation lock.
        // Keep the range and original root alive until those inputs are gone.
        drop(self.catalog.take());
        drop(self.controls.take());
        if let Some(token) = self.pin.take() {
            self.runtime.release_catalog_range(token);
        }
    }
}

impl EncryptedSourceCatalogSnapshot {
    fn controls(&self) -> &EncryptedSourceControlSnapshot {
        self.0.controls.as_ref().expect("live catalog snapshot")
    }
    pub fn control_snapshot(&self) -> EncryptedSourceControlSnapshot {
        self.controls().clone()
    }
    pub fn state(&self) -> &ReplicationSourceState {
        self.controls().state()
    }
    pub fn retention_state(&self) -> Option<&ReplicationRetentionState> {
        self.controls().retention_state()
    }
    pub fn entry_count(&self) -> usize {
        self.0
            .catalog
            .as_ref()
            .expect("live catalog snapshot")
            .len()
    }
    pub fn mode(&self) -> EncryptedSourceBackupMode {
        self.0.mode
    }
    pub fn require_owner(&self, owner: &EncryptedSourceControl) -> Result<()> {
        if !Arc::ptr_eq(&self.0.runtime, &owner.runtime) {
            return Err(corrupt(
                "encrypted catalog snapshot belongs to another source owner",
            ));
        }
        self.controls().require_owner(owner)
    }

    /// Authenticate captured Controls and immutable catalog/package bindings,
    /// using the caller's same cumulative I/O operation and scratch account.
    pub fn verify_with_resources(
        &self,
        operation_io: &DeviceIoGovernor,
        memory: &SharedMemoryBudget,
        requested: Deadline,
    ) -> Result<()> {
        self.controls()
            .verify_with_resources(operation_io, memory, requested)?;
        let deadline = operation_io.operation_deadline(requested)?;
        let governor = operation_io.capture_required_operation()?;
        let _metadata = memory.reserve(metadata_bytes(&self.0.storage)?)?;
        let mut storage = self.0.storage.clone();
        storage.store.governor = governor.clone();
        storage.store.memory = memory.clone();
        let mut verified = 0_usize;
        for record in self
            .0
            .catalog
            .as_ref()
            .expect("live catalog snapshot")
            .records()
        {
            deadline.check()?;
            let authenticated = storage.read_catalog_record(
                record.descriptor.clone(),
                record.entry.entry_digest(),
                record.entry.chain_digest(),
                &governor,
                memory,
                deadline,
            )?;
            if authenticated.entry != record.entry || authenticated.descriptor != record.descriptor
            {
                return Err(corrupt("encrypted catalog snapshot authority differs"));
            }
            drop(authenticated);
            let source = EncryptedPackageSource::new_from_reference(
                storage.store.clone(),
                record.entry.reference(),
                &storage.allowed_key_ids,
                deadline,
            )?;
            source.verify_reference(0)?;
            verified += 1;
        }
        if verified != self.entry_count() {
            return Err(corrupt(
                "encrypted catalog snapshot ended before its declared count",
            ));
        }
        operation_io.operation_deadline(deadline)?;
        Ok(())
    }
}

fn metadata_bytes(storage: &ControlStorage) -> Result<usize> {
    let paths = storage
        .store
        .root()
        .as_os_str()
        .as_encoded_bytes()
        .len()
        .checked_mul(4);
    let mut bytes = paths
        .and_then(|n| n.checked_add(size_of::<CatalogSnapshotOwner>() + 2048))
        .ok_or_else(|| allocation("encrypted catalog snapshot metadata overflows"))?;
    for string in storage.allowed_key_ids.iter().map(String::as_str).chain([
        storage.store.active_key_id.as_str(),
        storage.hook_trust_snapshot_digest.algorithm.as_str(),
        storage.hook_trust_snapshot_digest.value.as_str(),
    ]) {
        bytes = string
            .len()
            .checked_mul(2)
            .and_then(|n| n.checked_add(size_of::<String>()))
            .and_then(|n| bytes.checked_add(n))
            .ok_or_else(|| allocation("encrypted catalog snapshot policy metadata overflows"))?;
    }
    Ok(bytes)
}

fn capture_busy<T>(error: TryLockError<T>) -> StableError {
    match error {
        TryLockError::WouldBlock => crate::store::source_busy(),
        TryLockError::Poisoned(error) => super::lock_error(error),
    }
}
