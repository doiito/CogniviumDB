use std::fmt;
use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use cognivium_common::{Deadline, Digest, MemoryReservation, Result, StableError};
use cognivium_envelope_crypto::{ObjectIdentity, ObjectKind};
use cognivium_replication_api::{
    BatchAdmission, ReplicationSeed, ReplicationSourceState, ReplicationTermTransition,
};
use cognivium_resource_governor::{
    DeviceCapacityPermit, DeviceIoGovernor,
    stream_io::{GovernedReader, GovernedWriter},
};

use crate::control_model::{
    AuthenticatedCatalogEntry, ControlObjectDescriptor, EncryptedSourceHead, FixedControlRole,
    fixed_control_identity,
};
use crate::error::{allocation, corrupt, limit};
use crate::framed_object::{FramedObjectWriter, maximum_physical_bytes, open_fixed_object};
use crate::model::validate_allowed_key_policy;
use crate::source::EncryptedPackageSource;
use crate::store::random_object_id;
use crate::{EncryptedPackagePublication, EncryptedPackageReference, EncryptedPackageStore, io};

mod backup;
mod catalog;
mod catalog_snapshot;
pub use catalog_snapshot::{
    EncryptedSourceBackupInput, EncryptedSourceBackupSnapshot, EncryptedSourceCatalogSnapshot,
};
mod dependency;
mod export;
mod memory;
mod owned_input;
mod reclamation;
mod restore;
mod retention;
mod snapshot;
pub use snapshot::EncryptedSourceControlSnapshot;
pub(crate) use snapshot::RuntimeOwner;
mod shared_owner;

pub(crate) use backup::{BACKUP_ANCHOR_FILE, BACKUP_ANCHOR_NEXT_FILE};
pub use backup::{
    EncryptedSourceBackupFile, EncryptedSourceBackupView,
    minimum_source_retained_backup_memory_bytes,
    minimum_source_retained_backup_memory_bytes_for_entries,
    minimum_source_tail_backup_memory_bytes,
};
pub use dependency::{
    EncryptedReplicationKeyDependencyCapture, EncryptedReplicationKeyDependencySnapshot,
};
pub use export::{
    EncryptedReplicationExportRequest, EncryptedSourceExportReceipt, EncryptedSourceExportSession,
};
use memory::{control_scratch_bytes, resident_memory_bytes};
pub use memory::{
    minimum_source_control_memory_bytes, minimum_source_retention_control_memory_bytes,
};
use owned_input::{ControlCursor, ControlFile};
pub use reclamation::EncryptedReclamationReceipt;
pub use restore::{
    EncryptedSourceBackupReceipt, EncryptedSourceBackupResources, EncryptedSourceRestoreReceipt,
    minimum_source_tail_restore_memory_bytes, restore_source_tail_backup_with_resources,
    verify_restored_source_tail_backup_with_resources, verify_source_tail_backup_with_resources,
};
pub use retention::EncryptedRetentionStateHandle;
pub(crate) use retention::{RETENTION_FILE, RETENTION_INITIAL_FILE, RETENTION_NEXT_FILE};

pub(crate) const SOURCE_FILE: &str = "SOURCE.head.enc";
pub(crate) const NEXT_FILE: &str = "SOURCE.next";
pub(crate) const INITIAL_FILE: &str = "SOURCE.init";
pub(crate) const CATALOG_DIRECTORY: &str = "catalog";
const MAX_ALLOWED_KEY_IDS: usize = 17;
const CONTROL_MEMORY_ENVELOPE_BYTES: usize = 4096;
const CATALOG_RECORD_MEMORY_MULTIPLIER: usize = 3;
const CATALOG_RECORD_MEMORY_ENVELOPE_BYTES: usize = 1024;
const CATALOG_RECOVERY_SLOTS_MEMORY_ENVELOPE_BYTES: usize = 256;

struct ResidentSourceHead {
    head: EncryptedSourceHead,
    source: ControlFile,
    key_id: String,
    _memory: MemoryReservation,
}

// Both source and retention retain the original File inside their existing
// resident allocation; no new Arc or budget is introduced for the descriptor.
const _: () = assert!(
    size_of::<ResidentSourceHead>() + 2 * size_of::<usize>() < CONTROL_MEMORY_ENVELOPE_BYTES
);

struct ResidentCatalogRecord {
    data: Arc<ResidentCatalogEntry>,
    previous: Option<Arc<ResidentCatalogRecord>>,
}

struct ResidentCatalogEntry {
    entry: AuthenticatedCatalogEntry,
    descriptor: ControlObjectDescriptor,
    _memory: MemoryReservation,
}

impl Deref for ResidentCatalogRecord {
    type Target = ResidentCatalogEntry;
    fn deref(&self) -> &Self::Target {
        &self.data
    }
}

// The existing three-times-logical charge sponsors the unchanged decoded
// entry/model. The fixed envelope additionally pays for the chain node and
// both Arc headers; splitting the old model must not double-charge its layout.
const _: () = assert!(
    size_of::<ResidentCatalogRecord>() + 4 * size_of::<usize>()
        < CATALOG_RECORD_MEMORY_ENVELOPE_BYTES
);

impl fmt::Debug for ResidentCatalogRecord {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ResidentCatalogRecord")
            .field("entry", &self.entry)
            .field("descriptor", &self.descriptor)
            .finish_non_exhaustive()
    }
}

struct ResidentCatalog {
    tail: Option<Arc<ResidentCatalogRecord>>,
    entries: usize,
    historical_records: usize,
}

impl fmt::Debug for ResidentCatalog {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ResidentCatalog")
            .field("entries", &self.entries)
            .finish_non_exhaustive()
    }
}

impl Drop for ResidentCatalog {
    fn drop(&mut self) {
        let mut next = self.tail.take();
        while let Some(current) = next {
            match Arc::try_unwrap(current) {
                Ok(mut record) => next = record.previous.take(),
                Err(shared) => {
                    drop(shared);
                    break;
                }
            }
        }
    }
}

#[derive(Clone)]
struct CatalogReferenceIter<'a> {
    next: Option<&'a ResidentCatalogRecord>,
    remaining: usize,
}

impl<'a> Iterator for CatalogReferenceIter<'a> {
    type Item = &'a EncryptedPackageReference;

    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            self.next = None;
            return None;
        }
        let current = self.next?;
        self.next = current.previous.as_deref();
        self.remaining -= 1;
        Some(current.entry.reference())
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.remaining, Some(self.remaining))
    }
}

impl ExactSizeIterator for CatalogReferenceIter<'_> {}

impl ResidentCatalog {
    fn references(&self) -> CatalogReferenceIter<'_> {
        CatalogReferenceIter {
            next: self.tail.as_deref(),
            remaining: self.entries,
        }
    }
}

impl fmt::Debug for ResidentSourceHead {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ResidentSourceHead")
            .field("state", self.head.state())
            .field("binding", &self.source.binding)
            .field("key_id_bytes", &self.key_id.len())
            .finish_non_exhaustive()
    }
}

#[derive(Clone)]
pub struct EncryptedSourceStateHandle(Arc<ResidentSourceHead>);

impl fmt::Debug for EncryptedSourceStateHandle {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EncryptedSourceStateHandle")
            .field("state", self.0.head.state())
            .finish_non_exhaustive()
    }
}

impl Deref for EncryptedSourceStateHandle {
    type Target = ReplicationSourceState;

    fn deref(&self) -> &Self::Target {
        self.0.head.state()
    }
}

#[derive(Clone)]
struct ControlStorage {
    store: EncryptedPackageStore,
    allowed_key_ids: Vec<String>,
    hook_trust_snapshot_digest: Digest,
}

impl fmt::Debug for ControlStorage {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ControlStorage")
            .field("config", &self.store.config)
            .field("allowed_key_count", &self.allowed_key_ids.len())
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
pub(crate) struct ControlRuntime {
    state: EncryptedSourceStateHandle,
    catalog: Arc<ResidentCatalog>,
    retention: Option<EncryptedRetentionStateHandle>,
    recovery_required: bool,
}

#[derive(Clone, Debug)]
pub struct EncryptedSourceControl {
    storage: ControlStorage,
    runtime: Arc<RuntimeOwner>,
}

impl EncryptedSourceControl {
    pub fn initialize(
        store: EncryptedPackageStore,
        allowed_key_ids: Vec<String>,
        hook_trust_snapshot_digest: Digest,
        seed: ReplicationSeed,
        requested: Deadline,
    ) -> Result<Self> {
        let storage = ControlStorage::new(store, allowed_key_ids, hook_trust_snapshot_digest)?;
        let (governor, deadline) = storage.write_operation(requested)?;
        let root = storage.store.root_owner();
        let _factory = root.begin_source_factory()?;
        deadline.check()?;
        if let Some(runtime) = root.source()? {
            seed.validate()?;
            storage.authenticate_existing(&runtime, Some(&seed), &governor, deadline)?;
            root.finish_source_factory();
            return Ok(Self { storage, runtime });
        }
        storage.prepare_catalog(true, &governor, deadline)?;
        let expected = ReplicationSourceState::from_seed(seed)?;
        let (handle, catalog) = if storage.source_exists(&governor, deadline)? {
            let (installed, catalog) = storage.load_authority(&governor, deadline)?;
            if installed.seed != expected.seed {
                return Err(StableError::new(
                    "REPLICATION_SOURCE_CONFLICT",
                    "encrypted replication source uses another seed",
                ));
            }
            (installed, catalog)
        } else {
            storage.remove_stale_temporary(&governor, deadline)?;
            let reservation = storage.reserve_resident()?;
            let head = EncryptedSourceHead::from_seed(
                storage.store.database_id,
                storage.store.security_domain,
                storage.hook_trust_snapshot_digest.clone(),
                expected,
                storage.store.config,
            )?;
            let binding = storage.publish_initial(&head, &governor, deadline)?;
            (
                storage.resident(
                    head,
                    binding,
                    storage.store.active_key_id.clone(),
                    reservation,
                ),
                storage.empty_catalog()?,
            )
        };
        let retention = storage.load_retention(&handle.0.head, &catalog, &governor, deadline)?;
        storage.reconcile_reclamation(
            &handle,
            &catalog,
            retention.as_ref(),
            &governor,
            deadline,
        )?;
        storage.remove_stale_temporary(&governor, deadline)?;
        storage
            .store
            .require_source_root_members(true, &governor, deadline)?;
        let control = Self::from_parts(storage, handle, catalog, retention)?;
        root.finish_source_factory();
        Ok(control)
    }

    pub fn open(
        store: EncryptedPackageStore,
        allowed_key_ids: Vec<String>,
        hook_trust_snapshot_digest: Digest,
        requested: Deadline,
    ) -> Result<Self> {
        let storage = ControlStorage::new(store, allowed_key_ids, hook_trust_snapshot_digest)?;
        let (governor, deadline) = storage.write_operation(requested)?;
        let root = storage.store.root_owner();
        let _factory = root.begin_source_factory()?;
        deadline.check()?;
        if let Some(runtime) = root.source()? {
            storage.authenticate_existing(&runtime, None, &governor, deadline)?;
            root.finish_source_factory();
            return Ok(Self { storage, runtime });
        }
        if !storage.source_exists(&governor, deadline)? {
            storage.remove_stale_temporary(&governor, deadline)?;
            storage
                .store
                .require_source_root_members(false, &governor, deadline)?;
            return Err(StableError::new(
                "REPLICATION_NOT_CONFIGURED",
                "encrypted replication source control is not initialized",
            ));
        }
        storage.prepare_catalog(false, &governor, deadline)?;
        let (handle, catalog) = storage.load_authority(&governor, deadline)?;
        let retention = storage.load_retention(&handle.0.head, &catalog, &governor, deadline)?;
        storage.reconcile_reclamation(
            &handle,
            &catalog,
            retention.as_ref(),
            &governor,
            deadline,
        )?;
        storage.remove_stale_temporary(&governor, deadline)?;
        storage
            .store
            .require_source_root_members(true, &governor, deadline)?;
        let control = Self::from_parts(storage, handle, catalog, retention)?;
        root.finish_source_factory();
        Ok(control)
    }

    pub fn state(&self) -> Result<EncryptedSourceStateHandle> {
        let runtime = self.runtime.lock().map_err(lock_error)?;
        runtime.ensure_healthy()?;
        Ok(runtime.state.clone())
    }

    /// Fail closed unless this owner belongs to the exact database, security
    /// domain, key policy, Hook snapshot and physical root selected by Engine.
    /// No trusted value is returned or formatted into an error.
    pub fn validate_owner_context(
        &self,
        expected_root: &Path,
        database_id: [u8; 16],
        security_domain: [u8; 16],
        active_key_id: &str,
        historical_key_ids: &[String],
        hook_trust_snapshot_digest: &Digest,
    ) -> Result<()> {
        let runtime = self.runtime.lock().map_err(lock_error)?;
        runtime.ensure_healthy()?;
        let expected_keys = historical_key_ids
            .len()
            .checked_add(1)
            .ok_or_else(|| corrupt("encrypted replication owner context is invalid"))?;
        if self.storage.store.root() != expected_root
            || self.storage.store.database_id != database_id
            || self.storage.store.security_domain != security_domain
            || self.storage.hook_trust_snapshot_digest != *hook_trust_snapshot_digest
            || self.storage.allowed_key_ids.len() != expected_keys
            || self.storage.allowed_key_ids.first().map(String::as_str) != Some(active_key_id)
            || !self.storage.allowed_key_ids[1..]
                .iter()
                .zip(historical_key_ids)
                .all(|(actual, expected)| actual == expected)
        {
            return Err(corrupt(
                "encrypted replication owner context differs from Engine",
            ));
        }
        Ok(())
    }

    pub fn advance_term(
        &self,
        transition: &ReplicationTermTransition,
        requested: Deadline,
    ) -> Result<()> {
        let _operation = self.runtime.operation.lock().map_err(lock_error)?;
        let mut runtime = self.runtime.lock().map_err(lock_error)?;
        runtime.ensure_healthy()?;
        let mut allowed = [""; MAX_ALLOWED_KEY_IDS];
        let allowed = self.storage.fill_allowed(&mut allowed)?;
        let next_head =
            runtime
                .state
                .0
                .head
                .advance_term(transition, allowed, self.storage.store.config)?;
        let reservation = self.storage.reserve_resident()?;
        let (governor, deadline) = self.storage.write_operation(requested)?;
        let binding = match self
            .storage
            .publish_replace(&next_head, &governor, deadline)
        {
            Ok(binding) => binding,
            Err(failure) => {
                runtime.recovery_required |= failure.uncertain;
                return Err(failure.error);
            }
        };
        runtime.state = self.storage.resident(
            next_head,
            binding,
            self.storage.store.active_key_id.clone(),
            reservation,
        );
        if let Err(error) = self.align_retention_locked(&mut runtime, &governor, deadline) {
            runtime.recovery_required = true;
            return Err(error);
        }
        Ok(())
    }

    pub fn record_published(
        &self,
        publication: &EncryptedPackagePublication,
        requested: Deadline,
    ) -> Result<BatchAdmission> {
        let _operation = self.runtime.operation.lock().map_err(lock_error)?;
        let mut runtime = self.runtime.lock().map_err(lock_error)?;
        runtime.ensure_healthy()?;
        let (governor, deadline) = self.storage.write_operation(requested)?;
        self.record_published_locked(&mut runtime, publication, &governor, deadline)
    }

    fn record_published_locked(
        &self,
        runtime: &mut ControlRuntime,
        publication: &EncryptedPackagePublication,
        governor: &DeviceIoGovernor,
        deadline: Deadline,
    ) -> Result<BatchAdmission> {
        let reference = publication.reference();
        let admission = runtime.state.admit(reference.batch())?;
        if admission == BatchAdmission::AlreadyInstalled {
            let installed = runtime
                .catalog
                .tail
                .as_ref()
                .map(|record| record.entry.reference());
            if installed != Some(reference) {
                return Err(corrupt(
                    "encrypted replication installed package has another physical reference",
                ));
            }
            return Ok(admission);
        }
        let next_catalog_entries = runtime
            .catalog
            .entries
            .checked_add(1)
            .ok_or_else(|| limit("encrypted replication catalog entry count overflows"))?;
        if next_catalog_entries > self.storage.store.config.max_catalog_entries {
            return Err(limit(
                "encrypted replication catalog entry limit is exhausted",
            ));
        }

        self.storage
            .verify_package_reference(reference, governor, deadline)?;
        let mut allowed = [""; MAX_ALLOWED_KEY_IDS];
        let allowed = self.storage.fill_allowed(&mut allowed)?;
        let previous = runtime
            .catalog
            .tail
            .as_ref()
            .map(|record| record.entry.parent(record.descriptor.clone()))
            .transpose()?;
        let _scratch = self.storage.store.memory.reserve(control_scratch_bytes(
            self.storage.store.config.max_catalog_entry_bytes,
        )?)?;
        let entry = AuthenticatedCatalogEntry::from_publication(
            self.storage.store.database_id,
            self.storage.store.security_domain,
            self.storage.hook_trust_snapshot_digest.clone(),
            runtime.state.0.head.state(),
            reference.clone(),
            previous,
            runtime.state.0.head.pending_term_transitions().to_vec(),
            allowed,
            self.storage.store.config,
        )?;
        let bytes = entry.canonical_bytes(self.storage.store.config)?;
        let catalog_entry_bytes = u64::try_from(bytes.len())
            .map_err(|_| limit("encrypted replication catalog entry exceeds address space"))?;
        let catalog_physical_upper = maximum_physical_bytes(catalog_entry_bytes)?;
        let next_catalog_physical_bytes = runtime
            .state
            .0
            .head
            .catalog_physical_bytes()
            .checked_add(catalog_physical_upper)
            .ok_or_else(|| limit("encrypted replication catalog bytes overflow"))?;
        if next_catalog_physical_bytes > self.storage.store.config.max_catalog_bytes {
            return Err(limit(
                "encrypted replication catalog byte limit is exhausted",
            ));
        }
        let record_memory = self
            .storage
            .store
            .memory
            .reserve(catalog_record_memory_bytes(bytes.len())?)?;
        let descriptor = self
            .storage
            .write_catalog_entry(&entry, &bytes, governor, deadline)?;
        let next_head = runtime.state.0.head.install_catalog_entry(
            &entry,
            descriptor.clone(),
            allowed,
            self.storage.store.config,
        )?;
        let next_catalog =
            self.storage
                .append_catalog(&runtime.catalog, entry, descriptor, record_memory)?;
        let head_reservation = self.storage.reserve_resident()?;
        let binding = match self.storage.publish_replace(&next_head, governor, deadline) {
            Ok(binding) => binding,
            Err(failure) => {
                runtime.recovery_required |= failure.uncertain;
                return Err(failure.error);
            }
        };
        runtime.state = self.storage.resident(
            next_head,
            binding,
            self.storage.store.active_key_id.clone(),
            head_reservation,
        );
        runtime.catalog = next_catalog;
        Ok(BatchAdmission::Install)
    }

    pub fn package_source(&self, requested: Deadline) -> Result<EncryptedPackageSource> {
        let _operation = self.runtime.operation.lock().map_err(lock_error)?;
        let runtime = self.runtime.lock().map_err(lock_error)?;
        runtime.ensure_healthy()?;
        let deadline = self.storage.store.governor.operation_deadline(requested)?;
        let captured = self.storage.store.governor.capture_required_operation()?;
        let mut store = self.storage.store.clone();
        store.governor = captured;
        EncryptedPackageSource::new_from_catalog(
            store,
            runtime.catalog.references(),
            &self.storage.allowed_key_ids,
            runtime.state.0.head.retained_through(),
            deadline,
        )
    }

    pub fn root(&self) -> &Path {
        self.storage.store.root()
    }

    fn from_parts(
        storage: ControlStorage,
        state: EncryptedSourceStateHandle,
        catalog: Arc<ResidentCatalog>,
        retention: Option<EncryptedRetentionStateHandle>,
    ) -> Result<Self> {
        let context = shared_owner::OwnerContext::new(&storage);
        let runtime = Arc::new(RuntimeOwner::new(
            ControlRuntime {
                state,
                catalog,
                retention,
                recovery_required: false,
            },
            context,
        ));
        storage.store.root_owner().install_source(&runtime)?;
        Ok(Self { storage, runtime })
    }
}

impl ControlRuntime {
    fn ensure_healthy(&self) -> Result<()> {
        if self.recovery_required {
            Err(recovery_required())
        } else {
            Ok(())
        }
    }
}

impl ControlStorage {
    fn new(
        store: EncryptedPackageStore,
        allowed_key_ids: Vec<String>,
        hook_trust_snapshot_digest: Digest,
    ) -> Result<Self> {
        let config = store.config.validate()?;
        let mut allowed = [""; MAX_ALLOWED_KEY_IDS];
        if allowed_key_ids.len() > allowed.len() {
            return Err(corrupt(
                "encrypted replication control key policy is invalid",
            ));
        }
        for (slot, key) in allowed.iter_mut().zip(&allowed_key_ids) {
            *slot = key;
        }
        let allowed = &allowed[..allowed_key_ids.len()];
        validate_allowed_key_policy(allowed, config)?;
        if !allowed.contains(&store.active_key_id.as_str()) {
            return Err(corrupt(
                "encrypted replication active key is absent from control policy",
            ));
        }
        fixed_control_identity(
            store.database_id,
            store.security_domain,
            FixedControlRole::SourceHead,
        )?;
        validate_paths(store.root(), config.max_path_bytes)?;
        Ok(Self {
            store,
            allowed_key_ids,
            hook_trust_snapshot_digest,
        })
    }

    fn write_operation(&self, requested: Deadline) -> Result<(DeviceIoGovernor, Deadline)> {
        self.write_operation_with_io(&self.store.governor, requested)
    }

    fn read_operation(&self, requested: Deadline) -> Result<(DeviceIoGovernor, Deadline)> {
        let deadline = self.store.governor.operation_deadline(requested)?;
        let governor = self.store.governor.capture_required_operation()?;
        Ok((governor, deadline))
    }

    fn write_operation_with_io(
        &self,
        operation_io: &DeviceIoGovernor,
        requested: Deadline,
    ) -> Result<(DeviceIoGovernor, Deadline)> {
        if !self.store.governor.shares_domain(operation_io) {
            return Err(StableError::new(
                "IO_OPERATION_DOMAIN",
                "encrypted replication I/O account belongs to another device domain",
            ));
        }
        let deadline = operation_io.write_operation_deadline(requested)?;
        let governor = operation_io.capture_required_write_operation()?;
        Ok((governor, deadline))
    }

    fn prepare_catalog(
        &self,
        initialize: bool,
        governor: &DeviceIoGovernor,
        deadline: Deadline,
    ) -> Result<()> {
        let path = self.store.root().join(CATALOG_DIRECTORY);
        if initialize {
            if io::ensure_directory(&path, governor, self.store.context, deadline)? {
                io::sync_directory(self.store.root(), governor, self.store.context, deadline)?;
            }
        } else {
            io::require_private_directory(&path, governor, self.store.context, deadline)?;
        }
        Ok(())
    }

    fn source_exists(&self, governor: &DeviceIoGovernor, deadline: Deadline) -> Result<bool> {
        io::private_regular_exists(
            &self.store.root().join(SOURCE_FILE),
            governor,
            self.store.context,
            deadline,
        )
    }

    fn fill_allowed<'a>(
        &'a self,
        output: &'a mut [&'a str; MAX_ALLOWED_KEY_IDS],
    ) -> Result<&'a [&'a str]> {
        if self.allowed_key_ids.len() > output.len() {
            return Err(corrupt(
                "encrypted replication control key policy is invalid",
            ));
        }
        for (slot, key) in output.iter_mut().zip(&self.allowed_key_ids) {
            *slot = key;
        }
        Ok(&output[..self.allowed_key_ids.len()])
    }

    fn reserve_resident(&self) -> Result<MemoryReservation> {
        self.store
            .memory
            .reserve(resident_memory_bytes(self.store.config.max_control_bytes)?)
    }

    fn resident(
        &self,
        head: EncryptedSourceHead,
        source: ControlFile,
        key_id: String,
        reservation: MemoryReservation,
    ) -> EncryptedSourceStateHandle {
        EncryptedSourceStateHandle(Arc::new(ResidentSourceHead {
            head,
            source,
            key_id,
            _memory: reservation,
        }))
    }

    fn empty_catalog(&self) -> Result<Arc<ResidentCatalog>> {
        Ok(Arc::new(ResidentCatalog {
            tail: None,
            entries: 0,
            historical_records: 0,
        }))
    }

    fn append_catalog(
        &self,
        current: &ResidentCatalog,
        entry: AuthenticatedCatalogEntry,
        descriptor: ControlObjectDescriptor,
        record_memory: MemoryReservation,
    ) -> Result<Arc<ResidentCatalog>> {
        let entries = current
            .entries
            .checked_add(1)
            .ok_or_else(|| limit("encrypted replication resident catalog count overflows"))?;
        if entries > self.store.config.max_catalog_entries {
            return Err(limit(
                "encrypted replication resident catalog entry limit is exhausted",
            ));
        }
        let historical =
            catalog::entry_uses_historical_key(&entry, &descriptor, &self.store.active_key_id);
        let historical_records = current
            .historical_records
            .checked_add(usize::from(historical))
            .ok_or_else(|| limit("encrypted catalog historical count overflows"))?;
        let tail = Arc::new(ResidentCatalogRecord {
            data: Arc::new(ResidentCatalogEntry {
                entry,
                descriptor,
                _memory: record_memory,
            }),
            previous: current.tail.clone(),
        });
        Ok(Arc::new(ResidentCatalog {
            tail: Some(tail),
            entries,
            historical_records,
        }))
    }

    fn load_authority(
        &self,
        governor: &DeviceIoGovernor,
        deadline: Deadline,
    ) -> Result<(EncryptedSourceStateHandle, Arc<ResidentCatalog>)> {
        let handle = self.load_handle(governor, deadline)?;
        let catalog = self.recover_catalog(&handle.0.head, governor, deadline)?;
        Ok((handle, catalog))
    }

    fn load_handle(
        &self,
        governor: &DeviceIoGovernor,
        deadline: Deadline,
    ) -> Result<EncryptedSourceStateHandle> {
        let reservation = self.reserve_resident()?;
        let file = io::open_regular_read(
            &self.store.root().join(SOURCE_FILE),
            governor,
            self.store.context,
            deadline,
        )?;
        let reader = GovernedReader::with_deadline(
            ControlCursor::new(&file),
            governor.clone(),
            self.store.context,
            deadline,
        );
        let mut allowed = [""; MAX_ALLOWED_KEY_IDS];
        let allowed = self.fill_allowed(&mut allowed)?;
        let opened = open_fixed_object(
            reader,
            self.store.provider.as_ref(),
            allowed,
            self.store.config.max_allowed_key_ids,
            fixed_control_identity(
                self.store.database_id,
                self.store.security_domain,
                FixedControlRole::SourceHead,
            )?,
            self.store.config.max_control_bytes,
            &self.store.memory,
        )?;
        let head = EncryptedSourceHead::decode_canonical(
            opened.plaintext(),
            self.store.database_id,
            self.store.security_domain,
            &self.hook_trust_snapshot_digest,
            allowed,
            self.store.config,
        )?;
        let binding = opened.binding();
        let key_id = opened.key_id().to_owned();
        drop(opened);
        Ok(self.resident(head, ControlFile::new(file, binding), key_id, reservation))
    }

    fn verify_package_reference(
        &self,
        reference: &EncryptedPackageReference,
        governor: &DeviceIoGovernor,
        deadline: Deadline,
    ) -> Result<()> {
        let mut store = self.store.clone();
        store.governor = governor.clone();
        let source = EncryptedPackageSource::new_from_reference(
            store,
            reference,
            &self.allowed_key_ids,
            deadline,
        )?;
        source.verify_reference(0)
    }

    fn write_catalog_entry(
        &self,
        entry: &AuthenticatedCatalogEntry,
        bytes: &[u8],
        governor: &DeviceIoGovernor,
        deadline: Deadline,
    ) -> Result<ControlObjectDescriptor> {
        let identity = ObjectIdentity {
            database_id: self.store.database_id,
            security_domain: self.store.security_domain,
            object_id: random_object_id()?,
            generation: entry.source_state().revision,
            kind: ObjectKind::Control,
        };
        let path = self.catalog_path(identity.generation, entry.entry_digest())?;
        if io::remove_private_regular(&path, governor, self.store.context, deadline)? {
            io::sync_directory(
                &self.store.root().join(CATALOG_DIRECTORY),
                governor,
                self.store.context,
                deadline,
            )?;
        }
        let _capacity = self.reserve_file_capacity(
            &self.store.root().join(CATALOG_DIRECTORY),
            self.store.config.max_catalog_entry_bytes,
            governor,
            deadline,
        )?;
        let result = (|| {
            let file =
                io::create_new_read_write_file(&path, governor, self.store.context, deadline)?;
            let governed =
                GovernedWriter::with_deadline(file, governor.clone(), self.store.context, deadline);
            let mut writer = FramedObjectWriter::new(
                governed,
                self.store.provider.as_ref(),
                &self.store.active_key_id,
                identity,
                self.store.config.max_catalog_entry_bytes,
                &self.store.memory,
            )?;
            crate::fault::process_fault("source_catalog_kms")?;
            writer.write(bytes)?;
            crate::fault::process_fault("source_catalog_write")?;
            let (_, binding) = writer.finish(|file| {
                io::sync_file(file.as_inner(), governor, self.store.context, deadline)?;
                crate::fault::process_fault("source_catalog_file_sync")
            })?;
            if binding.logical_bytes != bytes.len() as u64
                || binding.logical_digest != *blake3::hash(bytes).as_bytes()
            {
                return Err(corrupt(
                    "encrypted replication catalog binding is inconsistent",
                ));
            }
            io::sync_directory(
                &self.store.root().join(CATALOG_DIRECTORY),
                governor,
                self.store.context,
                deadline,
            )?;
            crate::fault::process_fault("source_catalog_directory_sync")?;
            ControlObjectDescriptor::new(
                identity,
                self.store.active_key_id.clone(),
                binding,
                self.store.config.max_catalog_entry_bytes,
            )
        })();
        if result.is_err() {
            let _ = io::remove_private_regular(&path, governor, self.store.context, deadline);
            let _ = io::sync_directory(
                &self.store.root().join(CATALOG_DIRECTORY),
                governor,
                self.store.context,
                deadline,
            );
        }
        result
    }

    fn catalog_path(&self, generation: u64, entry_digest: &Digest) -> Result<PathBuf> {
        if generation == 0
            || entry_digest.algorithm != "blake3"
            || entry_digest.value.len() != 64
            || !entry_digest
                .value
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
        {
            return Err(corrupt(
                "encrypted replication catalog path identity is invalid",
            ));
        }
        let path = self
            .store
            .root()
            .join(CATALOG_DIRECTORY)
            .join(format!("c-{generation}-{}.enc", entry_digest.value));
        if path.as_os_str().as_encoded_bytes().len() > self.store.config.max_path_bytes {
            return Err(limit(
                "encrypted replication catalog path exceeds its limit",
            ));
        }
        Ok(path)
    }

    fn publish_initial(
        &self,
        head: &EncryptedSourceHead,
        governor: &DeviceIoGovernor,
        deadline: Deadline,
    ) -> Result<ControlFile> {
        let temporary = self.store.root().join(INITIAL_FILE);
        let target = self.store.root().join(SOURCE_FILE);
        let (binding, _capacity) = self.write_head(&temporary, head, governor, deadline)?;
        let renamed = match io::rename_no_replace(
            &temporary,
            &target,
            governor,
            self.store.context,
            deadline,
        ) {
            Ok(renamed) => renamed,
            Err(error) => {
                let _ =
                    io::remove_private_regular(&temporary, governor, self.store.context, deadline);
                return Err(error);
            }
        };
        if !renamed {
            let _ = io::remove_private_regular(&temporary, governor, self.store.context, deadline);
            return Err(StableError::new(
                "REPLICATION_SOURCE_CONFLICT",
                "encrypted replication source was initialized concurrently",
            ));
        }
        io::sync_directory(self.store.root(), governor, self.store.context, deadline)
            .map_err(publication_uncertain)?;
        Ok(binding)
    }

    fn publish_replace(
        &self,
        head: &EncryptedSourceHead,
        governor: &DeviceIoGovernor,
        deadline: Deadline,
    ) -> std::result::Result<ControlFile, PublishFailure> {
        let capacity = self
            .reserve_capacity(governor, deadline)
            .map_err(PublishFailure::stable)?;
        self.publish_replace_with_capacity(head, governor, capacity, deadline)
    }

    fn publish_replace_with_capacity(
        &self,
        head: &EncryptedSourceHead,
        governor: &DeviceIoGovernor,
        _capacity: DeviceCapacityPermit,
        deadline: Deadline,
    ) -> std::result::Result<ControlFile, PublishFailure> {
        self.remove_stale_temporary(governor, deadline)
            .map_err(PublishFailure::stable)?;
        let temporary = self.store.root().join(NEXT_FILE);
        let target = self.store.root().join(SOURCE_FILE);
        let binding = self
            .write_head_pre_admitted(&temporary, head, governor, deadline)
            .map_err(PublishFailure::stable)?;
        if let Err(error) = crate::fault::process_fault("source_head_file_sync") {
            let _ = io::remove_private_regular(&temporary, governor, self.store.context, deadline);
            return Err(PublishFailure::stable(error));
        }
        match self.source_exists(governor, deadline) {
            Ok(true) => {}
            Ok(false) => {
                let _ =
                    io::remove_private_regular(&temporary, governor, self.store.context, deadline);
                return Err(PublishFailure::uncertain(recovery_required()));
            }
            Err(error) => {
                let _ =
                    io::remove_private_regular(&temporary, governor, self.store.context, deadline);
                return Err(PublishFailure::stable(error));
            }
        }
        if let Err(error) =
            io::rename_replace(&temporary, &target, governor, self.store.context, deadline)
        {
            let _ = io::remove_private_regular(&temporary, governor, self.store.context, deadline);
            return Err(PublishFailure::stable(error));
        }
        crate::fault::process_fault("source_head_replace").map_err(PublishFailure::uncertain)?;
        io::sync_directory(self.store.root(), governor, self.store.context, deadline)
            .map_err(PublishFailure::uncertain)?;
        crate::fault::process_fault("source_head_root_sync").map_err(PublishFailure::uncertain)?;
        Ok(binding)
    }

    fn write_head(
        &self,
        path: &Path,
        head: &EncryptedSourceHead,
        governor: &DeviceIoGovernor,
        deadline: Deadline,
    ) -> Result<(ControlFile, DeviceCapacityPermit)> {
        let capacity = self.reserve_capacity(governor, deadline)?;
        let binding = self.write_head_pre_admitted(path, head, governor, deadline)?;
        Ok((binding, capacity))
    }

    fn write_head_pre_admitted(
        &self,
        path: &Path,
        head: &EncryptedSourceHead,
        governor: &DeviceIoGovernor,
        deadline: Deadline,
    ) -> Result<ControlFile> {
        let _scratch = self
            .store
            .memory
            .reserve(control_scratch_bytes(self.store.config.max_control_bytes)?)?;
        let bytes = head.canonical_bytes(self.store.config)?;
        let result = (|| {
            let file =
                io::create_new_read_write_file(path, governor, self.store.context, deadline)?;
            let governed =
                GovernedWriter::with_deadline(file, governor.clone(), self.store.context, deadline);
            let mut writer = FramedObjectWriter::new(
                governed,
                self.store.provider.as_ref(),
                &self.store.active_key_id,
                fixed_control_identity(
                    self.store.database_id,
                    self.store.security_domain,
                    FixedControlRole::SourceHead,
                )?,
                self.store.config.max_control_bytes,
                &self.store.memory,
            )?;
            writer.write(&bytes)?;
            let (file, binding) = writer.finish(|file| {
                io::sync_file(file.as_inner(), governor, self.store.context, deadline)
            })?;
            if binding.logical_bytes != bytes.len() as u64
                || binding.logical_digest != *blake3::hash(&bytes).as_bytes()
            {
                return Err(corrupt(
                    "encrypted replication source head binding is inconsistent",
                ));
            }
            Ok(ControlFile::new(file.into_inner(), binding))
        })();
        match result {
            Ok(binding) => Ok(binding),
            Err(error) => {
                let _ = io::remove_private_regular(path, governor, self.store.context, deadline);
                Err(error)
            }
        }
    }

    fn reserve_capacity(
        &self,
        governor: &DeviceIoGovernor,
        deadline: Deadline,
    ) -> Result<DeviceCapacityPermit> {
        self.reserve_file_capacity(
            self.store.root(),
            self.store.config.max_control_bytes,
            governor,
            deadline,
        )
    }

    fn reserve_file_capacity(
        &self,
        directory: &Path,
        maximum_logical_bytes: u64,
        governor: &DeviceIoGovernor,
        deadline: Deadline,
    ) -> Result<DeviceCapacityPermit> {
        let filesystem = io::capacity(directory, governor, self.store.context, deadline)?;
        let unit = filesystem.allocation_unit_bytes;
        if unit == 0 {
            return Err(limit(
                "encrypted replication filesystem allocation unit is zero",
            ));
        }
        let physical = maximum_physical_bytes(maximum_logical_bytes)?;
        let requested = physical
            .checked_add(unit - 1)
            .map(|value| value / unit)
            .and_then(|units| units.checked_add(1))
            .and_then(|units| units.checked_mul(unit))
            .ok_or_else(|| limit("encrypted replication control capacity bound overflows"))?;
        governor.reserve_capacity(
            filesystem.available_bytes,
            requested,
            self.store.config.capacity_emergency_reserve_bytes,
        )
    }

    fn remove_stale_temporary(
        &self,
        governor: &DeviceIoGovernor,
        deadline: Deadline,
    ) -> Result<()> {
        let mut removed = false;
        for name in [
            NEXT_FILE,
            INITIAL_FILE,
            RETENTION_NEXT_FILE,
            RETENTION_INITIAL_FILE,
            BACKUP_ANCHOR_NEXT_FILE,
        ] {
            removed |= io::remove_private_regular(
                &self.store.root().join(name),
                governor,
                self.store.context,
                deadline,
            )?;
        }
        if removed {
            io::sync_directory(self.store.root(), governor, self.store.context, deadline)?;
        }
        Ok(())
    }
}

#[derive(Debug)]
struct PublishFailure {
    error: StableError,
    uncertain: bool,
}

impl PublishFailure {
    fn stable(error: StableError) -> Self {
        Self {
            error,
            uncertain: false,
        }
    }

    fn uncertain(error: StableError) -> Self {
        Self {
            error,
            uncertain: true,
        }
    }
}

fn validate_paths(root: &Path, maximum: usize) -> Result<()> {
    let longest =
        root.join(CATALOG_DIRECTORY)
            .join(format!("c-{}-{}.enc", u64::MAX, "0".repeat(64)));
    for path in [
        root.join(SOURCE_FILE),
        root.join(NEXT_FILE),
        root.join(INITIAL_FILE),
        root.join(RETENTION_FILE),
        root.join(RETENTION_NEXT_FILE),
        root.join(RETENTION_INITIAL_FILE),
        root.join(BACKUP_ANCHOR_FILE),
        root.join(BACKUP_ANCHOR_NEXT_FILE),
        longest,
    ] {
        if path.as_os_str().as_encoded_bytes().len() > maximum {
            return Err(limit(
                "encrypted replication control path exceeds its limit",
            ));
        }
    }
    Ok(())
}

fn catalog_record_memory_bytes(logical_bytes: usize) -> Result<usize> {
    logical_bytes
        .checked_mul(CATALOG_RECORD_MEMORY_MULTIPLIER)
        .and_then(|bytes| bytes.checked_add(CATALOG_RECORD_MEMORY_ENVELOPE_BYTES))
        .ok_or_else(|| limit("encrypted replication catalog record memory overflows"))
}

fn catalog_slots_memory_bytes(entries: usize) -> Result<usize> {
    entries
        .checked_mul(std::mem::size_of::<ResidentCatalogRecord>())
        .and_then(|bytes| bytes.checked_add(CATALOG_RECOVERY_SLOTS_MEMORY_ENVELOPE_BYTES))
        .ok_or_else(|| limit("encrypted replication catalog slot memory overflows"))
}

fn publication_uncertain(_: StableError) -> StableError {
    recovery_required()
}

fn recovery_required() -> StableError {
    StableError::new(
        "RECOVERY_REQUIRED",
        "encrypted replication source publication requires reopen",
    )
}

fn lock_error<T>(_: std::sync::PoisonError<T>) -> StableError {
    StableError::new(
        "REPLICATION_ENCRYPTED_LOCK",
        "encrypted replication source control lock is poisoned",
    )
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::fs;
    use std::io::{Read, Seek, SeekFrom, Write};
    use std::os::unix::fs::PermissionsExt;
    use std::os::unix::process::ExitStatusExt;
    use std::process::Command;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use cognivium_common::SharedMemoryBudget;
    use cognivium_envelope_crypto::{
        GeneratedDataKey, KMS_CONTEXT_BYTES, KeyProvider, KeyProviderError, ObjectKind,
    };
    use cognivium_replication_api::{
        LineageId, PackageSource, ReplicationBatch, ReplicationSourceState, SourceId,
    };
    use cognivium_replication_local::{
        RawExportPlan, RawExportReceipt, RawPackageExporter, ReplicationExportEncoding,
        visit_verified_package,
    };
    use cognivium_resource_governor::{DeviceIoOperationLimits, IoGovernorConfig};
    use zeroize::Zeroizing;

    use super::*;
    use crate::EncryptedReplicationConfig;
    use crate::framed_object::FRAMED_OBJECT_MEMORY_HARD_BYTES;

    pub(super) const KEY_ID: &str = "arn:aws:kms:local:key/encrypted-source-control";
    const CONTROL_PROCESS_CHILD_ROOT_ENV: &str =
        "COGNIVIUM_REPLICATION_ENCRYPTED_CONTROL_CHILD_ROOT";
    const BACKUP_PROCESS_CHILD_ROOT_ENV: &str = "COGNIVIUM_REPLICATION_ENCRYPTED_BACKUP_CHILD_ROOT";
    const RESTORE_PROCESS_CHILD_ROOT_ENV: &str =
        "COGNIVIUM_REPLICATION_ENCRYPTED_RESTORE_CHILD_ROOT";

    #[derive(Default)]
    pub(super) struct Provider {
        pub(super) generates: AtomicUsize,
        pub(super) decrypts: AtomicUsize,
    }

    impl KeyProvider for Provider {
        fn generate_data_key(
            &self,
            expected_key_id: &str,
            context: &[u8; KMS_CONTEXT_BYTES],
        ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
            assert_eq!(expected_key_id, KEY_ID);
            assert!(matches!(
                context[64],
                value if value == ObjectKind::Control as u8
                    || value == ObjectKind::Replication as u8
                    || value == ObjectKind::Backup as u8
            ));
            self.generates.fetch_add(1, Ordering::Relaxed);
            GeneratedDataKey::new(KEY_ID.into(), vec![31; 32], Zeroizing::new([47; 32]))
        }

        fn decrypt_data_key(
            &self,
            expected_key_id: &str,
            encrypted_data_key: &[u8],
            context: &[u8; KMS_CONTEXT_BYTES],
        ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
            assert_eq!(expected_key_id, KEY_ID);
            assert_eq!(encrypted_data_key, [31; 32]);
            assert!(matches!(
                context[64],
                value if value == ObjectKind::Control as u8
                    || value == ObjectKind::Replication as u8
                    || value == ObjectKind::Backup as u8
            ));
            self.decrypts.fetch_add(1, Ordering::Relaxed);
            Ok(Zeroizing::new([47; 32]))
        }
    }

    pub(super) fn seed() -> ReplicationSeed {
        ReplicationSeed {
            lineage_id: LineageId::parse("encrypted-control-lineage").unwrap(),
            source_id: SourceId::parse("encrypted-control-source-a").unwrap(),
            term: 3,
            base_commit_seq: 10,
            backup_manifest_digest: Digest::blake3(b"encrypted-control-backup"),
        }
    }

    pub(super) fn config() -> EncryptedReplicationConfig {
        EncryptedReplicationConfig {
            max_control_bytes: 64 * 1024,
            max_logical_manifest_bytes: 1024 * 1024,
            max_physical_manifest_bytes: 2 * 1024 * 1024,
            max_locator_bytes: 2 * 1024 * 1024,
            max_catalog_entry_bytes: 2 * 1024 * 1024,
            max_payload_bytes: 1024 * 1024,
            capacity_emergency_reserve_bytes: 0,
            ..EncryptedReplicationConfig::default()
        }
    }

    fn governor() -> DeviceIoGovernor {
        observed_governor(&DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap())
    }

    fn observed_governor(governor: &DeviceIoGovernor) -> DeviceIoGovernor {
        let operation_memory = SharedMemoryBudget::new(1024 * 1024);
        governor
            .observe_operation(
                &operation_memory,
                DeviceIoOperationLimits {
                    maximum_admitted_data_bytes: 1024 * 1024 * 1024,
                    maximum_metadata_operations: 10_000,
                },
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap()
            .0
    }

    fn open_store_with_base(
        root: &Path,
        provider: Arc<Provider>,
        memory: SharedMemoryBudget,
    ) -> (EncryptedPackageStore, DeviceIoGovernor) {
        open_store_with_base_and_config(root, provider, memory, config())
    }

    fn open_store_with_base_and_config(
        root: &Path,
        provider: Arc<Provider>,
        memory: SharedMemoryBudget,
        config: EncryptedReplicationConfig,
    ) -> (EncryptedPackageStore, DeviceIoGovernor) {
        fs::set_permissions(root, fs::Permissions::from_mode(0o700)).unwrap();
        let base = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let store = EncryptedPackageStore::open(
            root,
            observed_governor(&base),
            config,
            provider,
            [1; 16],
            [2; 16],
            KEY_ID.into(),
            memory,
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
        (store, base)
    }

    pub(super) fn open_store(
        root: &Path,
        provider: Arc<Provider>,
        memory: SharedMemoryBudget,
    ) -> EncryptedPackageStore {
        open_store_with_config(root, provider, memory, config())
    }

    fn open_store_with_config(
        root: &Path,
        provider: Arc<Provider>,
        memory: SharedMemoryBudget,
        config: EncryptedReplicationConfig,
    ) -> EncryptedPackageStore {
        fs::set_permissions(root, fs::Permissions::from_mode(0o700)).unwrap();
        EncryptedPackageStore::open(
            root,
            governor(),
            config,
            provider,
            [1; 16],
            [2; 16],
            KEY_ID.into(),
            memory,
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap()
    }

    fn export_package(
        store: &EncryptedPackageStore,
        state: &ReplicationSourceState,
        first_commit_seq: u64,
        last_commit_seq: u64,
    ) -> (ReplicationBatch, EncryptedPackagePublication, Vec<Vec<u8>>) {
        let plan = RawExportPlan {
            lineage_id: state.seed.lineage_id.clone(),
            source_id: state.source_id.clone(),
            term: state.term,
            seed_digest: state.seed.canonical_digest(),
            first_commit_seq,
            last_commit_seq,
            previous_package_digest: state.last_package_digest.clone(),
            target_page_bytes: 16 * 1024,
            maximum_pages: 8,
            maximum_payload_bytes: 1024 * 1024,
        };
        let session = store
            .export_session(Deadline::after(Duration::from_secs(30)))
            .unwrap();
        let common_memory = SharedMemoryBudget::new(8 * 1024 * 1024);
        let mut exporter = RawPackageExporter::begin_with_sink_factory(
            plan,
            ReplicationExportEncoding::raw(),
            &session,
            &common_memory,
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
        let mut records = Vec::new();
        for sequence in first_commit_seq..=last_commit_seq {
            let payload = format!("encrypted-catalog-record-{sequence}").into_bytes();
            exporter.push(sequence, &payload).unwrap();
            records.push(payload);
        }
        let record_count = last_commit_seq - first_commit_seq + 1;
        let batch = exporter
            .finish(RawExportReceipt::new(first_commit_seq, last_commit_seq, record_count).unwrap())
            .unwrap();
        let publication = session.take_publication(&batch).unwrap();
        assert_eq!(common_memory.usage().used, 0);
        (batch, publication, records)
    }

    #[test]
    fn partial_store_without_source_reopens_as_not_configured_and_cleans_temporaries() {
        for catalog_exists in [false, true] {
            let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
            let provider = Arc::new(Provider::default());
            let memory = SharedMemoryBudget::new(16 * 1024 * 1024);
            let store = open_store(root.path(), provider.clone(), memory.clone());
            if catalog_exists {
                fs::create_dir(root.path().join(CATALOG_DIRECTORY)).unwrap();
                fs::set_permissions(
                    root.path().join(CATALOG_DIRECTORY),
                    fs::Permissions::from_mode(0o700),
                )
                .unwrap();
            }
            for name in [NEXT_FILE, INITIAL_FILE] {
                fs::write(root.path().join(name), b"interrupted-control").unwrap();
                fs::set_permissions(root.path().join(name), fs::Permissions::from_mode(0o600))
                    .unwrap();
            }

            let error = EncryptedSourceControl::open(
                store.clone(),
                vec![KEY_ID.into()],
                Digest::blake3(b"hook-trust-snapshot"),
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap_err();
            assert_eq!(error.code, "REPLICATION_NOT_CONFIGURED");
            assert!(!root.path().join(SOURCE_FILE).exists());
            assert!(!root.path().join(NEXT_FILE).exists());
            assert!(!root.path().join(INITIAL_FILE).exists());
            assert_eq!(provider.generates.load(Ordering::Relaxed), 0);
            assert_eq!(provider.decrypts.load(Ordering::Relaxed), 0);
            drop(store);
            assert_eq!(memory.usage().used, 0);

            let reopened = open_store(root.path(), provider, memory.clone());
            let control = EncryptedSourceControl::initialize(
                reopened.clone(),
                vec![KEY_ID.into()],
                Digest::blake3(b"hook-trust-snapshot"),
                seed(),
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap();
            assert_eq!(control.state().unwrap().exported_head, 10);
            drop(control);
            drop(reopened);
            assert_eq!(memory.usage().used, 0);
        }
    }

    #[test]
    fn initialize_term_replace_and_reopen_authenticate_fixed_source_head() {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let provider = Arc::new(Provider::default());
        let memory = SharedMemoryBudget::new(16 * 1024 * 1024);
        let store = open_store(root.path(), provider.clone(), memory.clone());
        let hook_digest = Digest::blake3(b"hook-trust-snapshot");
        let control = EncryptedSourceControl::initialize(
            store.clone(),
            vec![KEY_ID.into()],
            hook_digest.clone(),
            seed(),
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
        assert_eq!(control.state().unwrap().exported_head, 10);
        assert_eq!(provider.generates.load(Ordering::Relaxed), 1);
        assert_eq!(provider.decrypts.load(Ordering::Relaxed), 0);
        assert!(control.root().join(SOURCE_FILE).is_file());
        assert!(control.root().join(CATALOG_DIRECTORY).is_dir());
        let ciphertext = fs::read(control.root().join(SOURCE_FILE)).unwrap();
        assert!(
            !ciphertext
                .windows(b"encrypted-control-lineage".len())
                .any(|window| window == b"encrypted-control-lineage")
        );

        let before = control.state().unwrap();
        let transition = ReplicationTermTransition {
            lineage_id: before.seed.lineage_id.clone(),
            previous_source_id: before.source_id.clone(),
            next_source_id: SourceId::parse("encrypted-control-source-b").unwrap(),
            previous_term: before.term,
            next_term: before.term + 1,
            installed_head: before.exported_head,
            last_package_digest: before.last_package_digest.clone(),
            seed_digest: before.seed.canonical_digest(),
        };
        drop(before);
        control
            .advance_term(&transition, Deadline::after(Duration::from_secs(30)))
            .unwrap();
        assert_eq!(control.state().unwrap().term, 4);
        assert_eq!(provider.generates.load(Ordering::Relaxed), 2);
        assert_eq!(provider.decrypts.load(Ordering::Relaxed), 0);
        drop(control);
        drop(store);
        assert_eq!(memory.usage().used, 0);

        let store = open_store(root.path(), provider.clone(), memory.clone());
        let reopened = EncryptedSourceControl::open(
            store.clone(),
            vec![KEY_ID.into()],
            hook_digest,
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
        assert_eq!(
            reopened.state().unwrap().source_id.as_str(),
            "encrypted-control-source-b"
        );
        assert_eq!(reopened.state().unwrap().revision, 2);
        assert_eq!(provider.decrypts.load(Ordering::Relaxed), 1);
        drop(reopened);
        drop(store);
        assert_eq!(memory.usage().used, 0);
    }

    #[test]
    fn durable_catalog_reopens_exact_packages_across_a_proven_term_transition() {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let provider = Arc::new(Provider::default());
        let memory = SharedMemoryBudget::new(128 * 1024 * 1024);
        let store = open_store(root.path(), provider.clone(), memory.clone());
        let hook_digest = Digest::blake3(b"hook-trust-snapshot");
        let control = EncryptedSourceControl::initialize(
            store.clone(),
            vec![KEY_ID.into()],
            hook_digest.clone(),
            seed(),
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();

        let first_state = control.state().unwrap();
        let (first_batch, first_publication, first_records) =
            export_package(&store, &first_state, 11, 12);
        drop(first_state);
        assert_eq!(
            control
                .record_published(&first_publication, Deadline::after(Duration::from_secs(30)),)
                .unwrap(),
            BatchAdmission::Install
        );
        assert_eq!(
            control
                .record_published(&first_publication, Deadline::after(Duration::from_secs(30)),)
                .unwrap(),
            BatchAdmission::AlreadyInstalled
        );

        let before_transition = control.state().unwrap();
        let transition = ReplicationTermTransition {
            lineage_id: before_transition.seed.lineage_id.clone(),
            previous_source_id: before_transition.source_id.clone(),
            next_source_id: SourceId::parse("encrypted-control-source-b").unwrap(),
            previous_term: before_transition.term,
            next_term: before_transition.term + 1,
            installed_head: before_transition.exported_head,
            last_package_digest: before_transition.last_package_digest.clone(),
            seed_digest: before_transition.seed.canonical_digest(),
        };
        drop(before_transition);
        control
            .advance_term(&transition, Deadline::after(Duration::from_secs(30)))
            .unwrap();

        let second_state = control.state().unwrap();
        let (second_batch, second_publication, second_records) =
            export_package(&store, &second_state, 13, 14);
        drop(second_state);
        assert_eq!(
            control
                .record_published(
                    &second_publication,
                    Deadline::after(Duration::from_secs(30)),
                )
                .unwrap(),
            BatchAdmission::Install
        );
        let final_state = control.state().unwrap();
        assert_eq!(final_state.exported_head, 14);
        assert_eq!(final_state.term, 4);
        assert_eq!(final_state.revision, 4);
        drop(final_state);
        assert_eq!(control.runtime.lock().unwrap().catalog.entries, 2);

        let strict_error = store
            .package_source(
                vec![
                    first_publication.reference().clone(),
                    second_publication.reference().clone(),
                ],
                vec![KEY_ID.into()],
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap_err();
        assert_eq!(strict_error.code, "REPLICA_CONTINUITY");

        let source = control
            .package_source(Deadline::after(Duration::from_secs(30)))
            .unwrap();
        assert_eq!(source.next_batch(10).unwrap(), Some(first_batch.clone()));
        assert_eq!(source.next_batch(12).unwrap(), Some(second_batch.clone()));
        let decode_memory = SharedMemoryBudget::new(8 * 1024 * 1024);
        for (batch, expected) in [
            (&first_batch, &first_records),
            (&second_batch, &second_records),
        ] {
            let mut actual = Vec::new();
            visit_verified_package(
                &source,
                batch,
                &decode_memory,
                Deadline::after(Duration::from_secs(30)),
                |sequence, bytes| {
                    actual.push((sequence, bytes.to_vec()));
                    Ok(())
                },
            )
            .unwrap();
            let expected = expected
                .iter()
                .enumerate()
                .map(|(offset, bytes)| (batch.first_commit_seq + offset as u64, bytes.clone()))
                .collect::<Vec<_>>();
            assert_eq!(actual, expected);
        }
        drop(source);
        assert_eq!(decode_memory.usage().used, 0);
        drop(control);
        drop(store);
        assert_eq!(memory.usage().used, 0);

        let reopened_store = open_store(root.path(), provider, memory.clone());
        let reopened = EncryptedSourceControl::open(
            reopened_store.clone(),
            vec![KEY_ID.into()],
            hook_digest,
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
        assert_eq!(reopened.state().unwrap().exported_head, 14);
        assert_eq!(reopened.state().unwrap().revision, 4);
        assert_eq!(reopened.runtime.lock().unwrap().catalog.entries, 2);
        assert_eq!(
            reopened
                .record_published(
                    &second_publication,
                    Deadline::after(Duration::from_secs(30)),
                )
                .unwrap(),
            BatchAdmission::AlreadyInstalled
        );
        let reopened_source = reopened
            .package_source(Deadline::after(Duration::from_secs(30)))
            .unwrap();
        assert_eq!(reopened_source.next_batch(12).unwrap(), Some(second_batch));
        drop(reopened_source);
        drop(reopened);
        drop(reopened_store);
        assert_eq!(memory.usage().used, 0);
    }

    #[test]
    fn catalog_ciphertext_corruption_fails_before_catalog_key_unwrap() {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let provider = Arc::new(Provider::default());
        let memory = SharedMemoryBudget::new(64 * 1024 * 1024);
        let store = open_store(root.path(), provider.clone(), memory.clone());
        let hook_digest = Digest::blake3(b"hook-trust-snapshot");
        let control = EncryptedSourceControl::initialize(
            store.clone(),
            vec![KEY_ID.into()],
            hook_digest.clone(),
            seed(),
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
        let state = control.state().unwrap();
        let (_, publication, _) = export_package(&store, &state, 11, 12);
        drop(state);
        control
            .record_published(&publication, Deadline::after(Duration::from_secs(30)))
            .unwrap();
        let catalog_path = {
            let runtime = control.runtime.lock().unwrap();
            let record = runtime.catalog.tail.as_ref().unwrap();
            control
                .storage
                .catalog_path(
                    record.entry.source_state().revision,
                    record.entry.entry_digest(),
                )
                .unwrap()
        };
        drop(control);
        drop(store);
        assert_eq!(memory.usage().used, 0);

        let mut catalog = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&catalog_path)
            .unwrap();
        let offset = catalog.metadata().unwrap().len() / 2;
        catalog.seek(SeekFrom::Start(offset)).unwrap();
        let mut byte = [0];
        catalog.read_exact(&mut byte).unwrap();
        byte[0] ^= 0x80;
        catalog.seek(SeekFrom::Start(offset)).unwrap();
        catalog.write_all(&byte).unwrap();
        catalog.sync_all().unwrap();
        drop(catalog);

        let decrypts_before = provider.decrypts.load(Ordering::Relaxed);
        let reopened_store = open_store(root.path(), provider.clone(), memory.clone());
        let error = EncryptedSourceControl::open(
            reopened_store.clone(),
            vec![KEY_ID.into()],
            hook_digest,
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap_err();
        assert_eq!(error.code, "REPLICATION_ENCRYPTED_CORRUPT");
        assert_eq!(
            provider.decrypts.load(Ordering::Relaxed),
            decrypts_before + 1,
            "only the intact source head may unwrap before catalog physical verification"
        );
        drop(reopened_store);
        assert_eq!(memory.usage().used, 0);
    }

    #[test]
    fn unreferenced_catalog_orphan_is_never_adopted_as_authority() {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let provider = Arc::new(Provider::default());
        let memory = SharedMemoryBudget::new(64 * 1024 * 1024);
        let store = open_store(root.path(), provider.clone(), memory.clone());
        let hook_digest = Digest::blake3(b"hook-trust-snapshot");
        let control = EncryptedSourceControl::initialize(
            store.clone(),
            vec![KEY_ID.into()],
            hook_digest.clone(),
            seed(),
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
        let state = control.state().unwrap();
        let (batch, publication, _) = export_package(&store, &state, 11, 12);
        drop(state);
        control
            .record_published(&publication, Deadline::after(Duration::from_secs(30)))
            .unwrap();
        let catalog_path = {
            let runtime = control.runtime.lock().unwrap();
            let record = runtime.catalog.tail.as_ref().unwrap();
            control
                .storage
                .catalog_path(
                    record.entry.source_state().revision,
                    record.entry.entry_digest(),
                )
                .unwrap()
        };
        let orphan = root.path().join(CATALOG_DIRECTORY).join(format!(
            "c-999-{}.enc",
            Digest::blake3(b"unreferenced-catalog-orphan").value
        ));
        fs::copy(&catalog_path, &orphan).unwrap();
        fs::set_permissions(&orphan, fs::Permissions::from_mode(0o600)).unwrap();
        drop(control);
        drop(store);
        assert_eq!(memory.usage().used, 0);

        let reopened_store = open_store(root.path(), provider, memory.clone());
        let reopened = EncryptedSourceControl::open(
            reopened_store.clone(),
            vec![KEY_ID.into()],
            hook_digest,
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
        assert_eq!(reopened.state().unwrap().exported_head, 12);
        assert_eq!(reopened.runtime.lock().unwrap().catalog.entries, 1);
        let source = reopened
            .package_source(Deadline::after(Duration::from_secs(30)))
            .unwrap();
        assert_eq!(source.next_batch(10).unwrap(), Some(batch));
        assert!(orphan.is_file());
        drop(source);
        drop(reopened);
        drop(reopened_store);
        assert_eq!(memory.usage().used, 0);
    }

    #[test]
    fn source_process_fault_child() {
        let Some(root) = std::env::var_os(CONTROL_PROCESS_CHILD_ROOT_ENV) else {
            return;
        };
        let provider = Arc::new(Provider::default());
        let memory = SharedMemoryBudget::new(128 * 1024 * 1024);
        let store = open_store(Path::new(&root), provider, memory);
        let control = EncryptedSourceControl::initialize(
            store.clone(),
            vec![KEY_ID.into()],
            Digest::blake3(b"hook-trust-snapshot"),
            seed(),
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
        let state = control.state().unwrap();
        let (_, publication, _) = export_package(&store, &state, 11, 12);
        drop(state);
        let result =
            control.record_published(&publication, Deadline::after(Duration::from_secs(30)));
        if std::env::var(crate::fault::process_fault_action_env()).as_deref() == Ok("error") {
            assert_eq!(result.unwrap_err().code, "REPLICATION_ENCRYPTED_INJECTED");
            std::process::exit(85);
        }
        panic!("source publication fault did not interrupt the child process");
    }

    #[test]
    fn real_process_source_publication_faults_reopen_only_old_or_new_authority() {
        const POINTS: &[(&str, bool)] = &[
            ("source_catalog_kms", false),
            ("source_catalog_write", false),
            ("source_catalog_file_sync", false),
            ("source_catalog_directory_sync", false),
            ("source_head_file_sync", false),
            ("source_head_replace", true),
            ("source_head_root_sync", true),
        ];
        const ACTIONS: &[(&str, Option<i32>, Option<i32>)] = &[
            ("error", Some(85), None),
            ("panic", Some(101), None),
            ("term", None, Some(15)),
            ("kill", None, Some(9)),
        ];
        for (point, expects_new) in POINTS {
            for (action, expected_code, expected_signal) in ACTIONS {
                let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
                let output = Command::new(std::env::current_exe().unwrap())
                    .arg("--exact")
                    .arg("control::tests::source_process_fault_child")
                    .arg("--nocapture")
                    .arg("--test-threads=1")
                    .env(CONTROL_PROCESS_CHILD_ROOT_ENV, root.path())
                    .env(crate::fault::process_fault_env(), point)
                    .env(crate::fault::process_fault_action_env(), action)
                    .output()
                    .unwrap();
                assert_eq!(
                    output.status.code(),
                    *expected_code,
                    "point={point} action={action} stderr={}",
                    String::from_utf8_lossy(&output.stderr)
                );
                assert_eq!(
                    output.status.signal(),
                    *expected_signal,
                    "point={point} action={action} stderr={}",
                    String::from_utf8_lossy(&output.stderr)
                );

                let provider = Arc::new(Provider::default());
                let memory = SharedMemoryBudget::new(128 * 1024 * 1024);
                let store = open_store(root.path(), provider, memory.clone());
                let reopened = EncryptedSourceControl::open(
                    store.clone(),
                    vec![KEY_ID.into()],
                    Digest::blake3(b"hook-trust-snapshot"),
                    Deadline::after(Duration::from_secs(30)),
                )
                .unwrap_or_else(|error| {
                    panic!("point={point} action={action} reopen failed: {error}")
                });
                let state = reopened.state().unwrap();
                assert_eq!(
                    state.exported_head,
                    if *expects_new { 12 } else { 10 },
                    "point={point} action={action}"
                );
                drop(state);
                assert_eq!(
                    reopened.runtime.lock().unwrap().catalog.entries,
                    usize::from(*expects_new),
                    "point={point} action={action}"
                );
                assert!(!root.path().join(NEXT_FILE).exists());
                assert!(!root.path().join(INITIAL_FILE).exists());
                let source = reopened
                    .package_source(Deadline::after(Duration::from_secs(30)))
                    .unwrap();
                let observed = source.next_batch(10).unwrap();
                assert_eq!(
                    observed.as_ref().map(|batch| batch.last_commit_seq),
                    expects_new.then_some(12),
                    "point={point} action={action}"
                );
                drop(source);
                drop(reopened);
                drop(store);
                assert_eq!(memory.usage().used, 0, "point={point} action={action}");
            }
        }
    }

    #[test]
    fn wrong_key_policy_rejects_before_kms_and_wrong_hook_fails_closed() {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let provider = Arc::new(Provider::default());
        let memory = SharedMemoryBudget::new(16 * 1024 * 1024);
        let store = open_store(root.path(), provider.clone(), memory.clone());
        EncryptedSourceControl::initialize(
            store.clone(),
            vec![KEY_ID.into()],
            Digest::blake3(b"hook-trust-snapshot"),
            seed(),
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
        drop(store);
        assert_eq!(provider.decrypts.load(Ordering::Relaxed), 0);

        let conflict = EncryptedSourceControl::open(
            open_store(root.path(), provider.clone(), memory.clone()),
            vec!["arn:aws:kms:local:key/not-authorized".into()],
            Digest::blake3(b"hook-trust-snapshot"),
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap_err();
        assert_eq!(conflict.code, "REPLICATION_ENCRYPTED_CORRUPT");
        assert_eq!(provider.decrypts.load(Ordering::Relaxed), 0);

        let wrong_hook = EncryptedSourceControl::open(
            open_store(root.path(), provider.clone(), memory.clone()),
            vec![KEY_ID.into()],
            Digest::blake3(b"wrong-hook-trust-snapshot"),
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap_err();
        assert_eq!(wrong_hook.code, "REPLICATION_ENCRYPTED_CORRUPT");
        assert_eq!(provider.decrypts.load(Ordering::Relaxed), 1);
        assert_eq!(memory.usage().used, 0);
    }

    #[test]
    fn one_byte_short_initial_memory_rejects_before_kms_or_source_staging() {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let provider = Arc::new(Provider::default());
        let required = minimum_source_control_memory_bytes(config()).unwrap();
        assert_eq!(
            required,
            resident_memory_bytes(config().max_control_bytes).unwrap()
                + control_scratch_bytes(config().max_control_bytes).unwrap()
                + FRAMED_OBJECT_MEMORY_HARD_BYTES
                + crate::store::root_owner_memory_bytes()
        );
        let memory = SharedMemoryBudget::new(required - 1);
        let store = open_store(root.path(), provider.clone(), memory.clone());
        let error = EncryptedSourceControl::initialize(
            store,
            vec![KEY_ID.into()],
            Digest::blake3(b"hook-trust-snapshot"),
            seed(),
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap_err();
        assert_eq!(error.code, "MEMORY_BUDGET_EXCEEDED");
        assert_eq!(provider.generates.load(Ordering::Relaxed), 0);
        assert_eq!(provider.decrypts.load(Ordering::Relaxed), 0);
        assert!(!root.path().join(SOURCE_FILE).exists());
        assert!(!root.path().join(INITIAL_FILE).exists());
        assert!(!root.path().join(NEXT_FILE).exists());
        assert_eq!(memory.usage().used, 0);
    }

    #[test]
    fn one_byte_short_catalog_admission_preserves_head_and_avoids_catalog_key_generation() {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let root = crate::test_root::FailureRoot::new(root);
        let provider = Arc::new(Provider::default());
        let large_catalog_config = EncryptedReplicationConfig {
            max_catalog_entry_bytes: 64 * 1024 * 1024,
            ..config()
        };
        let export_memory = SharedMemoryBudget::new(128 * 1024 * 1024);
        let export_store = open_store_with_config(
            root.path(),
            provider.clone(),
            export_memory.clone(),
            large_catalog_config,
        );
        let initial_state = ReplicationSourceState::from_seed(seed()).unwrap();
        let (_, publication, _) = export_package(&export_store, &initial_state, 11, 12);
        drop(export_store);
        assert_eq!(export_memory.usage().used, 0);

        let stable = resident_memory_bytes(large_catalog_config.max_control_bytes).unwrap()
            + crate::store::root_owner_memory_bytes();
        let catalog_scratch =
            control_scratch_bytes(large_catalog_config.max_catalog_entry_bytes).unwrap();
        let memory = SharedMemoryBudget::new(stable + catalog_scratch - 1);
        let store = open_store_with_config(
            root.path(),
            provider.clone(),
            memory.clone(),
            large_catalog_config,
        );
        let control = EncryptedSourceControl::initialize(
            store.clone(),
            vec![KEY_ID.into()],
            Digest::blake3(b"hook-trust-snapshot"),
            seed(),
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
        assert_eq!(memory.usage().used, stable);
        assert_eq!(
            memory.usage().limit - memory.usage().used,
            catalog_scratch - 1
        );
        let head_before = fs::read(root.path().join(SOURCE_FILE)).unwrap();
        let generates_before = provider.generates.load(Ordering::Relaxed);
        let error = control
            .record_published(&publication, Deadline::after(Duration::from_secs(30)))
            .unwrap_err();
        assert_eq!(error.code, "MEMORY_BUDGET_EXCEEDED");
        assert_eq!(
            provider.generates.load(Ordering::Relaxed),
            generates_before,
            "catalog admission must precede catalog or replacement-head key generation"
        );
        assert_eq!(provider.decrypts.load(Ordering::Relaxed), 2);
        assert_eq!(
            fs::read(root.path().join(SOURCE_FILE)).unwrap(),
            head_before
        );
        assert!(
            fs::read_dir(root.path().join(CATALOG_DIRECTORY))
                .unwrap()
                .next()
                .is_none()
        );
        assert_eq!(control.state().unwrap().exported_head, 10);
        drop(control);
        drop(store);
        assert_eq!(memory.usage().used, 0);
    }

    #[test]
    fn seed_only_tail_backup_has_an_exact_pre_kms_memory_boundary_and_reopens() {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let provider = Arc::new(Provider::default());
        let control_memory = SharedMemoryBudget::new(128 * 1024 * 1024);
        let (store, base_governor) =
            open_store_with_base(root.path(), provider.clone(), control_memory.clone());
        let hook = Digest::blake3(b"hook-trust-snapshot");
        let control = EncryptedSourceControl::initialize(
            store.clone(),
            vec![KEY_ID.into()],
            hook.clone(),
            seed(),
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
        let required = minimum_source_tail_backup_memory_bytes(config()).unwrap();
        let short = SharedMemoryBudget::new(required - 1);
        let generates_before = provider.generates.load(Ordering::Relaxed);
        let decrypts_before = provider.decrypts.load(Ordering::Relaxed);
        let error = control
            .backup_tail_view_with_resources(
                &observed_governor(&base_governor),
                &short,
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap_err();
        assert_eq!(error.code, "MEMORY_BUDGET_EXCEEDED");
        assert_eq!(provider.generates.load(Ordering::Relaxed), generates_before);
        assert_eq!(provider.decrypts.load(Ordering::Relaxed), decrypts_before);
        assert!(!root.path().join(BACKUP_ANCHOR_FILE).exists());
        assert!(!root.path().join(BACKUP_ANCHOR_NEXT_FILE).exists());
        assert_eq!(short.usage().used, 0);

        let exact = SharedMemoryBudget::new(required);
        let view = control
            .backup_tail_view_with_resources(
                &observed_governor(&base_governor),
                &exact,
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap();
        assert_eq!(view.available_after(), seed().base_commit_seq);
        assert_eq!(
            view.files()
                .iter()
                .map(EncryptedSourceBackupFile::relative_path)
                .collect::<Vec<_>>(),
            vec![BACKUP_ANCHOR_FILE, SOURCE_FILE]
        );
        assert_backup_view_files(&view);
        assert_eq!(exact.usage().used, required);
        assert!(control.runtime.operation.try_lock().is_err());
        let anchor_ciphertext = fs::read(root.path().join(BACKUP_ANCHOR_FILE)).unwrap();
        assert!(
            !anchor_ciphertext
                .windows(b"encrypted-control-lineage".len())
                .any(|window| window == b"encrypted-control-lineage")
        );
        drop(view);
        assert_eq!(exact.usage().used, 0);
        drop(control.runtime.operation.try_lock().unwrap());

        fs::write(
            root.path().join(BACKUP_ANCHOR_FILE),
            b"obsolete-corrupt-anchor",
        )
        .unwrap();
        let replacement = control
            .backup_tail_view_with_resources(
                &observed_governor(&base_governor),
                &exact,
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap();
        assert_backup_view_files(&replacement);
        drop(replacement);
        assert_eq!(exact.usage().used, 0);
        fs::write(
            root.path().join(BACKUP_ANCHOR_NEXT_FILE),
            b"interrupted-anchor",
        )
        .unwrap();
        fs::set_permissions(
            root.path().join(BACKUP_ANCHOR_NEXT_FILE),
            fs::Permissions::from_mode(0o600),
        )
        .unwrap();
        drop(control);
        drop(store);
        assert_eq!(control_memory.usage().used, 0);

        let reopened_store = open_store(root.path(), provider, control_memory.clone());
        let reopened = EncryptedSourceControl::open(
            reopened_store.clone(),
            vec![KEY_ID.into()],
            hook,
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
        assert_eq!(
            reopened.state().unwrap().exported_head,
            seed().base_commit_seq
        );
        assert!(root.path().join(BACKUP_ANCHOR_FILE).is_file());
        assert!(!root.path().join(BACKUP_ANCHOR_NEXT_FILE).exists());
        drop(reopened);
        drop(reopened_store);
        assert_eq!(control_memory.usage().used, 0);
    }

    #[test]
    fn tail_backup_config_limits_fail_before_kms_and_anchor_creation() {
        for (name, limited) in [
            (
                "files",
                EncryptedReplicationConfig {
                    max_backup_files: 5,
                    ..config()
                },
            ),
            (
                "bytes",
                EncryptedReplicationConfig {
                    max_backup_bytes: config().max_payload_bytes,
                    ..config()
                },
            ),
        ] {
            let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
            let provider = Arc::new(Provider::default());
            let control_memory = SharedMemoryBudget::new(128 * 1024 * 1024);
            let (store, base_governor) = open_store_with_base_and_config(
                root.path(),
                provider.clone(),
                control_memory.clone(),
                limited,
            );
            let control = EncryptedSourceControl::initialize(
                store.clone(),
                vec![KEY_ID.into()],
                Digest::blake3(b"hook-trust-snapshot"),
                seed(),
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap();
            let state = control.state().unwrap();
            let (_, publication, _) = export_package(&store, &state, 11, 12);
            drop(state);
            control
                .record_published(&publication, Deadline::after(Duration::from_secs(30)))
                .unwrap();

            let backup_memory =
                SharedMemoryBudget::new(minimum_source_tail_backup_memory_bytes(limited).unwrap());
            let generates_before = provider.generates.load(Ordering::Relaxed);
            let decrypts_before = provider.decrypts.load(Ordering::Relaxed);
            let error = control
                .backup_tail_view_with_resources(
                    &observed_governor(&base_governor),
                    &backup_memory,
                    Deadline::after(Duration::from_secs(30)),
                )
                .unwrap_err();
            assert_eq!(error.code, "REPLICATION_ENCRYPTED_LIMIT", "{name}");
            assert_eq!(
                provider.generates.load(Ordering::Relaxed),
                generates_before,
                "{name}"
            );
            assert_eq!(
                provider.decrypts.load(Ordering::Relaxed),
                decrypts_before,
                "{name}"
            );
            assert!(!root.path().join(BACKUP_ANCHOR_FILE).exists(), "{name}");
            assert!(
                !root.path().join(BACKUP_ANCHOR_NEXT_FILE).exists(),
                "{name}"
            );
            assert_eq!(backup_memory.usage().used, 0, "{name}");
            drop(control);
            drop(store);
            assert_eq!(control_memory.usage().used, 0, "{name}");
        }
    }

    #[test]
    fn tail_backup_capacity_is_reserved_before_kms_and_released() {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let provider = Arc::new(Provider::default());
        let control_memory = SharedMemoryBudget::new(128 * 1024 * 1024);
        let (store, base_governor) =
            open_store_with_base(root.path(), provider.clone(), control_memory.clone());
        let control = EncryptedSourceControl::initialize(
            store.clone(),
            vec![KEY_ID.into()],
            Digest::blake3(b"hook-trust-snapshot"),
            seed(),
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
        let required = minimum_source_tail_backup_memory_bytes(config()).unwrap();
        let backup_memory = SharedMemoryBudget::new(required);
        let capacity = cognivium_resource_governor::filesystem_capacity(root.path()).unwrap();
        let physical = maximum_physical_bytes(config().max_backup_anchor_bytes).unwrap();
        let unit = capacity.allocation_unit_bytes;
        let anchor_reservation = physical
            .div_ceil(unit)
            .checked_add(1)
            .and_then(|units| units.checked_mul(unit))
            .unwrap();
        assert!(capacity.available_bytes > anchor_reservation + unit);
        let competing = base_governor
            .reserve_capacity(
                capacity.available_bytes,
                capacity.available_bytes - anchor_reservation + unit,
                0,
            )
            .unwrap();
        let generates_before = provider.generates.load(Ordering::Relaxed);
        let decrypts_before = provider.decrypts.load(Ordering::Relaxed);
        let error = control
            .backup_tail_view_with_resources(
                &observed_governor(&base_governor),
                &backup_memory,
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap_err();
        assert_eq!(error.code, "DEVICE_CAPACITY");
        assert_eq!(provider.generates.load(Ordering::Relaxed), generates_before);
        assert_eq!(provider.decrypts.load(Ordering::Relaxed), decrypts_before);
        assert!(!root.path().join(BACKUP_ANCHOR_FILE).exists());
        assert!(!root.path().join(BACKUP_ANCHOR_NEXT_FILE).exists());
        assert_eq!(backup_memory.usage().used, 0);
        drop(competing);
        assert_eq!(base_governor.snapshot().unwrap().capacity.reserved_bytes, 0);

        let view = control
            .backup_tail_view_with_resources(
                &observed_governor(&base_governor),
                &backup_memory,
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap();
        assert_eq!(base_governor.snapshot().unwrap().capacity.reserved_bytes, 0);
        drop(view);
        assert_eq!(backup_memory.usage().used, 0);
        drop(control);
        drop(store);
        assert_eq!(control_memory.usage().used, 0);
    }

    #[test]
    fn tail_backup_binds_exact_catalog_and_package_members_and_rejects_tamper() {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let provider = Arc::new(Provider::default());
        let control_memory = SharedMemoryBudget::new(128 * 1024 * 1024);
        let (store, base_governor) =
            open_store_with_base(root.path(), provider.clone(), control_memory.clone());
        let control = EncryptedSourceControl::initialize(
            store.clone(),
            vec![KEY_ID.into()],
            Digest::blake3(b"hook-trust-snapshot"),
            seed(),
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
        let state = control.state().unwrap();
        let (_, publication, _) = export_package(&store, &state, 11, 12);
        drop(state);
        control
            .record_published(&publication, Deadline::after(Duration::from_secs(30)))
            .unwrap();

        let required = minimum_source_tail_backup_memory_bytes(config()).unwrap();
        let backup_memory = SharedMemoryBudget::new(required);
        let view = control
            .backup_tail_view_with_resources(
                &observed_governor(&base_governor),
                &backup_memory,
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap();
        assert_eq!(view.available_after(), 10);
        assert_eq!(view.files().len(), 6);
        assert_eq!(
            view.files()
                .iter()
                .filter(|file| file.relative_path().starts_with("catalog/c-"))
                .count(),
            1
        );
        assert_eq!(
            view.files()
                .iter()
                .filter(|file| file.relative_path().starts_with("packages/p-"))
                .count(),
            3
        );
        assert_backup_view_files(&view);
        drop(view);
        assert_eq!(backup_memory.usage().used, 0);

        let stable_anchor = fs::read(root.path().join(BACKUP_ANCHOR_FILE)).unwrap();
        let payload = root
            .path()
            .join("packages")
            .join(publication.reference().directory_name())
            .join(crate::store::PAYLOAD_FILE);
        let mut bytes = fs::read(&payload).unwrap();
        let middle = bytes.len() / 2;
        bytes[middle] ^= 0x80;
        fs::write(&payload, bytes).unwrap();
        let generates_before = provider.generates.load(Ordering::Relaxed);
        let error = control
            .backup_tail_view_with_resources(
                &observed_governor(&base_governor),
                &backup_memory,
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap_err();
        assert_eq!(error.code, "REPLICATION_ENCRYPTED_CORRUPT");
        assert_eq!(provider.generates.load(Ordering::Relaxed), generates_before);
        assert_eq!(
            fs::read(root.path().join(BACKUP_ANCHOR_FILE)).unwrap(),
            stable_anchor
        );
        assert!(!root.path().join(BACKUP_ANCHOR_NEXT_FILE).exists());
        assert_eq!(backup_memory.usage().used, 0);
        drop(control);
        drop(store);
        assert_eq!(control_memory.usage().used, 0);
    }

    fn assert_backup_view_files(view: &EncryptedSourceBackupView<'_>) {
        for file in view.files() {
            assert!(file.source().is_absolute());
            let bytes = fs::read(file.source()).unwrap();
            assert_eq!(bytes.len() as u64, file.bytes());
            assert_eq!(Digest::blake3(&bytes), *file.digest());
        }
    }

    fn copy_backup_view(
        view: &EncryptedSourceBackupView<'_>,
        root: &Path,
    ) -> BTreeMap<String, Vec<u8>> {
        fs::set_permissions(root, fs::Permissions::from_mode(0o700)).unwrap();
        let mut copied = BTreeMap::new();
        for file in view.files() {
            let target = root.join(file.relative_path());
            let parent = target.parent().unwrap();
            fs::create_dir_all(parent).unwrap();
            let mut current = parent;
            loop {
                fs::set_permissions(current, fs::Permissions::from_mode(0o700)).unwrap();
                if current == root {
                    break;
                }
                current = current.parent().unwrap();
            }
            fs::copy(file.source(), &target).unwrap();
            fs::set_permissions(&target, fs::Permissions::from_mode(0o600)).unwrap();
            copied.insert(file.relative_path().to_owned(), fs::read(&target).unwrap());
        }
        copied
    }

    fn backup_tree_bytes(root: &Path) -> BTreeMap<String, Vec<u8>> {
        fn collect(root: &Path, directory: &Path, output: &mut BTreeMap<String, Vec<u8>>) {
            for entry in fs::read_dir(directory).unwrap() {
                let entry = entry.unwrap();
                let path = entry.path();
                if entry.file_type().unwrap().is_dir() {
                    collect(root, &path, output);
                } else {
                    output.insert(
                        path.strip_prefix(root)
                            .unwrap()
                            .to_str()
                            .unwrap()
                            .to_owned(),
                        fs::read(path).unwrap(),
                    );
                }
            }
        }
        let mut output = BTreeMap::new();
        collect(root, root, &mut output);
        output
    }

    fn materialize_backup_tree(root: &Path, files: &BTreeMap<String, Vec<u8>>) {
        fs::set_permissions(root, fs::Permissions::from_mode(0o700)).unwrap();
        for (relative, bytes) in files {
            let target = root.join(relative);
            fs::create_dir_all(target.parent().unwrap()).unwrap();
            let mut current = target.parent().unwrap();
            loop {
                fs::set_permissions(current, fs::Permissions::from_mode(0o700)).unwrap();
                if current == root {
                    break;
                }
                current = current.parent().unwrap();
            }
            fs::write(&target, bytes).unwrap();
            fs::set_permissions(&target, fs::Permissions::from_mode(0o600)).unwrap();
        }
    }

    #[test]
    fn tail_backup_readonly_verify_and_restore_reroot_preserve_continuity() {
        let live = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let backup = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let provider = Arc::new(Provider::default());
        let control_memory = SharedMemoryBudget::new(128 * 1024 * 1024);
        let (store, base_governor) =
            open_store_with_base(live.path(), provider.clone(), control_memory.clone());
        let hook = Digest::blake3(b"hook-trust-snapshot");
        let control = EncryptedSourceControl::initialize(
            store.clone(),
            vec![KEY_ID.into()],
            hook.clone(),
            seed(),
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
        let state = control.state().unwrap();
        let (_, first, _) = export_package(&store, &state, 11, 12);
        drop(state);
        control
            .record_published(&first, Deadline::after(Duration::from_secs(30)))
            .unwrap();
        let state = control.state().unwrap();
        let (tail_batch, tail, _) = export_package(&store, &state, 13, 14);
        drop(state);
        control
            .record_published(&tail, Deadline::after(Duration::from_secs(30)))
            .unwrap();
        let expected_state = control.state().unwrap().deref().clone();
        let backup_memory =
            SharedMemoryBudget::new(minimum_source_tail_backup_memory_bytes(config()).unwrap());
        let view = control
            .backup_tail_view_with_resources(
                &observed_governor(&base_governor),
                &backup_memory,
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap();
        assert_eq!(view.available_after(), 12);
        let original_files = copy_backup_view(&view, backup.path());
        drop(view);
        drop(control);
        drop(store);
        assert_eq!(backup_memory.usage().used, 0);
        assert_eq!(control_memory.usage().used, 0);

        let required = minimum_source_tail_restore_memory_bytes(config()).unwrap();
        let restore_memory = SharedMemoryBudget::new(required);
        let operation = observed_governor(&base_governor);
        let crypto: Arc<dyn KeyProvider> = provider.clone();
        let resources = EncryptedSourceBackupResources::new(
            backup.path(),
            &operation,
            &restore_memory,
            crypto.clone(),
            [1; 16],
            [2; 16],
            KEY_ID,
            &[],
            &hook,
            config(),
        )
        .unwrap();
        let generates_before = provider.generates.load(Ordering::Relaxed);
        let receipt = verify_source_tail_backup_with_resources(
            resources,
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
        assert_eq!(receipt.available_after(), 12);
        assert_eq!(receipt.files().len(), 6);
        assert_eq!(backup_tree_bytes(backup.path()), original_files);
        assert_eq!(provider.generates.load(Ordering::Relaxed), generates_before);
        assert_eq!(restore_memory.usage().used, 0);

        let resources = EncryptedSourceBackupResources::new(
            backup.path(),
            &operation,
            &restore_memory,
            crypto.clone(),
            [1; 16],
            [2; 16],
            KEY_ID,
            &[],
            &hook,
            config(),
        )
        .unwrap();
        let restored = restore_source_tail_backup_with_resources(
            resources,
            &receipt,
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
        assert_eq!(restored.available_after(), 12);
        assert!(restored.rewritten());
        assert_eq!(restore_memory.usage().used, 0);
        let resources = EncryptedSourceBackupResources::new(
            backup.path(),
            &operation,
            &restore_memory,
            crypto,
            [1; 16],
            [2; 16],
            KEY_ID,
            &[],
            &hook,
            config(),
        )
        .unwrap();
        assert!(
            !restore_source_tail_backup_with_resources(
                resources,
                &receipt,
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap()
            .rewritten()
        );
        assert_eq!(restore_memory.usage().used, 0);

        let reopened_memory = SharedMemoryBudget::new(128 * 1024 * 1024);
        let (reopened_store, reopened_base_governor) =
            open_store_with_base(backup.path(), provider.clone(), reopened_memory.clone());
        let reopened = EncryptedSourceControl::open(
            reopened_store.clone(),
            vec![KEY_ID.into()],
            hook.clone(),
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
        assert_eq!(*reopened.state().unwrap(), expected_state);
        assert_eq!(reopened.runtime.lock().unwrap().catalog.entries, 1);
        let source = reopened
            .package_source(Deadline::after(Duration::from_secs(30)))
            .unwrap();
        assert_eq!(
            source.next_batch(10).unwrap_err().code,
            "REPLICA_RESEED_REQUIRED"
        );
        assert_eq!(source.next_batch(12).unwrap(), Some(tail_batch));
        drop(source);

        let state = reopened.state().unwrap();
        let (_, next, _) = export_package(&reopened_store, &state, 15, 16);
        drop(state);
        reopened
            .record_published(&next, Deadline::after(Duration::from_secs(30)))
            .unwrap();
        assert_eq!(reopened.state().unwrap().exported_head, 16);
        assert_eq!(reopened.runtime.lock().unwrap().catalog.entries, 2);
        let retained_memory = SharedMemoryBudget::new(
            minimum_source_retained_backup_memory_bytes_for_entries(config(), 2).unwrap(),
        );
        let retained = reopened
            .backup_retained_view_with_resources(
                &observed_governor(&reopened_base_governor),
                &retained_memory,
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap();
        assert_eq!(
            retained.mode(),
            crate::EncryptedSourceBackupMode::RetainedInventory
        );
        assert_eq!(
            (retained.available_after(), retained.files().len()),
            (12, 10)
        );
        assert_backup_view_files(&retained);
        drop(retained);
        assert_eq!(retained_memory.usage().used, 0);
        drop(reopened);
        drop(reopened_store);
        assert_eq!(reopened_memory.usage().used, 0);

        let final_store = open_store(backup.path(), provider, reopened_memory.clone());
        let final_control = EncryptedSourceControl::open(
            final_store.clone(),
            vec![KEY_ID.into()],
            hook,
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
        assert_eq!(final_control.state().unwrap().exported_head, 16);
        assert_eq!(final_control.runtime.lock().unwrap().catalog.entries, 2);
        drop(final_control);
        drop(final_store);
        assert_eq!(reopened_memory.usage().used, 0);
    }

    mod backup_restore_tests;
    mod backup_snapshot_tests;
    mod catalog_snapshot_tests;
    mod dependency_tests;
    #[cfg(target_os = "linux")]
    mod owned_input_tests;
    mod retention_tests;

    #[test]
    fn restore_source_process_fault_child() {
        backup_restore_tests::run_restore_source_process_fault_child();
    }

    #[test]
    fn backup_anchor_process_fault_child() {
        let Some(root) = std::env::var_os(BACKUP_PROCESS_CHILD_ROOT_ENV) else {
            return;
        };
        let provider = Arc::new(Provider::default());
        let control_memory = SharedMemoryBudget::new(128 * 1024 * 1024);
        let (store, base_governor) =
            open_store_with_base(Path::new(&root), provider, control_memory);
        let control = EncryptedSourceControl::initialize(
            store,
            vec![KEY_ID.into()],
            Digest::blake3(b"hook-trust-snapshot"),
            seed(),
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
        let backup_memory =
            SharedMemoryBudget::new(minimum_source_tail_backup_memory_bytes(config()).unwrap());
        let result = control.backup_tail_view_with_resources(
            &observed_governor(&base_governor),
            &backup_memory,
            Deadline::after(Duration::from_secs(30)),
        );
        if std::env::var(crate::fault::process_fault_action_env()).as_deref() == Ok("error") {
            assert_eq!(result.unwrap_err().code, "REPLICATION_ENCRYPTED_INJECTED");
            let point = std::env::var(crate::fault::process_fault_env()).unwrap();
            let state = control.state();
            if matches!(
                point.as_str(),
                "backup_anchor_replace" | "backup_anchor_root_sync"
            ) {
                assert_eq!(state.unwrap_err().code, "RECOVERY_REQUIRED");
            } else {
                state.unwrap();
            }
            std::process::exit(85);
        }
        panic!("backup anchor fault did not interrupt the child process");
    }

    #[test]
    fn real_process_backup_anchor_faults_reopen_only_absent_or_authenticated_stable_anchor() {
        const POINTS: &[(&str, bool)] = &[
            ("backup_anchor_kms", false),
            ("backup_anchor_write", false),
            ("backup_anchor_file_sync", false),
            ("backup_anchor_replace", true),
            ("backup_anchor_root_sync", true),
        ];
        const ACTIONS: &[(&str, Option<i32>, Option<i32>)] = &[
            ("error", Some(85), None),
            ("panic", Some(101), None),
            ("term", None, Some(15)),
            ("kill", None, Some(9)),
        ];
        for (point, expects_anchor) in POINTS {
            for (action, expected_code, expected_signal) in ACTIONS {
                let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
                let output = Command::new(std::env::current_exe().unwrap())
                    .arg("--exact")
                    .arg("control::tests::backup_anchor_process_fault_child")
                    .arg("--nocapture")
                    .arg("--test-threads=1")
                    .env(BACKUP_PROCESS_CHILD_ROOT_ENV, root.path())
                    .env(crate::fault::process_fault_env(), point)
                    .env(crate::fault::process_fault_action_env(), action)
                    .output()
                    .unwrap();
                assert_eq!(
                    output.status.code(),
                    *expected_code,
                    "point={point} action={action} stderr={}",
                    String::from_utf8_lossy(&output.stderr)
                );
                assert_eq!(
                    output.status.signal(),
                    *expected_signal,
                    "point={point} action={action} stderr={}",
                    String::from_utf8_lossy(&output.stderr)
                );

                let provider = Arc::new(Provider::default());
                let control_memory = SharedMemoryBudget::new(128 * 1024 * 1024);
                let store = open_store(root.path(), provider, control_memory.clone());
                let reopened = EncryptedSourceControl::open(
                    store.clone(),
                    vec![KEY_ID.into()],
                    Digest::blake3(b"hook-trust-snapshot"),
                    Deadline::after(Duration::from_secs(30)),
                )
                .unwrap_or_else(|error| {
                    panic!("point={point} action={action} reopen failed: {error}")
                });
                assert_eq!(
                    root.path().join(BACKUP_ANCHOR_FILE).is_file(),
                    *expects_anchor,
                    "point={point} action={action}"
                );
                assert!(!root.path().join(BACKUP_ANCHOR_NEXT_FILE).exists());
                if *expects_anchor {
                    assert_seed_backup_anchor_authenticates(&reopened);
                }
                drop(reopened);
                drop(store);
                assert_eq!(
                    control_memory.usage().used,
                    0,
                    "point={point} action={action}"
                );
            }
        }
    }

    fn assert_seed_backup_anchor_authenticates(control: &EncryptedSourceControl) {
        let runtime = control.runtime.lock().unwrap();
        let source = runtime.state.0.head.clone();
        drop(runtime);
        let file = io::open_regular_read(
            &control.storage.store.root().join(BACKUP_ANCHOR_FILE),
            &control.storage.store.governor,
            control.storage.store.context,
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
        let reader = GovernedReader::with_deadline(
            file,
            control.storage.store.governor.clone(),
            control.storage.store.context,
            Deadline::after(Duration::from_secs(30)),
        );
        let opened = open_fixed_object(
            reader,
            control.storage.store.provider.as_ref(),
            &[KEY_ID],
            control.storage.store.config.max_allowed_key_ids,
            fixed_control_identity(
                control.storage.store.database_id,
                control.storage.store.security_domain,
                FixedControlRole::BackupAnchor,
            )
            .unwrap(),
            control.storage.store.config.max_backup_anchor_bytes,
            &control.storage.store.memory,
        )
        .unwrap();
        crate::control_model::EncryptedBackupAnchor::decode_canonical(
            opened.plaintext(),
            control.storage.store.database_id,
            control.storage.store.security_domain,
            &source,
            None,
            &control.storage.hook_trust_snapshot_digest,
            &backup::key_policy_digest(&[KEY_ID]).unwrap(),
            &[KEY_ID],
            control.storage.store.config,
        )
        .unwrap();
    }
}
