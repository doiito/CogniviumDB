use std::fmt;
use std::mem::size_of;
use std::path::{Path, PathBuf};
use std::sync::MutexGuard;

use cognivium_common::{Deadline, Digest, Result, SharedMemoryBudget};
use cognivium_envelope_crypto::MAX_KEY_ID_BYTES;
use cognivium_resource_governor::{
    DeviceCapacityPermit, DeviceIoGovernor, stream_io::GovernedWriter,
};

use super::{
    ControlStorage, EncryptedRetentionStateHandle, EncryptedSourceControl, PublishFailure,
    ResidentCatalog, ResidentCatalogRecord,
};
use crate::control::{MAX_ALLOWED_KEY_IDS, RETENTION_FILE, SOURCE_FILE};
use crate::control_model::{
    BackupAvailabilityMode, BackupFileBinding, EncryptedBackupAnchor, EncryptedRetentionHead,
    FixedControlRole, RetainedBackupEntry, fixed_control_identity,
};
use crate::error::{allocation, corrupt, limit};
use crate::framed_object::{
    FRAMED_OBJECT_MEMORY_HARD_BYTES, FramedObjectBinding, FramedObjectWriter,
    maximum_physical_bytes, open_fixed_object,
};
use crate::source::source_memory_upper_bound;
use crate::store::{LOCATOR_FILE, PAYLOAD_FILE, PHYSICAL_MANIFEST_FILE};
use crate::{EncryptedPackageReference, EncryptedReplicationConfig, io};

pub(crate) const BACKUP_ANCHOR_FILE: &str = "BACKUP-ANCHOR.enc";
pub(crate) const BACKUP_ANCHOR_NEXT_FILE: &str = "BACKUP-ANCHOR.next";

const KEY_POLICY_DOMAIN: &[u8] = b"cognivium-replication-key-policy-v1";
const TAIL_BACKUP_MAXIMUM_FILES: usize = 7;
const RETAINED_ENTRY_MEMORY_BYTES: usize = 2048;
const MEMORY_ENVELOPE_BYTES: usize = 4096;

/// One immutable ciphertext member pinned by an encrypted replication backup
/// view. Debug intentionally omits the path and digest.
#[derive(Clone, Eq, PartialEq)]
pub struct EncryptedSourceBackupFile {
    relative_path: String,
    source: PathBuf,
    bytes: u64,
    digest: Digest,
}

impl fmt::Debug for EncryptedSourceBackupFile {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EncryptedSourceBackupFile")
            .field("bytes", &self.bytes)
            .finish_non_exhaustive()
    }
}

impl EncryptedSourceBackupFile {
    pub(super) fn from_physical_digest(
        root: &Path,
        relative_path: String,
        bytes: u64,
        physical_digest: [u8; 32],
    ) -> Result<Self> {
        let digest = Digest::from_blake3_bytes(physical_digest);
        BackupFileBinding::new(relative_path.clone(), bytes, digest.clone())?;
        Ok(Self {
            source: root.join(&relative_path),
            relative_path,
            bytes,
            digest,
        })
    }

    pub fn relative_path(&self) -> &str {
        &self.relative_path
    }

    pub fn source(&self) -> &Path {
        &self.source
    }

    pub const fn bytes(&self) -> u64 {
        self.bytes
    }

    pub fn digest(&self) -> &Digest {
        &self.digest
    }
}

/// Tail-only backup inventory whose operation guard pins source, catalog and
/// immutable package authority until the caller drops the view.
pub struct EncryptedSourceBackupView<'a> {
    _operation: MutexGuard<'a, ()>,
    files: Vec<EncryptedSourceBackupFile>,
    available_after: u64,
    mode: BackupAvailabilityMode,
    _memory: SharedMemoryBudget,
}

impl fmt::Debug for EncryptedSourceBackupView<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EncryptedSourceBackupView")
            .field("files", &self.files.len())
            .field("available_after", &self.available_after)
            .field("mode", &self.mode)
            .finish_non_exhaustive()
    }
}

impl EncryptedSourceBackupView<'_> {
    pub fn files(&self) -> &[EncryptedSourceBackupFile] {
        &self.files
    }

    pub const fn available_after(&self) -> u64 {
        self.available_after
    }

    pub const fn mode(&self) -> BackupAvailabilityMode {
        self.mode
    }
}

/// Conservative operation preflight for source-head authentication, one tail
/// catalog/package, anchor serialization and the returned six-file inventory.
pub fn minimum_source_tail_backup_memory_bytes(
    config: EncryptedReplicationConfig,
) -> Result<usize> {
    let config = config.validate()?;
    let inventory = tail_inventory_memory_bytes(config)?;
    let retained_reference = usize::try_from(
        config
            .max_locator_bytes
            .checked_mul(3)
            .and_then(|bytes| {
                bytes.checked_add(
                    (config.max_allowed_key_ids as u64)
                        .checked_mul((size_of::<String>() + MAX_KEY_ID_BYTES) as u64)?,
                )
            })
            .ok_or_else(|| limit("encrypted replication backup reference memory overflows"))?,
    )
    .map_err(|_| limit("encrypted replication backup reference exceeds address space"))?;
    let package = source_memory_upper_bound(retained_reference, config)?
        .checked_add(inventory)
        .ok_or_else(|| limit("encrypted replication backup package memory overflows"))?;
    let source = scaled_memory(config.max_control_bytes, 3, inventory)?;
    let catalog = scaled_memory(config.max_catalog_entry_bytes, 5, inventory)?;
    let anchor = scaled_memory(config.max_backup_anchor_bytes, 3, inventory)?
        .checked_add(FRAMED_OBJECT_MEMORY_HARD_BYTES)
        .ok_or_else(|| limit("encrypted replication backup anchor memory overflows"))?;
    package
        .max(source)
        .max(catalog)
        .max(anchor)
        .checked_add(MEMORY_ENVELOPE_BYTES)
        .ok_or_else(|| limit("encrypted replication backup memory overflows"))
}

/// Conservative maximum admission for a full retained inventory at the
/// configured catalog-entry bound. Runtime calls charge only the actual
/// retained count, while Engine configuration proves the worst case fits.
pub fn minimum_source_retained_backup_memory_bytes(
    config: EncryptedReplicationConfig,
) -> Result<usize> {
    let config = config.validate()?;
    minimum_source_retained_backup_memory_bytes_for_entries(config, config.max_catalog_entries)
}

pub fn minimum_source_retained_backup_memory_bytes_for_entries(
    config: EncryptedReplicationConfig,
    entries: usize,
) -> Result<usize> {
    let config = config.validate()?;
    if entries > config.max_catalog_entries {
        return Err(limit(
            "encrypted replication retained count exceeds its limit",
        ));
    }
    minimum_source_tail_backup_memory_bytes(config)?
        .checked_add(
            entries
                .checked_mul(RETAINED_ENTRY_MEMORY_BYTES)
                .ok_or_else(|| limit("encrypted replication retained memory overflows"))?,
        )
        .ok_or_else(|| limit("encrypted replication retained memory overflows"))
}

impl EncryptedSourceControl {
    /// Publishes a fresh tail-only backup anchor and returns a lease-pinned,
    /// exact ciphertext inventory. The full operation is admitted before KMS
    /// or creation of the anchor staging file.
    pub fn backup_tail_view_with_resources(
        &self,
        operation_io: &DeviceIoGovernor,
        backup_memory: &SharedMemoryBudget,
        requested: Deadline,
    ) -> Result<EncryptedSourceBackupView<'_>> {
        let required = minimum_source_tail_backup_memory_bytes(self.storage.store.config)?;
        let memory = backup_memory.reserve(required)?.into_prepaid_budget();
        let operation = self.runtime.operation.lock().map_err(super::lock_error)?;
        let (governor, deadline) = self
            .storage
            .write_operation_with_io(operation_io, requested)?;
        let (resident_state, resident_catalog, resident_tail, resident_retention) = {
            let mut runtime = self.runtime.lock().map_err(super::lock_error)?;
            runtime.ensure_healthy()?;
            self.align_retention_locked(&mut runtime, &governor, deadline)?;
            (
                runtime.state.clone(),
                runtime.catalog.clone(),
                runtime.catalog.tail.clone(),
                runtime.retention.clone(),
            )
        };
        let mut storage = self.storage.clone();
        storage.store.governor = governor.clone();
        storage.store.memory = memory.clone();
        preflight_configured_tail_limits(
            resident_tail.is_some(),
            resident_retention.is_some(),
            storage.store.config,
        )?;
        let anchor_capacity = storage.reserve_file_capacity(
            storage.store.root(),
            storage.store.config.max_backup_anchor_bytes,
            &governor,
            deadline,
        )?;

        let loaded_state = storage.load_handle(&governor, deadline)?;
        if loaded_state.0.head != resident_state.0.head
            || loaded_state.0.source.binding != resident_state.0.source.binding
        {
            return Err(corrupt(
                "encrypted replication backup source head differs from resident authority",
            ));
        }
        let source_head = loaded_state.0.head.clone();
        let source_file = file_from_framed_binding(
            storage.store.root(),
            SOURCE_FILE,
            loaded_state.0.source.binding,
        )?;
        drop(loaded_state);
        let retention = authenticate_retention(
            &storage,
            &source_head,
            &resident_catalog,
            resident_retention.as_ref(),
            &governor,
            deadline,
        )?;

        let mut files = Vec::new();
        files
            .try_reserve_exact(TAIL_BACKUP_MAXIMUM_FILES)
            .map_err(|_| allocation("encrypted replication backup inventory allocation failed"))?;
        if files.capacity() > TAIL_BACKUP_MAXIMUM_FILES {
            return Err(allocation(
                "encrypted replication backup inventory exceeded its admission",
            ));
        }
        files.push(source_file.view.clone());
        if let Some((_, file)) = &retention {
            files.push(file.view.clone());
        }

        let (tail_model, tail_file, package_models, available_after) = match resident_tail {
            Some(resident) => {
                let authenticated =
                    authenticate_tail_catalog(&storage, &resident, &governor, deadline)?;
                let reference = authenticated.entry.reference().clone();
                let catalog_relative = storage.catalog_path(
                    authenticated.entry.source_state().revision,
                    authenticated.entry.entry_digest(),
                )?;
                let catalog_relative = relative_to_root(storage.store.root(), &catalog_relative)?;
                let catalog_file = file_from_framed_binding(
                    storage.store.root(),
                    &catalog_relative,
                    authenticated.descriptor.binding(),
                )?;
                let authenticated_entry = authenticated.entry.clone();
                drop(authenticated);
                let package_files =
                    authenticate_tail_package(&storage, &reference, &governor, deadline)?;
                let available_after = reference
                    .batch()
                    .first_commit_seq
                    .checked_sub(1)
                    .ok_or_else(|| corrupt("encrypted replication backup range underflows"))?;
                (
                    Some(authenticated_entry),
                    Some(catalog_file),
                    package_files,
                    available_after,
                )
            }
            None => {
                if source_head.state().exported_head != source_head.state().seed.base_commit_seq {
                    return Err(corrupt(
                        "encrypted replication backup source tail is absent",
                    ));
                }
                (
                    None,
                    None,
                    Vec::new(),
                    source_head.state().seed.base_commit_seq,
                )
            }
        };
        if let Some(file) = &tail_file {
            files.push(file.view.clone());
        }
        files.extend(package_models.iter().map(|file| file.view.clone()));

        let mut allowed_slots = [""; MAX_ALLOWED_KEY_IDS];
        let allowed = storage.fill_allowed(&mut allowed_slots)?;
        let key_policy_digest = key_policy_digest(allowed)?;
        let anchor = EncryptedBackupAnchor::new(
            storage.store.database_id,
            storage.store.security_domain,
            storage.hook_trust_snapshot_digest.clone(),
            key_policy_digest.clone(),
            &source_head,
            source_file.model,
            retention
                .as_ref()
                .map(|(head, file)| (head, file.model.clone())),
            tail_model
                .as_ref()
                .zip(tail_file.as_ref())
                .map(|(entry, file)| (entry, file.model.clone())),
            BackupAvailabilityMode::TailOnly,
            package_models
                .iter()
                .map(|file| file.model.clone())
                .collect(),
            allowed,
            storage.store.config,
        )?;
        preflight_view_limits(&files, storage.store.config)?;
        let anchor_binding = match publish_anchor(
            &storage,
            &anchor,
            &memory,
            anchor_capacity,
            &governor,
            deadline,
        ) {
            Ok(binding) => binding,
            Err(failure) => {
                if failure.uncertain {
                    let mut runtime = self.runtime.lock().map_err(super::lock_error)?;
                    runtime.recovery_required = true;
                }
                return Err(failure.error);
            }
        };
        authenticate_published_anchor(
            &storage,
            &anchor,
            &source_head,
            retention.as_ref().map(|(head, _)| head),
            &key_policy_digest,
            anchor_binding,
            &memory,
            &governor,
            deadline,
        )?;
        files.push(
            file_from_framed_binding(storage.store.root(), BACKUP_ANCHOR_FILE, anchor_binding)?
                .view,
        );
        files.sort_by(|left, right| left.relative_path.cmp(&right.relative_path));
        validate_view(&files, storage.store.config)?;
        Ok(EncryptedSourceBackupView {
            _operation: operation,
            files,
            available_after,
            mode: BackupAvailabilityMode::TailOnly,
            _memory: memory,
        })
    }

    /// Publishes a format-2 anchor covering every catalog/package retained by
    /// the current source. The operation fails as a whole if the exact
    /// inventory cannot fit its configured resource bounds.
    pub fn backup_retained_view_with_resources(
        &self,
        operation_io: &DeviceIoGovernor,
        backup_memory: &SharedMemoryBudget,
        requested: Deadline,
    ) -> Result<EncryptedSourceBackupView<'_>> {
        let operation = self.runtime.operation.lock().map_err(super::lock_error)?;
        let (retained_entries, has_retention) = {
            let runtime = self.runtime.lock().map_err(super::lock_error)?;
            runtime.ensure_healthy()?;
            (runtime.catalog.entries, runtime.retention.is_some())
        };
        let required = minimum_source_retained_backup_memory_bytes_for_entries(
            self.storage.store.config,
            retained_entries,
        )?;
        let memory = backup_memory.reserve(required)?.into_prepaid_budget();
        preflight_configured_retained_limits(
            retained_entries,
            has_retention,
            self.storage.store.config,
        )?;
        let (governor, deadline) = self
            .storage
            .write_operation_with_io(operation_io, requested)?;
        let (resident_state, resident_catalog, resident_retention) = {
            let mut runtime = self.runtime.lock().map_err(super::lock_error)?;
            runtime.ensure_healthy()?;
            self.align_retention_locked(&mut runtime, &governor, deadline)?;
            (
                runtime.state.clone(),
                runtime.catalog.clone(),
                runtime.retention.clone(),
            )
        };
        let records = collect_catalog_records(&resident_catalog)?;
        let mut storage = self.storage.clone();
        storage.store.governor = governor.clone();
        storage.store.memory = memory.clone();
        let anchor_capacity = storage.reserve_file_capacity(
            storage.store.root(),
            storage.store.config.max_backup_anchor_bytes,
            &governor,
            deadline,
        )?;
        let loaded_state = storage.load_handle(&governor, deadline)?;
        if loaded_state.0.head != resident_state.0.head
            || loaded_state.0.source.binding != resident_state.0.source.binding
        {
            return Err(corrupt(
                "encrypted replication backup source head differs from resident authority",
            ));
        }
        let source_head = loaded_state.0.head.clone();
        let source_file = file_from_framed_binding(
            storage.store.root(),
            SOURCE_FILE,
            loaded_state.0.source.binding,
        )?;
        drop(loaded_state);
        let retention = authenticate_retention(
            &storage,
            &source_head,
            &resident_catalog,
            resident_retention.as_ref(),
            &governor,
            deadline,
        )?;
        if usize::try_from(source_head.catalog_entries())
            .map_err(|_| limit("encrypted replication retained count exceeds address space"))?
            != records.len()
        {
            return Err(corrupt(
                "encrypted replication resident catalog count differs from source head",
            ));
        }
        let total_files = records
            .len()
            .checked_mul(4)
            .and_then(|count| count.checked_add(2 + usize::from(retention.is_some())))
            .ok_or_else(|| limit("encrypted replication retained file count overflows"))?;
        let mut files = Vec::new();
        files
            .try_reserve_exact(total_files)
            .map_err(|_| allocation("encrypted replication retained view allocation failed"))?;
        if files.capacity() > total_files {
            return Err(allocation(
                "encrypted replication retained view exceeded its admission",
            ));
        }
        files.push(source_file.view.clone());
        if let Some((_, file)) = &retention {
            files.push(file.view.clone());
        }
        let mut inventory = Vec::new();
        inventory.try_reserve_exact(records.len()).map_err(|_| {
            allocation("encrypted replication retained inventory allocation failed")
        })?;
        if inventory.capacity() > records.len() {
            return Err(allocation(
                "encrypted replication retained inventory exceeded its admission",
            ));
        }
        let mut allowed_slots = [""; MAX_ALLOWED_KEY_IDS];
        let allowed = storage.fill_allowed(&mut allowed_slots)?;
        for resident in records {
            let authenticated =
                authenticate_tail_catalog(&storage, &resident, &governor, deadline)?;
            let reference = authenticated.entry.reference().clone();
            let catalog_path = storage.catalog_path(
                authenticated.entry.source_state().revision,
                authenticated.entry.entry_digest(),
            )?;
            let catalog_relative = relative_to_root(storage.store.root(), &catalog_path)?;
            let catalog_file = file_from_framed_binding(
                storage.store.root(),
                catalog_relative,
                authenticated.descriptor.binding(),
            )?;
            let package_files =
                authenticate_tail_package(&storage, &reference, &governor, deadline)?;
            let retained = RetainedBackupEntry::new(
                catalog_file.model.clone(),
                reference,
                package_files
                    .iter()
                    .map(|file| file.model.clone())
                    .collect(),
                storage.store.database_id,
                storage.store.security_domain,
                allowed,
                storage.store.config,
            )?;
            files.push(catalog_file.view);
            files.extend(package_files.into_iter().map(|file| file.view));
            inventory.push(retained);
        }
        let key_policy_digest = key_policy_digest(allowed)?;
        let anchor = EncryptedBackupAnchor::new_retained(
            storage.store.database_id,
            storage.store.security_domain,
            storage.hook_trust_snapshot_digest.clone(),
            key_policy_digest.clone(),
            &source_head,
            source_file.model,
            retention
                .as_ref()
                .map(|(head, file)| (head, file.model.clone())),
            inventory,
            allowed,
            storage.store.config,
        )?;
        preflight_view_limits(&files, storage.store.config)?;
        let anchor_binding = match publish_anchor(
            &storage,
            &anchor,
            &memory,
            anchor_capacity,
            &governor,
            deadline,
        ) {
            Ok(binding) => binding,
            Err(failure) => {
                if failure.uncertain {
                    let mut runtime = self.runtime.lock().map_err(super::lock_error)?;
                    runtime.recovery_required = true;
                }
                return Err(failure.error);
            }
        };
        authenticate_published_anchor(
            &storage,
            &anchor,
            &source_head,
            retention.as_ref().map(|(head, _)| head),
            &key_policy_digest,
            anchor_binding,
            &memory,
            &governor,
            deadline,
        )?;
        files.push(
            file_from_framed_binding(storage.store.root(), BACKUP_ANCHOR_FILE, anchor_binding)?
                .view,
        );
        files.sort_by(|left, right| left.relative_path.cmp(&right.relative_path));
        validate_view(&files, storage.store.config)?;
        Ok(EncryptedSourceBackupView {
            _operation: operation,
            files,
            available_after: source_head.retained_through(),
            mode: BackupAvailabilityMode::RetainedInventory,
            _memory: memory,
        })
    }
}

fn collect_catalog_records(
    catalog: &ResidentCatalog,
) -> Result<Vec<std::sync::Arc<ResidentCatalogRecord>>> {
    let mut records = Vec::new();
    records
        .try_reserve_exact(catalog.entries)
        .map_err(|_| allocation("encrypted replication retained catalog allocation failed"))?;
    if records.capacity() > catalog.entries {
        return Err(allocation(
            "encrypted replication retained catalog exceeded its admission",
        ));
    }
    let mut next = catalog.tail.clone();
    for _ in 0..catalog.entries {
        let current = next.take().ok_or_else(|| {
            corrupt("encrypted replication resident catalog ended before its declared count")
        })?;
        next = current.previous.clone();
        records.push(current);
    }
    if next.is_some() {
        return Err(corrupt(
            "encrypted replication resident catalog exceeds its declared count",
        ));
    }
    records.reverse();
    Ok(records)
}

fn authenticate_retention(
    storage: &ControlStorage,
    source: &crate::control_model::EncryptedSourceHead,
    catalog: &ResidentCatalog,
    resident: Option<&EncryptedRetentionStateHandle>,
    governor: &DeviceIoGovernor,
    deadline: Deadline,
) -> Result<Option<(EncryptedRetentionHead, BackupMember)>> {
    let loaded = storage.load_retention(source, catalog, governor, deadline)?;
    match (resident, loaded) {
        (Some(expected), Some(observed)) => {
            if observed.head() != expected.head() || observed.binding() != expected.binding() {
                return Err(corrupt(
                    "encrypted replication backup retention differs from resident authority",
                ));
            }
            let file =
                file_from_framed_binding(storage.store.root(), RETENTION_FILE, observed.binding())?;
            Ok(Some((observed.head().clone(), file)))
        }
        (None, None) => Ok(None),
        _ => Err(corrupt(
            "encrypted replication backup retention presence differs from resident authority",
        )),
    }
}

#[derive(Clone)]
pub(super) struct BackupMember {
    pub(super) model: BackupFileBinding,
    pub(super) view: EncryptedSourceBackupFile,
}

fn authenticate_tail_catalog(
    storage: &ControlStorage,
    resident: &ResidentCatalogRecord,
    governor: &DeviceIoGovernor,
    deadline: Deadline,
) -> Result<ResidentCatalogRecord> {
    let authenticated = storage.read_catalog_record(
        resident.descriptor.clone(),
        resident.entry.entry_digest(),
        resident.entry.chain_digest(),
        governor,
        &storage.store.memory,
        deadline,
    )?;
    if authenticated.entry != resident.entry || authenticated.descriptor != resident.descriptor {
        return Err(corrupt(
            "encrypted replication backup catalog differs from resident authority",
        ));
    }
    Ok(authenticated)
}

pub(super) fn authenticate_tail_package(
    storage: &ControlStorage,
    reference: &EncryptedPackageReference,
    governor: &DeviceIoGovernor,
    deadline: Deadline,
) -> Result<Vec<BackupMember>> {
    let mut store = storage.store.clone();
    store.governor = governor.clone();
    let source = crate::source::EncryptedPackageSource::new_from_reference(
        store,
        reference,
        &storage.allowed_key_ids,
        deadline,
    )?;
    let authenticated = source.authenticate_reference_files(0)?;
    drop(source);
    let directory = format!("packages/{}", reference.directory_name());
    let bindings = [
        (
            format!("{directory}/{LOCATOR_FILE}"),
            authenticated.locator_bytes,
            authenticated.locator_digest,
        ),
        (
            format!("{directory}/{PHYSICAL_MANIFEST_FILE}"),
            authenticated.physical_manifest.physical_bytes,
            authenticated.physical_manifest.physical_digest,
        ),
        (
            format!("{directory}/{PAYLOAD_FILE}"),
            authenticated.payload.physical_bytes,
            authenticated.payload.physical_digest,
        ),
    ];
    bindings
        .into_iter()
        .map(|(relative, bytes, digest)| {
            file_from_digest(storage.store.root(), relative, bytes, digest)
        })
        .collect()
}

fn publish_anchor(
    storage: &ControlStorage,
    anchor: &EncryptedBackupAnchor,
    memory: &SharedMemoryBudget,
    _capacity: DeviceCapacityPermit,
    governor: &DeviceIoGovernor,
    deadline: Deadline,
) -> std::result::Result<FramedObjectBinding, PublishFailure> {
    let temporary = storage.store.root().join(BACKUP_ANCHOR_NEXT_FILE);
    let target = storage.store.root().join(BACKUP_ANCHOR_FILE);
    io::remove_private_regular(&temporary, governor, storage.store.context, deadline)
        .map_err(PublishFailure::stable)?;
    let anchor_memory =
        anchor_memory_bytes(storage.store.config).map_err(PublishFailure::stable)?;
    let _scratch = memory
        .reserve(anchor_memory)
        .map_err(PublishFailure::stable)?;
    let bytes = anchor
        .canonical_bytes(storage.store.config)
        .map_err(PublishFailure::stable)?;
    let result = (|| {
        let file =
            io::create_new_read_write_file(&temporary, governor, storage.store.context, deadline)?;
        let governed =
            GovernedWriter::with_deadline(file, governor.clone(), storage.store.context, deadline);
        let mut writer = FramedObjectWriter::new(
            governed,
            storage.store.provider.as_ref(),
            &storage.store.active_key_id,
            fixed_control_identity(
                storage.store.database_id,
                storage.store.security_domain,
                FixedControlRole::BackupAnchor,
            )?,
            storage.store.config.max_backup_anchor_bytes,
            memory,
        )?;
        crate::fault::process_fault("backup_anchor_kms")?;
        writer.write(&bytes)?;
        crate::fault::process_fault("backup_anchor_write")?;
        let (_, binding) = writer.finish(|file| {
            io::sync_file(file.as_inner(), governor, storage.store.context, deadline)?;
            crate::fault::process_fault("backup_anchor_file_sync")
        })?;
        if binding.logical_bytes != bytes.len() as u64
            || binding.logical_digest != *blake3::hash(&bytes).as_bytes()
        {
            return Err(corrupt(
                "encrypted replication backup anchor binding is inconsistent",
            ));
        }
        Ok(binding)
    })();
    let binding = match result {
        Ok(binding) => binding,
        Err(error) => {
            let _ =
                io::remove_private_regular(&temporary, governor, storage.store.context, deadline);
            return Err(PublishFailure::stable(error));
        }
    };
    if let Err(error) = io::rename_replace(
        &temporary,
        &target,
        governor,
        storage.store.context,
        deadline,
    ) {
        let _ = io::remove_private_regular(&temporary, governor, storage.store.context, deadline);
        return Err(PublishFailure::stable(error));
    }
    crate::fault::process_fault("backup_anchor_replace").map_err(PublishFailure::uncertain)?;
    io::sync_directory(
        storage.store.root(),
        governor,
        storage.store.context,
        deadline,
    )
    .map_err(PublishFailure::uncertain)?;
    crate::fault::process_fault("backup_anchor_root_sync").map_err(PublishFailure::uncertain)?;
    Ok(binding)
}

#[expect(
    clippy::too_many_arguments,
    reason = "every trusted anchor input stays explicit during readback"
)]
fn authenticate_published_anchor(
    storage: &ControlStorage,
    expected: &EncryptedBackupAnchor,
    source: &crate::control_model::EncryptedSourceHead,
    retention: Option<&EncryptedRetentionHead>,
    key_policy_digest: &Digest,
    expected_binding: FramedObjectBinding,
    memory: &SharedMemoryBudget,
    governor: &DeviceIoGovernor,
    deadline: Deadline,
) -> Result<()> {
    let file = io::open_regular_read(
        &storage.store.root().join(BACKUP_ANCHOR_FILE),
        governor,
        storage.store.context,
        deadline,
    )?;
    let governed = cognivium_resource_governor::stream_io::GovernedReader::with_deadline(
        file,
        governor.clone(),
        storage.store.context,
        deadline,
    );
    let mut allowed_slots = [""; MAX_ALLOWED_KEY_IDS];
    let allowed = storage.fill_allowed(&mut allowed_slots)?;
    let opened = open_fixed_object(
        governed,
        storage.store.provider.as_ref(),
        allowed,
        storage.store.config.max_allowed_key_ids,
        fixed_control_identity(
            storage.store.database_id,
            storage.store.security_domain,
            FixedControlRole::BackupAnchor,
        )?,
        storage.store.config.max_backup_anchor_bytes,
        memory,
    )?;
    if opened.binding() != expected_binding {
        return Err(corrupt(
            "encrypted replication backup anchor changed after publication",
        ));
    }
    let decoded = EncryptedBackupAnchor::decode_canonical(
        opened.plaintext(),
        storage.store.database_id,
        storage.store.security_domain,
        source,
        retention,
        &storage.hook_trust_snapshot_digest,
        key_policy_digest,
        allowed,
        storage.store.config,
    )?;
    if &decoded != expected {
        return Err(corrupt(
            "encrypted replication backup anchor readback differs",
        ));
    }
    Ok(())
}

pub(super) fn file_from_framed_binding(
    root: &Path,
    relative: impl Into<String>,
    binding: FramedObjectBinding,
) -> Result<BackupMember> {
    file_from_digest(
        root,
        relative,
        binding.physical_bytes,
        binding.physical_digest,
    )
}

fn file_from_digest(
    root: &Path,
    relative: impl Into<String>,
    bytes: u64,
    digest: [u8; 32],
) -> Result<BackupMember> {
    let relative = relative.into();
    let digest = Digest::from_blake3_bytes(digest);
    let model = BackupFileBinding::new(relative.clone(), bytes, digest.clone())?;
    Ok(BackupMember {
        view: EncryptedSourceBackupFile {
            source: root.join(&relative),
            relative_path: relative,
            bytes,
            digest,
        },
        model,
    })
}

fn relative_to_root(root: &Path, path: &Path) -> Result<String> {
    path.strip_prefix(root)
        .ok()
        .and_then(Path::to_str)
        .map(str::to_owned)
        .ok_or_else(|| corrupt("encrypted replication backup path is outside its owner root"))
}

pub(super) fn key_policy_digest(allowed: &[&str]) -> Result<Digest> {
    if allowed.is_empty() {
        return Err(corrupt("encrypted replication backup key policy is empty"));
    }
    let mut hasher = blake3::Hasher::new();
    hasher.update(KEY_POLICY_DOMAIN);
    hasher.update(&(allowed.len() as u64).to_be_bytes());
    for key in allowed {
        hasher.update(&(key.len() as u64).to_be_bytes());
        hasher.update(key.as_bytes());
    }
    Ok(Digest::from_blake3_bytes(*hasher.finalize().as_bytes()))
}

pub(super) fn preflight_view_limits(
    files: &[EncryptedSourceBackupFile],
    config: EncryptedReplicationConfig,
) -> Result<()> {
    let with_anchor = files
        .len()
        .checked_add(1)
        .ok_or_else(|| limit("encrypted replication backup file count overflows"))?;
    if with_anchor > config.max_backup_files {
        return Err(limit(
            "encrypted replication backup file count exceeds its limit",
        ));
    }
    let member_bytes = files.iter().try_fold(0_u64, |total, file| {
        total
            .checked_add(file.bytes)
            .ok_or_else(|| limit("encrypted replication backup bytes overflow"))
    })?;
    let maximum_anchor = maximum_physical_bytes(config.max_backup_anchor_bytes)?;
    if member_bytes
        .checked_add(maximum_anchor)
        .is_none_or(|total| total > config.max_backup_bytes)
    {
        return Err(limit(
            "encrypted replication backup bytes exceed their limit",
        ));
    }
    Ok(())
}

pub(super) fn preflight_configured_tail_limits(
    has_tail: bool,
    has_retention: bool,
    config: EncryptedReplicationConfig,
) -> Result<()> {
    let file_count = if has_tail { 6 } else { 2 } + usize::from(has_retention);
    if file_count > config.max_backup_files {
        return Err(limit(
            "encrypted replication backup file count exceeds its limit",
        ));
    }
    let mut maximum_bytes = maximum_physical_bytes(config.max_control_bytes)?
        .checked_add(maximum_physical_bytes(config.max_backup_anchor_bytes)?)
        .ok_or_else(|| limit("encrypted replication backup bytes overflow"))?;
    if has_retention {
        maximum_bytes = maximum_bytes
            .checked_add(maximum_physical_bytes(config.max_control_bytes)?)
            .ok_or_else(|| limit("encrypted replication backup bytes overflow"))?;
    }
    if has_tail {
        let catalog = maximum_physical_bytes(config.max_catalog_entry_bytes)?;
        let manifest = maximum_physical_bytes(config.max_physical_manifest_bytes)?;
        let payload = maximum_physical_bytes(config.max_payload_bytes)?;
        maximum_bytes = maximum_bytes
            .checked_add(catalog)
            .and_then(|bytes| bytes.checked_add(config.max_locator_bytes))
            .and_then(|bytes| bytes.checked_add(manifest))
            .and_then(|bytes| bytes.checked_add(payload))
            .ok_or_else(|| limit("encrypted replication backup bytes overflow"))?;
    }
    if maximum_bytes > config.max_backup_bytes {
        return Err(limit(
            "encrypted replication backup bytes exceed their limit",
        ));
    }
    Ok(())
}

pub(super) fn preflight_configured_retained_limits(
    entries: usize,
    has_retention: bool,
    config: EncryptedReplicationConfig,
) -> Result<()> {
    let file_count = entries
        .checked_mul(4)
        .and_then(|count| count.checked_add(2 + usize::from(has_retention)))
        .ok_or_else(|| limit("encrypted replication retained file count overflows"))?;
    if file_count > config.max_backup_files {
        return Err(limit(
            "encrypted replication retained file count exceeds its limit",
        ));
    }
    let control = maximum_physical_bytes(config.max_control_bytes)?;
    let fixed = control
        .checked_add(maximum_physical_bytes(config.max_backup_anchor_bytes)?)
        .and_then(|bytes| bytes.checked_add(if has_retention { control } else { 0 }))
        .ok_or_else(|| limit("encrypted replication backup bytes overflow"))?;
    if fixed > config.max_backup_bytes {
        return Err(limit(
            "encrypted replication backup bytes exceed their limit",
        ));
    }
    Ok(())
}

fn validate_view(
    files: &[EncryptedSourceBackupFile],
    config: EncryptedReplicationConfig,
) -> Result<()> {
    if files.is_empty() || files.len() > config.max_backup_files {
        return Err(limit(
            "encrypted replication backup file count exceeds its limit",
        ));
    }
    let mut total = 0_u64;
    for (index, file) in files.iter().enumerate() {
        BackupFileBinding::new(file.relative_path.clone(), file.bytes, file.digest.clone())?;
        if !file.source.is_absolute()
            || files[..index]
                .iter()
                .any(|earlier| paths_conflict(&earlier.relative_path, &file.relative_path))
        {
            return Err(corrupt(
                "encrypted replication backup view contains conflicting members",
            ));
        }
        total = total
            .checked_add(file.bytes)
            .ok_or_else(|| limit("encrypted replication backup bytes overflow"))?;
    }
    if total > config.max_backup_bytes {
        return Err(limit(
            "encrypted replication backup bytes exceed their limit",
        ));
    }
    Ok(())
}

fn paths_conflict(left: &str, right: &str) -> bool {
    left == right
        || right
            .strip_prefix(left)
            .is_some_and(|suffix| suffix.starts_with('/'))
        || left
            .strip_prefix(right)
            .is_some_and(|suffix| suffix.starts_with('/'))
}

fn tail_inventory_memory_bytes(config: EncryptedReplicationConfig) -> Result<usize> {
    let each = size_of::<EncryptedSourceBackupFile>()
        .checked_add(size_of::<BackupFileBinding>())
        .and_then(|bytes| bytes.checked_add(2 * config.max_path_bytes))
        .ok_or_else(|| limit("encrypted replication backup inventory memory overflows"))?;
    each.checked_mul(TAIL_BACKUP_MAXIMUM_FILES)
        .and_then(|bytes| bytes.checked_mul(3))
        .ok_or_else(|| limit("encrypted replication backup inventory memory overflows"))
}

fn scaled_memory(maximum: u64, scale: usize, inventory: usize) -> Result<usize> {
    usize::try_from(maximum)
        .map_err(|_| limit("encrypted replication backup memory exceeds address space"))?
        .checked_mul(scale)
        .and_then(|bytes| bytes.checked_add(FRAMED_OBJECT_MEMORY_HARD_BYTES))
        .and_then(|bytes| bytes.checked_add(inventory))
        .ok_or_else(|| limit("encrypted replication backup memory overflows"))
}

pub(super) fn anchor_memory_bytes(config: EncryptedReplicationConfig) -> Result<usize> {
    usize::try_from(config.max_backup_anchor_bytes)
        .map_err(|_| limit("encrypted replication backup anchor exceeds address space"))?
        .checked_mul(3)
        .and_then(|bytes| bytes.checked_add(MEMORY_ENVELOPE_BYTES))
        .ok_or_else(|| limit("encrypted replication backup anchor memory overflows"))
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use cognivium_common::Digest;

    use super::{
        EncryptedSourceBackupFile, key_policy_digest, paths_conflict, preflight_view_limits,
    };
    use crate::{EncryptedReplicationConfig, maximum_physical_bytes};

    #[test]
    fn key_policy_digest_is_order_sensitive_and_domain_separated() {
        let active_first = key_policy_digest(&["active", "historical"]).unwrap();
        let historical_first = key_policy_digest(&["historical", "active"]).unwrap();
        assert_ne!(active_first, historical_first);
        assert_ne!(
            active_first,
            cognivium_common::Digest::blake3(b"activehistorical")
        );
    }

    #[test]
    fn backup_member_paths_reject_duplicates_and_ancestor_conflicts() {
        assert!(paths_conflict("packages/p-1", "packages/p-1"));
        assert!(paths_conflict("packages/p-1", "packages/p-1/PAYLOAD.enc"));
        assert!(paths_conflict("packages/p-1/PAYLOAD.enc", "packages/p-1"));
        assert!(!paths_conflict(
            "packages/p-1/PAYLOAD.enc",
            "packages/p-10/PAYLOAD.enc"
        ));
        assert!(!paths_conflict("SOURCE.head.enc", "BACKUP-ANCHOR.enc"));
    }

    #[test]
    fn backup_view_file_and_byte_limits_have_exact_boundaries() {
        let files = (0..4)
            .map(|index| EncryptedSourceBackupFile {
                relative_path: format!("member-{index}.enc"),
                source: PathBuf::from(format!("/backup/member-{index}.enc")),
                bytes: index + 1,
                digest: Digest::blake3(&[index as u8]),
            })
            .collect::<Vec<_>>();
        let maximum_anchor =
            maximum_physical_bytes(EncryptedReplicationConfig::default().max_backup_anchor_bytes)
                .unwrap();
        let exact_bytes = files
            .iter()
            .map(|file| file.bytes)
            .sum::<u64>()
            .checked_add(maximum_anchor)
            .unwrap();
        let exact = EncryptedReplicationConfig {
            max_backup_files: files.len() + 1,
            max_backup_bytes: exact_bytes,
            ..EncryptedReplicationConfig::default()
        };
        preflight_view_limits(&files, exact).unwrap();

        let byte_short = EncryptedReplicationConfig {
            max_backup_bytes: exact_bytes - 1,
            ..exact
        };
        assert_eq!(
            preflight_view_limits(&files, byte_short).unwrap_err().code,
            "REPLICATION_ENCRYPTED_LIMIT"
        );
        let file_short = EncryptedReplicationConfig {
            max_backup_files: files.len(),
            ..exact
        };
        assert_eq!(
            preflight_view_limits(&files, file_short).unwrap_err().code,
            "REPLICATION_ENCRYPTED_LIMIT"
        );
    }
}
