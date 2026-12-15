//! Read-only tail-backup authentication and private-staging source re-root.

use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use cognivium_common::{Deadline, Digest, Result, SharedMemoryBudget, StableError};
use cognivium_envelope_crypto::{KeyProvider, ObjectKind};
use cognivium_resource_governor::{
    DeviceCapacityPermit, DeviceIoGovernor, IoContext,
    stream_io::{GovernedReader, GovernedWriter},
};

use super::backup::{
    BACKUP_ANCHOR_FILE, EncryptedSourceBackupFile, key_policy_digest,
    minimum_source_retained_backup_memory_bytes_for_entries,
    minimum_source_tail_backup_memory_bytes,
};
use super::{
    CATALOG_DIRECTORY, MAX_ALLOWED_KEY_IDS, NEXT_FILE, RETENTION_FILE, RETENTION_NEXT_FILE,
    SOURCE_FILE,
};
use crate::control_model::{
    AuthenticatedCatalogEntry, BackupAvailabilityMode, BackupFileBinding, ControlObjectDescriptor,
    EncryptedBackupAnchor, EncryptedRetentionHead, EncryptedSourceHead, FixedControlRole,
    RetainedBackupEntry, fixed_control_identity,
};
use crate::error::{allocation, corrupt, limit};
use crate::framed_object::{
    FramedObjectBinding, FramedObjectReader, FramedObjectWriter, maximum_physical_bytes,
    open_fixed_object,
};
use crate::model::validate_allowed_key_policy;
use crate::source::EncryptedPackageSource;
use crate::store::{
    LOCATOR_FILE, PACKAGES_DIRECTORY, PAYLOAD_FILE, PHYSICAL_MANIFEST_FILE, PRIVATE_MEMBERS,
};
use crate::{EncryptedReplicationConfig, io};

const RESTORE_MEMORY_ENVELOPE_BYTES: usize = 4096;

/// Trusted capabilities for authenticating or importing one encrypted source
/// backup. The root must be a stable published target or private restore
/// staging owned by the caller for the full call.
pub struct EncryptedSourceBackupResources<'a> {
    root: &'a Path,
    operation_io: &'a DeviceIoGovernor,
    memory: &'a SharedMemoryBudget,
    provider: Arc<dyn KeyProvider>,
    database_id: [u8; 16],
    security_domain: [u8; 16],
    active_key_id: &'a str,
    historical_key_ids: &'a [String],
    hook_trust_snapshot_digest: &'a Digest,
    config: EncryptedReplicationConfig,
}

impl fmt::Debug for EncryptedSourceBackupResources<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EncryptedSourceBackupResources")
            .field("historical_keys", &self.historical_key_ids.len())
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl<'a> EncryptedSourceBackupResources<'a> {
    #[allow(
        clippy::too_many_arguments,
        reason = "trusted path, identity, key policy and resource capabilities stay explicit"
    )]
    pub fn new(
        root: &'a Path,
        operation_io: &'a DeviceIoGovernor,
        memory: &'a SharedMemoryBudget,
        provider: Arc<dyn KeyProvider>,
        database_id: [u8; 16],
        security_domain: [u8; 16],
        active_key_id: &'a str,
        historical_key_ids: &'a [String],
        hook_trust_snapshot_digest: &'a Digest,
        config: EncryptedReplicationConfig,
    ) -> Result<Self> {
        let config = config.validate()?;
        if !root.is_absolute()
            || root.parent().is_none()
            || root.as_os_str().as_encoded_bytes().len() > config.max_path_bytes
            || database_id == [0; 16]
            || security_domain == [0; 16]
        {
            return Err(corrupt(
                "encrypted replication backup trusted context is invalid",
            ));
        }
        let key_count = historical_key_ids
            .len()
            .checked_add(1)
            .ok_or_else(|| limit("encrypted replication backup key count overflows"))?;
        if key_count > MAX_ALLOWED_KEY_IDS || key_count > config.max_allowed_key_ids {
            return Err(corrupt(
                "encrypted replication backup key policy is invalid",
            ));
        }
        let mut slots = [""; MAX_ALLOWED_KEY_IDS];
        slots[0] = active_key_id;
        for (slot, key) in slots[1..].iter_mut().zip(historical_key_ids) {
            *slot = key;
        }
        validate_allowed_key_policy(&slots[..key_count], config)?;
        Ok(Self {
            root,
            operation_io,
            memory,
            provider,
            database_id,
            security_domain,
            active_key_id,
            historical_key_ids,
            hook_trust_snapshot_digest,
            config,
        })
    }

    fn allowed_key_ids(&self) -> Result<Vec<String>> {
        let count = self
            .historical_key_ids
            .len()
            .checked_add(1)
            .ok_or_else(|| limit("encrypted replication backup key count overflows"))?;
        let mut keys = Vec::new();
        keys.try_reserve_exact(count)
            .map_err(|_| allocation("encrypted replication backup key allocation failed"))?;
        if keys.capacity() > count {
            return Err(allocation(
                "encrypted replication backup key allocation exceeded its admission",
            ));
        }
        keys.push(self.active_key_id.to_owned());
        keys.extend(self.historical_key_ids.iter().cloned());
        Ok(keys)
    }
}

/// Authenticated identity of one original published tail backup. Debug omits
/// all paths and digests.
#[derive(Clone)]
pub struct EncryptedSourceBackupReceipt {
    files: Vec<EncryptedSourceBackupFile>,
    available_after: u64,
    mode: BackupAvailabilityMode,
    source_state_digest: Digest,
    anchor_body_digest: Digest,
    anchor_file_digest: Digest,
    anchor_file_bytes: u64,
    source_head_digest: Digest,
    source_file_digest: Digest,
    original_retention: Option<EncryptedRetentionHead>,
}

impl fmt::Debug for EncryptedSourceBackupReceipt {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EncryptedSourceBackupReceipt")
            .field("files", &self.files.len())
            .field("available_after", &self.available_after)
            .field("mode", &self.mode)
            .finish_non_exhaustive()
    }
}

impl EncryptedSourceBackupReceipt {
    pub fn files(&self) -> &[EncryptedSourceBackupFile] {
        &self.files
    }

    pub const fn available_after(&self) -> u64 {
        self.available_after
    }

    pub const fn mode(&self) -> BackupAvailabilityMode {
        self.mode
    }

    pub fn same_authority(&self, other: &Self) -> bool {
        self.mode == other.mode
            && self.available_after == other.available_after
            && self.source_state_digest == other.source_state_digest
            && self.anchor_body_digest == other.anchor_body_digest
            && self.anchor_file_digest == other.anchor_file_digest
            && self.anchor_file_bytes == other.anchor_file_bytes
            && self.source_head_digest == other.source_head_digest
            && self.source_file_digest == other.source_file_digest
            && self.original_retention == other.original_retention
            && self.files.len() == other.files.len()
            && self.files.iter().zip(&other.files).all(|(left, right)| {
                left.relative_path() == right.relative_path()
                    && left.bytes() == right.bytes()
                    && left.digest() == right.digest()
            })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EncryptedSourceRestoreReceipt {
    available_after: u64,
    rewritten: bool,
}

impl EncryptedSourceRestoreReceipt {
    pub const fn available_after(self) -> u64 {
        self.available_after
    }

    pub const fn rewritten(self) -> bool {
        self.rewritten
    }
}

struct VerifiedBackup {
    receipt: EncryptedSourceBackupReceipt,
    source: EncryptedSourceHead,
    source_file: BackupFileBinding,
    tail: Option<VerifiedCatalog>,
    anchor: EncryptedBackupAnchor,
}

#[derive(Clone)]
struct VerifiedCatalog {
    entry: AuthenticatedCatalogEntry,
    descriptor: ControlObjectDescriptor,
}

pub fn minimum_source_tail_restore_memory_bytes(
    config: EncryptedReplicationConfig,
) -> Result<usize> {
    minimum_source_tail_backup_memory_bytes(config)?
        .checked_add(RESTORE_MEMORY_ENVELOPE_BYTES)
        .ok_or_else(|| limit("encrypted replication restore memory overflows"))
}

/// Authenticate a published tail backup without creating a lock, directory,
/// temporary file or any other namespace mutation.
pub fn verify_source_tail_backup_with_resources(
    resources: EncryptedSourceBackupResources<'_>,
    requested: Deadline,
) -> Result<EncryptedSourceBackupReceipt> {
    let memory = resources
        .memory
        .reserve(minimum_source_tail_restore_memory_bytes(resources.config)?)?
        .into_prepaid_budget();
    let deadline = resources.operation_io.operation_deadline(requested)?;
    let governor = resources.operation_io.capture_required_operation()?;
    verify_original_backup(&resources, &governor, &memory, deadline, false)
        .map(|verified| verified.receipt)
}

/// Read-only verification of a private staging/installed source after the
/// tail catalog has been re-rooted. Seed-only backups remain byte-identical
/// and are accepted through the original verifier path.
pub fn verify_restored_source_tail_backup_with_resources(
    resources: EncryptedSourceBackupResources<'_>,
    expected: &EncryptedSourceBackupReceipt,
    requested: Deadline,
) -> Result<EncryptedSourceRestoreReceipt> {
    let memory = resources
        .memory
        .reserve(minimum_source_tail_restore_memory_bytes(resources.config)?)?
        .into_prepaid_budget();
    let deadline = resources.operation_io.operation_deadline(requested)?;
    let governor = resources.operation_io.capture_required_operation()?;
    if expected.mode == BackupAvailabilityMode::RetainedInventory {
        verify_restored_retained_backup(&resources, expected, &governor, &memory, deadline)?;
        return Ok(EncryptedSourceRestoreReceipt {
            available_after: expected.available_after,
            rewritten: expected.original_retention.is_some(),
        });
    }
    let allowed_ids = resources.allowed_key_ids()?;
    let mut allowed_slots = [""; MAX_ALLOWED_KEY_IDS];
    let allowed = fill_allowed(&allowed_ids, &mut allowed_slots)?;
    let (current, _) = read_source(
        &resources,
        resources.root.join(SOURCE_FILE),
        allowed,
        &governor,
        &memory,
        deadline,
    )?;
    if current.has_catalog_root_boundary() {
        verify_restored_backup(
            &resources,
            expected,
            current,
            allowed,
            &allowed_ids,
            &governor,
            &memory,
            deadline,
        )?;
    } else if expected.original_retention.is_some() {
        verify_restored_retained_backup(&resources, expected, &governor, &memory, deadline)?;
    } else {
        let verified = verify_original_backup(&resources, &governor, &memory, deadline, false)?;
        if verified.tail.is_some() || !verified.receipt.same_authority(expected) {
            return Err(corrupt(
                "encrypted replication restored source differs from verified backup",
            ));
        }
    }
    Ok(EncryptedSourceRestoreReceipt {
        available_after: expected.available_after,
        rewritten: false,
    })
}

/// Idempotently import an authenticated tail backup inside private restore
/// staging. It accepts only the exact original source or the exact restored
/// source bound to `expected`.
pub fn restore_source_tail_backup_with_resources(
    resources: EncryptedSourceBackupResources<'_>,
    expected: &EncryptedSourceBackupReceipt,
    requested: Deadline,
) -> Result<EncryptedSourceRestoreReceipt> {
    let memory = resources
        .memory
        .reserve(minimum_source_tail_restore_memory_bytes(resources.config)?)?
        .into_prepaid_budget();
    let deadline = resources.operation_io.write_operation_deadline(requested)?;
    let governor = resources.operation_io.capture_required_write_operation()?;
    if expected.mode == BackupAvailabilityMode::RetainedInventory {
        let allowed_ids = resources.allowed_key_ids()?;
        let mut allowed_slots = [""; MAX_ALLOWED_KEY_IDS];
        let allowed = fill_allowed(&allowed_ids, &mut allowed_slots)?;
        let (source, _) = read_source(
            &resources,
            resources.root.join(SOURCE_FILE),
            allowed,
            &governor,
            &memory,
            deadline,
        )?;
        let already_reset = restored_retention_matches(
            &resources, expected, &source, allowed, &governor, &memory, deadline,
        )?;
        if already_reset {
            verify_restored_retained_backup(&resources, expected, &governor, &memory, deadline)?;
            return Ok(EncryptedSourceRestoreReceipt {
                available_after: expected.available_after,
                rewritten: false,
            });
        }
        let verified = verify_original_backup(&resources, &governor, &memory, deadline, true)?;
        if !verified.receipt.same_authority(expected) {
            return Err(corrupt(
                "encrypted replication retained restore staging differs from verified backup",
            ));
        }
        let rewritten = ensure_restored_retention(
            &resources,
            expected,
            &verified.source,
            allowed,
            &governor,
            &memory,
            deadline,
        )?;
        verify_restored_retained_backup(&resources, expected, &governor, &memory, deadline)?;
        return Ok(EncryptedSourceRestoreReceipt {
            available_after: expected.available_after,
            rewritten,
        });
    }
    let allowed_ids = resources.allowed_key_ids()?;
    let mut allowed_slots = [""; MAX_ALLOWED_KEY_IDS];
    let allowed = fill_allowed(&allowed_ids, &mut allowed_slots)?;
    let (current, _) = read_source(
        &resources,
        resources.root.join(SOURCE_FILE),
        allowed,
        &governor,
        &memory,
        deadline,
    )?;
    if current.has_catalog_root_boundary() {
        let rewritten = ensure_restored_retention(
            &resources, expected, &current, allowed, &governor, &memory, deadline,
        )?;
        verify_restored_backup(
            &resources,
            expected,
            current,
            allowed,
            &allowed_ids,
            &governor,
            &memory,
            deadline,
        )?;
        return Ok(EncryptedSourceRestoreReceipt {
            available_after: expected.available_after,
            rewritten,
        });
    }

    let verified = verify_original_backup(&resources, &governor, &memory, deadline, true)?;
    if !verified.receipt.same_authority(expected) {
        return Err(corrupt(
            "encrypted replication restore staging differs from verified backup",
        ));
    }
    if io::remove_private_regular(
        &resources.root.join(NEXT_FILE),
        &governor,
        IoContext::maintenance(),
        deadline,
    )? {
        io::sync_directory(
            resources.root,
            &governor,
            IoContext::maintenance(),
            deadline,
        )?;
    }
    let Some(tail) = &verified.tail else {
        let rewritten = ensure_restored_retention(
            &resources,
            expected,
            &verified.source,
            allowed,
            &governor,
            &memory,
            deadline,
        )?;
        if rewritten {
            verify_restored_retained_backup(&resources, expected, &governor, &memory, deadline)?;
        }
        return Ok(EncryptedSourceRestoreReceipt {
            available_after: expected.available_after,
            rewritten,
        });
    };
    let restored = verified.source.restore_tail_from_backup(
        &tail.entry,
        &tail.descriptor,
        &verified.source_file,
        &verified.anchor,
        verified.receipt.anchor_file_digest.clone(),
        allowed,
        resources.config,
    )?;
    publish_restored_source(&resources, &restored, allowed, &governor, &memory, deadline)?;
    ensure_restored_retention(
        &resources, expected, &restored, allowed, &governor, &memory, deadline,
    )?;
    let (current, _) = read_source(
        &resources,
        resources.root.join(SOURCE_FILE),
        allowed,
        &governor,
        &memory,
        deadline,
    )?;
    verify_restored_backup(
        &resources,
        expected,
        current,
        allowed,
        &allowed_ids,
        &governor,
        &memory,
        deadline,
    )?;
    Ok(EncryptedSourceRestoreReceipt {
        available_after: expected.available_after,
        rewritten: true,
    })
}

fn verify_original_backup(
    resources: &EncryptedSourceBackupResources<'_>,
    governor: &DeviceIoGovernor,
    memory: &SharedMemoryBudget,
    deadline: Deadline,
    allow_temporary: bool,
) -> Result<VerifiedBackup> {
    let allowed_ids = resources.allowed_key_ids()?;
    let mut allowed_slots = [""; MAX_ALLOWED_KEY_IDS];
    let allowed = fill_allowed(&allowed_ids, &mut allowed_slots)?;
    let (source, source_binding) = read_source(
        resources,
        resources.root.join(SOURCE_FILE),
        allowed,
        governor,
        memory,
        deadline,
    )?;
    let (source_file, source_view) =
        member_from_binding(resources.root, SOURCE_FILE.to_owned(), source_binding)?;
    let retention =
        read_optional_retention(resources, &source, allowed, governor, memory, deadline)?;
    let retention_member = retention
        .as_ref()
        .map(|(_, binding)| {
            member_from_binding(resources.root, RETENTION_FILE.to_owned(), *binding)
        })
        .transpose()?;
    let (anchor, anchor_binding) = read_anchor(
        resources,
        &source,
        retention.as_ref().map(|(head, _)| head),
        allowed,
        governor,
        memory,
        deadline,
    )?;
    let _retained_memory =
        if anchor.availability_mode() == BackupAvailabilityMode::RetainedInventory {
            let entries = usize::try_from(source.catalog_entries())
                .map_err(|_| limit("encrypted replication retained count exceeds address space"))?;
            let required =
                minimum_source_retained_backup_memory_bytes_for_entries(resources.config, entries)?
                    .max(minimum_source_tail_restore_memory_bytes(resources.config)?);
            let base = minimum_source_tail_restore_memory_bytes(resources.config)?;
            let additional = required
                .checked_sub(base)
                .ok_or_else(|| limit("encrypted replication retained memory underflows"))?;
            if additional == 0 {
                None
            } else {
                Some(resources.memory.reserve(additional)?)
            }
        } else {
            None
        };
    let catalogs = match anchor.availability_mode() {
        BackupAvailabilityMode::TailOnly => {
            read_tail_catalog(resources, &source, allowed, governor, memory, deadline)?
                .into_iter()
                .collect()
        }
        BackupAvailabilityMode::RetainedInventory => {
            read_catalog_inventory(resources, &source, allowed, governor, memory, deadline)?
        }
    };
    let mut models = Vec::new();
    let mut views = Vec::new();
    let mut retained = Vec::new();
    models.push(source_file.clone());
    views.push(source_view);
    if let Some((model, view)) = retention_member {
        models.push(model);
        views.push(view);
    }
    for catalog in &catalogs {
        let identity = catalog.descriptor.identity()?;
        let relative = catalog_relative(identity.generation, catalog.entry.entry_digest())?;
        let (catalog_model, catalog_view) =
            member_from_binding(resources.root, relative, catalog.descriptor.binding())?;
        models.push(catalog_model.clone());
        views.push(catalog_view);
        let package = authenticate_package(
            resources,
            catalog.entry.reference(),
            &allowed_ids,
            governor,
            memory,
            deadline,
        )?;
        let package_models: Vec<_> = package.iter().map(|(model, _)| model.clone()).collect();
        models.extend(package_models.iter().cloned());
        views.extend(package.into_iter().map(|(_, view)| view));
        if anchor.availability_mode() == BackupAvailabilityMode::RetainedInventory {
            retained.push(RetainedBackupEntry::new(
                catalog_model,
                catalog.entry.reference().clone(),
                package_models,
                resources.database_id,
                resources.security_domain,
                allowed,
                resources.config,
            )?);
        }
    }
    require_exact_backup_tree(
        resources,
        &catalogs,
        retention.is_some(),
        allow_temporary,
        governor,
        deadline,
    )?;
    if anchor.availability_mode() == BackupAvailabilityMode::RetainedInventory {
        anchor.require_retained_inventory(&retained)?;
    }
    anchor.require_exact_files(&models)?;
    let (_, anchor_view) = member_from_binding(
        resources.root,
        BACKUP_ANCHOR_FILE.to_owned(),
        anchor_binding,
    )?;
    let anchor_file_digest = anchor_view.digest().clone();
    let anchor_file_bytes = anchor_view.bytes();
    views.push(anchor_view);
    views.sort_by(|left, right| left.relative_path().cmp(right.relative_path()));
    let tail = catalogs.last().cloned();
    Ok(VerifiedBackup {
        receipt: EncryptedSourceBackupReceipt {
            files: views,
            available_after: anchor.available_after(),
            mode: anchor.availability_mode(),
            source_state_digest: source.state().canonical_digest(),
            anchor_body_digest: anchor.body_digest().clone(),
            anchor_file_digest,
            anchor_file_bytes,
            source_head_digest: source.body_digest().clone(),
            source_file_digest: source_file.digest().clone(),
            original_retention: retention.as_ref().map(|(head, _)| head.clone()),
        },
        source,
        source_file,
        tail,
        anchor,
    })
}

fn verify_restored_retained_backup(
    resources: &EncryptedSourceBackupResources<'_>,
    expected: &EncryptedSourceBackupReceipt,
    governor: &DeviceIoGovernor,
    memory: &SharedMemoryBudget,
    deadline: Deadline,
) -> Result<()> {
    let allowed_ids = resources.allowed_key_ids()?;
    let mut allowed_slots = [""; MAX_ALLOWED_KEY_IDS];
    let allowed = fill_allowed(&allowed_ids, &mut allowed_slots)?;
    let (source, source_binding) = read_source(
        resources,
        resources.root.join(SOURCE_FILE),
        allowed,
        governor,
        memory,
        deadline,
    )?;
    if source.body_digest() != &expected.source_head_digest
        || source.state().canonical_digest() != expected.source_state_digest
        || source.retained_through() != expected.available_after
        || Digest::from_blake3_bytes(source_binding.physical_digest) != expected.source_file_digest
    {
        return Err(corrupt(
            "encrypted replication retained restore source differs from backup",
        ));
    }
    if !restored_retention_matches(
        resources, expected, &source, allowed, governor, memory, deadline,
    )? {
        return Err(corrupt(
            "encrypted replication retained restore has not reset acknowledgements",
        ));
    }
    let (anchor, anchor_binding) = read_anchor(
        resources,
        &source,
        expected.original_retention.as_ref(),
        allowed,
        governor,
        memory,
        deadline,
    )?;
    let catalogs = match expected.mode {
        BackupAvailabilityMode::TailOnly => {
            read_tail_catalog(resources, &source, allowed, governor, memory, deadline)?
                .into_iter()
                .collect()
        }
        BackupAvailabilityMode::RetainedInventory => {
            read_catalog_inventory(resources, &source, allowed, governor, memory, deadline)?
        }
    };
    let mut models = Vec::new();
    let (source_model, _) =
        member_from_binding(resources.root, SOURCE_FILE.to_owned(), source_binding)?;
    models.push(source_model);
    let mut retained = Vec::new();
    for catalog in &catalogs {
        let identity = catalog.descriptor.identity()?;
        let relative = catalog_relative(identity.generation, catalog.entry.entry_digest())?;
        let (catalog_model, _) =
            member_from_binding(resources.root, relative, catalog.descriptor.binding())?;
        let package = authenticate_package(
            resources,
            catalog.entry.reference(),
            &allowed_ids,
            governor,
            memory,
            deadline,
        )?;
        let package_models: Vec<_> = package.into_iter().map(|(model, _)| model).collect();
        models.push(catalog_model.clone());
        models.extend(package_models.iter().cloned());
        if expected.mode == BackupAvailabilityMode::RetainedInventory {
            retained.push(RetainedBackupEntry::new(
                catalog_model,
                catalog.entry.reference().clone(),
                package_models,
                resources.database_id,
                resources.security_domain,
                allowed,
                resources.config,
            )?);
        }
    }
    if expected.mode == BackupAvailabilityMode::RetainedInventory {
        anchor.require_retained_inventory(&retained)?;
    }
    anchor.require_exact_files_without_retention(&models)?;
    require_exact_backup_tree(
        resources,
        &catalogs,
        expected.original_retention.is_some(),
        false,
        governor,
        deadline,
    )?;
    if anchor_binding.physical_bytes != expected.anchor_file_bytes
        || Digest::from_blake3_bytes(anchor_binding.physical_digest) != expected.anchor_file_digest
    {
        return Err(corrupt(
            "encrypted replication retained restore anchor differs from backup",
        ));
    }
    Ok(())
}

#[allow(
    clippy::too_many_arguments,
    reason = "idempotent restore reauthenticates every trusted capability"
)]
fn verify_restored_backup(
    resources: &EncryptedSourceBackupResources<'_>,
    expected: &EncryptedSourceBackupReceipt,
    source: EncryptedSourceHead,
    allowed: &[&str],
    allowed_ids: &[String],
    governor: &DeviceIoGovernor,
    memory: &SharedMemoryBudget,
    deadline: Deadline,
) -> Result<()> {
    if source.state().canonical_digest() != expected.source_state_digest
        || source.retained_through() != expected.available_after
        || source.catalog_entries() != 1
    {
        return Err(corrupt(
            "encrypted replication restored source differs from backup state",
        ));
    }
    source.require_restore_receipt(
        expected.available_after,
        &expected.anchor_body_digest,
        &expected.anchor_file_digest,
        &expected.source_head_digest,
        &expected.source_file_digest,
    )?;
    if !restored_retention_matches(
        resources, expected, &source, allowed, governor, memory, deadline,
    )? {
        return Err(corrupt(
            "encrypted replication restored source has not reset acknowledgements",
        ));
    }
    let tail = read_tail_catalog(resources, &source, allowed, governor, memory, deadline)?
        .ok_or_else(|| corrupt("encrypted replication restored source tail is absent"))?;
    if source.catalog_physical_bytes() != tail.descriptor.binding().physical_bytes {
        return Err(corrupt(
            "encrypted replication restored catalog bytes differ from source head",
        ));
    }
    source.require_catalog_root(
        tail.entry.previous_descriptor(),
        Some(tail.entry.previous_entry_digest()),
        Some(tail.entry.previous_chain_digest()),
        Some(&tail.entry),
    )?;
    authenticate_package(
        resources,
        tail.entry.reference(),
        allowed_ids,
        governor,
        memory,
        deadline,
    )?;
    require_exact_backup_tree(
        resources,
        std::slice::from_ref(&tail),
        expected.original_retention.is_some(),
        false,
        governor,
        deadline,
    )?;
    let (_, anchor_binding) = read_fixed(
        resources,
        &resources.root.join(BACKUP_ANCHOR_FILE),
        FixedControlRole::BackupAnchor,
        resources.config.max_backup_anchor_bytes,
        allowed,
        governor,
        memory,
        deadline,
    )?;
    if anchor_binding.physical_bytes != expected.anchor_file_bytes
        || Digest::from_blake3_bytes(anchor_binding.physical_digest) != expected.anchor_file_digest
    {
        return Err(corrupt(
            "encrypted replication restored anchor file differs from backup",
        ));
    }
    Ok(())
}

fn read_source(
    resources: &EncryptedSourceBackupResources<'_>,
    path: PathBuf,
    allowed: &[&str],
    governor: &DeviceIoGovernor,
    memory: &SharedMemoryBudget,
    deadline: Deadline,
) -> Result<(EncryptedSourceHead, FramedObjectBinding)> {
    let (plaintext, binding) = read_fixed(
        resources,
        &path,
        FixedControlRole::SourceHead,
        resources.config.max_control_bytes,
        allowed,
        governor,
        memory,
        deadline,
    )?;
    let source = EncryptedSourceHead::decode_canonical(
        &plaintext,
        resources.database_id,
        resources.security_domain,
        resources.hook_trust_snapshot_digest,
        allowed,
        resources.config,
    )?;
    Ok((source, binding))
}

fn read_optional_retention(
    resources: &EncryptedSourceBackupResources<'_>,
    source: &EncryptedSourceHead,
    allowed: &[&str],
    governor: &DeviceIoGovernor,
    memory: &SharedMemoryBudget,
    deadline: Deadline,
) -> Result<Option<(EncryptedRetentionHead, FramedObjectBinding)>> {
    let observed = read_optional_retention_unbound(resources, allowed, governor, memory, deadline)?;
    if let Some((head, _)) = &observed {
        head.validate(
            resources.database_id,
            resources.security_domain,
            source,
            resources.config,
        )?;
    }
    Ok(observed)
}

fn read_optional_retention_unbound(
    resources: &EncryptedSourceBackupResources<'_>,
    allowed: &[&str],
    governor: &DeviceIoGovernor,
    memory: &SharedMemoryBudget,
    deadline: Deadline,
) -> Result<Option<(EncryptedRetentionHead, FramedObjectBinding)>> {
    let path = resources.root.join(RETENTION_FILE);
    if !io::private_regular_exists(&path, governor, IoContext::maintenance(), deadline)? {
        return Ok(None);
    }
    let (plaintext, binding) = read_fixed(
        resources,
        &path,
        FixedControlRole::RetentionHead,
        resources.config.max_control_bytes,
        allowed,
        governor,
        memory,
        deadline,
    )?;
    let retention = EncryptedRetentionHead::decode_canonical_unbound(
        &plaintext,
        resources.database_id,
        resources.security_domain,
        resources.config,
    )?;
    Ok(Some((retention, binding)))
}

fn expected_restored_retention(
    resources: &EncryptedSourceBackupResources<'_>,
    expected: &EncryptedSourceBackupReceipt,
    source: &EncryptedSourceHead,
) -> Result<Option<EncryptedRetentionHead>> {
    let Some(original) = &expected.original_retention else {
        return Ok(None);
    };
    let mut state = original.state().clone();
    state.reset_for_restore(source.state())?;
    Ok(Some(EncryptedRetentionHead::from_state(
        resources.database_id,
        resources.security_domain,
        source,
        state,
        original
            .control_revision()
            .checked_add(1)
            .ok_or_else(|| limit("encrypted replication restored retention revision overflows"))?,
        resources.config,
    )?))
}

#[allow(
    clippy::too_many_arguments,
    reason = "restore reauthenticates the complete fixed-head context"
)]
fn restored_retention_matches(
    resources: &EncryptedSourceBackupResources<'_>,
    expected: &EncryptedSourceBackupReceipt,
    source: &EncryptedSourceHead,
    allowed: &[&str],
    governor: &DeviceIoGovernor,
    memory: &SharedMemoryBudget,
    deadline: Deadline,
) -> Result<bool> {
    let desired = expected_restored_retention(resources, expected, source)?;
    let actual = read_optional_retention_unbound(resources, allowed, governor, memory, deadline)?;
    match (
        expected.original_retention.as_ref(),
        desired.as_ref(),
        actual.as_ref(),
    ) {
        (None, None, None) => Ok(true),
        (Some(_), Some(desired), Some((actual, _))) if actual == desired => Ok(true),
        (Some(original), Some(_), Some((actual, _))) if actual == original => Ok(false),
        _ => Err(corrupt(
            "encrypted replication restored retention is neither original nor reset authority",
        )),
    }
}

#[allow(
    clippy::too_many_arguments,
    reason = "restore publication keeps every trusted capability explicit"
)]
fn ensure_restored_retention(
    resources: &EncryptedSourceBackupResources<'_>,
    expected: &EncryptedSourceBackupReceipt,
    source: &EncryptedSourceHead,
    allowed: &[&str],
    governor: &DeviceIoGovernor,
    memory: &SharedMemoryBudget,
    deadline: Deadline,
) -> Result<bool> {
    if restored_retention_matches(
        resources, expected, source, allowed, governor, memory, deadline,
    )? {
        return Ok(false);
    }
    let desired = expected_restored_retention(resources, expected, source)?
        .ok_or_else(|| corrupt("encrypted replication restored retention is absent"))?;
    publish_restored_retention(resources, &desired, allowed, governor, memory, deadline)?;
    Ok(true)
}

#[allow(
    clippy::too_many_arguments,
    reason = "fixed retention publication keeps every trusted capability explicit"
)]
fn publish_restored_retention(
    resources: &EncryptedSourceBackupResources<'_>,
    restored: &EncryptedRetentionHead,
    allowed: &[&str],
    governor: &DeviceIoGovernor,
    memory: &SharedMemoryBudget,
    deadline: Deadline,
) -> Result<()> {
    let bytes = restored.canonical_bytes(resources.config)?;
    let _capacity = reserve_source_capacity(resources, governor, deadline)?;
    let temporary = resources.root.join(RETENTION_NEXT_FILE);
    if io::remove_private_regular(&temporary, governor, IoContext::maintenance(), deadline)? {
        io::sync_directory(resources.root, governor, IoContext::maintenance(), deadline)?;
    }
    let result = (|| {
        let file = io::create_new_read_write_file(
            &temporary,
            governor,
            IoContext::maintenance(),
            deadline,
        )?;
        let governed = GovernedWriter::with_deadline(
            file,
            governor.clone(),
            IoContext::maintenance(),
            deadline,
        );
        let mut writer = FramedObjectWriter::new(
            governed,
            resources.provider.as_ref(),
            resources.active_key_id,
            fixed_control_identity(
                resources.database_id,
                resources.security_domain,
                FixedControlRole::RetentionHead,
            )?,
            resources.config.max_control_bytes,
            memory,
        )?;
        crate::fault::process_fault("restore_retention_kms")?;
        writer.write(&bytes)?;
        crate::fault::process_fault("restore_retention_write")?;
        let (_, binding) = writer.finish(|file| {
            io::sync_file(
                file.as_inner(),
                governor,
                IoContext::maintenance(),
                deadline,
            )?;
            crate::fault::process_fault("restore_retention_file_sync")
        })?;
        let (plaintext, observed) = read_fixed(
            resources,
            &temporary,
            FixedControlRole::RetentionHead,
            resources.config.max_control_bytes,
            allowed,
            governor,
            memory,
            deadline,
        )?;
        let readback = EncryptedRetentionHead::decode_canonical_unbound(
            &plaintext,
            resources.database_id,
            resources.security_domain,
            resources.config,
        )?;
        if readback != *restored || observed != binding {
            return Err(corrupt(
                "encrypted replication restored retention readback differs",
            ));
        }
        Ok(())
    })();
    if let Err(error) = result {
        let _ =
            io::remove_private_regular(&temporary, governor, IoContext::maintenance(), deadline);
        return Err(error);
    }
    io::rename_replace(
        &temporary,
        &resources.root.join(RETENTION_FILE),
        governor,
        IoContext::maintenance(),
        deadline,
    )?;
    crate::fault::process_fault("restore_retention_replace").map_err(restore_uncertain)?;
    io::sync_directory(resources.root, governor, IoContext::maintenance(), deadline)
        .map_err(restore_uncertain)?;
    crate::fault::process_fault("restore_retention_root_sync").map_err(restore_uncertain)
}

#[allow(
    clippy::too_many_arguments,
    reason = "fixed-object authentication keeps every trusted input explicit"
)]
fn read_fixed(
    resources: &EncryptedSourceBackupResources<'_>,
    path: &Path,
    role: FixedControlRole,
    maximum: u64,
    allowed: &[&str],
    governor: &DeviceIoGovernor,
    memory: &SharedMemoryBudget,
    deadline: Deadline,
) -> Result<(Vec<u8>, FramedObjectBinding)> {
    let file = io::open_regular_read(path, governor, IoContext::maintenance(), deadline)?;
    let governed =
        GovernedReader::with_deadline(file, governor.clone(), IoContext::maintenance(), deadline);
    let opened = open_fixed_object(
        governed,
        resources.provider.as_ref(),
        allowed,
        resources.config.max_allowed_key_ids,
        fixed_control_identity(resources.database_id, resources.security_domain, role)?,
        maximum,
        memory,
    )?;
    Ok((opened.plaintext().to_vec(), opened.binding()))
}

fn read_tail_catalog(
    resources: &EncryptedSourceBackupResources<'_>,
    source: &EncryptedSourceHead,
    allowed: &[&str],
    governor: &DeviceIoGovernor,
    memory: &SharedMemoryBudget,
    deadline: Deadline,
) -> Result<Option<VerifiedCatalog>> {
    let Some(descriptor) = source.tail_descriptor().cloned() else {
        if source.catalog_entries() != 0 || source.catalog_physical_bytes() != 0 {
            return Err(corrupt(
                "encrypted replication backup source catalog bounds are inconsistent",
            ));
        }
        return Ok(None);
    };
    let identity = descriptor.validate(
        resources.database_id,
        resources.security_domain,
        ObjectKind::Control,
        allowed,
        resources.config.max_catalog_entry_bytes,
        resources.config,
    )?;
    let entry_digest = source
        .tail_entry_digest()
        .ok_or_else(|| corrupt("encrypted replication backup tail digest is absent"))?;
    let relative = catalog_relative(identity.generation, entry_digest)?;
    let file = io::open_regular_read(
        &resources.root.join(&relative),
        governor,
        IoContext::maintenance(),
        deadline,
    )?;
    let governed =
        GovernedReader::with_deadline(file, governor.clone(), IoContext::maintenance(), deadline);
    let mut reader = FramedObjectReader::open(
        governed,
        resources.provider.as_ref(),
        descriptor.key_id(),
        identity,
        descriptor.binding(),
        resources.config.max_catalog_entry_bytes,
        memory,
    )?;
    let length = usize::try_from(reader.len())
        .map_err(|_| limit("encrypted replication catalog exceeds address space"))?;
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(length)
        .map_err(|_| allocation("encrypted replication catalog allocation failed"))?;
    if bytes.capacity() > length {
        return Err(allocation(
            "encrypted replication catalog allocation exceeded its admission",
        ));
    }
    bytes.resize(length, 0);
    reader.read_exact_at(0, &mut bytes)?;
    let entry = AuthenticatedCatalogEntry::decode_canonical(
        &bytes,
        resources.database_id,
        resources.security_domain,
        allowed,
        resources.config,
    )?;
    if entry.entry_digest() != entry_digest
        || Some(entry.chain_digest()) != source.tail_chain_digest()
        || identity.generation != entry.source_state().revision
    {
        return Err(corrupt(
            "encrypted replication backup catalog differs from source head",
        ));
    }
    source.require_tail_entry(&entry)?;
    Ok(Some(VerifiedCatalog { entry, descriptor }))
}

fn read_catalog_inventory(
    resources: &EncryptedSourceBackupResources<'_>,
    source: &EncryptedSourceHead,
    allowed: &[&str],
    governor: &DeviceIoGovernor,
    memory: &SharedMemoryBudget,
    deadline: Deadline,
) -> Result<Vec<VerifiedCatalog>> {
    let count = usize::try_from(source.catalog_entries())
        .map_err(|_| limit("encrypted replication retained count exceeds address space"))?;
    if count > resources.config.max_catalog_entries {
        return Err(limit(
            "encrypted replication retained catalog count exceeds its limit",
        ));
    }
    let mut reversed = Vec::new();
    reversed
        .try_reserve_exact(count)
        .map_err(|_| allocation("encrypted replication retained catalog allocation failed"))?;
    if reversed.capacity() > count {
        return Err(allocation(
            "encrypted replication retained catalog exceeded its admission",
        ));
    }
    let mut descriptor = source.tail_descriptor().cloned();
    let mut entry_digest = source.tail_entry_digest().cloned();
    let mut chain_digest = source.tail_chain_digest().cloned();
    let mut physical_bytes = 0_u64;
    for _ in 0..count {
        let expected_descriptor = descriptor.take().ok_or_else(|| {
            corrupt("encrypted replication retained catalog ended before its declared count")
        })?;
        let expected_entry_digest = entry_digest
            .take()
            .ok_or_else(|| corrupt("encrypted replication retained entry digest is absent"))?;
        let expected_chain_digest = chain_digest
            .take()
            .ok_or_else(|| corrupt("encrypted replication retained chain digest is absent"))?;
        let record = read_catalog_record(
            resources,
            expected_descriptor,
            &expected_entry_digest,
            &expected_chain_digest,
            allowed,
            governor,
            memory,
            deadline,
        )?;
        physical_bytes = physical_bytes
            .checked_add(record.descriptor.binding().physical_bytes)
            .ok_or_else(|| limit("encrypted replication retained catalog bytes overflow"))?;
        descriptor = record.entry.previous_descriptor().cloned();
        entry_digest = Some(record.entry.previous_entry_digest().clone());
        chain_digest = Some(record.entry.previous_chain_digest().clone());
        reversed.push(record);
    }
    if physical_bytes != source.catalog_physical_bytes() {
        return Err(corrupt(
            "encrypted replication retained catalog bytes differ from source",
        ));
    }
    reversed.reverse();
    source.require_catalog_root(
        descriptor.as_ref(),
        entry_digest.as_ref(),
        chain_digest.as_ref(),
        reversed.first().map(|record| &record.entry),
    )?;
    for pair in reversed.windows(2) {
        let previous = &pair[0];
        let next = &pair[1];
        if next.entry.previous_descriptor() != Some(&previous.descriptor)
            || next.entry.previous_entry_digest() != previous.entry.entry_digest()
            || next.entry.previous_chain_digest() != previous.entry.chain_digest()
            || next.entry.predecessor_source_state() != previous.entry.source_state()
        {
            return Err(corrupt(
                "encrypted replication retained catalog chain is discontinuous",
            ));
        }
    }
    match reversed.last() {
        Some(tail) => source.require_tail_entry(&tail.entry)?,
        None if count == 0 => {}
        None => {
            return Err(corrupt(
                "encrypted replication retained catalog tail is absent",
            ));
        }
    }
    Ok(reversed)
}

#[allow(
    clippy::too_many_arguments,
    reason = "catalog authentication keeps every expected digest and resource explicit"
)]
fn read_catalog_record(
    resources: &EncryptedSourceBackupResources<'_>,
    descriptor: ControlObjectDescriptor,
    expected_entry_digest: &Digest,
    expected_chain_digest: &Digest,
    allowed: &[&str],
    governor: &DeviceIoGovernor,
    memory: &SharedMemoryBudget,
    deadline: Deadline,
) -> Result<VerifiedCatalog> {
    let identity = descriptor.validate(
        resources.database_id,
        resources.security_domain,
        ObjectKind::Control,
        allowed,
        resources.config.max_catalog_entry_bytes,
        resources.config,
    )?;
    let relative = catalog_relative(identity.generation, expected_entry_digest)?;
    let file = io::open_regular_read(
        &resources.root.join(relative),
        governor,
        IoContext::maintenance(),
        deadline,
    )?;
    let governed =
        GovernedReader::with_deadline(file, governor.clone(), IoContext::maintenance(), deadline);
    let mut reader = FramedObjectReader::open(
        governed,
        resources.provider.as_ref(),
        descriptor.key_id(),
        identity,
        descriptor.binding(),
        resources.config.max_catalog_entry_bytes,
        memory,
    )?;
    let length = usize::try_from(reader.len())
        .map_err(|_| limit("encrypted replication catalog exceeds address space"))?;
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(length)
        .map_err(|_| allocation("encrypted replication catalog allocation failed"))?;
    if bytes.capacity() > length {
        return Err(allocation(
            "encrypted replication catalog allocation exceeded its admission",
        ));
    }
    bytes.resize(length, 0);
    reader.read_exact_at(0, &mut bytes)?;
    let entry = AuthenticatedCatalogEntry::decode_canonical(
        &bytes,
        resources.database_id,
        resources.security_domain,
        allowed,
        resources.config,
    )?;
    if entry.entry_digest() != expected_entry_digest
        || entry.chain_digest() != expected_chain_digest
        || identity.generation != entry.source_state().revision
    {
        return Err(corrupt(
            "encrypted replication retained catalog differs from its chain",
        ));
    }
    Ok(VerifiedCatalog { entry, descriptor })
}

fn read_anchor(
    resources: &EncryptedSourceBackupResources<'_>,
    source: &EncryptedSourceHead,
    retention: Option<&EncryptedRetentionHead>,
    allowed: &[&str],
    governor: &DeviceIoGovernor,
    memory: &SharedMemoryBudget,
    deadline: Deadline,
) -> Result<(EncryptedBackupAnchor, FramedObjectBinding)> {
    let (plaintext, binding) = read_fixed(
        resources,
        &resources.root.join(BACKUP_ANCHOR_FILE),
        FixedControlRole::BackupAnchor,
        resources.config.max_backup_anchor_bytes,
        allowed,
        governor,
        memory,
        deadline,
    )?;
    let anchor = EncryptedBackupAnchor::decode_canonical(
        &plaintext,
        resources.database_id,
        resources.security_domain,
        source,
        retention,
        resources.hook_trust_snapshot_digest,
        &key_policy_digest(allowed)?,
        allowed,
        resources.config,
    )?;
    Ok((anchor, binding))
}

fn authenticate_package(
    resources: &EncryptedSourceBackupResources<'_>,
    reference: &crate::EncryptedPackageReference,
    allowed_ids: &[String],
    governor: &DeviceIoGovernor,
    memory: &SharedMemoryBudget,
    deadline: Deadline,
) -> Result<Vec<(BackupFileBinding, EncryptedSourceBackupFile)>> {
    let source = EncryptedPackageSource::new_from_backup_reference(
        resources.root,
        governor.clone(),
        resources.config,
        resources.provider.clone(),
        resources.database_id,
        resources.security_domain,
        memory.clone(),
        reference,
        allowed_ids,
        deadline,
    )?;
    let authenticated = source.authenticate_reference_files(0)?;
    drop(source);
    let directory = format!("{PACKAGES_DIRECTORY}/{}", reference.directory_name());
    [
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
    ]
    .into_iter()
    .map(|(relative, bytes, digest)| member_from_digest(resources.root, relative, bytes, digest))
    .collect()
}

fn require_exact_backup_tree(
    resources: &EncryptedSourceBackupResources<'_>,
    catalogs: &[VerifiedCatalog],
    has_retention: bool,
    allow_temporary: bool,
    governor: &DeviceIoGovernor,
    deadline: Deadline,
) -> Result<()> {
    let mut root_files = vec![SOURCE_FILE, BACKUP_ANCHOR_FILE];
    if has_retention {
        root_files.push(RETENTION_FILE);
    }
    if allow_temporary
        && io::private_regular_exists(
            &resources.root.join(NEXT_FILE),
            governor,
            IoContext::maintenance(),
            deadline,
        )?
    {
        root_files.push(NEXT_FILE);
    }
    let root_directories: &[&str] = if !catalogs.is_empty() {
        &[CATALOG_DIRECTORY, PACKAGES_DIRECTORY]
    } else {
        &[]
    };
    io::require_exact_tree_members(
        resources.root,
        &root_files,
        root_directories,
        governor,
        IoContext::maintenance(),
        deadline,
    )?;
    if catalogs.is_empty() {
        return Ok(());
    }
    let catalog_names: Vec<String> = catalogs
        .iter()
        .map(|catalog| {
            let identity = catalog.descriptor.identity()?;
            catalog_file_name(identity.generation, catalog.entry.entry_digest())
        })
        .collect::<Result<_>>()?;
    let catalog_members: Vec<&str> = catalog_names.iter().map(String::as_str).collect();
    io::require_exact_members(
        &resources.root.join(CATALOG_DIRECTORY),
        &catalog_members,
        governor,
        IoContext::maintenance(),
        deadline,
    )?;
    let package_names: Vec<String> = catalogs
        .iter()
        .map(|catalog| catalog.entry.reference().directory_name())
        .collect();
    let package_members: Vec<&str> = package_names.iter().map(String::as_str).collect();
    io::require_exact_tree_members(
        &resources.root.join(PACKAGES_DIRECTORY),
        &[],
        &package_members,
        governor,
        IoContext::maintenance(),
        deadline,
    )?;
    for package_name in package_names {
        io::require_exact_members(
            &resources.root.join(PACKAGES_DIRECTORY).join(package_name),
            PRIVATE_MEMBERS,
            governor,
            IoContext::maintenance(),
            deadline,
        )?;
    }
    Ok(())
}

fn publish_restored_source(
    resources: &EncryptedSourceBackupResources<'_>,
    restored: &EncryptedSourceHead,
    allowed: &[&str],
    governor: &DeviceIoGovernor,
    memory: &SharedMemoryBudget,
    deadline: Deadline,
) -> Result<()> {
    let bytes = restored.canonical_bytes(resources.config)?;
    let _capacity = reserve_source_capacity(resources, governor, deadline)?;
    let temporary = resources.root.join(NEXT_FILE);
    let result = (|| {
        let file = io::create_new_read_write_file(
            &temporary,
            governor,
            IoContext::maintenance(),
            deadline,
        )?;
        let governed = GovernedWriter::with_deadline(
            file,
            governor.clone(),
            IoContext::maintenance(),
            deadline,
        );
        let mut writer = FramedObjectWriter::new(
            governed,
            resources.provider.as_ref(),
            resources.active_key_id,
            fixed_control_identity(
                resources.database_id,
                resources.security_domain,
                FixedControlRole::SourceHead,
            )?,
            resources.config.max_control_bytes,
            memory,
        )?;
        crate::fault::process_fault("restore_source_kms")?;
        writer.write(&bytes)?;
        crate::fault::process_fault("restore_source_write")?;
        let (_, binding) = writer.finish(|file| {
            io::sync_file(
                file.as_inner(),
                governor,
                IoContext::maintenance(),
                deadline,
            )?;
            crate::fault::process_fault("restore_source_file_sync")
        })?;
        if binding.logical_bytes != bytes.len() as u64
            || binding.logical_digest != *blake3::hash(&bytes).as_bytes()
        {
            return Err(corrupt(
                "encrypted replication restored source binding is inconsistent",
            ));
        }
        let (readback, observed) = read_source(
            resources,
            temporary.clone(),
            allowed,
            governor,
            memory,
            deadline,
        )?;
        if readback != *restored || observed != binding {
            return Err(corrupt(
                "encrypted replication restored source readback differs",
            ));
        }
        Ok(())
    })();
    if let Err(error) = result {
        let _ =
            io::remove_private_regular(&temporary, governor, IoContext::maintenance(), deadline);
        return Err(error);
    }
    if let Err(error) = io::rename_replace(
        &temporary,
        &resources.root.join(SOURCE_FILE),
        governor,
        IoContext::maintenance(),
        deadline,
    ) {
        let _ =
            io::remove_private_regular(&temporary, governor, IoContext::maintenance(), deadline);
        return Err(error);
    }
    crate::fault::process_fault("restore_source_replace").map_err(restore_uncertain)?;
    io::sync_directory(resources.root, governor, IoContext::maintenance(), deadline)
        .map_err(restore_uncertain)?;
    crate::fault::process_fault("restore_source_root_sync").map_err(restore_uncertain)
}

fn reserve_source_capacity(
    resources: &EncryptedSourceBackupResources<'_>,
    governor: &DeviceIoGovernor,
    deadline: Deadline,
) -> Result<DeviceCapacityPermit> {
    let capacity = io::capacity(resources.root, governor, IoContext::maintenance(), deadline)?;
    let unit = capacity.allocation_unit_bytes;
    if unit == 0 {
        return Err(limit(
            "encrypted replication restore allocation unit is zero",
        ));
    }
    let requested = maximum_physical_bytes(resources.config.max_control_bytes)?
        .checked_add(unit - 1)
        .map(|bytes| bytes / unit)
        .and_then(|units| units.checked_add(1))
        .and_then(|units| units.checked_mul(unit))
        .ok_or_else(|| limit("encrypted replication restore capacity overflows"))?;
    governor.reserve_capacity(
        capacity.available_bytes,
        requested,
        resources.config.capacity_emergency_reserve_bytes,
    )
}

fn member_from_binding(
    root: &Path,
    relative: String,
    binding: FramedObjectBinding,
) -> Result<(BackupFileBinding, EncryptedSourceBackupFile)> {
    member_from_digest(
        root,
        relative,
        binding.physical_bytes,
        binding.physical_digest,
    )
}

fn member_from_digest(
    root: &Path,
    relative: String,
    bytes: u64,
    digest: [u8; 32],
) -> Result<(BackupFileBinding, EncryptedSourceBackupFile)> {
    let model = BackupFileBinding::new(relative.clone(), bytes, Digest::from_blake3_bytes(digest))?;
    let view = EncryptedSourceBackupFile::from_physical_digest(root, relative, bytes, digest)?;
    Ok((model, view))
}

fn catalog_relative(generation: u64, digest: &Digest) -> Result<String> {
    Ok(format!(
        "{CATALOG_DIRECTORY}/{}",
        catalog_file_name(generation, digest)?
    ))
}

fn catalog_file_name(generation: u64, digest: &Digest) -> Result<String> {
    if generation == 0
        || digest.algorithm != "blake3"
        || digest.value.len() != 64
        || !digest
            .value
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
    {
        return Err(corrupt(
            "encrypted replication backup catalog path is invalid",
        ));
    }
    Ok(format!("c-{generation}-{}.enc", digest.value))
}

fn fill_allowed<'keys, 'output>(
    keys: &'keys [String],
    output: &'output mut [&'keys str; MAX_ALLOWED_KEY_IDS],
) -> Result<&'output [&'keys str]> {
    if keys.is_empty() || keys.len() > output.len() {
        return Err(corrupt(
            "encrypted replication backup key policy is invalid",
        ));
    }
    for (slot, key) in output.iter_mut().zip(keys) {
        *slot = key;
    }
    Ok(&output[..keys.len()])
}

fn restore_uncertain(_: StableError) -> StableError {
    StableError::new(
        "RECOVERY_REQUIRED",
        "encrypted replication restored source publication requires recovery",
    )
}
