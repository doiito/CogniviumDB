//! Independent immutable backup inventory; no source operation guard or writes.
use std::sync::Arc;

use cognivium_common::{Deadline, Digest, MemoryReservation, Result, SharedMemoryBudget};
use cognivium_resource_governor::DeviceIoGovernor;

use super::{EncryptedSourceCatalogSnapshot, allocation, corrupt};
use crate::control::{
    BACKUP_ANCHOR_FILE, ControlStorage, EncryptedSourceBackupFile, RETENTION_FILE, SOURCE_FILE,
    backup::{self, file_from_framed_binding},
};
use crate::control_model::{EncryptedBackupAnchor, RetainedBackupEntry};
use crate::{EncryptedReplicationConfig, EncryptedSourceBackupMode, maximum_physical_bytes};

mod admission;
mod input;
pub use input::EncryptedSourceBackupInput;

struct Inventory {
    snapshot: EncryptedSourceCatalogSnapshot,
    files: Vec<EncryptedSourceBackupFile>,
    inputs: [Option<Arc<EncryptedSourceBackupInput>>; 3],
    available_after: u64,
    _metadata: MemoryReservation,
    _memory: SharedMemoryBudget,
}

impl std::fmt::Debug for Inventory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EncryptedSourceBackupInventory")
            .field("files", &self.files.len())
            .field("mode", &self.snapshot.mode())
            .finish_non_exhaustive()
    }
}

/// Exact inventory for one captured source version. Retain this owner through
/// copying and validation. SOURCE/RETENTION/ANCHOR require `input`; their path
/// is descriptive only and must never be used as a fallback. Immutable paths
/// are protected by this owner's original catalog range lease.
#[derive(Clone, Debug)]
pub struct EncryptedSourceBackupSnapshot(Arc<Inventory>);

impl EncryptedSourceBackupSnapshot {
    pub fn files(&self) -> &[EncryptedSourceBackupFile] {
        &self.0.files
    }

    pub fn mode(&self) -> EncryptedSourceBackupMode {
        self.0.snapshot.mode()
    }

    pub fn available_after(&self) -> u64 {
        self.0.available_after
    }

    /// Cloning a prepared input does not allocate or open another descriptor.
    pub fn input(&self, relative: &str) -> Option<Arc<EncryptedSourceBackupInput>> {
        let slot = match relative {
            SOURCE_FILE => 0,
            RETENTION_FILE => 1,
            BACKUP_ANCHOR_FILE => 2,
            _ => return None,
        };
        self.0.inputs[slot].clone()
    }

    pub fn source_owner(&self) -> Arc<dyn std::fmt::Debug + Send + Sync> {
        self.0.clone()
    }
}

impl EncryptedSourceCatalogSnapshot {
    /// Conservative admission for authentication, immutable anchor, returned
    /// inventory and all transient metadata, charged to the original caller.
    pub fn backup_memory_bytes(&self) -> Result<usize> {
        Ok(admission::quote(self)?.total)
    }

    /// Authenticate the captured version and prepare an independent encrypted
    /// anchor, without taking a producer lock or changing its namespace/fence.
    pub fn prepare_backup_with_resources(
        &self,
        operation_io: &DeviceIoGovernor,
        scratch: &SharedMemoryBudget,
        requested: Deadline,
    ) -> Result<EncryptedSourceBackupSnapshot> {
        let deadline = operation_io.operation_deadline(requested)?;
        let config = self.0.storage.store.config;
        let entries = self.entry_count();
        let retention = self.retention_state().is_some();
        match self.mode() {
            EncryptedSourceBackupMode::TailOnly => {
                backup::preflight_configured_tail_limits(entries > 0, retention, config)?
            }
            EncryptedSourceBackupMode::RetainedInventory => {
                backup::preflight_configured_retained_limits(entries, retention, config)?
            }
        }
        let admission = admission::quote(self)?;
        let memory = scratch.reserve(admission.total)?.into_prepaid_budget();
        let metadata = memory.reserve(admission.metadata)?;
        self.controls()
            .verify_with_resources(operation_io, &memory, deadline)?;
        let governor = operation_io.capture_required_operation()?;
        let mut storage = self.0.storage.clone();
        storage.store.governor = governor.clone();
        storage.store.memory = memory.clone();
        let mut files = admitted_vec(file_count(entries, retention)?)?;
        let source = self.controls().source_handle();
        let source_file =
            file_from_framed_binding(storage.store.root(), SOURCE_FILE, source.0.source.binding)?;
        files.push(source_file.view);
        let retention_file = self
            .controls()
            .retention_handle()
            .map(|head| {
                file_from_framed_binding(storage.store.root(), RETENTION_FILE, head.binding())
            })
            .transpose()?;
        if let Some(file) = &retention_file {
            files.push(file.view.clone());
        }
        let mut inventory = admitted_vec(entries)?;
        let mut tail_catalog = None;
        let mut tail_package = Vec::new();
        let catalog = self.0.catalog.as_ref().expect("live catalog snapshot");
        let mut slots = [""; super::super::MAX_ALLOWED_KEY_IDS];
        let allowed = storage.fill_allowed(&mut slots)?;
        for record in catalog.records() {
            deadline.check()?;
            let authenticated = storage.read_catalog_record(
                record.descriptor.clone(),
                record.entry.entry_digest(),
                record.entry.chain_digest(),
                &governor,
                &memory,
                deadline,
            )?;
            if authenticated.entry != record.entry || authenticated.descriptor != record.descriptor
            {
                return Err(corrupt(
                    "owned backup catalog differs from captured authority",
                ));
            }
            drop(authenticated);
            let path = storage.catalog_path(
                record.entry.source_state().revision,
                record.entry.entry_digest(),
            )?;
            let relative = path
                .strip_prefix(storage.store.root())
                .ok()
                .and_then(|p| p.to_str())
                .ok_or_else(|| corrupt("owned backup catalog path differs from root"))?;
            let file = file_from_framed_binding(
                storage.store.root(),
                relative,
                record.descriptor.binding(),
            )?;
            let package = backup::authenticate_tail_package(
                &storage,
                record.entry.reference(),
                &governor,
                deadline,
            )?;
            files.push(file.view);
            files.extend(package.iter().map(|f| f.view.clone()));
            let models = package.into_iter().map(|f| f.model).collect();
            match self.mode() {
                EncryptedSourceBackupMode::RetainedInventory => {
                    inventory.push(RetainedBackupEntry::new(
                        file.model,
                        record.entry.reference().clone(),
                        models,
                        storage.store.database_id,
                        storage.store.security_domain,
                        allowed,
                        config,
                    )?)
                }
                EncryptedSourceBackupMode::TailOnly => {
                    tail_catalog = Some(file.model);
                    tail_package = models;
                }
            }
        }
        if files.len() + 1 != file_count(entries, retention)? {
            return Err(corrupt("owned backup catalog count differs from capture"));
        }
        backup::preflight_view_limits(&files, config)?;
        let policy = backup::key_policy_digest(allowed)?;
        let retention_model = self
            .controls()
            .retention_handle()
            .zip(retention_file.as_ref())
            .map(|(head, file)| (head.head(), file.model.clone()));
        let anchor = match self.mode() {
            EncryptedSourceBackupMode::RetainedInventory => {
                inventory.reverse();
                EncryptedBackupAnchor::new_retained(
                    storage.store.database_id,
                    storage.store.security_domain,
                    storage.hook_trust_snapshot_digest.clone(),
                    policy.clone(),
                    &source.0.head,
                    source_file.model,
                    retention_model,
                    inventory,
                    allowed,
                    config,
                )?
            }
            EncryptedSourceBackupMode::TailOnly => EncryptedBackupAnchor::new(
                storage.store.database_id,
                storage.store.security_domain,
                storage.hook_trust_snapshot_digest.clone(),
                policy.clone(),
                &source.0.head,
                source_file.model,
                retention_model,
                catalog
                    .records()
                    .next()
                    .zip(tail_catalog)
                    .map(|(entry, file)| (&entry.entry, file)),
                self.mode(),
                tail_package,
                allowed,
                config,
            )?,
        };
        let (anchor_input, binding) =
            input::build_anchor(self, &storage, &anchor, &policy, &memory, deadline)?;
        files.push(
            file_from_framed_binding(storage.store.root(), BACKUP_ANCHOR_FILE, binding)?.view,
        );
        files.sort_unstable_by(|a, b| a.relative_path().cmp(b.relative_path()));
        validate_sorted(&files, config)?;
        let source_input = input::control(self.controls(), false, &memory)?;
        let retention_input = retention
            .then(|| input::control(self.controls(), true, &memory))
            .transpose()?;
        let available_after = match self.mode() {
            EncryptedSourceBackupMode::RetainedInventory => source.0.head.retained_through(),
            EncryptedSourceBackupMode::TailOnly => catalog
                .records()
                .next()
                .map(|r| r.entry.reference().batch().first_commit_seq - 1)
                .unwrap_or(self.state().seed.base_commit_seq),
        };
        operation_io.operation_deadline(deadline)?;
        Ok(EncryptedSourceBackupSnapshot(Arc::new(Inventory {
            snapshot: self.clone(),
            files,
            inputs: [Some(source_input), retention_input, Some(anchor_input)],
            available_after,
            _metadata: metadata,
            _memory: memory,
        })))
    }
}

fn file_count(entries: usize, retention: bool) -> Result<usize> {
    entries
        .checked_mul(4)
        .and_then(|n| n.checked_add(2 + usize::from(retention)))
        .ok_or_else(|| allocation("owned backup file count overflows"))
}

fn admitted_vec<T>(count: usize) -> Result<Vec<T>> {
    let mut result = Vec::new();
    result
        .try_reserve_exact(count)
        .map_err(|_| allocation("owned backup array allocation failed"))?;
    if result.capacity() > count {
        return Err(allocation("owned backup array exceeded its admission"));
    }
    Ok(result)
}

fn validate_sorted(
    files: &[EncryptedSourceBackupFile],
    config: EncryptedReplicationConfig,
) -> Result<()> {
    let mut bytes = 0_u64;
    let mut previous: Option<&str> = None;
    for file in files {
        let path = file.relative_path();
        if previous.is_some_and(|old| old >= path) {
            return Err(corrupt("owned backup contains conflicting files"));
        }
        for (boundary, _) in path.match_indices('/') {
            let ancestor = &path[..boundary];
            if files
                .binary_search_by(|file| file.relative_path().cmp(ancestor))
                .is_ok()
            {
                return Err(corrupt("owned backup contains conflicting files"));
            }
        }
        previous = Some(path);
        bytes = bytes
            .checked_add(file.bytes())
            .ok_or_else(|| allocation("owned backup bytes overflow"))?;
    }
    if files.is_empty() || files.len() > config.max_backup_files || bytes > config.max_backup_bytes
    {
        return Err(crate::error::limit(
            "owned backup inventory exceeds configured limits",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefix_conflict_cannot_hide_behind_a_lexicographic_sibling() {
        let files: Vec<_> = ["packages/a", "packages/a-", "packages/a/b"]
            .into_iter()
            .map(|path| {
                EncryptedSourceBackupFile::from_physical_digest(
                    std::path::Path::new("/owned-backup-validation-only"),
                    path.into(),
                    1,
                    [1; 32],
                )
                .unwrap()
            })
            .collect();
        assert!(
            validate_sorted(&files, EncryptedReplicationConfig::default()).is_err(),
            "a prior ancestor remains conflicting across a lexicographic sibling"
        );
    }
}
