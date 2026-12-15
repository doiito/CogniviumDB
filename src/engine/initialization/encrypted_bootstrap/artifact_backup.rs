//! Original Catalog/root leases bridged to authenticated physical generation
//! owners. Only capture needs Engine; authentication never reads live Catalog.
use super::super::database_lock_owner::DatabaseRootLease;
use super::*;
use cognivium_backup_local::BackupSource;
use cognivium_index_artifact_local::EncryptedArtifactExportSnapshot;
use cognivium_index_catalog::{CapturedIndexArtifact, IndexArtifactSnapshot};
use cognivium_retention_catalog::{CapturedRetentionArtifact, RetentionArtifactSnapshot};

pub(in crate::engine) struct CapturedIndexArtifactBackup {
    catalog: IndexArtifactSnapshot,
    retention: RetentionArtifactSnapshot,
    store: Arc<EncryptedLocalArtifactStore>,
    governor: DeviceIoGovernor,
    deadline: Deadline,
    marker_path_bytes: usize,
    parent: SharedMemoryBudget,
    _root: DatabaseRootLease,
    _memory: MemoryReservation,
}

pub(in crate::engine) struct AuthenticatedIndexArtifactBackup {
    views: Vec<EncryptedArtifactExportSnapshot>,
    capture: Arc<CapturedIndexArtifactBackup>,
    // Retains array, working space and plan metadata until all physical pins end.
    memory: MemoryReservation,
}

impl EncryptedReplayedBootstrap {
    pub(in crate::engine) fn capture_index_artifact_backup(
        &mut self,
        deadline: Deadline,
    ) -> Result<Arc<CapturedIndexArtifactBackup>> {
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        // Check before either Catalog creates pins. A new lease must never
        // enter an already reserved/persisted durable mutation window.
        drop(self.wal.access()?);
        super::retention_artifacts::require_bindings(&self.state)?;
        let governor = match self.backup_governor.capture_required_operation() {
            Ok(governor) => governor,
            Err(error) if error.code == "IO_OPERATION_REQUIRED" => self
                .backup_governor
                .capture_write_operation()
                .map_err(encrypted_index_artifact_error)?,
            Err(error) => return Err(encrypted_index_artifact_error(error)),
        };
        let deadline = governor
            .operation_deadline(deadline)
            .map_err(encrypted_index_artifact_error)?;
        let memory = self
            .backup_catalog_memory
            .reserve(size_of::<CapturedIndexArtifactBackup>() + 2 * size_of::<usize>() + 128)
            .map_err(encrypted_index_artifact_error)?;
        let catalog = self
            .state
            .catalog
            .index_catalog
            .capture_artifact_snapshot(&self.backup_catalog_memory, deadline)
            .map_err(encrypted_index_artifact_error)?;
        catalog
            .require_owner(&self.state.catalog.index_catalog)
            .map_err(encrypted_index_artifact_error)?;
        let retention = self
            .state
            .catalog
            .retention_catalog
            .capture_artifact_snapshot(&self.backup_catalog_memory, deadline)
            .map_err(encrypted_index_artifact_error)?;
        retention
            .require_owner(&self.state.catalog.retention_catalog)
            .map_err(encrypted_index_artifact_error)?;
        let root = self
            ._lock
            .capture_owned(&self.backup_catalog_memory, deadline)?;
        root.require_owner(&self._lock)?;
        let marker_path_bytes = checked_add(
            self.database_dir.as_os_str().len(),
            "/index-artifacts/FORMAT".len(),
        )?;
        Ok(Arc::new(CapturedIndexArtifactBackup {
            catalog,
            retention,
            store: self.artifact_store.clone(),
            governor,
            deadline,
            marker_path_bytes,
            parent: self.backup_catalog_memory.clone(),
            _root: root,
            _memory: memory,
        }))
    }
}

impl CapturedIndexArtifactBackup {
    pub(super) fn original_io(&self) -> Result<DeviceIoGovernor> {
        self.governor
            .run_with_inherited_deadline(Some(self.deadline), || {
                self.governor.for_source_operation(&self.governor)
            })
            .map_err(encrypted_index_artifact_error)
    }

    pub(super) fn require_owner(&self, source: &EncryptedReplayedBootstrap) -> Result<()> {
        self.catalog
            .require_owner(&source.state.catalog.index_catalog)
            .map_err(encrypted_index_artifact_error)?;
        self.retention
            .require_owner(&source.state.catalog.retention_catalog)
            .map_err(encrypted_index_artifact_error)?;
        self._root.require_owner(&source._lock)?;
        if !self.parent.shares_account(&source.backup_catalog_memory)
            || !Arc::ptr_eq(&self.store, &source.artifact_store)
        {
            return Err(invalid_binding());
        }
        self.governor
            .for_source_operation(&source.backup_governor)
            .map_err(encrypted_index_artifact_error)?;
        Ok(())
    }

    pub(in crate::engine) fn authenticate(
        self: Arc<Self>,
    ) -> Result<AuthenticatedIndexArtifactBackup> {
        let governor = self.governor.clone();
        governor
            .run_with_inherited_deadline(Some(self.deadline), || Ok(self.authenticate_inner()))
            .map_err(encrypted_index_artifact_error)?
    }

    fn authenticate_inner(self: Arc<Self>) -> Result<AuthenticatedIndexArtifactBackup> {
        let _scope = IoContext::bulk()
            .enter()
            .map_err(encrypted_index_artifact_error)?;
        let count = checked_add(
            self.catalog.bindings().len(),
            self.retention.bindings().len(),
        )?;
        let mut scratch = 0;
        for binding in self.catalog.bindings() {
            let encrypted = binding.encryption().ok_or_else(invalid_binding)?;
            let strings = checked_add(
                binding.index_id().as_str().len(),
                checked_add(
                    encrypted.encrypted_manifest_digest.algorithm.len(),
                    encrypted.encrypted_manifest_digest.value.len(),
                )?,
            )?;
            scratch = scratch.max(checked_add(strings, 512)?);
        }
        for binding in self.retention.bindings() {
            let encrypted = binding.encryption().ok_or_else(invalid_binding)?;
            let strings = checked_add(
                crate::engine::retention_runtime::RETENTION_ARTIFACT_INDEX_ID.len(),
                checked_add(
                    encrypted.encrypted_manifest_digest.algorithm.len(),
                    encrypted.encrypted_manifest_digest.value.len(),
                )?,
            )?;
            scratch = scratch.max(checked_add(strings, 512)?);
        }
        let bytes = checked_add(
            size_of::<AuthenticatedIndexArtifactBackup>() + 2 * size_of::<usize>() + 128,
            checked_add(
                checked_mul(count, size_of::<EncryptedArtifactExportSnapshot>())?,
                checked_add(scratch, checked_mul(self.marker_path_bytes, 4)?)?,
            )?,
        )?;
        let memory = self
            .parent
            .reserve(bytes)
            .map_err(encrypted_index_artifact_error)?;
        let mut views = Vec::new();
        views
            .try_reserve_exact(count)
            .map_err(|_| allocation_failed())?;
        if views.capacity() != count {
            return Err(allocation_failed());
        }
        for binding in self.catalog.bindings() {
            self.deadline.check().map_err(|_| Error::DeadlineExceeded)?;
            let encrypted = binding.encryption().ok_or_else(invalid_binding)?;
            let physical = EncryptedArtifactPhysicalBinding::new(
                encrypted.format_version,
                encrypted.encrypted_manifest_digest.clone(),
            )
            .map_err(encrypted_index_artifact_error)?;
            let key = ArtifactKey {
                index_id: binding.index_id().clone(),
                generation: binding.generation(),
            };
            let view = self
                .store
                .export_snapshot_bound_with_memory(&key, &physical, &self.parent, self.deadline)
                .map_err(encrypted_index_artifact_error)?;
            validate_binding(binding, &view)?;
            views.push(view);
        }
        for binding in self.retention.bindings() {
            self.deadline.check().map_err(|_| Error::DeadlineExceeded)?;
            let encrypted = binding.encryption().ok_or_else(invalid_binding)?;
            let physical = EncryptedArtifactPhysicalBinding::new(
                encrypted.format_version,
                encrypted.encrypted_manifest_digest.clone(),
            )
            .map_err(encrypted_index_artifact_error)?;
            let key = ArtifactKey {
                index_id: cognivium_types::IndexId::parse(
                    crate::engine::retention_runtime::RETENTION_ARTIFACT_INDEX_ID,
                )
                .map_err(encrypted_index_artifact_error)?,
                generation: binding.generation(),
            };
            let view = self
                .store
                .export_snapshot_bound_with_memory(&key, &physical, &self.parent, self.deadline)
                .map_err(encrypted_index_artifact_error)?;
            validate_retention_binding(binding, &view)?;
            views.push(view);
        }
        Ok(AuthenticatedIndexArtifactBackup {
            views,
            capture: self,
            memory,
        })
    }
}

impl AuthenticatedIndexArtifactBackup {
    pub(in crate::engine) fn add_to_plan(mut self, plan: &mut BackupPlan) -> Result<()> {
        let deadline = self
            .capture
            .governor
            .operation_deadline(self.capture.deadline)
            .map_err(encrypted_index_artifact_error)?;
        let mut added = usize::from(!self.views.is_empty());
        for view in &self.views {
            added = checked_add(added, view.files().len())?;
        }
        let mut bytes = plan_nodes_charge(plan.sources().len(), added)?;
        for view in &self.views {
            for (name, path, proof) in view.files() {
                bytes = checked_add(
                    bytes,
                    plan_entry_charge(
                        name.len(),
                        path.as_os_str().len(),
                        checked_add(proof.digest.algorithm.len(), proof.digest.value.len())?,
                    )?,
                )?;
            }
        }
        if !self.views.is_empty() {
            bytes = checked_add(
                bytes,
                plan_entry_charge(
                    "FORMAT".len(),
                    self.capture.marker_path_bytes,
                    "blake3".len() + 64,
                )?,
            )?;
            bytes = checked_add(bytes, 4 * ("blake3".len() + 64))?;
        }
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        self.memory
            .grow(bytes)
            .map_err(encrypted_index_artifact_error)?;
        let owner = Arc::new(self);
        plan.retain_source_owner(owner.clone())
            .map_err(crate::engine::backup::backup_error)?;
        if !owner.views.is_empty() {
            let (path, proof) = owner.capture.store.namespace_marker_source();
            crate::engine::backup::add_source(
                plan,
                "index-artifacts/FORMAT".into(),
                path,
                Some(&proof),
                &owner.capture.governor,
            )?;
        }
        for view in &owner.views {
            for (name, path, proof) in view.files() {
                deadline.check().map_err(|_| Error::DeadlineExceeded)?;
                crate::engine::backup::add_source(
                    plan,
                    format!("index-artifacts/{name}"),
                    path.to_path_buf(),
                    Some(proof),
                    &owner.capture.governor,
                )?;
            }
        }
        owner
            .capture
            .governor
            .operation_deadline(deadline)
            .map_err(encrypted_index_artifact_error)?;
        Ok(())
    }
}

fn validate_binding(
    binding: &CapturedIndexArtifact,
    view: &EncryptedArtifactExportSnapshot,
) -> Result<()> {
    let body = view.logical_body();
    let seed = &body.seed;
    if view.logical_manifest_digest() != binding.manifest_digest()
        || &seed.key.index_id != binding.index_id()
        || seed.key.generation != binding.generation()
        || &seed.provider != binding.provider()
        || seed.format != binding.format()
        || &seed.descriptor_digest != binding.descriptor_digest()
        || &seed.config_digest != binding.config_digest()
        || seed.watermark != binding.artifact_watermark()
        || body.total_bytes != binding.total_bytes()
    {
        return Err(invalid_binding());
    }
    Ok(())
}

fn validate_retention_binding(
    binding: &CapturedRetentionArtifact,
    view: &EncryptedArtifactExportSnapshot,
) -> Result<()> {
    let identity = super::retention_artifacts::Identity {
        generation: binding.generation(),
        provider: binding.provider(),
        major: binding.format().major,
        minor: binding.format().minor,
        descriptor_digest: binding.descriptor_digest(),
        config_digest: binding.config_digest(),
        manifest_digest: binding.manifest_digest(),
        target: binding.target_seq(),
        total_bytes: binding.total_bytes(),
    };
    if !identity.matches(view.logical_body(), view.logical_manifest_digest()) {
        return Err(invalid_binding());
    }
    Ok(())
}

fn plan_entry_charge(name_bytes: usize, path_bytes: usize, digest_bytes: usize) -> Result<usize> {
    checked_add(
        checked_mul(checked_add(name_bytes, "index-artifacts/".len())?, 2)?,
        checked_add(checked_mul(path_bytes, 2)?, digest_bytes)?,
    )
}

pub(super) fn plan_nodes_charge(existing: usize, added: usize) -> Result<usize> {
    if added == 0 {
        return Ok(0);
    }
    let total = checked_add(existing, added)?;
    // Rust 1.98 BTree nodes have <=11 keys; every non-root has >=5.
    // Insertions retain existing nodes. Bound all newly allocated nodes by
    // max final nodes minus min existing nodes, including root splits.
    let maximum_final = checked_add(1, (total - 1) / 5)?;
    let minimum_existing = existing.div_ceil(11);
    let by_population = maximum_final
        .checked_sub(minimum_existing)
        .ok_or_else(allocation_failed)?;
    // For a small append to a large pre-existing tree, use the tighter bound
    // of one split per level and a new root per insert. Branching is >=6;
    // using 5 here conservatively overestimates depth without max_files.
    let mut depth = 2;
    let mut remaining = total;
    while remaining >= 5 {
        remaining /= 5;
        depth = checked_add(depth, 1)?;
    }
    let nodes = by_population.min(checked_mul(added, depth)?);
    checked_mul(nodes, 12 * size_of::<(String, BackupSource)>() + 512)
}
fn checked_add(a: usize, b: usize) -> Result<usize> {
    a.checked_add(b).ok_or_else(allocation_failed)
}
fn checked_mul(a: usize, b: usize) -> Result<usize> {
    a.checked_mul(b).ok_or_else(allocation_failed)
}
fn allocation_failed() -> Error {
    Error::Backpressure {
        code: "ENCRYPTED_ARTIFACT_BACKUP_MEMORY".into(),
        message: "encrypted artifact backup metadata exceeds its original account".into(),
    }
}
fn invalid_binding() -> Error {
    Error::Corruption {
        offset: 0,
        reason: "encrypted artifact differs from captured authenticated Catalog binding".into(),
    }
}
impl std::fmt::Debug for CapturedIndexArtifactBackup {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CapturedIndexArtifactBackup")
            .field("bindings", &self.catalog.bindings().len())
            .field("retention_bindings", &self.retention.bindings().len())
            .finish_non_exhaustive()
    }
}
impl std::fmt::Debug for AuthenticatedIndexArtifactBackup {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthenticatedIndexArtifactBackup")
            .field("generations", &self.views.len())
            .finish_non_exhaustive()
    }
}
