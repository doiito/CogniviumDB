//! Fixed-snapshot, low-cardinality historical-key dependency audit.

use cognivium_index_api::ArtifactKey;
use cognivium_index_artifact_local::EncryptedArtifactPhysicalBinding;
use cognivium_recovery_pack_local::EncryptedPackReadExpectation;
use cognivium_resource_governor::IoContext;
use cognivium_types::CommitSeq;
use cognivium_wal::{EncryptedWalReadOnly, WalRetentionAnchor};

use crate::engine::encrypted_replication::ENCRYPTED_REPLICATION_DIRECTORY;
use crate::engine::persistence::resource_error;
use crate::engine::replication::replication_error;

use super::super::{
    DatabaseLock, DatabaseLockMode, EncryptedBootstrap, EncryptedBootstrapResources,
    EncryptedHistoryReadContext, EncryptedReadOnlyHistorySource, EncryptedReplayResources,
    LocalStorage, encrypted_root, require_encrypted_index_artifact_bindings,
    validate_encrypted_index_artifact_backup_namespace,
};
use super::*;

mod artifact_inputs;
#[cfg(test)]
mod test_probe;

#[derive(Debug, PartialEq, Eq)]
struct CapturedLocalDependencies {
    head: u64,
    storage: cognivium_storage_local::StorageKeyDependencySnapshot,
    wal: cognivium_wal::EncryptedWalKeyDependencySnapshot,
    recovery_pack_uses_historical_key: bool,
    recovery_pack_version_owners: usize,
    recovery_pack_owner_epoch: u64,
    artifacts: artifact_inputs::Captured,
    replication: cognivium_replication_encrypted_local::EncryptedReplicationKeyDependencyCapture,
}

impl EncryptedDatabaseRuntime {
    #[cfg(test)]
    pub(in crate::engine) fn test_at_key_audit_scan<T>(
        &self,
        mut hook: impl FnMut(usize) + 'static,
        run: impl FnOnce() -> T,
    ) -> T {
        let original = self.test_retention_artifact_store().unwrap();
        test_probe::with(
            Box::new(move |store, bytes| {
                assert!(Arc::ptr_eq(&original, store));
                hook(bytes);
            }),
            run,
        )
    }

    pub(in crate::engine) fn key_dependency_snapshot(
        &self,
    ) -> Result<crate::engine::EncryptedKeyDependencySnapshot> {
        let (_maintenance, recovered_maintenance_poison) = self.background_maintenance_guard()?;
        let mut work = {
            let inner = self.lock()?;
            audit_work(inner.replayed.config.retention_runtime)
        };
        let (captured, store) = self.capture_local_key_dependencies(&mut work)?;
        if recovered_maintenance_poison {
            // This lock owns no physical state. Clear only after all durable
            // owner fences have authenticated successfully.
            self.background_maintenance.clear_poison();
        }

        let report = summarize_key_dependencies(&captured, store.as_ref(), &mut work)?;
        #[cfg(test)]
        test_probe::scanned(&store, captured.artifacts.retained_bytes());
        #[cfg(feature = "fault-injection")]
        if let Some(controller) = self.key_dependency_audit_fault_controller()? {
            controller
                .hit(crate::engine::EncryptedKeyDependencyAuditFaultPoint::AfterIndexScan)
                .map_err(|_| Error::Backpressure {
                    code: "ENCRYPTION_DEPENDENCY_AUDIT_FAULT".into(),
                    message: "encrypted key dependency audit test boundary failed".into(),
                })?;
        }
        let (current, current_store) = self.capture_local_key_dependencies(&mut work)?;
        if !Arc::ptr_eq(&store, &current_store) {
            return Err(stale());
        }
        work.check_deadline()
            .map_err(retention_runtime::runtime_error)?;
        require_unchanged(&captured, &current)?;
        Ok(report)
    }

    #[cfg(feature = "fault-injection")]
    fn key_dependency_audit_fault_controller(
        &self,
    ) -> Result<Option<crate::engine::EncryptedKeyDependencyAuditFaultController>> {
        Ok(self
            .lock()?
            .replayed
            .config
            .key_dependency_audit_faults
            .clone())
    }

    fn capture_local_key_dependencies(
        &self,
        work: &mut ResourceBudget,
    ) -> Result<(
        CapturedLocalDependencies,
        Arc<cognivium_index_artifact_local::EncryptedLocalArtifactStore>,
    )> {
        work.check_deadline()
            .map_err(retention_runtime::runtime_error)?;
        let inner = self.lock()?;
        let head = common_ready_head_locked(&inner)?;
        require_commit_owners(&inner)?;
        let storage = inner
            .replayed
            .storage
            .encrypted_key_dependency_snapshot()
            .map_err(storage_error)?;
        let wal = inner
            .replayed
            .wal
            .access()?
            .key_dependency_snapshot()
            .map_err(crate::wal::map_error)?;
        let recovery_pack_uses_historical_key = recovery_pack_dependency(&inner)?;
        let (recovery_pack_version_owners, recovery_pack_owner_epoch) =
            inner.replayed.pack_owners.key_snapshot()?;
        let artifacts = artifact_inputs::capture(
            &inner.replayed.state,
            &inner.replayed.backup_catalog_memory,
            work,
        )?;
        let replication = self.encrypted_replication.key_dependency_capture(head)?;
        Ok((
            CapturedLocalDependencies {
                head,
                storage,
                wal,
                recovery_pack_uses_historical_key,
                recovery_pack_version_owners,
                recovery_pack_owner_epoch,
                artifacts,
                replication,
            },
            inner.replayed.artifact_store.clone(),
        ))
    }
}

impl EncryptedBootstrap {
    /// Authenticates every local encrypted owner while holding only the
    /// existing root's shared lock. No writable owner or repair capability is
    /// constructed by this operation.
    pub(in crate::engine) fn inspect_key_dependencies(
        config: &crate::engine::DatabaseConfig,
        resources: &EncryptedBootstrapResources,
        replay: &EncryptedReplayResources<'_>,
    ) -> Result<crate::engine::EncryptedKeyDependencySnapshot> {
        let mut work = audit_work(config.retention_runtime);
        resources.require_shared_io_domain()?;
        if resources.wal_config != config.wal || resources.storage_config != config.storage {
            return Err(Error::InvalidInput(
                "encrypted dependency inspection resources differ from database policy".into(),
            ));
        }

        let context = IoContext::commit_recovery();
        let _lock = DatabaseLock::acquire_with_mode(
            &config.data_dir,
            &resources.governor,
            context,
            DatabaseLockMode::ExistingReadOnly,
        )?;
        encrypted_root::validate(
            &config.data_dir,
            resources.root.database_id,
            &resources.governor,
            context,
        )?;
        encrypted_root::require_only_root_entries(
            &config.data_dir,
            &[
                "LOCK",
                "FORMAT",
                "DATABASE_ID",
                "wal",
                "base",
                "recovery-encrypted",
                "index-artifacts",
                "projection-scratch",
                ENCRYPTED_REPLICATION_DIRECTORY,
            ],
            &resources.governor,
            context,
        )?;

        let wal = EncryptedWalReadOnly::open_existing_with_resources(
            &config.data_dir,
            resources.wal_resources(),
        )
        .map_err(crate::wal::map_error)?;
        let head = wal.head();
        let wal_dependencies = wal
            .key_dependency_snapshot()
            .map_err(crate::wal::map_error)?;
        let historical_keys: Vec<_> = resources
            .root
            .historical_key_ids
            .iter()
            .map(String::as_str)
            .collect();
        let storage_root =
            EncryptedBootstrapResources::storage_root(&resources.root, &historical_keys);
        let storage = LocalStorage::open_existing_encrypted_read_only_with_resources(
            &config.data_dir,
            resources.storage_config.clone(),
            resources.storage_resources.clone(),
            resources.provider.as_ref(),
            storage_root,
        )
        .map_err(storage_error)?;
        let storage_dependencies = storage
            .encrypted_key_dependency_snapshot()
            .map_err(storage_error)?;
        let history = EncryptedReadOnlyHistorySource {
            wal: &wal,
            read: EncryptedHistoryReadContext {
                database_dir: &config.data_dir,
                pack_config: &config.recovery.pack,
                governor: &resources.governor,
                page_codecs: &replay.page_codecs,
                provider: resources.provider.as_ref(),
                root: &resources.root,
                memory: replay.catalog_memory,
            },
        };
        let (storage, state, unresolved) =
            crate::engine::initialization::encrypted_replay::replay_storage_suffix_read_only(
                &history,
                storage,
                config,
                replay.page_codecs.clone(),
                replay.proof_memory.clone(),
                replay.catalog_memory,
                replay.replay_memory,
            )?;
        if state.commit_seq != head || storage.head().map_err(storage_error)? != CommitSeq(head) {
            return Err(Error::Corruption {
                offset: 0,
                reason: "encrypted dependency inspection owner heads disagree".into(),
            });
        }
        let checkpoint = wal.settlement_checkpoint().map_err(crate::wal::map_error)?;
        match (unresolved, checkpoint) {
            (None, None) => {}
            (Some(verified), Some(checkpoint))
                if verified.wal_head == checkpoint.covered_head
                    && verified.range_count == checkpoint.covered_range_count
                    && verified.record_count == checkpoint.record_count
                    && verified.digest == checkpoint.replay_digest => {}
            _ => {
                return Err(Error::Corruption {
                    offset: 0,
                    reason: "encrypted dependency inspection settlement proof differs".into(),
                });
            }
        }

        require_encrypted_index_artifact_bindings(&state)?;
        let artifact_store = resources.open_existing_artifact_store_read_only(&config.data_dir)?;
        validate_encrypted_index_artifact_backup_namespace(&state, &artifact_store, true)?;
        let replication_deadline = config.encrypted_replication.owner_deadline();
        let (replication_io, _replication_observer) = resources
            .governor
            .observe_operation(
                &resources.encrypted_replication_control_memory,
                config.encrypted_replication.operation_io_limits,
                replication_deadline,
            )
            .map_err(resource_error)?;
        let replication =
            cognivium_replication_encrypted_local::EncryptedSourceControl::inspect_key_dependencies(
                &config.data_dir.join(ENCRYPTED_REPLICATION_DIRECTORY),
                replication_io,
                config.encrypted_replication.storage,
                resources.provider.clone(),
                resources.root.database_id,
                resources.root.security_domain,
                resources.root.active_key_id.clone(),
                allowed_replication_key_ids(&resources.root)?,
                crate::engine::backup::hook_trust_snapshot_digest(config)?,
                resources.encrypted_replication_control_memory.clone(),
                replication_deadline,
            )
            .map_err(replication_error)?;
        let captured = CapturedLocalDependencies {
            head,
            storage: storage_dependencies,
            wal: wal_dependencies,
            recovery_pack_uses_historical_key: recovery_pack_dependency_from_anchor(
                wal.retention_anchor(),
                wal.retention_anchor_epoch(),
                config,
                &resources.root,
            )?,
            artifacts: artifact_inputs::capture(&state, replay.catalog_memory, &mut work)?,
            recovery_pack_version_owners: 0,
            recovery_pack_owner_epoch: 0,
            replication:
                cognivium_replication_encrypted_local::EncryptedReplicationKeyDependencyCapture::from_inspected_snapshot(
                    replication,
                ),
        };
        summarize_key_dependencies(&captured, &artifact_store, &mut work)
    }
}

fn allowed_replication_key_ids(root: &super::super::EncryptedBootstrapRoot) -> Result<Vec<String>> {
    let count = root
        .historical_key_ids
        .len()
        .checked_add(1)
        .ok_or_else(count_overflow)?;
    let mut allowed = Vec::new();
    allowed
        .try_reserve_exact(count)
        .map_err(|_| allocation_failed("replication key policy"))?;
    allowed.push(root.active_key_id.clone());
    allowed.extend(root.historical_key_ids.iter().cloned());
    Ok(allowed)
}

fn audit_artifact_error(error: cognivium_common::StableError, deadline: Deadline) -> Error {
    // A tighter device wait can expire while the audit still has time left.
    if matches!(
        error.code.as_str(),
        "IO_ADMISSION_TIMEOUT" | "IO_OPERATION_DEADLINE"
    ) && deadline.check().is_err()
    {
        return Error::DeadlineExceeded;
    }
    super::super::encrypted_index_artifact_error(error)
}

fn summarize_key_dependencies(
    captured: &CapturedLocalDependencies,
    store: &cognivium_index_artifact_local::EncryptedLocalArtifactStore,
    work: &mut ResourceBudget,
) -> Result<crate::engine::EncryptedKeyDependencySnapshot> {
    let replication = captured.replication.snapshot();
    let mut index_historical_generations = 0_u64;
    let mut index_historical_files = 0_u64;
    let mut retention_historical_generations = 0_u64;
    let mut retention_historical_files = 0_u64;
    for binding in captured.artifacts.rows() {
        let dependency = store
            .key_dependency_snapshot_bound_validated_controlled(
                &binding.key,
                &binding.physical,
                work,
                |body, digest| binding.validate(body, digest),
            )
            .map_err(|error| audit_artifact_error(error, work.deadline()))?;
        let (generations, files) = match binding.kind {
            artifact_inputs::Kind::Index => (
                &mut index_historical_generations,
                &mut index_historical_files,
            ),
            artifact_inputs::Kind::Retention => (
                &mut retention_historical_generations,
                &mut retention_historical_files,
            ),
        };
        if dependency.historical_files > 0 {
            *generations = generations.checked_add(1).ok_or_else(count_overflow)?;
        }
        *files = files
            .checked_add(u64::try_from(dependency.historical_files).map_err(|_| count_overflow())?)
            .ok_or_else(count_overflow)?;
    }

    let storage_historical_files =
        u64::try_from(captured.storage.historical_files).map_err(|_| count_overflow())?;
    let local_retirement_ready = captured.storage.retirement_ready()
        && captured.wal.retirement_ready()
        && !captured.recovery_pack_uses_historical_key
        && captured.recovery_pack_version_owners == 0
        && index_historical_files == 0
        && retention_historical_files == 0
        && replication.local_retirement_ready;
    Ok(crate::engine::EncryptedKeyDependencySnapshot {
        snapshot_seq: captured.head,
        storage_generation: captured.storage.generation,
        storage_historical_files,
        storage_control_uses_historical_key: captured.storage.control_uses_historical_key,
        storage_historical_version_owners: u64::try_from(
            captured.storage.historical_version_owners,
        )
        .map_err(|_| count_overflow())?,
        wal_historical_objects: captured.wal.historical_objects,
        recovery_pack_uses_historical_key: captured.recovery_pack_uses_historical_key,
        recovery_pack_historical_version_owners: u64::try_from(
            captured.recovery_pack_version_owners,
        )
        .map_err(|_| count_overflow())?,
        index_historical_generations,
        index_historical_files,
        retention_historical_generations,
        retention_historical_files,
        replication_source_head_historical_objects: replication.source_head_historical_objects,
        replication_retention_head_historical_objects: replication
            .retention_head_historical_objects,
        replication_catalog_historical_objects: replication.catalog_historical_objects,
        replication_package_manifest_historical_objects: replication
            .package_manifest_historical_objects,
        replication_package_payload_historical_objects: replication
            .package_payload_historical_objects,
        replication_historical_control_snapshot_owners: replication
            .historical_control_snapshot_owners,
        replication_historical_catalog_snapshot_owners: replication
            .historical_catalog_snapshot_owners,
        replication_retirement_ready: replication.local_retirement_ready,
        local_retirement_ready,
        external_backup_attestation_required: true,
    })
}

fn audit_work(config: retention_runtime::RetentionRuntimeConfig) -> ResourceBudget {
    ResourceBudget::new(
        config.open_candidate_budget,
        config.open_io_budget_bytes,
        Deadline::after(Duration::from_millis(config.open_timeout_millis)),
    )
}

fn recovery_pack_dependency(inner: &Inner) -> Result<bool> {
    let owner = {
        let wal = inner.replayed.wal.access()?;
        inner
            .replayed
            .pack_owners
            .current(wal.retention_anchor(), wal.retention_anchor_epoch())?
    };
    Ok(owner.is_some_and(|o| o.descriptor().key_id != inner.replayed.backup_root.active_key_id))
}

fn recovery_pack_dependency_from_anchor(
    anchor: Option<&WalRetentionAnchor>,
    epoch: Option<u64>,
    config: &crate::engine::DatabaseConfig,
    root: &super::super::EncryptedBootstrapRoot,
) -> Result<bool> {
    let Some(anchor) = anchor else {
        return Ok(false);
    };
    let epoch = epoch.ok_or_else(|| Error::Corruption {
        offset: 0,
        reason: "encrypted recovery pack anchor epoch is missing".into(),
    })?;
    let mut allowed_keys = Vec::new();
    let allowed_key_count = root
        .historical_key_ids
        .len()
        .checked_add(1)
        .ok_or_else(count_overflow)?;
    allowed_keys
        .try_reserve_exact(allowed_key_count)
        .map_err(|_| allocation_failed("key policy"))?;
    allowed_keys.push(root.active_key_id.as_str());
    allowed_keys.extend(root.historical_key_ids.iter().map(String::as_str));
    let descriptor = crate::engine::recovery_pack::encrypted_anchor::descriptor_from_anchor(
        anchor,
        &config.recovery.pack,
        EncryptedPackReadExpectation {
            database_id: root.database_id,
            security_domain: root.security_domain,
            generation: epoch,
            allowed_key_ids: &allowed_keys,
        },
    )?;
    Ok(descriptor.key_id != root.active_key_id)
}

fn stale() -> Error {
    Error::Backpressure {
        code: "ENCRYPTION_DEPENDENCY_AUDIT_STALE".into(),
        message: "encrypted key dependency audit changed during capture".into(),
    }
}

fn require_unchanged(
    captured: &CapturedLocalDependencies,
    current: &CapturedLocalDependencies,
) -> Result<()> {
    if current == captured {
        Ok(())
    } else {
        Err(stale())
    }
}

fn count_overflow() -> Error {
    Error::Backpressure {
        code: "ENCRYPTION_DEPENDENCY_AUDIT_LIMIT".into(),
        message: "encrypted key dependency audit count exceeds its limit".into(),
    }
}

fn allocation_failed(owner: &str) -> Error {
    Error::Backpressure {
        code: "MEMORY_ALLOCATION_FAILED".into(),
        message: format!("encrypted dependency audit {owner} allocation failed"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn audit_distinguishes_device_wait_from_request_expiry_and_corruption() {
        let expired = Deadline::after(Duration::ZERO);
        for code in ["IO_ADMISSION_TIMEOUT", "IO_OPERATION_DEADLINE"] {
            let error = cognivium_common::StableError {
                code: code.into(),
                message: "I/O timed out".into(),
                retryable: true,
            };
            assert!(matches!(
                audit_artifact_error(error.clone(), Deadline::unbounded()),
                Error::Backpressure { code: actual, .. } if actual == code
            ));
            assert!(matches!(
                audit_artifact_error(error, expired),
                Error::DeadlineExceeded
            ));
        }
        let corruption =
            cognivium_common::StableError::new("ARTIFACT_CORRUPT", "invalid inventory");
        assert!(matches!(
            audit_artifact_error(corruption, expired),
            Error::Corruption { .. }
        ));
    }

    fn captured() -> CapturedLocalDependencies {
        CapturedLocalDependencies {
            head: 7,
            storage: cognivium_storage_local::StorageKeyDependencySnapshot {
                generation: 3,
                historical_files: 2,
                control_uses_historical_key: true,
                historical_version_owners: 3,
                version_owner_epoch: 2,
            },
            wal: cognivium_wal::EncryptedWalKeyDependencySnapshot {
                historical_objects: 4,
            },
            recovery_pack_uses_historical_key: true,
            recovery_pack_version_owners: 2,
            recovery_pack_owner_epoch: 3,
            artifacts: artifact_inputs::empty_for_test(),
            replication:
                cognivium_replication_encrypted_local::EncryptedReplicationKeyDependencyCapture::empty(),
        }
    }

    fn assert_stale(current: CapturedLocalDependencies) {
        let error = require_unchanged(&captured(), &current).unwrap_err();
        assert!(matches!(
            error,
            Error::Backpressure { ref code, .. }
                if code == "ENCRYPTION_DEPENDENCY_AUDIT_STALE"
        ));
    }

    #[test]
    fn every_captured_owner_change_is_stale() {
        require_unchanged(&captured(), &captured()).unwrap();

        let mut head = captured();
        head.head += 1;
        assert_stale(head);

        let mut storage = captured();
        storage.storage.generation += 1;
        assert_stale(storage);

        let mut owners = captured();
        owners.storage.historical_version_owners += 1;
        assert_stale(owners);

        let mut epoch = captured();
        epoch.storage.version_owner_epoch += 1;
        assert_stale(epoch);

        let mut wal = captured();
        wal.wal.historical_objects -= 1;
        assert_stale(wal);

        let mut pack = captured();
        pack.recovery_pack_uses_historical_key = false;
        assert_stale(pack);

        let mut owners = captured();
        owners.recovery_pack_version_owners += 1;
        assert_stale(owners);
        let mut epoch = captured();
        epoch.recovery_pack_owner_epoch += 1;
        assert_stale(epoch);

        let mut index = captured();
        index.artifacts = artifact_inputs::changed_for_test();
        assert_stale(index);

        let mut replication = captured();
        replication.replication =
            cognivium_replication_encrypted_local::EncryptedReplicationKeyDependencyCapture::from_inspected_snapshot(
                cognivium_replication_encrypted_local::EncryptedReplicationKeyDependencySnapshot {
                    source_head_historical_objects: 1,
                    local_retirement_ready: false,
                    ..cognivium_replication_encrypted_local::EncryptedReplicationKeyDependencySnapshot::empty()
                },
            );
        assert_stale(replication);
    }
}
