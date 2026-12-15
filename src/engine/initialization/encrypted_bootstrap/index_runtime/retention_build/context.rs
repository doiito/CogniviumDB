use super::*;
use crate::engine::projection_migration::ProjectionMigrationConfig;
use cognivium_envelope_crypto::KeyProvider;
use cognivium_resource_governor::DeviceIoGovernor;
use cognivium_retention_catalog::RetentionGenerationRecord;
use cognivium_storage_local::LocalStorage;
use std::path::PathBuf;

pub(super) struct Context {
    pub building: RetentionGenerationRecord,
    pub source: Arc<LocalStorage>,
    pub store: Arc<EncryptedLocalArtifactStore>,
    pub memory: SharedMemoryBudget,
    pub governor: DeviceIoGovernor,
    pub config: retention_runtime::RetentionRuntimeConfig,
    pub projection: ProjectionMigrationConfig,
    pub directory: PathBuf,
    pub provider: Arc<dyn KeyProvider>,
    pub key_id: String,
    pub database_id: [u8; 16],
    pub security_domain: [u8; 16],
    pub deadline: Deadline,
    pub candidates: usize,
    _memory: MemoryReservation,
}

impl EncryptedDatabaseRuntime {
    /// The original Catalog and account are captured together; all real scans,
    /// sort/file/KMS work and destruction of their owners happen after unlock.
    pub(super) fn capture_retention_build(&self, request: &BuildRequest<'_>) -> Result<Context> {
        let inner = self.root_upgrade_guard()?;
        require_commit_owners(&inner)?;
        common_ready_head_locked(&inner)?;
        let original = &inner.replayed;
        let config = original.config.retention_runtime;
        let candidates = config.validate_build_request(
            request.limits,
            original.config.resources.retained_memory_hard_bytes,
        )?;
        let deadline = request.deadline.min(Deadline::after(Duration::from_millis(
            request.limits.deadline_ms,
        )));
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        let memory = original.backup_catalog_memory.clone();
        let charge = (2 * cognivium_retention_runtime::MAX_RETENTION_CONFIG_BYTES + 16 * 1024)
            .checked_add(std::mem::size_of::<Context>())
            .and_then(|n| n.checked_add(original.database_dir.as_os_str().len()))
            .ok_or_else(|| {
                Error::InvalidInput("Retention capture metadata size overflows".into())
            })?;
        let fee = memory
            .reserve(charge)
            .map_err(retention_runtime::runtime_error)?;
        let building = original
            .state
            .catalog
            .retention_catalog
            .get(Generation(request.generation))
            .map_err(retention_runtime::runtime_error)?
            .ok_or(Error::NotFound)?;
        if building.state != RetentionLifecycleState::Building || building.artifact.is_some() {
            return Err(lifecycle_error());
        }
        Ok(Context {
            building,
            source: original.storage.clone(),
            store: original.artifact_store.clone(),
            memory,
            governor: original.backup_governor.clone(),
            config,
            projection: original.config.projection_migration.clone(),
            directory: original.database_dir.clone(),
            provider: original.backup_provider.clone(),
            key_id: original.backup_root.active_key_id.clone(),
            database_id: original.backup_root.database_id,
            security_domain: original.backup_root.security_domain,
            deadline,
            candidates,
            _memory: fee,
        })
    }

    pub(super) fn require_build_current(&self, context: &Context) -> Result<()> {
        let inner = self.root_upgrade_guard()?;
        require_commit_owners(&inner)?;
        common_ready_head_locked(&inner)?;
        if !Arc::ptr_eq(&context.store, &inner.replayed.artifact_store)
            || !Arc::ptr_eq(&context.source, &inner.replayed.storage)
            || !context
                .memory
                .shares_account(&inner.replayed.backup_catalog_memory)
            || !inner
                .replayed
                .state
                .catalog
                .retention_catalog
                .matches_generation(&context.building)
                .map_err(retention_runtime::runtime_error)?
        {
            return Err(lifecycle_error());
        }
        context
            .deadline
            .check()
            .map_err(|_| Error::DeadlineExceeded)
    }
}

fn lifecycle_error() -> Error {
    Error::CodedConflict {
        code: "RETENTION_LIFECYCLE_CONFLICT".into(),
        message: "retention generation is no longer the frozen Building generation".into(),
    }
}
