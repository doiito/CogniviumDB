use super::*;
use crate::engine::retention_control::write;
use cognivium_index_artifact_local::EncryptedLocalArtifactStore;
use cognivium_resource_governor::DeviceIoOperationLimits;
use cognivium_retention_catalog::{RetentionGenerationRecord, RetentionOpenState};
use cognivium_storage_local::LocalStorage;

pub(super) struct Context {
    pub record: RetentionGenerationRecord,
    pub source: Arc<LocalStorage>,
    pub store: Arc<EncryptedLocalArtifactStore>,
    pub active: Option<Arc<ActiveRetentionRuntime>>,
    pub config: retention_runtime::RetentionRuntimeConfig,
    pub expected: RetentionOpenState,
    memory: SharedMemoryBudget,
    pub(super) transaction: SharedMemoryBudget,
    // Keeps the exact original allocation distinguishable, including with a
    // shared parent and identical history. The context fee outlives this Weak.
    registry_origin: Option<std::sync::Weak<ActiveRetentionRuntime>>,
    _metadata: MemoryReservation,
}

impl EncryptedDatabaseRuntime {
    pub(super) fn capture_retention_catch_up(
        &self,
        request: &RetentionCatchUpRequest,
        caller: Deadline,
    ) -> Result<(
        Context,
        CommitSeq,
        u64,
        ResourceBudget,
        DeviceIoScopedOperation,
    )> {
        self.capture_retention_context(
            request,
            caller,
            cognivium_resource_governor::DeviceIoGovernor::observe_scoped_read_operation,
        )
    }

    pub(super) fn capture_retention_switch(
        &self,
        request: &RetentionCatchUpRequest,
        caller: Deadline,
    ) -> Result<(
        Context,
        CommitSeq,
        u64,
        ResourceBudget,
        DeviceIoScopedOperation,
    )> {
        // Reject the original read-only grant before allocating a new observer
        // or opening any candidate. Keep the earliest actual outer endpoint.
        let caller = {
            let inner = self.root_upgrade_guard()?;
            inner
                .replayed
                .backup_governor
                .write_operation_deadline(caller)
                .map_err(|error| {
                    if error.code == "IO_OPERATION_READ_ONLY" {
                        Error::Forbidden
                    } else {
                        runtime_error(error)
                    }
                })?
        };
        self.capture_retention_context(
            request,
            caller,
            cognivium_resource_governor::DeviceIoGovernor::observe_scoped_operation,
        )
    }

    fn capture_retention_context(
        &self,
        request: &RetentionCatchUpRequest,
        caller: Deadline,
        observe: fn(
            &cognivium_resource_governor::DeviceIoGovernor,
            &SharedMemoryBudget,
            DeviceIoOperationLimits,
            Deadline,
        ) -> cognivium_common::Result<DeviceIoScopedOperation>,
    ) -> Result<(
        Context,
        CommitSeq,
        u64,
        ResourceBudget,
        DeviceIoScopedOperation,
    )> {
        let inner = self.root_upgrade_guard()?;
        require_commit_owners(&inner)?;
        let head = CommitSeq(common_ready_head_locked(&inner)?);
        let original = &inner.replayed;
        let config = original.config.retention_runtime;
        let limits = request.limits;
        let candidates = write::validate_switch_limits(config, limits)?;
        let deadline = write::deadline(caller, limits.deadline_ms)?;
        // Bound covers the original catalog clone and this fixed session before cloning.
        let metadata = self
            .retention_open
            .memory
            .reserve(3 * 64 * 1024 + 16 * 1024 + std::mem::size_of::<CaughtUp<'_>>())
            .map_err(runtime_error)?;
        let record = original
            .state
            .catalog
            .retention_catalog
            .get(Generation(request.generation))
            .map_err(runtime_error)?
            .ok_or(Error::NotFound)?;
        let expected = match record.state {
            RetentionLifecycleState::Ready => RetentionOpenState::Ready,
            RetentionLifecycleState::Active => RetentionOpenState::Active,
            RetentionLifecycleState::Retired => RetentionOpenState::Retired,
            _ => return Err(conflict()),
        };
        record
            .validate_for_open(expected, head)
            .map_err(runtime_error)?;
        if record.clone_admission_bytes().map_err(runtime_error)? > metadata.bytes() {
            return Err(conflict());
        }
        let revision = original
            .state
            .catalog
            .retention_catalog
            .summary()
            .map_err(runtime_error)?
            .revision;
        let context = Context {
            record,
            source: original.storage.clone(),
            store: original.artifact_store.clone(),
            active: inner._retention.clone(),
            config,
            expected,
            memory: self.retention_open.memory.clone(),
            transaction: inner.transaction_memory.clone(),
            registry_origin: None,
            _metadata: metadata,
        };
        let governor = original.backup_governor.clone();
        drop(inner);
        context.require_tail_limit(head, limits)?;
        let mut work = ResourceBudget::new(candidates, limits.maximum_logical_io_bytes, deadline);
        work.consume_candidates(1).map_err(runtime_error)?;
        let bytes = context
            .record
            .artifact
            .as_ref()
            .ok_or_else(conflict)?
            .total_bytes;
        work.ensure_io(bytes).map_err(runtime_error)?;
        if limits.maximum_device_io_bytes < bytes {
            return Err(Error::Backpressure {
                code: "RETENTION_CATCH_UP_LIMIT".into(),
                message: "device byte budget cannot cover the declared artifact".into(),
            });
        }
        let io = observe(
            &governor,
            &context.memory,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: limits.maximum_device_io_bytes,
                maximum_metadata_operations: limits.maximum_metadata_operations,
            },
            deadline,
        )
        .map_err(runtime_error)?;
        Ok((context, head, revision, work, io))
    }
}

impl Context {
    pub(super) fn bind_registry(&mut self, registry: &Arc<ActiveRetentionRuntime>) -> Result<()> {
        if self.registry_origin.is_some()
            || !registry
                .factory_registry()
                .memory()
                .shares_account(&self.memory)
            || self
                .active
                .as_ref()
                .is_some_and(|active| !Arc::ptr_eq(active, registry))
        {
            return Err(conflict());
        }
        self.registry_origin = Some(Arc::downgrade(registry));
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn replace_memory_for_test(&mut self, foreign: &Self) {
        self.memory = foreign.memory.clone();
    }

    pub(super) fn require_tail_limit(
        &self,
        head: CommitSeq,
        limits: RetentionSwitchLimits,
    ) -> Result<()> {
        if head
            .0
            .checked_sub(self.record.watermark.base_seq.0)
            .is_none_or(|n| n > limits.maximum_tail_commits as u64)
        {
            return Err(Error::Backpressure {
                code: "RETENTION_CATCH_UP_LIMIT".into(),
                message: "retention suffix exceeds the original cumulative commit limit".into(),
            });
        }
        Ok(())
    }

    pub(super) fn snapshot_current(
        &self,
        owner: &EncryptedDatabaseRuntime,
        registry: &Arc<ActiveRetentionRuntime>,
        work: &ResourceBudget,
    ) -> Result<(CommitSeq, u64)> {
        work.check_deadline().map_err(runtime_error)?;
        let inner = owner.root_upgrade_guard()?;
        self.require_current_locked(owner, &inner, registry, work)
    }

    pub(super) fn require_current_locked(
        &self,
        owner: &EncryptedDatabaseRuntime,
        inner: &Inner,
        registry: &Arc<ActiveRetentionRuntime>,
        work: &ResourceBudget,
    ) -> Result<(CommitSeq, u64)> {
        work.check_deadline().map_err(runtime_error)?;
        require_commit_owners(inner)?;
        let head = CommitSeq(common_ready_head_locked(inner)?);
        self.require_identity(owner, inner, registry)?;
        let original = &inner.replayed;
        if !original
            .state
            .catalog
            .retention_catalog
            .matches_generation(&self.record)
            .map_err(runtime_error)?
        {
            return Err(conflict());
        }
        let revision = original
            .state
            .catalog
            .retention_catalog
            .summary()
            .map_err(runtime_error)?
            .revision;
        work.check_deadline().map_err(runtime_error)?;
        Ok((head, revision))
    }
    pub(super) fn require_identity(
        &self,
        owner: &EncryptedDatabaseRuntime,
        inner: &Inner,
        registry: &Arc<ActiveRetentionRuntime>,
    ) -> Result<()> {
        let original = &inner.replayed;
        let same_active = match (&self.active, &inner._retention) {
            (Some(a), Some(b)) => Arc::ptr_eq(a, b),
            (None, None) => true,
            _ => false,
        };
        if !same_active
            || self
                .registry_origin
                .as_ref()
                .is_none_or(|origin| origin.as_ptr() != Arc::as_ptr(registry))
            || !registry
                .factory_registry()
                .memory()
                .shares_account(&self.memory)
            || !Arc::ptr_eq(&self.source, &original.storage)
            || !Arc::ptr_eq(&self.store, &original.artifact_store)
            || !self.memory.shares_account(&owner.retention_open.memory)
            || !self.transaction.shares_account(&inner.transaction_memory)
            || self
                .active
                .as_ref()
                .is_some_and(|a| !a.factory_registry().memory().shares_account(&self.memory))
            || self.config != original.config.retention_runtime
        {
            return Err(conflict());
        }
        Ok(())
    }
}
