//! Real first installation. Some/rollback require their own old-slot protocol.
use super::*;
use crate::engine::encrypted_index_commit::{CommitFault, FirstActivationPlanning};
use crate::engine::retention_control::{RetentionManageScope, RetentionWriteReceipt, write};
use cognivium_retention_control_api::RetentionSwitchRequest;
#[cfg(test)]
mod probe;

impl EncryptedDatabaseRuntime {
    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn activate_first_retention_generation(
        &self,
        key: &str,
        request: RetentionSwitchRequest,
        scope: &RetentionManageScope,
        caller: Deadline,
        response_memory: MemoryReservation,
        authorization: Option<&dyn crate::QueryIdentityVerifier>,
    ) -> Result<RetentionWriteReceipt> {
        self.activate_first_retention_generation_with_response(
            key,
            request,
            scope,
            caller,
            || Ok(response_memory),
            authorization,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn activate_first_retention_generation_with_response(
        &self,
        key: &str,
        request: RetentionSwitchRequest,
        scope: &RetentionManageScope,
        caller: Deadline,
        reserve_response: impl FnOnce() -> Result<MemoryReservation>,
        authorization: Option<&dyn crate::QueryIdentityVerifier>,
    ) -> Result<RetentionWriteReceipt> {
        write::validate_identity("system", key)?;
        request.validate(false).map_err(write::invalid)?;
        if request.expected_active.is_some() {
            return Err(conflict());
        }
        let deadline = write::deadline(caller, request.limits.deadline_ms)?;
        if let Some(authorization) = authorization {
            authorization.verify(deadline)?;
        }
        let response_memory = reserve_response()?;
        let digest = write::switch_digest(scope, request, false);
        {
            let inner = self.lock_business_admission(Some(deadline))?;
            write::validate_switch_limits(inner.replayed.config.retention_runtime, request.limits)?;
            require_commit_owners(&inner)?;
            common_ready_head_locked(&inner)?;
            if let Some(response) = inner.coordinator.replay_for_request(
                &inner.replayed.state,
                "system",
                key,
                &digest,
            )? {
                return write::receipt(response, RetentionLifecycleState::Active, response_memory);
            }
            if inner._retention.is_some() {
                return Err(conflict());
            }
        }
        let permit = self.retention_operations.try_acquire()?;
        let request = RetentionCatchUpRequest {
            generation: request.generation,
            limits: request.limits,
        };
        let capture = self.capture_retention_switch(&request, deadline)?;
        let caught = self.open_retention_session(&request, response_memory, permit, capture)?;
        let io = caught.io.clone();
        run_operation(&io, || consume(caught, key, scope, &digest, authorization))
    }
}

fn consume(
    mut caught: CaughtUp<'_>,
    key: &str,
    scope: &RetentionManageScope,
    digest: &str,
    authorization: Option<&dyn crate::QueryIdentityVerifier>,
) -> Result<RetentionWriteReceipt> {
    if caught.context.active.is_some()
        || caught.context.expected != cognivium_retention_catalog::RetentionOpenState::Ready
    {
        return Err(conflict());
    }
    let owner = caught.owner;
    let (head, _) = caught
        .context
        .snapshot_current(owner, &caught.registry, &caught.work)?;
    caught.context.require_tail_limit(head, caught.limits)?;
    caught.candidate.advance(
        caught.context.source.as_ref(),
        caught.registry.factory_registry().memory(),
        head,
        caught.limits.maximum_tail_commits,
        &mut caught.work,
    )?;
    let planning =
        FirstActivationPlanning::reserve(&caught.context.transaction, key, scope.subject())?;
    // The post-WAL Active record clone is also prepaid, from the original parent.
    let _active_memory = caught
        .registry
        .factory_registry()
        .memory()
        .reserve(
            caught
                .context
                .record
                .clone_admission_bytes()
                .map_err(runtime_error)?,
        )
        .map_err(runtime_error)?;
    let seq = head.0.checked_add(1).ok_or_else(conflict)?;
    let record = super::switch_record::make(
        key,
        scope,
        digest,
        caught.context.record.descriptor.generation,
        None,
        seq,
        false,
    );
    let candidate = caught.candidate.prepare_first_activation(
        &record,
        caught.registry.factory_registry().memory(),
        &mut caught.work,
    )?;
    let source = caught.context.source.clone();
    // Every published holder and provider remains outside all following guards,
    // including refusal/unwind. The original source sponsor outlives the holder.
    let mut held = None;
    let inner = owner.root_upgrade_guard()?;
    let (current, _) =
        caught
            .context
            .require_current_locked(owner, &inner, &caught.registry, &caught.work)?;
    if current != head {
        return Err(conflict());
    }
    let prepared = inner.coordinator.prepare_first_retention_activation(
        &*inner.replayed.wal.access()?,
        &source,
        &inner.replayed.state,
        &caught.context.transaction,
        record,
        &candidate,
        planning,
        caught.work.deadline(),
    )?;
    let (inner, mut prepared) =
        owner.resume_owned_plan(inner, prepared, &caught.context.transaction)?;
    let (current, _) =
        caught
            .context
            .require_current_locked(owner, &inner, &caught.registry, &caught.work)?;
    if current != head {
        return Err(conflict());
    }
    inner.coordinator.validate_first_retention_activation(
        &source,
        &inner.replayed.state,
        &caught.context.transaction,
        &prepared,
    )?;
    let mut task = inner
        .replayed
        .wal
        .reserve(head.0, &caught.context.transaction)?;
    let mut visibility = inner.coordinator.begin_retention_switch_visibility()?;
    drop(inner);
    if let Some(authorization) = authorization {
        authorization.verify(caught.work.deadline())?;
    }
    {
        let inner = owner.root_upgrade_guard()?;
        inner
            .coordinator
            .require_reserved_retention_switch(&visibility)?;
        require_original(&caught.context, owner, &inner, &caught.registry, head)?;
        caught.work.check_deadline().map_err(runtime_error)?;
    }
    if let Err(error) = task.run(|wal| prepared.persist_first_activation_wal(wal, &mut visibility))
    {
        let result = {
            let mut inner = owner.lock()?;
            inner.coordinator.record_external_wal_error(Err(error))
        };
        return result;
    }
    #[cfg(test)]
    let before_tail = caught.io.receipt().map_err(runtime_error)?;
    #[cfg(test)]
    owner.test_retention_after_durable(caught.work.deadline());
    // Waiting for this short join cannot cancel an already durable append.
    let result = (|| {
        let mut inner = owner.lock()?;
        inner
            .coordinator
            .require_durable_retention_switch(&visibility)?;
        require_original(&caught.context, owner, &inner, &caught.registry, head)?;
        let Inner {
            coordinator,
            replayed,
            active,
            ..
        } = &mut *inner;
        let result = task.complete(&replayed.wal, |wal| {
            coordinator.commit_first_retention_activation(
                wal,
                &source,
                &mut replayed.state,
                active,
                prepared,
                &visibility,
                &mut held,
                CommitFault::None,
            )
        });
        drop(inner);
        result
    })();
    drop(task);
    let response = result?;
    let active = {
        let inner = owner.lock()?;
        require_published(
            &caught.context,
            owner,
            &inner,
            &caught.registry,
            seq,
            &visibility,
        )?;
        inner
            .replayed
            .state
            .catalog
            .retention_catalog
            .active()
            .map_err(runtime_error)?
            .ok_or_else(conflict)?
    };
    held.as_ref()
        .ok_or_else(conflict)?
        .require_current(&source)
        .map_err(storage_error)?;
    let certified = candidate.certify(active, source.as_ref())?;
    #[cfg(test)]
    probe::observe(before_tail, caught.io.receipt().map_err(runtime_error)?);
    // This original prepaid registry is still private: refusal/provider Drop
    // here is off Engine. No old Active or durable slot is being discarded.
    let retired = caught.registry.install_switched(certified, None)?;
    drop(retired);
    {
        let mut inner = owner.lock()?;
        require_published(
            &caught.context,
            owner,
            &inner,
            &caught.registry,
            seq,
            &visibility,
        )?;
        held.as_ref()
            .ok_or_else(conflict)?
            .require_current(&source)
            .map_err(storage_error)?;
        let Inner {
            coordinator,
            replayed,
            _retention,
            ..
        } = &mut *inner;
        coordinator.complete_first_retention_binding(
            visibility,
            caught.registry.clone(),
            source.clone(),
            caught.context.transaction.clone(),
            &replayed.state,
        )?;
        *_retention = Some(caught.registry.clone());
    }
    drop(held);
    source
        .finish_encrypted_commit_maintenance()
        .map_err(storage_error)?;
    write::receipt(
        response,
        RetentionLifecycleState::Active,
        caught.response_memory.take().ok_or_else(conflict)?,
    )
}

fn require_original(
    context: &Context,
    owner: &EncryptedDatabaseRuntime,
    inner: &Inner,
    registry: &Arc<ActiveRetentionRuntime>,
    head: CommitSeq,
) -> Result<()> {
    context.require_identity(owner, inner, registry)?;
    require_heads(inner, head.0)?;
    if context.active.is_some()
        || !inner
            .replayed
            .state
            .catalog
            .retention_catalog
            .matches_generation(&context.record)
            .map_err(runtime_error)?
    {
        return Err(conflict());
    }
    Ok(())
}

pub(super) fn require_published(
    context: &Context,
    owner: &EncryptedDatabaseRuntime,
    inner: &Inner,
    registry: &Arc<ActiveRetentionRuntime>,
    seq: u64,
    visibility: &crate::engine::encrypted_index_commit::RetentionSwitchVisibilityPermit,
) -> Result<()> {
    inner
        .coordinator
        .require_durable_retention_switch(visibility)?;
    context.require_identity(owner, inner, registry)?;
    require_heads(inner, seq)?;
    let catalog = &inner.replayed.state.catalog.retention_catalog;
    if catalog
        .read_status()
        .map_err(runtime_error)?
        .active_generation
        != Some(context.record.descriptor.generation)
    {
        return Err(conflict());
    }
    Ok(())
}

pub(super) fn require_heads(inner: &Inner, seq: u64) -> Result<()> {
    inner.replayed.wal.require_readable()?;
    if inner.replayed.wal.head() != seq
        || inner.replayed.storage.head().map_err(storage_error)?.0 != seq
        || inner.replayed.state.commit_seq != seq
    {
        return Err(conflict());
    }
    Ok(())
}

#[cfg(test)]
pub(super) fn observe_tail(
    before: cognivium_resource_governor::DeviceIoOperationReceipt,
    after: cognivium_resource_governor::DeviceIoOperationReceipt,
) {
    probe::observe(before, after);
}
