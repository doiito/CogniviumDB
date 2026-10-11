use cognivium_resource_governor::DeviceIoOperationLimits;
use cognivium_retention_catalog::{RetentionLifecycleState, RetentionOpenState};
use cognivium_types::Generation;

use super::super::write;
use super::*;
use crate::engine::{lock_error, retention_runtime::runtime_error};
use crate::{Error, Result};

pub(super) fn conflict() -> Error {
    Error::CodedConflict {
        code: "RETENTION_SWITCH_CAS".into(),
        message: "retention switch generation, lifecycle, or expected-active changed".into(),
    }
}

pub(in crate::engine::retention_control) fn validate_limits(
    db: &Database,
    limits: cognivium_retention_control_api::RetentionSwitchLimits,
) -> Result<usize> {
    let config = db.config.retention_runtime;
    let candidates = usize::try_from(limits.maximum_candidates).map_err(|_| conflict())?;
    if limits.deadline_ms > config.open_timeout_millis
        || candidates > config.open_candidate_budget
        || limits.maximum_logical_io_bytes > config.open_io_budget_bytes
        || limits.maximum_device_io_bytes > config.open_io_budget_bytes
        || limits.maximum_metadata_operations > config.open_candidate_budget as u64
        || limits.maximum_tail_commits > config.maximum_catch_up_commits
    {
        return Err(Error::InvalidInput(
            "retention switch exceeds configured limits".into(),
        ));
    }
    Ok(candidates)
}

pub(in crate::engine::retention_control) fn request_digest(
    db: &Database,
    tenant: &str,
    key: &str,
    request: RetentionSwitchRequest,
    scope: &RetentionManageScope,
    rollback: bool,
) -> Result<String> {
    write::validate_identity(tenant, key)?;
    request.validate(rollback).map_err(write::invalid)?;
    validate_limits(db, request.limits)?;
    let limits = request.limits;
    let values = [
        request.generation,
        request.expected_active.unwrap_or(0),
        limits.maximum_candidates,
        limits.maximum_logical_io_bytes,
        limits.maximum_device_io_bytes,
        limits.maximum_metadata_operations,
        limits.maximum_tail_commits as u64,
    ]
    .map(u64::to_be_bytes);
    Ok(write::digest(
        scope,
        if rollback { b"rollback" } else { b"activate" },
        &values.each_ref().map(|value| value.as_slice()),
        limits.deadline_ms,
    ))
}

impl Database {
    pub(super) fn begin_retention_switch<'a>(
        &'a self,
        tenant: &str,
        key: &'a str,
        request: RetentionSwitchRequest,
        scope: &'a RetentionManageScope,
        caller_deadline: Deadline,
        rollback: bool,
    ) -> Result<SwitchStart<'a>> {
        let digest = request_digest(self, tenant, key, request, scope, rollback)?;
        let limits = request.limits;
        let candidates = usize::try_from(limits.maximum_candidates).map_err(|_| conflict())?;
        let deadline = write::deadline(caller_deadline, limits.deadline_ms)?;
        let metadata = self.reserve_retention_input(3 * 64 * 1024 + 16 * 1024)?;
        let response_memory = self.reserve_retention_input(1024)?;
        let guard = self.try_lock_commit()?;
        deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        if let Some(transaction) = self.integration_replay_for_request(tenant, key, &digest)? {
            return Ok(SwitchStart::Replay(write::receipt(
                transaction,
                RetentionLifecycleState::Active,
                response_memory,
            )?));
        }
        let state = self.state.read().map_err(lock_error)?;
        let catalog = &state.catalog.retention_catalog;
        let active = catalog
            .read_status()
            .map_err(runtime_error)?
            .active_generation;
        if active != request.expected_active.map(Generation) {
            return Err(conflict());
        }
        let record = catalog
            .get(Generation(request.generation))
            .map_err(runtime_error)?
            .ok_or(Error::NotFound)?;
        let head = CommitSeq(state.commit_seq);
        record
            .validate_for_open(
                if rollback {
                    RetentionOpenState::Retired
                } else {
                    RetentionOpenState::Ready
                },
                head,
            )
            .map_err(|_| conflict())?;
        if let Some(active) = active {
            let provider = self.retention_runtime.active_provider_at(head)?;
            if provider.descriptor().generation != active {
                return Err(conflict());
            }
        }
        let permit = self.retention_runtime.try_admit_operation()?;
        drop(state);
        drop(guard);
        let memory = self.retention_runtime.factory_registry().memory();
        let io = self
            .resource_governor
            .device_io()
            .observe_scoped_operation(
                memory,
                DeviceIoOperationLimits {
                    maximum_admitted_data_bytes: limits.maximum_device_io_bytes,
                    maximum_metadata_operations: limits.maximum_metadata_operations,
                },
                deadline,
            )
            .map_err(runtime_error)?;
        Ok(SwitchStart::Pending(Box::new(SwitchSession {
            db: self,
            key,
            scope,
            request,
            rollback,
            digest,
            record,
            head,
            candidate: None,
            retired: None,
            budget: ResourceBudget::new(candidates, limits.maximum_logical_io_bytes, deadline),
            io,
            response_memory: Some(response_memory),
            _metadata: metadata,
            _permit: permit,
        })))
    }
}
