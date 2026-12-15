//! Shared admission, framed semantic identity and immutable receipt ownership.
use cognivium_common::{Deadline, MemoryReservation, StableError};
use cognivium_retention_control_api::{RetentionLifecycleState, RetentionWriteResponse};
use serde::Serialize;

use super::{Database, RetentionManageScope, ensure_system};
use crate::engine::{corrupt_message, resources::validate_integration_identity};
use crate::model::{IntegrationOperation, ManagedWriteResponse};
use crate::{Error, Result};

#[derive(Debug)]
pub struct RetentionWriteReceipt {
    response: RetentionWriteResponse,
    _reservation: MemoryReservation,
}

impl RetentionWriteReceipt {
    pub fn view(&self) -> &RetentionWriteResponse {
        &self.response
    }
}

impl Serialize for RetentionWriteReceipt {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        self.response.serialize(serializer)
    }
}

pub(in crate::engine) fn validate_identity(tenant: &str, key: &str) -> Result<()> {
    ensure_system(tenant)?;
    validate_integration_identity(tenant, key)?;
    if key.trim() != key || key.bytes().any(|b| b.is_ascii_control()) {
        return Err(Error::InvalidInput(
            "retention idempotency key is not canonical".into(),
        ));
    }
    Ok(())
}

pub(in crate::engine) fn deadline(caller: Deadline, millis: u64) -> Result<Deadline> {
    let value = caller.min(Deadline::after(std::time::Duration::from_millis(millis)));
    value.check().map_err(|_| Error::DeadlineExceeded)?;
    Ok(value)
}

pub(in crate::engine) fn validate_switch_limits(
    config: crate::engine::retention_runtime::RetentionRuntimeConfig,
    limits: cognivium_retention_control_api::RetentionSwitchLimits,
) -> Result<usize> {
    let candidates = usize::try_from(limits.maximum_candidates)
        .map_err(|_| Error::InvalidInput("retention candidate limit overflows".into()))?;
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

pub(in crate::engine) fn digest(
    scope: &RetentionManageScope,
    operation: &[u8],
    fields: &[&[u8]],
    millis: u64,
) -> String {
    let mut hash = blake3::Hasher::new();
    hash.update(b"cognivium-retention-control-command-v1\0");
    for field in [operation, scope.digest.as_slice()]
        .into_iter()
        .chain(fields.iter().copied())
    {
        hash.update(&(field.len() as u64).to_be_bytes());
        hash.update(field);
    }
    hash.update(&millis.to_be_bytes());
    hash.finalize().to_hex().to_string()
}

pub(in crate::engine) fn receipt(
    transaction: ManagedWriteResponse,
    state: RetentionLifecycleState,
    reservation: MemoryReservation,
) -> Result<RetentionWriteReceipt> {
    if transaction.version == 0
        || transaction.id != aggregate(transaction.version)
        || transaction.trace_id.len() > 128
    {
        return Err(corrupt_message(
            "retention operation receipt identity differs",
        ));
    }
    Ok(RetentionWriteReceipt {
        response: RetentionWriteResponse {
            generation: transaction.version,
            state,
            commit_seq: transaction.commit_seq,
            trace_id: transaction.trace_id,
            idempotent_replay: transaction.idempotent_replay,
        },
        _reservation: reservation,
    })
}

pub(in crate::engine) fn aggregate(generation: u64) -> String {
    crate::engine::retention_catalog::identity(cognivium_types::Generation(generation)).0
}

pub(in crate::engine) fn invalid(error: StableError) -> Error {
    if error.code == "DEADLINE_EXCEEDED" {
        Error::DeadlineExceeded
    } else if error.retryable {
        Error::Backpressure {
            code: error.code,
            message: error.message,
        }
    } else {
        Error::InvalidInput(format!("{}: {}", error.code, error.message))
    }
}

impl Database {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn commit_retention_command(
        &self,
        key: &str,
        scope: &RetentionManageScope,
        digest: String,
        operation: IntegrationOperation,
        action: &str,
        event: &str,
        generation: u64,
        deadline: Deadline,
    ) -> Result<ManagedWriteResponse> {
        self.commit_integration_as_with_request_digest(
            "system",
            key,
            operation,
            action,
            event,
            &aggregate(generation),
            generation,
            &scope.subject,
            Some(digest),
            Some(deadline),
        )
        .map(|(transaction, _)| transaction)
    }
}

pub(in crate::engine) fn build_digest(
    scope: &RetentionManageScope,
    generation: u64,
    request: cognivium_retention_control_api::RetentionBuildRequest,
) -> String {
    let encoded = [
        generation,
        request.maximum_workspace_bytes,
        request.maximum_external_scratch_bytes,
        request.maximum_combined_device_bytes,
        request.maximum_operation_memory_bytes,
        request.maximum_candidates,
        request.maximum_logical_io_bytes,
        request.maximum_device_io_bytes,
        request.maximum_metadata_operations,
    ]
    .map(u64::to_be_bytes);
    let fields = encoded.each_ref().map(|value| value.as_slice());
    digest(scope, b"build", &fields, request.deadline_ms)
}

pub(in crate::engine) fn switch_digest(
    scope: &RetentionManageScope,
    request: cognivium_retention_control_api::RetentionSwitchRequest,
    rollback: bool,
) -> String {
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
    digest(
        scope,
        if rollback { b"rollback" } else { b"activate" },
        &values.each_ref().map(|value| value.as_slice()),
        limits.deadline_ms,
    )
}
