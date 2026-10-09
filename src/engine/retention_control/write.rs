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

pub(super) fn validate_identity(tenant: &str, key: &str) -> Result<()> {
    ensure_system(tenant)?;
    validate_integration_identity(tenant, key)?;
    if key.trim() != key || key.bytes().any(|b| b.is_ascii_control()) {
        return Err(Error::InvalidInput(
            "retention idempotency key is not canonical".into(),
        ));
    }
    Ok(())
}

pub(super) fn deadline(caller: Deadline, millis: u64) -> Result<Deadline> {
    let value = caller.min(Deadline::after(std::time::Duration::from_millis(millis)));
    value.check().map_err(|_| Error::DeadlineExceeded)?;
    Ok(value)
}

pub(super) fn digest(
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

pub(super) fn receipt(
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

pub(super) fn aggregate(generation: u64) -> String {
    crate::engine::retention_catalog::identity(cognivium_types::Generation(generation)).0
}

pub(super) fn invalid(error: StableError) -> Error {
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
