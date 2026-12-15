//! Public bounded control; algorithms and durable truth remain behind their SPIs.
mod build;
mod catch_up;
pub(in crate::engine) use catch_up::catch_up_response;
pub use catch_up::{RetentionCatchUpReceipt, RetentionCaughtUpGeneration};
mod fail;
pub use build::{RetentionBuildFailure, RetentionBuildProgress, RetentionBuildReceipt};
mod identity;
mod inspection;
mod plan;
pub use plan::RetentionReclamationPlanPage;
mod register;
mod scrub;
pub use scrub::RetentionScrubReceipt;
mod switch;
mod terminal;
pub use terminal::{RetentionTerminalProgress, RetentionTerminalReceipt};
pub(in crate::engine) mod write;
pub use identity::RetentionManageScope;
use std::sync::{Arc, TryLockError};
pub use write::RetentionWriteReceipt;

use bytes::Bytes;
use cognivium_common::{Deadline, ResourceBudget, StableError};
use cognivium_retention_catalog::{
    RetentionCatalog, RetentionCatalogPage, RetentionCatalogPageRequest,
};
use cognivium_retention_control_api::{
    RETENTION_RESPONSE_ENVELOPE_UPPER_BYTES, RetentionCatalogContinuation,
    RetentionGenerationMetadata, RetentionGenerationsRequest, RetentionGenerationsResponse,
    RetentionHealthResponse,
};
use cognivium_types::Generation;
use serde::Serialize;

use super::{Database, Result};
use crate::Error;

/// Trusted embedded identity; not an authentication credential. HTTP creates
/// it only after successful action, database scope and context authorization.
#[derive(Clone, Copy)]
pub struct RetentionReadScope {
    digest: [u8; 32],
}

impl std::fmt::Debug for RetentionReadScope {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RetentionReadScope { identity: redacted }")
    }
}

impl RetentionReadScope {
    pub fn new(subject: &str, policy_generation: u64, context_digest: [u8; 32]) -> Result<Self> {
        if subject.is_empty() || subject.len() > 128 || policy_generation == 0 {
            return Err(Error::InvalidInput(
                "retention read identity is invalid".into(),
            ));
        }
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"cognivium-retention-read-principal-v1\0");
        hasher.update(&(subject.len() as u64).to_be_bytes());
        hasher.update(subject.as_bytes());
        hasher.update(&policy_generation.to_be_bytes());
        hasher.update(&context_digest);
        Ok(Self {
            digest: *hasher.finalize().as_bytes(),
        })
    }
}

/// Page rows retain the original parent reservation. No ungoverned into-Vec.
#[derive(Debug)]
pub struct RetentionGenerationsPage {
    page: RetentionCatalogPage,
    continuation: Option<RetentionCatalogContinuation>,
}

impl RetentionGenerationsPage {
    pub fn view(&self) -> RetentionGenerationsResponse<&[RetentionGenerationMetadata]> {
        RetentionGenerationsResponse {
            rows: self.page.rows(),
            revision: self.page.revision(),
            examined: self.page.examined(),
            continuation: self.continuation,
        }
    }
}

impl Serialize for RetentionGenerationsPage {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        self.view().serialize(serializer)
    }
}

impl Database {
    /// Work and deadline are supplied by the caller and never replenished.
    pub fn retention_generations(
        &self,
        tenant: &str,
        scope: &RetentionReadScope,
        request: &RetentionGenerationsRequest,
        work: &mut ResourceBudget,
    ) -> Result<RetentionGenerationsPage> {
        ensure_system(tenant)?;
        request.validate().map_err(read_error)?;
        work.tighten_deadline(Deadline::after(std::time::Duration::from_millis(
            request.deadline_ms,
        )));
        work.check_deadline().map_err(read_error)?;
        // Input is fixed/bounded before serde; charge the parser/token overlap.
        let _parse_memory = self
            .retention_read_memory
            .reserve(1024)
            .map_err(read_error)?;
        let position = request
            .continuation
            .as_deref()
            .map(serde_json::from_str::<RetentionCatalogContinuation>)
            .transpose()
            .map_err(|_| Error::InvalidInput("retention continuation JSON is invalid".into()))?;
        let catalog = self.retention_read_catalog()?;
        let cursor = position
            .as_ref()
            .map(|position| catalog.resume_scoped_cursor(position, &scope.digest))
            .transpose()
            .map_err(read_error)?;
        let page = catalog
            .page(
                RetentionCatalogPageRequest {
                    after: cursor.as_ref(),
                    state: request.state,
                    limit: request.limit,
                    maximum_examined: request.maximum_examined,
                    maximum_encoded_bytes: request.maximum_output_bytes
                        - RETENTION_RESPONSE_ENVELOPE_UPPER_BYTES,
                },
                &self.retention_read_memory,
                work,
            )
            .map_err(read_error)?;
        let continuation = page
            .continuation()
            .map(|cursor| catalog.export_scoped_cursor(cursor, &scope.digest))
            .transpose()
            .map_err(read_error)?;
        work.check_deadline().map_err(read_error)?;
        Ok(RetentionGenerationsPage { page, continuation })
    }

    pub fn retention_generation(
        &self,
        tenant: &str,
        generation: u64,
        deadline: Deadline,
    ) -> Result<RetentionGenerationMetadata> {
        ensure_system(tenant)?;
        deadline.check().map_err(read_error)?;
        if generation == 0 {
            return Err(Error::InvalidInput("generation must be nonzero".into()));
        }
        let result = self
            .retention_read_catalog()?
            .metadata(Generation(generation))
            .map_err(read_error)?
            .ok_or(Error::NotFound)?;
        deadline.check().map_err(read_error)?;
        Ok(result)
    }

    /// Separate catalog/runtime observations, no I/O, hash scan or reopen.
    pub fn retention_health(
        &self,
        tenant: &str,
        deadline: Deadline,
    ) -> Result<RetentionHealthResponse> {
        ensure_system(tenant)?;
        deadline.check().map_err(read_error)?;
        let catalog = self
            .retention_read_catalog()?
            .read_status()
            .map_err(read_error)?;
        let runtime = self.retention_runtime.read_status()?;
        deadline.check().map_err(read_error)?;
        Ok(RetentionHealthResponse {
            catalog_revision: catalog.summary.revision,
            total_generations: catalog.summary.total,
            building: catalog.summary.counts.building,
            ready: catalog.summary.counts.ready,
            active: catalog.summary.counts.active,
            retired: catalog.summary.counts.retired,
            reclaimed: catalog.summary.counts.reclaimed,
            failed: catalog.summary.counts.failed,
            provider_config_bytes: catalog.summary.provider_config_bytes,
            referenced_artifact_bytes: catalog.summary.referenced_artifact_bytes,
            catalog_active_generation: catalog.active_generation.map(|g| g.0),
            runtime_phase: runtime.phase,
            runtime_generation: runtime.generation,
            runtime_durable_head: runtime.durable_head,
            runtime_has_error: runtime.has_error,
        })
    }

    pub(crate) fn encode_retention_read(
        &self,
        value: &impl Serialize,
        maximum_bytes: usize,
        deadline: Deadline,
    ) -> Result<Bytes> {
        crate::wire_json::encode_governed(
            value,
            &self.retention_read_memory,
            maximum_bytes,
            deadline,
        )
    }

    pub(crate) fn reserve_retention_input(
        &self,
        bytes: usize,
    ) -> Result<cognivium_common::MemoryReservation> {
        self.retention_read_memory
            .reserve(bytes)
            .map_err(read_error)
    }

    fn retention_read_catalog(&self) -> Result<Arc<RetentionCatalog>> {
        let state = self.state.try_read().map_err(|e| match e {
            TryLockError::WouldBlock => Error::Backpressure {
                code: "RETENTION_READ_BUSY".into(),
                message: "database state is busy".into(),
            },
            TryLockError::Poisoned(_) => Error::RecoveryRequired {
                code: "RETENTION_READ_POISONED".into(),
                message: "database state is poisoned".into(),
            },
        })?;
        Ok(state.catalog.retention_catalog.clone())
    }
}

pub(in crate::engine) fn ensure_system(tenant: &str) -> Result<()> {
    if tenant != "system" {
        return Err(Error::Forbidden);
    }
    Ok(())
}

pub(in crate::engine) fn read_error(error: StableError) -> Error {
    match error.code.as_str() {
        "DEADLINE_EXCEEDED" => Error::DeadlineExceeded,
        "RETENTION_CATALOG_CURSOR" => Error::CodedConflict {
            code: error.code,
            message: error.message,
        },
        "MEMORY_BUDGET_EXCEEDED" | "RETENTION_CATALOG_PAGE_MEMORY" => Error::Backpressure {
            code: "RETENTION_READ_MEMORY".into(),
            message: error.message,
        },
        "RETENTION_CATALOG_POISONED" => Error::RecoveryRequired {
            code: error.code,
            message: error.message,
        },
        _ if error.retryable => Error::Backpressure {
            code: error.code,
            message: error.message,
        },
        _ => Error::InvalidInput(format!("{}: {}", error.code, error.message)),
    }
}

#[cfg(test)]
pub(crate) mod tests;
