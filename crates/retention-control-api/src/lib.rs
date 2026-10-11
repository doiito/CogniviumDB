#![forbid(unsafe_code)]
//! Provider-neutral public read contracts. No authorization or physical I/O.

use cognivium_common::{Result, StableError};
pub use cognivium_retention_api::{
    MAX_RETENTION_CONTINUATION_JSON_BYTES, RETENTION_CONTINUATION_VERSION,
    RetentionCatalogContinuation, RetentionGenerationMetadata, RetentionLifecycleState,
};
use serde::{Deserialize, Serialize};

mod build;
mod build_progress;
mod catch_up;
mod session;
pub use session::{
    RetentionCatchUpCancelled, RetentionCatchUpSessionId, RetentionCatchUpSessionRequest,
    RetentionCatchUpSessionResponse, RetentionCatchUpSessionSwitchRequest,
};
mod inspection;
mod reclamation_plan;
mod switch;
mod switch_body;
mod terminal;
mod terminal_http;
mod write;
pub use build::RetentionBuildRequest;
pub use build_progress::{RetentionBuildIoProgress, RetentionBuildProgressResponse};
pub use catch_up::{
    MAX_RETENTION_CATCH_UP_RESPONSE_BYTES, RetentionCatchUpRequest, RetentionCatchUpResponse,
};
pub use inspection::{
    RetentionInspectionLimits, RetentionScrubRequest, RetentionScrubResponse, RetentionScrubScope,
};
pub use reclamation_plan::{
    RETENTION_PLAN_ENVELOPE_UPPER_BYTES, RETENTION_PLAN_ROW_JSON_UPPER_BYTES,
    RetentionReclamationContinuation, RetentionReclamationDisposition,
    RetentionReclamationPlanRequest, RetentionReclamationPlanResponse, RetentionReclamationPlanRow,
};
pub use switch::{
    MAX_RETENTION_SWITCH_TAIL_COMMITS, RetentionSwitchLimits, RetentionSwitchRequest,
};
pub use switch_body::RetentionSwitchBody;
pub use terminal::{
    MAX_RETENTION_TERMINAL_GENERATIONS, RetentionDiscardFailedRequest, RetentionReclaimRequest,
    RetentionTerminalKind, RetentionTerminalResponse,
};
pub use terminal_http::{
    MAX_RETENTION_TERMINAL_HTTP_BYTES, RetentionTerminalHttpResponse, RetentionTerminalProgress,
};
pub use write::{
    MAX_RETENTION_WRITE_BODY_BYTES, MAX_RETENTION_WRITE_OPTIONS_BYTES,
    MAX_RETENTION_WRITE_TIMEOUT_MILLIS, RetentionFailRequest, RetentionRegisterRequest,
    RetentionWriteResponse,
};

pub const MAX_RETENTION_QUERY_BYTES: usize = 4096;
pub const MAX_RETENTION_OUTPUT_BYTES: usize = 128 * 1024;
pub const RETENTION_RESPONSE_ENVELOPE_UPPER_BYTES: usize = 768;
pub const RETENTION_READ_MEMORY_HARD_BYTES: usize = 1024 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct RetentionGenerationsRequest {
    pub state: Option<RetentionLifecycleState>,
    /// Compact JSON of the opaque continuation returned by the previous page.
    pub continuation: Option<String>,
    pub limit: usize,
    pub maximum_examined: usize,
    pub maximum_output_bytes: usize,
    pub deadline_ms: u64,
}

impl Default for RetentionGenerationsRequest {
    fn default() -> Self {
        Self {
            state: None,
            continuation: None,
            limit: 64,
            maximum_examined: 256,
            maximum_output_bytes: 32 * 1024,
            deadline_ms: 1000,
        }
    }
}

impl RetentionGenerationsRequest {
    pub fn validate(&self) -> Result<()> {
        if !(1..=256).contains(&self.limit)
            || !(1..=4096).contains(&self.maximum_examined)
            || !(2048..=MAX_RETENTION_OUTPUT_BYTES).contains(&self.maximum_output_bytes)
            || self.continuation.as_ref().is_some_and(|value| {
                value.is_empty() || value.len() > MAX_RETENTION_CONTINUATION_JSON_BYTES
            })
        {
            return Err(StableError::new(
                "RETENTION_READ_LIMIT",
                "retention read limits or continuation length are invalid",
            ));
        }
        RetentionReadRequest {
            deadline_ms: self.deadline_ms,
        }
        .validate()
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct RetentionReadRequest {
    pub deadline_ms: u64,
}

impl Default for RetentionReadRequest {
    fn default() -> Self {
        Self { deadline_ms: 1000 }
    }
}

impl RetentionReadRequest {
    pub fn validate(self) -> Result<()> {
        if !(1..=30_000).contains(&self.deadline_ms) {
            return Err(StableError::new(
                "RETENTION_READ_LIMIT",
                "retention deadline is invalid",
            ));
        }
        Ok(())
    }
}

/// Server uses borrowed rows; SDKs may deserialize owned rows.
#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RetentionGenerationsResponse<R = Vec<RetentionGenerationMetadata>> {
    pub rows: R,
    pub revision: u64,
    pub examined: usize,
    pub continuation: Option<RetentionCatalogContinuation>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RetentionReadRuntimePhase {
    Unavailable,
    Opening,
    Active,
    Fenced,
}

/// Fixed-size observation only, not a scrub/semantic-verification certificate.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RetentionHealthResponse {
    pub catalog_revision: u64,
    pub total_generations: u64,
    pub building: u64,
    pub ready: u64,
    pub active: u64,
    pub retired: u64,
    pub reclaimed: u64,
    pub failed: u64,
    pub provider_config_bytes: u64,
    pub referenced_artifact_bytes: u64,
    pub catalog_active_generation: Option<u64>,
    pub runtime_phase: RetentionReadRuntimePhase,
    pub runtime_generation: Option<u64>,
    pub runtime_durable_head: Option<u64>,
    pub runtime_has_error: bool,
}

#[cfg(test)]
mod tests;
