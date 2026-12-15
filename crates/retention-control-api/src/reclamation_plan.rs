//! Bounded advisory plans; never a lease, mutation or payload-health proof.
use crate::{
    MAX_RETENTION_CONTINUATION_JSON_BYTES, MAX_RETENTION_OUTPUT_BYTES,
    RetentionCatalogContinuation, RetentionInspectionLimits, RetentionLifecycleState,
    RetentionTerminalKind,
};
use cognivium_common::{Result, StableError};
use serde::{Deserialize, Serialize};

pub const RETENTION_PLAN_ROW_JSON_UPPER_BYTES: usize = 256;
pub const RETENTION_PLAN_ENVELOPE_UPPER_BYTES: usize = 2048;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RetentionReclamationPlanRequest {
    pub operation: RetentionTerminalKind,
    #[serde(default = "minimum_age")]
    pub minimum_retired_commits: u64,
    #[serde(default)]
    pub continuation: Option<String>,
    #[serde(default = "default_limit")]
    pub limit: usize,
    #[serde(default = "default_examined")]
    pub maximum_examined: usize,
    #[serde(default = "default_output")]
    pub maximum_output_bytes: usize,
    #[serde(default)]
    pub limits: RetentionInspectionLimits,
}
const fn minimum_age() -> u64 {
    1
}
const fn default_limit() -> usize {
    64
}
const fn default_examined() -> usize {
    256
}
const fn default_output() -> usize {
    32 * 1024
}
impl Default for RetentionReclamationPlanRequest {
    fn default() -> Self {
        Self {
            operation: RetentionTerminalKind::ReclaimRetired,
            minimum_retired_commits: 1,
            continuation: None,
            limit: default_limit(),
            maximum_examined: default_examined(),
            maximum_output_bytes: default_output(),
            limits: Default::default(),
        }
    }
}
impl RetentionReclamationPlanRequest {
    pub fn validate(&self) -> Result<()> {
        if self.minimum_retired_commits == 0
            || (self.operation == RetentionTerminalKind::DiscardFailed
                && self.minimum_retired_commits != 1)
            || !(1..=256).contains(&self.limit)
            || !(1..=4096).contains(&self.maximum_examined)
            || !(4096..=MAX_RETENTION_OUTPUT_BYTES).contains(&self.maximum_output_bytes)
            || self.continuation.as_ref().is_some_and(|value| {
                value.is_empty() || value.len() > MAX_RETENTION_CONTINUATION_JSON_BYTES
            })
        {
            return Err(StableError::new(
                "RETENTION_PLAN_INPUT",
                "reclamation plan limits or policy are invalid",
            ));
        }
        self.limits.validate()
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RetentionReclamationContinuation {
    pub cursor: RetentionCatalogContinuation,
    pub observed_head: u64,
}
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RetentionReclamationDisposition {
    Eligible,
    Busy,
    GracePending,
    IncompatibleLifecycle,
}
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RetentionReclamationPlanRow {
    pub generation: u64,
    pub state: RetentionLifecycleState,
    pub retired_at: Option<u64>,
    pub artifact_bytes: Option<u64>,
    pub disposition: RetentionReclamationDisposition,
}
#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RetentionReclamationPlanResponse<R = Vec<RetentionReclamationPlanRow>> {
    pub operation: RetentionTerminalKind,
    pub revision: u64,
    pub observed_head: u64,
    pub minimum_retired_commits: u64,
    pub examined: usize,
    pub rows: R,
    pub continuation: Option<RetentionReclamationContinuation>,
}

#[cfg(test)]
mod tests;
