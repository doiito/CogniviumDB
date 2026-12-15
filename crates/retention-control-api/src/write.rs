//! Identity-free commands and immutable operation receipts, not catalog records.
use cognivium_common::{Result, StableError};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use crate::RetentionLifecycleState;

pub const MAX_RETENTION_WRITE_OPTIONS_BYTES: usize = 64 * 1024;
pub const MAX_RETENTION_WRITE_BODY_BYTES: usize = MAX_RETENTION_WRITE_OPTIONS_BYTES + 512;
pub const MAX_RETENTION_WRITE_TIMEOUT_MILLIS: u64 = 30_000;

fn default_deadline() -> u64 {
    1000
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetentionRegisterRequest {
    pub provider: String,
    pub options: Box<RawValue>,
    #[serde(default = "default_deadline")]
    pub deadline_ms: u64,
}

impl std::fmt::Debug for RetentionRegisterRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RetentionRegisterRequest")
            .field("provider", &self.provider)
            .field("options_bytes", &self.options.get().len())
            .field("deadline_ms", &self.deadline_ms)
            .finish()
    }
}

impl RetentionRegisterRequest {
    pub fn validate(&self) -> Result<()> {
        if self.provider.is_empty()
            || self.provider.len() > 128
            || !self
                .provider
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
            || self.options.get().len() > MAX_RETENTION_WRITE_OPTIONS_BYTES
            || !self.options.get().trim_start().starts_with('{')
        {
            return Err(invalid("retention provider or options are invalid"));
        }
        validate_deadline(self.deadline_ms)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RetentionFailRequest {
    pub failure_code: String,
    #[serde(default = "default_deadline")]
    pub deadline_ms: u64,
}

impl RetentionFailRequest {
    pub fn validate(&self) -> Result<()> {
        if self.failure_code.is_empty()
            || self.failure_code.len() > 64
            || !self.failure_code.as_bytes()[0].is_ascii_uppercase()
            || !self
                .failure_code
                .bytes()
                .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
        {
            return Err(invalid(
                "retention failure code must be a bounded uppercase symbol",
            ));
        }
        validate_deadline(self.deadline_ms)
    }
}

/// State is the original operation outcome, even if the current catalog differs.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RetentionWriteResponse {
    pub generation: u64,
    pub state: RetentionLifecycleState,
    pub commit_seq: u64,
    pub trace_id: String,
    pub idempotent_replay: bool,
}

fn validate_deadline(value: u64) -> Result<()> {
    if !(1..=MAX_RETENTION_WRITE_TIMEOUT_MILLIS).contains(&value) {
        return Err(invalid("retention write deadline is invalid"));
    }
    Ok(())
}

fn invalid(message: &str) -> StableError {
    StableError::new("RETENTION_WRITE_REQUEST", message)
}

#[cfg(test)]
mod tests;
