//! Network observation separates immutable durable truth from this attempt.
use crate::RetentionTerminalResponse;
use serde::{Deserialize, Deserializer, Serialize};

pub const MAX_RETENTION_TERMINAL_HTTP_BYTES: usize = 8192;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetentionTerminalProgress {
    pub quarantined: u64,
    pub quarantined_bytes: u64,
    pub physical_pending: u64,
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RetentionTerminalHttpResponse<R = RetentionTerminalResponse> {
    pub receipt: R,
    // Missing observation is malformed; explicit null means no physical attempt.
    #[serde(deserialize_with = "nullable_progress")]
    pub physical_progress: Option<RetentionTerminalProgress>,
}

fn nullable_progress<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<RetentionTerminalProgress>, D::Error> {
    Option::deserialize(deserializer)
}

#[cfg(test)]
mod tests;
