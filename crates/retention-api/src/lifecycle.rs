//! Algorithm-neutral, compact lifecycle metadata and continuation wire shape.
//! A continuation is not an authorization credential or a persistent format.

use serde::{Deserialize, Serialize};

pub const RETENTION_CONTINUATION_VERSION: u16 = 1;
pub const MAX_RETENTION_CONTINUATION_JSON_BYTES: usize = 512;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RetentionLifecycleState {
    Building,
    Ready,
    Active,
    Retired,
    Reclaimed,
    Failed,
}

/// Deliberately excludes provider config, physical paths and content proofs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetentionGenerationMetadata {
    pub generation: u64,
    pub state: RetentionLifecycleState,
    pub target_seq: u64,
    pub base_seq: u64,
    pub delta_seq: u64,
    pub artifact_bytes: Option<u64>,
    pub activated_at: Option<u64>,
    pub retired_at: Option<u64>,
    pub reclaimed_at: Option<u64>,
    pub has_failure: bool,
}

/// Untrusted, fixed-size transport data. The issuing catalog must authenticate
/// and resume this position before use. Clients may serialize it, never alter
/// it or interpret its MAC as permission to read a database.
///
/// The transport must bound encoded input before deserialization. This fixed
/// shape bounds the decoded object, not arbitrary incoming JSON whitespace.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetentionCatalogContinuation {
    pub version: u16,
    pub catalog_epoch: [u8; 16],
    pub revision: u64,
    pub after_generation: u64,
    pub state: Option<RetentionLifecycleState>,
    pub authentication: [u8; 32],
}

#[cfg(test)]
mod tests;
