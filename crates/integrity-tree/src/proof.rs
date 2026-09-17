use std::ops::Range;

use crate::AlgorithmKey;
use cognivium_common::Digest;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct LeafRange {
    pub first: u64,
    pub end: u64,
}

impl From<Range<u64>> for LeafRange {
    fn from(value: Range<u64>) -> Self {
        Self {
            first: value.start,
            end: value.end,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct AuthenticatedRangeProof {
    pub requested_offset: u64,
    pub requested_bytes: u64,
    pub verified_offset: u64,
    pub verified_bytes: u64,
    pub leaves: LeafRange,
    pub root_digest: Digest,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct FullPayloadProof {
    pub payload_bytes: u64,
    pub leaf_count: u64,
    pub root_digest: Digest,
    pub file_digest: Digest,
}

/// One authenticated, contiguous leaf interval suitable for a durable
/// progressive-scrub cursor. This is intentionally distinct from
/// [`FullPayloadProof`]: it proves only the leaves read by this operation.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ProgressiveRangeProof {
    pub algorithm: AlgorithmKey,
    pub algorithm_config_digest: Digest,
    pub root_digest: Digest,
    pub sidecar_digest: Digest,
    pub payload_bytes: u64,
    pub leaf_count: u64,
    pub leaves: LeafRange,
    pub verified_offset: u64,
    pub verified_bytes: u64,
    pub coverage_event_digest: Digest,
}
