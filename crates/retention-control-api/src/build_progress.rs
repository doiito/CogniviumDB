//! Versioned physical observation, independent of the immutable logical receipt.
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RetentionBuildProgressResponse {
    pub version: u32,
    pub recovered_publication_bytes: u64,
    /// None means unstarted or observation unavailable, not a new zero ledger.
    pub io: Option<RetentionBuildIoProgress>,
    pub remaining_candidates: Option<u64>,
    pub remaining_logical_io_bytes: Option<u64>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RetentionBuildIoProgress {
    pub admitted_data_bytes: u64,
    pub data_operations: u64,
    pub completed_data_bytes: u64,
    pub completed_read_bytes: u64,
    pub completed_write_bytes: u64,
    pub completed_unclassified_bytes: u64,
    pub metadata_operations: u64,
    pub bootstrap_metadata_operations: u64,
    pub failed_operations: u64,
    pub cancelled_operations: u64,
}
