use cognivium_common::{Digest, Result, range_watermark::KeyRange};
use cognivium_types::{CommitSeq, ResourceId};
use serde::{Deserialize, Serialize};

/// Administrative physical storage-key range, not an unencoded tenant object ID.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct CheckpointRange {
    pub start: Option<ResourceId>,
    pub end: Option<ResourceId>,
}

impl CheckpointRange {
    pub fn key_range(&self) -> Result<KeyRange<ResourceId>> {
        for key in self.start.iter().chain(&self.end) {
            ResourceId::parse(key.as_str())?;
        }
        KeyRange::new(self.start.clone(), self.end.clone())
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct RangeCheckpointStats {
    /// Encoded sizes are logical file accounting, not physical device traffic.
    pub candidate_input_files: usize,
    pub candidate_input_bytes: usize,
    pub candidate_input_rows: usize,
    pub moved_rows: usize,
    pub rewritten_bases: usize,
    pub reused_bases: usize,
    pub rewritten_runs: usize,
    pub reused_runs: usize,
    pub output_base_segments: usize,
    pub output_encoded_bytes: usize,
    /// Encoder maxima only; excludes merge cursors, page buffers and process RSS.
    pub maximum_buffered_rows: usize,
    pub maximum_buffered_bytes: usize,
    pub elapsed_micros: u64,
}

/// Distinct from a global checkpoint; its target cannot authorize WAL removal.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RangeCheckpoint {
    pub range: CheckpointRange,
    pub range_watermark: CommitSeq,
    pub global_base_watermark: CommitSeq,
    pub durable_delta_watermark: CommitSeq,
    pub generation: u64,
    pub manifest_digest: Digest,
    pub stats: RangeCheckpointStats,
    pub prefix_checkpoint: Option<RangeCheckpointStats>,
    pub preparation_freeze: bool,
    /// Includes lock wait, prefix maintenance, freeze and final best-effort reclaim.
    pub total_elapsed_micros: u64,
}
