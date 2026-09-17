use std::ops::Range;

use crate::{AlgorithmKey, invalid, limit};
use cognivium_common::{Digest, Result};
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TreeDifferenceLimits {
    pub maximum_ranges: u64,
    pub maximum_compared_nodes: u64,
}

impl TreeDifferenceLimits {
    pub fn validate(self) -> Result<Self> {
        if self.maximum_ranges == 0 || self.maximum_compared_nodes == 0 {
            return Err(invalid("integrity difference limits must both be nonzero"));
        }
        if usize::try_from(self.maximum_ranges).is_err() {
            return Err(limit(
                "integrity difference range limit exceeds this architecture",
            ));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct TreeDifferenceReport {
    pub format_version: u16,
    pub algorithm: AlgorithmKey,
    pub algorithm_config_digest: Digest,
    pub leaf_bytes: u32,
    pub payload_bytes: u64,
    pub leaf_count: u64,
    pub left_root_digest: Digest,
    pub right_root_digest: Digest,
    pub left_sidecar_digest: Digest,
    pub right_sidecar_digest: Digest,
    pub compared_nodes: u64,
    pub differing_leaves: u64,
    pub ranges: Vec<LeafRange>,
    pub report_digest: Digest,
}

impl TreeDifferenceReport {
    pub fn validate(&self) -> Result<()> {
        if self.format_version != crate::FORMAT_VERSION
            || self.algorithm.id == 0
            || self.algorithm.version == 0
            || self.leaf_bytes < crate::MINIMUM_LEAF_BYTES
            || self.leaf_bytes > crate::MAXIMUM_LEAF_BYTES
            || !self.leaf_bytes.is_power_of_two()
            || self.leaf_count == 0
        {
            return Err(invalid("integrity difference report shape is invalid"));
        }
        let expected_leaf_count = if self.payload_bytes == 0 {
            1
        } else {
            self.payload_bytes
                .checked_add(u64::from(self.leaf_bytes) - 1)
                .ok_or_else(|| limit("integrity difference leaf count overflows"))?
                / u64::from(self.leaf_bytes)
        };
        if self.leaf_count != expected_leaf_count {
            return Err(invalid(
                "integrity difference report leaf count is not canonical",
            ));
        }
        let mut level_count = self.leaf_count;
        let mut maximum_compared_nodes = 0_u64;
        while level_count > 1 {
            maximum_compared_nodes = maximum_compared_nodes
                .checked_add(level_count)
                .ok_or_else(|| limit("integrity difference node count overflows"))?;
            level_count = level_count
                .checked_add(1)
                .ok_or_else(|| limit("integrity difference level count overflows"))?
                / 2;
        }
        if self.compared_nodes > maximum_compared_nodes
            || (self.left_root_digest == self.right_root_digest && self.compared_nodes != 0)
            || (self.left_root_digest != self.right_root_digest
                && self.leaf_count > 1
                && self.compared_nodes == 0)
        {
            return Err(invalid(
                "integrity difference comparison count is inconsistent",
            ));
        }
        for (digest, label) in [
            (&self.algorithm_config_digest, "difference configuration"),
            (&self.left_root_digest, "difference left root"),
            (&self.right_root_digest, "difference right root"),
            (&self.left_sidecar_digest, "difference left sidecar"),
            (&self.right_sidecar_digest, "difference right sidecar"),
            (&self.report_digest, "difference report"),
        ] {
            crate::validate_digest(digest, label)?;
        }
        let mut previous_end = None;
        let mut leaves = 0_u64;
        for range in &self.ranges {
            if range.first >= range.end
                || range.end > self.leaf_count
                || previous_end.is_some_and(|end| range.first <= end)
            {
                return Err(invalid("integrity difference ranges are not canonical"));
            }
            leaves = leaves
                .checked_add(range.end - range.first)
                .ok_or_else(|| limit("integrity difference leaf count overflows"))?;
            previous_end = Some(range.end);
        }
        if leaves != self.differing_leaves
            || (self.left_root_digest == self.right_root_digest) != (self.differing_leaves == 0)
            || self.report_digest != self.canonical_digest()
        {
            return Err(invalid("integrity difference report is inconsistent"));
        }
        Ok(())
    }

    pub fn canonical_digest(&self) -> Digest {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"cognivium-integrity-tree-difference-v1\0");
        hasher.update(&self.format_version.to_be_bytes());
        hasher.update(&self.algorithm.id.to_be_bytes());
        hasher.update(&self.algorithm.version.to_be_bytes());
        update_digest(&mut hasher, &self.algorithm_config_digest);
        hasher.update(&self.leaf_bytes.to_be_bytes());
        hasher.update(&self.payload_bytes.to_be_bytes());
        hasher.update(&self.leaf_count.to_be_bytes());
        update_digest(&mut hasher, &self.left_root_digest);
        update_digest(&mut hasher, &self.right_root_digest);
        update_digest(&mut hasher, &self.left_sidecar_digest);
        update_digest(&mut hasher, &self.right_sidecar_digest);
        hasher.update(&self.compared_nodes.to_be_bytes());
        hasher.update(&self.differing_leaves.to_be_bytes());
        hasher.update(&(self.ranges.len() as u64).to_be_bytes());
        for range in &self.ranges {
            hasher.update(&range.first.to_be_bytes());
            hasher.update(&range.end.to_be_bytes());
        }
        Digest::from_blake3_bytes(*hasher.finalize().as_bytes())
    }
}

pub(crate) fn finish_difference_report(
    mut report: TreeDifferenceReport,
) -> Result<TreeDifferenceReport> {
    report.report_digest = report.canonical_digest();
    report.validate()?;
    Ok(report)
}

fn update_digest(hasher: &mut blake3::Hasher, digest: &Digest) {
    hasher.update(&(digest.algorithm.len() as u64).to_be_bytes());
    hasher.update(digest.algorithm.as_bytes());
    hasher.update(&(digest.value.len() as u64).to_be_bytes());
    hasher.update(digest.value.as_bytes());
}
