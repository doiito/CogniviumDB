use cognivium_common::{ResourceBudget, Result, StableError, checksum};
use cognivium_index_api::ArtifactByteSource;
use cognivium_index_api::memory::{IndexMemoryEstimate, checked_add, checked_mul};
use serde::Serialize;

use super::format::{POINT_ROUTE_NODE_PREFIX_BYTES, inspect_point_route_node_bytes};
use super::{
    POINT_ROUTE_FILE_HEADER_BYTES, PointRouteFileIdentity, PointRouteFileSummary, PointRouteKey,
    PointRouteMetrics, PointRouteNodeEntry, PointRouteNodeKind, PointRouteRecord, corrupt,
    decode_point_route_node, limit,
};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct PointRouteStructuralScrubReport {
    pub node_count: u64,
    pub leaf_count: u64,
    pub entry_count: u64,
    pub checked_bytes: u64,
    pub maximum_height: u16,
}

#[derive(Debug)]
struct SubtreeProof {
    offset: u64,
    bytes: u32,
    crc32: u32,
    level: u16,
    first_key: PointRouteKey,
    last_key: PointRouteKey,
    entry_count: u64,
    leaf_count: u64,
}

#[derive(Debug, Default)]
struct LeafSequence {
    previous_key: Option<PointRouteKey>,
    expected_leaf_offset: Option<u64>,
    entry_count: u64,
}

pub(super) fn structural_scrub_memory(
    maximum_node_bytes: usize,
    summary: PointRouteFileSummary,
) -> Result<IndexMemoryEstimate> {
    structural_scrub_memory_for_height(maximum_node_bytes, summary.maximum_height)
}

fn structural_scrub_memory_for_height(
    maximum_node_bytes: usize,
    maximum_height: u16,
) -> Result<IndexMemoryEstimate> {
    let node_bytes = u64::try_from(maximum_node_bytes)
        .map_err(|_| limit("point-route node bytes exceed u64"))?;
    let maximum_fanout = node_bytes
        .checked_div(32)
        .and_then(|value| value.checked_add(1))
        .ok_or_else(|| limit("point-route scrub fanout overflows"))?;
    let proof_count = checked_mul(maximum_fanout, u64::from(maximum_height.max(1)))?;
    let proof_bytes = checked_mul(
        proof_count,
        (crate::config::MAX_STRING_BYTES as u64)
            .checked_mul(4)
            .and_then(|value| value.checked_add(256))
            .ok_or_else(|| limit("point-route scrub proof bytes overflow"))?,
    )?;
    let node_work = checked_mul(node_bytes, 48)?;
    IndexMemoryEstimate::new(checked_add(proof_bytes, node_work)?, 0)
}

pub(crate) fn structural_scrub_memory_upper_bound(
    maximum_node_bytes: usize,
    maximum_height: u16,
) -> Result<IndexMemoryEstimate> {
    structural_scrub_memory_for_height(maximum_node_bytes, maximum_height)
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub(super) fn scrub_point_route(
    source: &dyn ArtifactByteSource,
    maximum_node_bytes: usize,
    identity: PointRouteFileIdentity,
    summary: PointRouteFileSummary,
    budget: &mut ResourceBudget,
    metrics: &PointRouteMetrics,
    mut visitor: impl FnMut(&PointRouteRecord, &mut ResourceBudget) -> Result<()>,
) -> Result<PointRouteStructuralScrubReport> {
    structural_scrub_memory(maximum_node_bytes, summary)?;
    if source.len() != summary.file_bytes {
        return Err(corrupt("point-route source length changed after open"));
    }
    if summary.entry_count == 0 {
        return Ok(PointRouteStructuralScrubReport {
            checked_bytes: POINT_ROUTE_FILE_HEADER_BYTES as u64,
            ..PointRouteStructuralScrubReport::default()
        });
    }

    let mut offset = POINT_ROUTE_FILE_HEADER_BYTES as u64;
    let mut stack = Vec::<SubtreeProof>::new();
    let mut sequence = LeafSequence::default();
    let mut hasher = blake3::Hasher::new();
    let mut report = PointRouteStructuralScrubReport {
        checked_bytes: POINT_ROUTE_FILE_HEADER_BYTES as u64,
        ..PointRouteStructuralScrubReport::default()
    };

    while offset < summary.file_bytes {
        consume_io(budget, POINT_ROUTE_NODE_PREFIX_BYTES as u64, metrics)?;
        let mut bytes = vec![0_u8; POINT_ROUTE_NODE_PREFIX_BYTES];
        read_exact(source, offset, &mut bytes, metrics)?;
        let node_bytes = inspect_point_route_node_bytes(&bytes, maximum_node_bytes)?;
        let remaining = node_bytes
            .checked_sub(POINT_ROUTE_NODE_PREFIX_BYTES)
            .ok_or_else(|| corrupt("point-route node is shorter than its sizing prefix"))?;
        let node_end = offset
            .checked_add(node_bytes as u64)
            .ok_or_else(|| corrupt("point-route scrub node range overflows"))?;
        if node_end > summary.file_bytes {
            return Err(corrupt("point-route scrub node exceeds its file"));
        }
        consume_io(budget, remaining as u64, metrics)?;
        bytes.resize(node_bytes, 0);
        read_exact(
            source,
            offset + POINT_ROUTE_NODE_PREFIX_BYTES as u64,
            &mut bytes[POINT_ROUTE_NODE_PREFIX_BYTES..],
            metrics,
        )?;
        hasher.update(&bytes);
        let crc32 = checksum::hash(&bytes);
        let node = decode_point_route_node(&bytes, maximum_node_bytes)?;
        let proof = match node.kind {
            PointRouteNodeKind::Leaf => {
                if let Some(expected) = sequence.expected_leaf_offset
                    && expected != offset
                {
                    return Err(corrupt(
                        "point-route leaf chain skips its next physical leaf",
                    ));
                }
                for entry in &node.entries {
                    let PointRouteNodeEntry::Leaf(record) = entry else {
                        return Err(corrupt("point-route leaf contains an internal child"));
                    };
                    if sequence
                        .previous_key
                        .as_ref()
                        .is_some_and(|previous| previous >= &record.key)
                    {
                        return Err(corrupt("point-route leaf sequence is not strictly ordered"));
                    }
                    record.locator.validate(
                        crate::partition_data::PARTITION_DATA_FILE_HEADER_BYTES as u64,
                        identity.fp32_data_file_bytes,
                    )?;
                    visitor(record, budget)?;
                    sequence.previous_key = Some(record.key.clone());
                    sequence.entry_count = sequence
                        .entry_count
                        .checked_add(1)
                        .ok_or_else(|| limit("point-route scrub entry count overflows"))?;
                }
                sequence.expected_leaf_offset = Some(node.next_leaf_offset);
                SubtreeProof {
                    offset,
                    bytes: checked_u32(node_bytes)?,
                    crc32,
                    level: node.level,
                    first_key: node.first_key,
                    last_key: node.last_key,
                    entry_count: node.entries.len() as u64,
                    leaf_count: 1,
                }
            }
            PointRouteNodeKind::Internal => {
                reduce_internal(offset, checked_u32(node_bytes)?, crc32, node, &mut stack)?
            }
        };
        report.node_count = report
            .node_count
            .checked_add(1)
            .ok_or_else(|| limit("point-route scrub node count overflows"))?;
        if proof.level == 0 {
            report.leaf_count = report
                .leaf_count
                .checked_add(1)
                .ok_or_else(|| limit("point-route scrub leaf count overflows"))?;
        }
        report.maximum_height = report.maximum_height.max(
            proof
                .level
                .checked_add(1)
                .ok_or_else(|| limit("point-route scrub height overflows"))?,
        );
        report.checked_bytes = report
            .checked_bytes
            .checked_add(node_bytes as u64)
            .ok_or_else(|| limit("point-route scrub checked bytes overflow"))?;
        metrics.record_scrub_node();
        stack.push(proof);
        offset = node_end;
    }

    let root = stack
        .pop()
        .filter(|_| stack.is_empty())
        .ok_or_else(|| corrupt("point-route nodes do not reduce to exactly one root"))?;
    report.entry_count = sequence.entry_count;
    if offset != summary.file_bytes
        || root.offset != summary.root_offset
        || root.bytes != summary.root_bytes
        || root.crc32 != summary.root_crc32
        || root.level.checked_add(1) != Some(summary.maximum_height)
        || root.entry_count != summary.entry_count
        || root.leaf_count != summary.leaf_count
        || report.node_count != summary.node_count
        || report.leaf_count != summary.leaf_count
        || report.entry_count != summary.entry_count
        || report.maximum_height != summary.maximum_height
        || report.checked_bytes != summary.file_bytes
        || sequence.expected_leaf_offset != Some(0)
    {
        return Err(corrupt(
            "point-route structural proof disagrees with its header",
        ));
    }
    if *hasher.finalize().as_bytes() != summary.nodes_digest {
        metrics.record_digest_failure();
        return Err(corrupt("point-route node region digest is invalid"));
    }
    Ok(report)
}

fn reduce_internal(
    offset: u64,
    bytes: u32,
    crc32: u32,
    node: super::PointRouteNode,
    stack: &mut Vec<SubtreeProof>,
) -> Result<SubtreeProof> {
    let child_count = node.entries.len();
    let split = stack
        .len()
        .checked_sub(child_count)
        .ok_or_else(|| corrupt("point-route parent precedes one of its children"))?;
    let children = stack.split_off(split);
    let mut entry_count = 0_u64;
    let mut leaf_count = 0_u64;
    for (entry, proof) in node.entries.iter().zip(&children) {
        let PointRouteNodeEntry::Internal(child) = entry else {
            return Err(corrupt("point-route internal node contains a leaf record"));
        };
        if child.child_offset != proof.offset
            || child.child_bytes != proof.bytes
            || child.child_crc32 != proof.crc32
            || child.child_level != proof.level
            || child.first_key != proof.first_key
            || child.last_key != proof.last_key
            || u64::from(child.entry_count) != proof.entry_count
        {
            return Err(corrupt("point-route parent does not bind its proven child"));
        }
        entry_count = entry_count
            .checked_add(proof.entry_count)
            .ok_or_else(|| limit("point-route scrub subtree entry count overflows"))?;
        leaf_count = leaf_count
            .checked_add(proof.leaf_count)
            .ok_or_else(|| limit("point-route scrub subtree leaf count overflows"))?;
    }
    let first = children
        .first()
        .ok_or_else(|| corrupt("point-route internal node has no proven children"))?;
    let last = children
        .last()
        .ok_or_else(|| corrupt("point-route internal node has no proven children"))?;
    if node.first_key != first.first_key || node.last_key != last.last_key {
        return Err(corrupt(
            "point-route parent fence disagrees with its children",
        ));
    }
    Ok(SubtreeProof {
        offset,
        bytes,
        crc32,
        level: node.level,
        first_key: node.first_key,
        last_key: node.last_key,
        entry_count,
        leaf_count,
    })
}

fn consume_io(budget: &mut ResourceBudget, bytes: u64, metrics: &PointRouteMetrics) -> Result<()> {
    if let Err(error) = budget.consume_io(bytes) {
        metrics.record_rejection(&error);
        return Err(error);
    }
    Ok(())
}

fn read_exact(
    source: &dyn ArtifactByteSource,
    offset: u64,
    output: &mut [u8],
    metrics: &PointRouteMetrics,
) -> Result<()> {
    if let Err(error) = source.read_exact_at(offset, output) {
        metrics.record_read_failure();
        return Err(source_io(error));
    }
    metrics.record_scrub_read(output.len());
    Ok(())
}

fn checked_u32(value: usize) -> Result<u32> {
    u32::try_from(value).map_err(|_| limit("point-route scrub node bytes exceed u32"))
}

fn source_io(error: std::io::Error) -> StableError {
    StableError::new("ARTIFACT_RANGE_IO", error.to_string())
}
