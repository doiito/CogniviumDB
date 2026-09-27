use cognivium_common::{ResourceBudget, Result, StableError, checksum};
use cognivium_index_api::ArtifactByteSource;
use cognivium_index_api::memory::{IndexMemoryEstimate, checked_add, checked_mul};
use serde::Serialize;

use super::format::{
    PARTITION_DIRECTORY_NODE_PREFIX_BYTES, inspect_partition_directory_node_bytes,
};
use super::{
    PARTITION_DIRECTORY_FILE_HEADER_BYTES, PartitionDirectoryFileIdentity,
    PartitionDirectoryFileSummary, PartitionDirectoryKey, PartitionDirectoryMetrics,
    PartitionDirectoryNodeEntry, PartitionDirectoryNodeKind, PartitionDirectoryRecord, corrupt,
    decode_partition_directory_node, limit,
};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct PartitionDirectoryStructuralScrubReport {
    pub node_count: u64,
    pub leaf_count: u64,
    pub entry_count: u64,
    pub tenant_count: u64,
    pub total_record_count: u64,
    pub checked_bytes: u64,
    pub maximum_height: u16,
    pub fp32_covered_bytes: u64,
    pub quant_covered_bytes: u64,
}

#[derive(Debug)]
struct SubtreeProof {
    offset: u64,
    bytes: u32,
    crc32: u32,
    level: u16,
    first_key: PartitionDirectoryKey,
    last_key: PartitionDirectoryKey,
    entry_count: u64,
    record_count: u64,
    leaf_count: u64,
}

#[derive(Debug)]
struct LeafSequence {
    previous_key: Option<PartitionDirectoryKey>,
    expected_leaf_offset: Option<u64>,
    entry_count: u64,
    tenant_count: u64,
    record_count: u64,
    next_fp32_offset: u64,
    next_quant_offset: u64,
}

pub(super) fn structural_scrub_memory(
    maximum_node_bytes: usize,
    summary: PartitionDirectoryFileSummary,
) -> Result<IndexMemoryEstimate> {
    structural_scrub_memory_for_height(maximum_node_bytes, summary.maximum_height)
}

fn structural_scrub_memory_for_height(
    maximum_node_bytes: usize,
    maximum_height: u16,
) -> Result<IndexMemoryEstimate> {
    let node_bytes = u64::try_from(maximum_node_bytes)
        .map_err(|_| limit("partition-directory node bytes exceed u64"))?;
    let maximum_fanout = node_bytes
        .checked_div(48)
        .and_then(|value| value.checked_add(1))
        .ok_or_else(|| limit("partition-directory scrub fanout overflows"))?;
    let proof_count = checked_mul(maximum_fanout, u64::from(maximum_height.max(1)))?;
    let proof_bytes = checked_mul(
        proof_count,
        (crate::config::MAX_STRING_BYTES as u64)
            .checked_mul(2)
            .and_then(|value| value.checked_add(256))
            .ok_or_else(|| limit("partition-directory scrub proof bytes overflow"))?,
    )?;
    let node_work = checked_mul(node_bytes, 32)?;
    IndexMemoryEstimate::new(checked_add(proof_bytes, node_work)?, 0)
}

pub(crate) fn structural_scrub_memory_upper_bound(
    maximum_node_bytes: usize,
    maximum_height: u16,
) -> Result<IndexMemoryEstimate> {
    structural_scrub_memory_for_height(maximum_node_bytes, maximum_height)
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub(super) fn scrub_partition_directory(
    source: &dyn ArtifactByteSource,
    maximum_node_bytes: usize,
    identity: PartitionDirectoryFileIdentity,
    summary: PartitionDirectoryFileSummary,
    budget: &mut ResourceBudget,
    metrics: &PartitionDirectoryMetrics,
    mut visitor: impl FnMut(&PartitionDirectoryRecord, &mut ResourceBudget) -> Result<()>,
) -> Result<PartitionDirectoryStructuralScrubReport> {
    structural_scrub_memory(maximum_node_bytes, summary)?;
    if source.len() != summary.file_bytes {
        return Err(corrupt(
            "partition-directory source length changed after open",
        ));
    }
    if summary.entry_count == 0 {
        if identity.fp32_data_file_bytes != u64::from(identity.fp32_data_header_bytes)
            || identity.quant_data_file_bytes != u64::from(identity.quant_data_header_bytes)
        {
            return Err(corrupt(
                "empty partition-directory does not cover empty data files",
            ));
        }
        return Ok(PartitionDirectoryStructuralScrubReport {
            checked_bytes: PARTITION_DIRECTORY_FILE_HEADER_BYTES as u64,
            ..PartitionDirectoryStructuralScrubReport::default()
        });
    }

    let mut offset = PARTITION_DIRECTORY_FILE_HEADER_BYTES as u64;
    let mut stack = Vec::<SubtreeProof>::new();
    let mut sequence = LeafSequence {
        previous_key: None,
        expected_leaf_offset: None,
        entry_count: 0,
        tenant_count: 0,
        record_count: 0,
        next_fp32_offset: u64::from(identity.fp32_data_header_bytes),
        next_quant_offset: u64::from(identity.quant_data_header_bytes),
    };
    let mut hasher = blake3::Hasher::new();
    let mut report = PartitionDirectoryStructuralScrubReport {
        checked_bytes: PARTITION_DIRECTORY_FILE_HEADER_BYTES as u64,
        ..PartitionDirectoryStructuralScrubReport::default()
    };

    while offset < summary.file_bytes {
        consume_io(
            budget,
            PARTITION_DIRECTORY_NODE_PREFIX_BYTES as u64,
            metrics,
        )?;
        let mut bytes = vec![0_u8; PARTITION_DIRECTORY_NODE_PREFIX_BYTES];
        read_exact(source, offset, &mut bytes, metrics)?;
        let node_bytes = inspect_partition_directory_node_bytes(&bytes, maximum_node_bytes)?;
        let remaining = node_bytes
            .checked_sub(PARTITION_DIRECTORY_NODE_PREFIX_BYTES)
            .ok_or_else(|| corrupt("partition-directory node is shorter than its sizing prefix"))?;
        let node_end = offset
            .checked_add(node_bytes as u64)
            .ok_or_else(|| corrupt("partition-directory scrub node range overflows"))?;
        if node_end > summary.file_bytes {
            return Err(corrupt("partition-directory scrub node exceeds its file"));
        }
        consume_io(budget, remaining as u64, metrics)?;
        bytes.resize(node_bytes, 0);
        read_exact(
            source,
            offset + PARTITION_DIRECTORY_NODE_PREFIX_BYTES as u64,
            &mut bytes[PARTITION_DIRECTORY_NODE_PREFIX_BYTES..],
            metrics,
        )?;
        hasher.update(&bytes);
        let crc32 = checksum::hash(&bytes);
        let node = decode_partition_directory_node(&bytes, maximum_node_bytes)?;
        let proof = match node.kind {
            PartitionDirectoryNodeKind::Leaf => {
                if let Some(expected) = sequence.expected_leaf_offset
                    && expected != offset
                {
                    return Err(corrupt(
                        "partition-directory leaf chain skips its next physical leaf",
                    ));
                }
                for entry in &node.entries {
                    let PartitionDirectoryNodeEntry::Leaf(record) = entry else {
                        return Err(corrupt(
                            "partition-directory leaf contains an internal child",
                        ));
                    };
                    if sequence
                        .previous_key
                        .as_ref()
                        .is_some_and(|previous| previous >= &record.key)
                    {
                        return Err(corrupt(
                            "partition-directory leaf sequence is not strictly ordered",
                        ));
                    }
                    record.range.validate(&record.key, identity)?;
                    if record.range.fp32_offset != sequence.next_fp32_offset
                        || record.range.quant_offset != sequence.next_quant_offset
                    {
                        return Err(corrupt(
                            "partition-directory scrub found a data coverage gap or overlap",
                        ));
                    }
                    let tenant_changed = sequence
                        .previous_key
                        .as_ref()
                        .is_none_or(|previous| previous.tenant != record.key.tenant);
                    sequence.tenant_count = sequence
                        .tenant_count
                        .checked_add(u64::from(tenant_changed))
                        .ok_or_else(|| limit("partition-directory tenant count overflows"))?;
                    sequence.entry_count = sequence
                        .entry_count
                        .checked_add(1)
                        .ok_or_else(|| limit("partition-directory entry count overflows"))?;
                    sequence.record_count = sequence
                        .record_count
                        .checked_add(record.range.record_count)
                        .ok_or_else(|| limit("partition-directory record count overflows"))?;
                    sequence.next_fp32_offset = record
                        .range
                        .fp32_offset
                        .checked_add(record.range.fp32_bytes)
                        .ok_or_else(|| limit("partition-directory FP32 coverage overflows"))?;
                    sequence.next_quant_offset = record
                        .range
                        .quant_offset
                        .checked_add(record.range.quant_bytes)
                        .ok_or_else(|| limit("partition-directory quant coverage overflows"))?;
                    visitor(record, budget)?;
                    sequence.previous_key = Some(record.key.clone());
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
                    record_count: node.entries.iter().try_fold(0_u64, |total, entry| {
                        let PartitionDirectoryNodeEntry::Leaf(record) = entry else {
                            return Err(corrupt(
                                "partition-directory leaf contains an internal child",
                            ));
                        };
                        total
                            .checked_add(record.range.record_count)
                            .ok_or_else(|| limit("partition-directory record count overflows"))
                    })?,
                    leaf_count: 1,
                }
            }
            PartitionDirectoryNodeKind::Internal => {
                reduce_internal(offset, checked_u32(node_bytes)?, crc32, node, &mut stack)?
            }
        };
        report.node_count = report
            .node_count
            .checked_add(1)
            .ok_or_else(|| limit("partition-directory scrub node count overflows"))?;
        if proof.level == 0 {
            report.leaf_count = report
                .leaf_count
                .checked_add(1)
                .ok_or_else(|| limit("partition-directory scrub leaf count overflows"))?;
        }
        report.maximum_height = report.maximum_height.max(
            proof
                .level
                .checked_add(1)
                .ok_or_else(|| limit("partition-directory scrub height overflows"))?,
        );
        report.checked_bytes = report
            .checked_bytes
            .checked_add(node_bytes as u64)
            .ok_or_else(|| limit("partition-directory checked bytes overflow"))?;
        metrics.record_scrub_node();
        stack.push(proof);
        offset = node_end;
    }

    let root = stack
        .pop()
        .filter(|_| stack.is_empty())
        .ok_or_else(|| corrupt("partition-directory nodes do not reduce to one root"))?;
    report.entry_count = sequence.entry_count;
    report.tenant_count = sequence.tenant_count;
    report.total_record_count = sequence.record_count;
    report.fp32_covered_bytes = sequence
        .next_fp32_offset
        .checked_sub(u64::from(identity.fp32_data_header_bytes))
        .ok_or_else(|| corrupt("partition-directory FP32 coverage underflows"))?;
    report.quant_covered_bytes = sequence
        .next_quant_offset
        .checked_sub(u64::from(identity.quant_data_header_bytes))
        .ok_or_else(|| corrupt("partition-directory quant coverage underflows"))?;
    if offset != summary.file_bytes
        || root.offset != summary.root_offset
        || root.bytes != summary.root_bytes
        || root.crc32 != summary.root_crc32
        || root.level.checked_add(1) != Some(summary.maximum_height)
        || root.entry_count != summary.entry_count
        || root.record_count != summary.total_record_count
        || root.leaf_count != summary.leaf_count
        || report.node_count != summary.node_count
        || report.leaf_count != summary.leaf_count
        || report.entry_count != summary.entry_count
        || report.tenant_count != summary.tenant_count
        || report.total_record_count != summary.total_record_count
        || report.maximum_height != summary.maximum_height
        || report.checked_bytes != summary.file_bytes
        || sequence.expected_leaf_offset != Some(0)
        || sequence.next_fp32_offset != identity.fp32_data_file_bytes
        || sequence.next_quant_offset != identity.quant_data_file_bytes
    {
        return Err(corrupt(
            "partition-directory structural proof disagrees with its header",
        ));
    }
    if *hasher.finalize().as_bytes() != summary.nodes_digest {
        metrics.record_digest_failure();
        return Err(corrupt("partition-directory node region digest is invalid"));
    }
    Ok(report)
}

fn reduce_internal(
    offset: u64,
    bytes: u32,
    crc32: u32,
    node: super::PartitionDirectoryNode,
    stack: &mut Vec<SubtreeProof>,
) -> Result<SubtreeProof> {
    let child_count = node.entries.len();
    let split = stack
        .len()
        .checked_sub(child_count)
        .ok_or_else(|| corrupt("partition-directory parent precedes a child"))?;
    let children = stack.split_off(split);
    let mut entry_count = 0_u64;
    let mut record_count = 0_u64;
    let mut leaf_count = 0_u64;
    for (entry, proof) in node.entries.iter().zip(&children) {
        let PartitionDirectoryNodeEntry::Internal(child) = entry else {
            return Err(corrupt(
                "partition-directory internal node contains a leaf record",
            ));
        };
        if child.child_offset != proof.offset
            || child.child_bytes != proof.bytes
            || child.child_crc32 != proof.crc32
            || child.child_level != proof.level
            || child.first_key != proof.first_key
            || child.last_key != proof.last_key
            || child.entry_count != proof.entry_count
            || child.record_count != proof.record_count
        {
            return Err(corrupt(
                "partition-directory parent does not bind its proven child",
            ));
        }
        entry_count = entry_count
            .checked_add(proof.entry_count)
            .ok_or_else(|| limit("partition-directory subtree entry count overflows"))?;
        record_count = record_count
            .checked_add(proof.record_count)
            .ok_or_else(|| limit("partition-directory subtree record count overflows"))?;
        leaf_count = leaf_count
            .checked_add(proof.leaf_count)
            .ok_or_else(|| limit("partition-directory subtree leaf count overflows"))?;
    }
    let first = children
        .first()
        .ok_or_else(|| corrupt("partition-directory internal node has no children"))?;
    let last = children
        .last()
        .ok_or_else(|| corrupt("partition-directory internal node has no children"))?;
    if node.first_key != first.first_key || node.last_key != last.last_key {
        return Err(corrupt(
            "partition-directory parent fence disagrees with its children",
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
        record_count,
        leaf_count,
    })
}

fn consume_io(
    budget: &mut ResourceBudget,
    bytes: u64,
    metrics: &PartitionDirectoryMetrics,
) -> Result<()> {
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
    metrics: &PartitionDirectoryMetrics,
) -> Result<()> {
    if let Err(error) = source.read_exact_at(offset, output) {
        metrics.record_read_failure();
        return Err(source_io(error));
    }
    metrics.record_scrub_read(output.len());
    Ok(())
}

fn checked_u32(value: usize) -> Result<u32> {
    u32::try_from(value).map_err(|_| limit("partition-directory node bytes exceed u32"))
}

fn source_io(error: std::io::Error) -> StableError {
    StableError::new("ARTIFACT_RANGE_IO", error.to_string())
}
