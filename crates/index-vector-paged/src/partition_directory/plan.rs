use cognivium_common::Result;
use cognivium_index_api::memory::{IndexMemoryEstimate, checked_add, checked_mul};
use serde::Serialize;

use super::file::{MAX_PARTITION_DIRECTORY_HEIGHT, PARTITION_DIRECTORY_FILE_HEADER_BYTES};
use super::format::PARTITION_DIRECTORY_NODE_PREFIX_BYTES;
use super::{PartitionDirectoryRecord, limit};

const RESTART_BYTES_PER_ENTRY: u64 = 4;
const COMPRESSED_KEY_PREFIX_BYTES: u64 = 8;
const PARTITION_RANGE_BYTES: u64 = 56;
const INTERNAL_CHILD_BYTES: u64 = 40;
const RECORD_OWNER_OVERHEAD: u64 = 128;
const CHILD_OWNER_OVERHEAD: u64 = 160;
const FINAL_READBACK_BUFFER_BYTES: u64 = 64 * 1024;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct PartitionDirectoryBuildShape {
    pub entry_count: u64,
    pub tenant_count: u64,
    pub total_record_count: u64,
    pub maximum_tenant_bytes: u32,
}

impl PartitionDirectoryBuildShape {
    pub fn from_records(records: &[PartitionDirectoryRecord]) -> Result<Self> {
        let mut shape = Self::default();
        let mut previous_tenant = None;
        for record in records {
            record.key.validate()?;
            shape.entry_count = shape
                .entry_count
                .checked_add(1)
                .ok_or_else(|| limit("partition-directory shape entry count overflows"))?;
            shape.total_record_count = shape
                .total_record_count
                .checked_add(record.range.record_count)
                .ok_or_else(|| limit("partition-directory shape record count overflows"))?;
            shape.maximum_tenant_bytes = shape.maximum_tenant_bytes.max(
                u32::try_from(record.key.tenant.as_str().len())
                    .map_err(|_| limit("partition-directory tenant length exceeds u32"))?,
            );
            if previous_tenant != Some(record.key.tenant.as_str()) {
                shape.tenant_count = shape
                    .tenant_count
                    .checked_add(1)
                    .ok_or_else(|| limit("partition-directory shape tenant count overflows"))?;
                previous_tenant = Some(record.key.tenant.as_str());
            }
        }
        Ok(shape)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct PartitionDirectoryBuildPlan {
    pub shape: PartitionDirectoryBuildShape,
    pub maximum_node_bytes: u32,
    pub leaf_capacity_lower_bound: u32,
    pub internal_capacity_lower_bound: u32,
    pub leaf_count_upper_bound: u64,
    pub node_count_upper_bound: u64,
    pub maximum_height: u16,
    pub final_bytes_upper_bound: u64,
    pub final_readback_bytes_upper_bound: u64,
    pub memory: IndexMemoryEstimate,
}

pub fn plan_partition_directory_build(
    shape: PartitionDirectoryBuildShape,
    maximum_node_bytes: usize,
) -> Result<PartitionDirectoryBuildPlan> {
    validate_shape(shape, maximum_node_bytes)?;
    let maximum_node = u64::try_from(maximum_node_bytes)
        .map_err(|_| limit("partition-directory maximum node bytes exceed u64"))?;
    if shape.entry_count == 0 {
        return Ok(PartitionDirectoryBuildPlan {
            shape,
            maximum_node_bytes: checked_u32(maximum_node_bytes)?,
            leaf_capacity_lower_bound: 0,
            internal_capacity_lower_bound: 0,
            leaf_count_upper_bound: 0,
            node_count_upper_bound: 0,
            maximum_height: 0,
            final_bytes_upper_bound: PARTITION_DIRECTORY_FILE_HEADER_BYTES as u64,
            final_readback_bytes_upper_bound: 0,
            memory: IndexMemoryEstimate::new(FINAL_READBACK_BUFFER_BYTES, 0)?,
        });
    }

    let tenant_bytes = u64::from(shape.maximum_tenant_bytes);
    let header_bytes = checked_add(
        PARTITION_DIRECTORY_NODE_PREFIX_BYTES as u64,
        checked_mul(tenant_bytes, 2)?,
    )?;
    let key_bytes = checked_add(COMPRESSED_KEY_PREFIX_BYTES, tenant_bytes)?;
    let leaf_entry_bytes = checked_add(
        key_bytes,
        checked_add(PARTITION_RANGE_BYTES, RESTART_BYTES_PER_ENTRY)?,
    )?;
    let internal_entry_bytes = checked_add(
        checked_mul(key_bytes, 2)?,
        checked_add(INTERNAL_CHILD_BYTES, RESTART_BYTES_PER_ENTRY)?,
    )?;
    let available = maximum_node
        .checked_sub(header_bytes)
        .ok_or_else(|| limit("partition-directory node cannot hold its maximum key fences"))?;
    let leaf_capacity = available / leaf_entry_bytes;
    let internal_capacity = available / internal_entry_bytes;
    if leaf_capacity == 0 {
        return Err(limit(
            "partition-directory leaf cannot hold one maximum-sized record",
        ));
    }
    let leaf_count = ceil_div(shape.entry_count, leaf_capacity)?;
    if leaf_count > 1 && internal_capacity < 2 {
        return Err(limit(
            "partition-directory internal node cannot guarantee a reducing fanout",
        ));
    }
    let mut nodes = leaf_count;
    let mut level_nodes = leaf_count;
    let mut height = 1_u16;
    while level_nodes > 1 {
        level_nodes = ceil_div(level_nodes, internal_capacity)?;
        nodes = checked_add(nodes, level_nodes)?;
        height = height
            .checked_add(1)
            .filter(|value| *value <= MAX_PARTITION_DIRECTORY_HEIGHT)
            .ok_or_else(|| limit("partition-directory planned tree exceeds maximum height"))?;
    }
    let node_region_bytes = checked_mul(nodes, maximum_node)?;
    let final_bytes = checked_add(
        PARTITION_DIRECTORY_FILE_HEADER_BYTES as u64,
        node_region_bytes,
    )?;
    let record_owner = checked_add(tenant_bytes, RECORD_OWNER_OVERHEAD)?;
    let leaf_work = checked_mul(
        checked_add(checked_mul(leaf_capacity, 2)?, 2)?,
        record_owner,
    )?;
    let child_owner = checked_add(checked_mul(tenant_bytes, 2)?, CHILD_OWNER_OVERHEAD)?;
    let level_work = checked_mul(
        checked_mul(
            checked_add(internal_capacity, 1)?,
            u64::from(height.saturating_sub(1)),
        )?,
        child_owner,
    )?;
    let memory = IndexMemoryEstimate::new(
        checked_add(
            checked_add(leaf_work, level_work)?,
            checked_add(checked_mul(maximum_node, 2)?, FINAL_READBACK_BUFFER_BYTES)?,
        )?,
        0,
    )?;
    Ok(PartitionDirectoryBuildPlan {
        shape,
        maximum_node_bytes: checked_u32(maximum_node_bytes)?,
        leaf_capacity_lower_bound: checked_u32_u64(leaf_capacity)?,
        internal_capacity_lower_bound: checked_u32_u64(internal_capacity)?,
        leaf_count_upper_bound: leaf_count,
        node_count_upper_bound: nodes,
        maximum_height: height,
        final_bytes_upper_bound: final_bytes,
        final_readback_bytes_upper_bound: node_region_bytes,
        memory,
    })
}

fn validate_shape(shape: PartitionDirectoryBuildShape, maximum_node_bytes: usize) -> Result<()> {
    if !(16 * 1024..=4 * 1024 * 1024).contains(&maximum_node_bytes) {
        return Err(limit(
            "partition-directory node byte limit is outside the supported range",
        ));
    }
    if usize::try_from(shape.maximum_tenant_bytes)
        .ok()
        .is_none_or(|value| value > crate::config::MAX_STRING_BYTES)
        || (shape.entry_count == 0
            && (shape.tenant_count != 0
                || shape.total_record_count != 0
                || shape.maximum_tenant_bytes != 0))
        || (shape.entry_count != 0
            && (shape.tenant_count == 0
                || shape.tenant_count > shape.entry_count
                || shape.total_record_count < shape.entry_count
                || shape.maximum_tenant_bytes == 0))
    {
        return Err(limit("partition-directory build shape is invalid"));
    }
    Ok(())
}

fn ceil_div(value: u64, divisor: u64) -> Result<u64> {
    if divisor == 0 {
        return Err(limit("partition-directory planned fanout is zero"));
    }
    value
        .checked_add(divisor - 1)
        .map(|sum| sum / divisor)
        .ok_or_else(|| limit("partition-directory planned division overflows"))
}

fn checked_u32(value: usize) -> Result<u32> {
    u32::try_from(value).map_err(|_| limit("partition-directory planned value exceeds u32"))
}

fn checked_u32_u64(value: u64) -> Result<u32> {
    u32::try_from(value).map_err(|_| limit("partition-directory planned value exceeds u32"))
}
