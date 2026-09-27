use cognivium_common::Result;
use cognivium_index_api::memory::{IndexMemoryEstimate, checked_add, checked_mul};
use serde::Serialize;

use super::file::{MAX_POINT_ROUTE_HEIGHT, POINT_ROUTE_FILE_HEADER_BYTES};
use super::format::POINT_ROUTE_NODE_PREFIX_BYTES;
use super::{PointRouteRecord, limit};

const RESTART_BYTES_PER_ENTRY: u64 = 4;
const COMPRESSED_KEY_PREFIX_BYTES: u64 = 8;
const LOCATOR_BYTES: u64 = 28;
const INTERNAL_LOCATOR_BYTES: u64 = 28;
const RECORD_OWNER_OVERHEAD: u64 = 96;
const CHILD_OWNER_OVERHEAD: u64 = 128;
const FINAL_READBACK_BUFFER_BYTES: u64 = 64 * 1024;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct PointRouteBuildShape {
    pub record_count: u64,
    pub maximum_tenant_bytes: u32,
    pub maximum_resource_id_bytes: u32,
}

impl PointRouteBuildShape {
    pub fn from_records(records: &[PointRouteRecord]) -> Result<Self> {
        let mut shape = Self::default();
        for record in records {
            shape.record_count = shape
                .record_count
                .checked_add(1)
                .ok_or_else(|| limit("point-route shape record count overflows"))?;
            shape.maximum_tenant_bytes = shape.maximum_tenant_bytes.max(
                u32::try_from(record.key.tenant.as_str().len())
                    .map_err(|_| limit("point-route tenant length exceeds u32"))?,
            );
            shape.maximum_resource_id_bytes = shape.maximum_resource_id_bytes.max(
                u32::try_from(record.key.resource_id.as_str().len())
                    .map_err(|_| limit("point-route resource ID length exceeds u32"))?,
            );
        }
        Ok(shape)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct PointRouteBuildPlan {
    pub shape: PointRouteBuildShape,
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

pub fn plan_point_route_build(
    shape: PointRouteBuildShape,
    maximum_node_bytes: usize,
) -> Result<PointRouteBuildPlan> {
    validate_shape(shape, maximum_node_bytes)?;
    let maximum_node = u64::try_from(maximum_node_bytes)
        .map_err(|_| limit("point-route maximum node bytes exceed u64"))?;
    if shape.record_count == 0 {
        return Ok(PointRouteBuildPlan {
            shape,
            maximum_node_bytes: checked_u32(maximum_node_bytes)?,
            leaf_capacity_lower_bound: 0,
            internal_capacity_lower_bound: 0,
            leaf_count_upper_bound: 0,
            node_count_upper_bound: 0,
            maximum_height: 0,
            final_bytes_upper_bound: POINT_ROUTE_FILE_HEADER_BYTES as u64,
            final_readback_bytes_upper_bound: 0,
            memory: IndexMemoryEstimate::new(FINAL_READBACK_BUFFER_BYTES, 0)?,
        });
    }

    let key_bytes = checked_add(
        u64::from(shape.maximum_tenant_bytes),
        u64::from(shape.maximum_resource_id_bytes),
    )?;
    let header_bytes = checked_add(
        POINT_ROUTE_NODE_PREFIX_BYTES as u64,
        checked_mul(key_bytes, 2)?,
    )?;
    let leaf_entry_bytes = checked_add(
        checked_add(COMPRESSED_KEY_PREFIX_BYTES, key_bytes)?,
        checked_add(LOCATOR_BYTES, RESTART_BYTES_PER_ENTRY)?,
    )?;
    let internal_entry_bytes = checked_add(
        checked_mul(checked_add(COMPRESSED_KEY_PREFIX_BYTES, key_bytes)?, 2)?,
        checked_add(INTERNAL_LOCATOR_BYTES, RESTART_BYTES_PER_ENTRY)?,
    )?;
    let available = maximum_node
        .checked_sub(header_bytes)
        .ok_or_else(|| limit("point-route node cannot hold its maximum key fences"))?;
    let leaf_capacity = available / leaf_entry_bytes;
    let internal_capacity = available / internal_entry_bytes;
    if leaf_capacity == 0 {
        return Err(limit(
            "point-route leaf cannot hold one maximum-sized record",
        ));
    }

    let leaf_count = ceil_div(shape.record_count, leaf_capacity)?;
    if leaf_count > 1 && internal_capacity < 2 {
        return Err(limit(
            "point-route internal node cannot guarantee a reducing fanout",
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
            .filter(|value| *value <= MAX_POINT_ROUTE_HEIGHT)
            .ok_or_else(|| limit("point-route planned tree exceeds maximum height"))?;
    }
    let node_region_bytes = checked_mul(nodes, maximum_node)?;
    let final_bytes = checked_add(POINT_ROUTE_FILE_HEADER_BYTES as u64, node_region_bytes)?;
    let record_owner = checked_add(key_bytes, RECORD_OWNER_OVERHEAD)?;
    let leaf_work = checked_mul(
        checked_add(checked_mul(leaf_capacity, 2)?, 2)?,
        record_owner,
    )?;
    let child_owner = checked_add(checked_mul(key_bytes, 2)?, CHILD_OWNER_OVERHEAD)?;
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
    Ok(PointRouteBuildPlan {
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

fn validate_shape(shape: PointRouteBuildShape, maximum_node_bytes: usize) -> Result<()> {
    if !(16 * 1024..=4 * 1024 * 1024).contains(&maximum_node_bytes) {
        return Err(limit(
            "point-route node byte limit is outside the supported range",
        ));
    }
    if usize::try_from(shape.maximum_tenant_bytes)
        .ok()
        .is_none_or(|value| value > crate::config::MAX_STRING_BYTES)
        || usize::try_from(shape.maximum_resource_id_bytes)
            .ok()
            .is_none_or(|value| value > crate::config::MAX_STRING_BYTES)
        || (shape.record_count == 0
            && (shape.maximum_tenant_bytes != 0 || shape.maximum_resource_id_bytes != 0))
        || (shape.record_count != 0
            && (shape.maximum_tenant_bytes == 0 || shape.maximum_resource_id_bytes == 0))
        || shape.record_count > u64::from(u32::MAX)
    {
        return Err(limit("point-route build shape is invalid"));
    }
    Ok(())
}

fn ceil_div(value: u64, divisor: u64) -> Result<u64> {
    if divisor == 0 {
        return Err(limit("point-route planned fanout is zero"));
    }
    value
        .checked_add(divisor - 1)
        .map(|sum| sum / divisor)
        .ok_or_else(|| limit("point-route planned division overflows"))
}

fn checked_u32(value: usize) -> Result<u32> {
    u32::try_from(value).map_err(|_| limit("point-route planned value exceeds u32"))
}

fn checked_u32_u64(value: u64) -> Result<u32> {
    u32::try_from(value).map_err(|_| limit("point-route planned value exceeds u32"))
}
