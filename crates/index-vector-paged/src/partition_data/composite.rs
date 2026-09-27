use cognivium_common::Result;
use cognivium_index_api::memory::{IndexMemoryEstimate, checked_add, checked_mul};

use crate::point_route::{
    POINT_ROUTE_SORT_VALUE_BYTES, PointRouteFileIdentity, PointRoutePipelineShape,
    point_route_sort_source_shape,
};

use super::{
    PARTITION_DATA_FILE_HEADER_BYTES, PartitionDataBuildPlan, PartitionDataRepresentation, limit,
};

pub const FP32_ROUTE_COMPOSITE_HEADER_BYTES: u64 = 256;
pub const FP32_ROUTE_COMPOSITE_BLOCK_HEADER_BYTES: u64 = 64;
pub const FP32_ROUTE_COMPOSITE_FOOTER_BYTES: u64 = 256;
const ROUTE_FRAME_HEADER_BYTES: u64 = 32;
const FIXED_RUNTIME_BYTES: u64 = 16 * 1024;

/// Exact immutable plan for the sequential interleaved FP32/page-route
/// scratch. Every byte count is known before the workspace is touched.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Fp32RouteCompositePlan {
    pub fp32: PartitionDataBuildPlan,
    pub route_shape: PointRoutePipelineShape,
    pub point_route_identity: PointRouteFileIdentity,
    pub route_body_bytes: u64,
    pub maximum_route_key_bytes: u32,
    pub maximum_route_frame_bytes: u32,
    pub block_count: u64,
    pub composite_bytes: u64,
    pub memory: IndexMemoryEstimate,
}

impl Fp32RouteCompositePlan {
    pub fn validate(&self) -> Result<()> {
        let rebuilt = plan_fp32_route_composite(
            self.fp32.clone(),
            self.route_shape,
            self.point_route_identity,
        )?;
        if *self != rebuilt {
            return Err(limit("FP32/route composite plan is not canonical"));
        }
        Ok(())
    }
}

pub fn plan_fp32_route_composite(
    fp32: PartitionDataBuildPlan,
    route_shape: PointRoutePipelineShape,
    point_route_identity: PointRouteFileIdentity,
) -> Result<Fp32RouteCompositePlan> {
    let route_shape = route_shape.validate()?;
    fp32.identity.validate()?;
    fp32.memory.validate()?;
    if fp32.config.page.representation != PartitionDataRepresentation::Fp32Authority
        || fp32.identity.page != fp32.config.page
        || fp32.final_bytes != fp32.summary.file_bytes
        || route_shape.record_count != fp32.shape.record_count
        || route_shape.maximum_tenant_bytes != fp32.shape.maximum_tenant_bytes
        || route_shape.maximum_resource_id_bytes != fp32.shape.maximum_resource_id_bytes
        || point_route_identity.fp32_data_file_bytes != fp32.final_bytes
        || point_route_identity.partition_model_digest != fp32.config.partition_model_digest
        || point_route_identity.locality_layout_digest != fp32.identity.locality_layout_digest
    {
        return Err(limit(
            "FP32 data, point-route shape, and composite identity disagree",
        ));
    }
    let sort_shape = point_route_sort_source_shape(route_shape)?;
    let frame_headers = checked_mul(route_shape.record_count, ROUTE_FRAME_HEADER_BYTES)?;
    let route_body_bytes = checked_add(
        frame_headers,
        checked_add(sort_shape.key_bytes, sort_shape.value_bytes)?,
    )?;
    let maximum_route_frame_bytes = if route_shape.record_count == 0 {
        0
    } else {
        u32::try_from(
            ROUTE_FRAME_HEADER_BYTES
                .checked_add(u64::from(sort_shape.maximum_key_bytes))
                .and_then(|bytes| bytes.checked_add(POINT_ROUTE_SORT_VALUE_BYTES as u64))
                .ok_or_else(|| limit("FP32/route maximum frame bytes overflow"))?,
        )
        .map_err(|_| limit("FP32/route maximum frame bytes exceed u32"))?
    };
    let block_count = fp32.shape.page_count;
    let blocks = checked_add(
        checked_mul(block_count, FP32_ROUTE_COMPOSITE_BLOCK_HEADER_BYTES)?,
        checked_add(fp32.shape.page_region_bytes, route_body_bytes)?,
    )?;
    let composite_bytes = checked_add(
        checked_add(
            FP32_ROUTE_COMPOSITE_HEADER_BYTES,
            PARTITION_DATA_FILE_HEADER_BYTES as u64,
        )?,
        checked_add(blocks, FP32_ROUTE_COMPOSITE_FOOTER_BYTES)?,
    )?;
    let route_page_buffer = checked_mul(
        u64::from(fp32.shape.maximum_records_per_page),
        u64::from(maximum_route_frame_bytes),
    )?;
    let memory = IndexMemoryEstimate::new(
        checked_add(
            checked_add(fp32.memory.peak_bytes, route_page_buffer)?,
            FIXED_RUNTIME_BYTES,
        )?,
        0,
    )?;
    Ok(Fp32RouteCompositePlan {
        fp32,
        route_shape,
        point_route_identity,
        route_body_bytes,
        maximum_route_key_bytes: sort_shape.maximum_key_bytes,
        maximum_route_frame_bytes,
        block_count,
        composite_bytes,
        memory,
    })
}
