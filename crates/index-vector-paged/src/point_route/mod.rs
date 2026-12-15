//! Exact `(tenant, resource_id)` routing for locality-ordered vector data.

mod external;
mod file;
mod format;
mod pipeline;
mod plan;
mod reader;
mod scrub;
mod sort;
mod writer;

use std::cmp::Ordering;

use cognivium_common::{Result, StableError};
use cognivium_types::{ResourceId, TenantId};

pub(crate) use external::{
    POINT_ROUTE_SORT_VALUE_BYTES, maximum_sort_key_bytes, point_route_sort_source_shape,
};
pub use external::{
    PointRouteExternalRunCursor, PointRouteSeekableEmitter, PointRouteSortedCursor,
    decode_point_route_sort_record, encode_point_route_sort_record,
    write_point_route_sorted_cursor,
};
pub use file::{
    POINT_ROUTE_FILE_HEADER_BYTES, PointRouteFileHeader, PointRouteFileIdentity,
    PointRouteFileSummary, build_empty_point_route_file, decode_point_route_file_header,
    encode_point_route_file_header, inspect_point_route_file_header,
};
pub use format::{
    EncodedPointRouteNode, PointRouteChild, PointRouteNode, PointRouteNodeEntry,
    PointRouteNodeKind, decode_point_route_node, encode_point_route_internal,
    encode_point_route_leaf,
};
pub use pipeline::{
    PointRouteBuiltScratch, PointRoutePipelinePlan, PointRoutePipelineReceipt,
    PointRoutePipelineShape, build_point_route_scratch, plan_point_route_pipeline,
};
pub use plan::{PointRouteBuildPlan, PointRouteBuildShape, plan_point_route_build};
pub(crate) use reader::ReusePlan;
pub use reader::{PointRouteIndex, PointRouteMetrics, PointRouteMetricsSnapshot, PointRouteReuse};
pub use scrub::PointRouteStructuralScrubReport;
pub(crate) use scrub::structural_scrub_memory_upper_bound as point_route_scrub_memory_upper_bound;
pub use sort::{
    PointRouteRecordSource, PointRouteSortOutput, PointRouteSortReceipt, PointRouteSortedRun,
    sort_point_route_records,
};
pub use writer::{PointRouteStreamOutput, PointRouteStreamWriter, build_point_route_file};

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PointRouteKey {
    pub tenant: TenantId,
    pub resource_id: ResourceId,
}

impl PointRouteKey {
    pub fn new(tenant: TenantId, resource_id: ResourceId) -> Self {
        Self {
            tenant,
            resource_id,
        }
    }

    pub(crate) fn validate(&self) -> Result<()> {
        if self.tenant.as_str().len() > crate::config::MAX_STRING_BYTES
            || self.resource_id.as_str().len() > crate::config::MAX_STRING_BYTES
        {
            return Err(limit("point-route key exceeds the configured string limit"));
        }
        Ok(())
    }
}

impl Ord for PointRouteKey {
    fn cmp(&self, other: &Self) -> Ordering {
        self.tenant
            .as_str()
            .cmp(other.tenant.as_str())
            .then_with(|| self.resource_id.as_str().cmp(other.resource_id.as_str()))
    }
}

impl PartialOrd for PointRouteKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PointLocator {
    pub partition_ordinal: u32,
    pub fp32_page_offset: u64,
    pub fp32_page_bytes: u32,
    pub record_ordinal: u32,
    pub page_header_crc32: u32,
}

impl PointLocator {
    pub fn validate(self, data_header_bytes: u64, data_file_bytes: u64) -> Result<Self> {
        let end = self
            .fp32_page_offset
            .checked_add(u64::from(self.fp32_page_bytes))
            .ok_or_else(|| corrupt("point-route page range overflows"))?;
        if self.fp32_page_bytes == 0
            || self.fp32_page_offset < data_header_bytes
            || end > data_file_bytes
        {
            return Err(corrupt(
                "point-route page locator is outside the FP32 data file",
            ));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PointRouteRecord {
    pub key: PointRouteKey,
    pub locator: PointLocator,
}

pub(crate) fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_POINT_ROUTE_CORRUPT", message)
}

pub(crate) fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_POINT_ROUTE_LIMIT", message)
}

#[cfg(test)]
mod external_tests;
#[cfg(test)]
mod scrub_tests;
#[cfg(test)]
mod sort_tests;
#[cfg(test)]
mod tests;
