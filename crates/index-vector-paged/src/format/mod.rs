pub(crate) mod bytes;
mod data;
mod data_stream;
mod directory;
mod directory_stream;
mod page_route;
mod page_route_file;
mod page_route_scrub;
mod page_route_stream;
mod quantized_data;

pub(crate) use bytes::read_source_vec;
pub(crate) use data::{
    DATA_HEADER_BYTES, DataBuildSummary, DataIndex, DataPlan, DataPlanAccumulator,
    DataStreamSummary, MAX_PAGE_HEADER_BYTES, PageFence, TenantScanContext, encoded_record_bytes,
    maximum_data_bytes, plan_page_fences, validate_vector, write_data, write_data_cursor,
    write_data_cursor_observed,
};
pub(crate) use data_stream::{MapRecordCursor, OrderedRecordCursor};
pub(crate) use directory::{
    DirectoryIndex, EncodedDirectoryBranch, EncodedDirectoryLeaf, inspect_root_memory,
    maximum_directory_bytes, maximum_directory_shape, maximum_routed_directory_bytes,
    validate_encoded_directory_branch, validate_encoded_directory_leaf, write_directory,
    write_routed_directory,
};
pub(crate) use directory_stream::{
    DirectoryBranchEncoder, DirectoryLeafEncoder, DirectoryStreamSummary, EncodedBranchCursor,
    EncodedLeafCursor, write_direct_directory_cursor, write_hierarchical_directory_cursor,
};
pub(crate) use page_route_file::{
    MAX_ROUTE_HEIGHT, PAGE_ROUTE_HEADER_BYTES, PageRouteIndex, PageRouteSummary, build_page_routes,
    encode_page_route_header,
};
pub(crate) use page_route_stream::{
    RouteStreamWriter, route_location_digest, update_route_location_digest,
};
pub(crate) use quantized_data::{
    QUANTIZED_DATA_HEADER_BYTES, QuantizedDataIndex, QuantizedDataSummary,
    maximum_quantized_data_bytes, write_quantized_data_cursor,
};

#[cfg(test)]
pub(crate) const FIRST_PAGE_HEADER_OFFSET: u64 = 96;

use cognivium_common::StableError;

pub(crate) fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_CORRUPT", message)
}

pub(crate) fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_LIMIT", message)
}

pub(crate) fn incompatible(message: impl Into<String>) -> StableError {
    StableError::new("INCOMPATIBLE_FORMAT", message)
}
