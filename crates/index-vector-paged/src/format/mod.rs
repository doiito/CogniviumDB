mod bytes;
mod data;
mod data_stream;
mod directory;

pub(crate) use bytes::read_source_vec;
pub(crate) use data::{
    DataBuildSummary, DataIndex, DataPlan, DataPlanAccumulator, DataStreamSummary,
    MAX_PAGE_HEADER_BYTES, TenantScanContext, maximum_data_bytes, validate_vector, write_data,
    write_data_cursor,
};
pub(crate) use data_stream::OrderedRecordCursor;
pub(crate) use directory::{
    DirectoryIndex, inspect_root_memory, maximum_directory_bytes, maximum_directory_shape,
    write_directory,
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
