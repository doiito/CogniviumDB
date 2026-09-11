mod bytes;
mod data;
mod directory;

pub(crate) use bytes::read_source_vec;
pub(crate) use data::{DataIndex, encode_data, validate_vector};
pub(crate) use directory::{DirectoryIndex, encode_directory, inspect_root_memory};

#[cfg(test)]
pub(crate) const FIRST_PAGE_PAYLOAD_OFFSET: u64 = 96 + 128;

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
