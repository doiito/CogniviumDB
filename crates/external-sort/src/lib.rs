#![forbid(unsafe_code)]

//! Format-stable, resource-governed external sorting foundations.
//!
//! Business domains own key/value encoding and duplicate semantics. This
//! crate owns checked planning, scratch integrity and bounded merge mechanics.

mod format;
mod plan;

pub use format::{RunReader, RunWriter, SortRecord};
pub use plan::{DuplicatePolicy, SortPlan, SortPolicy, SourceShape};

use cognivium_common::StableError;

fn invalid(message: impl Into<String>) -> StableError {
    StableError::new("EXTERNAL_SORT_INVALID", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("EXTERNAL_SORT_LIMIT", message)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("EXTERNAL_SORT_CORRUPT", message)
}

fn io_error(error: std::io::Error) -> StableError {
    let mut error = StableError::new("EXTERNAL_SORT_IO", error.to_string());
    error.retryable = true;
    error
}
