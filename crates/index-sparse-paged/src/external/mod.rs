mod builder;
mod final_files;
mod merge;
mod plan;
pub(crate) mod run;
mod spill;

pub(crate) use builder::SparseExternalBuilder;
pub(crate) use plan::plan_external;

use cognivium_common::StableError;

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_SPARSE_EXTERNAL_CONTRACT", message)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_SPARSE_EXTERNAL_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_SPARSE_LIMIT", message)
}

fn io_error(error: std::io::Error) -> StableError {
    let mut error = StableError::new("PAGED_SPARSE_EXTERNAL_IO", error.to_string());
    error.retryable = true;
    error
}
