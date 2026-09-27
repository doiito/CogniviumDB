//! Store-owned format 1.3 composition for partition-local data artifacts.

use cognivium_common::StableError;

mod emitter;
mod pipeline;
mod plan;
mod source;

pub use pipeline::{
    PARTITION_DIRECTORY_FILE_NAME, PartitionedGenerationBudgets, PartitionedGenerationFinalNames,
    PartitionedGenerationInputs, PartitionedGenerationReceipt, build_partitioned_generation_finals,
};
pub use plan::{PartitionedGenerationPlan, plan_partitioned_generation};
pub use source::{PairedPartitionRangeSource, PairedPartitionRangeVerification};

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_PARTITION_GENERATION_CORRUPT", message)
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_PARTITION_GENERATION_CONTRACT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_PARTITION_GENERATION_LIMIT", message)
}

#[cfg(test)]
mod tests;
