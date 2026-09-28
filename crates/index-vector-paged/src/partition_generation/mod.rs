//! Store-owned format 1.3 composition for partition-local data artifacts.

use cognivium_common::StableError;

mod emitter;
mod pipeline;
mod plan;
mod scrub;
mod scrub_model;
mod scrub_plan;
mod scrub_quantization_model;
mod scrub_route;
mod self_scrub;
mod source;

pub use pipeline::{
    PARTITION_DIRECTORY_FILE_NAME, PartitionedGenerationBudgets, PartitionedGenerationFinalNames,
    PartitionedGenerationInputs, PartitionedGenerationReceipt, build_partitioned_generation_finals,
};
pub use plan::{PartitionedGenerationPlan, plan_partitioned_generation};
pub use scrub::{
    PartitionedFullArtifactScrubReport, PartitionedFullScrubBudgets,
    scrub_partitioned_full_artifact,
};
pub(crate) use scrub_model::verify_and_open_model_self_describing;
pub use scrub_plan::PartitionedFullScrubPlan;
pub(crate) use scrub_quantization_model::verify_and_open_quantization_model_self_describing;
pub use scrub_route::PointRouteDataScrubReport;
pub use self_scrub::{PartitionedSelfScrubConfig, scrub_partitioned_full_artifact_self_describing};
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

fn source_io(context: &str, error: std::io::Error) -> StableError {
    StableError::new(
        "PAGED_VECTOR_PARTITION_GENERATION_SOURCE_IO",
        format!("{context}: {error}"),
    )
}

#[cfg(test)]
mod tests;
