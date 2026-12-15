mod external;
mod generation_kernel;
mod generation_plan;
mod locator_scratch_format;
mod locator_scratch_reader;
mod locator_scratch_writer;
mod table_kernel;
mod workspace_tracker;

pub use generation_kernel::{
    RetentionGenerationBuildReceipt, RetentionSortedGenerationSources, build_retention_generation,
};

pub use locator_scratch_format::{LocatorScratchConfig, LocatorScratchPlan, plan_locator_scratch};
pub use locator_scratch_reader::{
    LocatorScratchCursor, LocatorScratchReadLimits, LocatorScratchReadReceipt,
    LocatorScratchSource, LocatorScratchSourceUsage,
};
pub use locator_scratch_writer::LocatorScratchEmitter;
pub use table_kernel::{
    RetentionBuildResources, RetentionTableBuildReceipt, RetentionVerificationDepth,
    build_retention_table,
};
pub use workspace_tracker::RetentionWorkspaceUsage;

#[cfg(test)]
mod generation_kernel_tests;
#[cfg(test)]
mod generation_plan_tests;
#[cfg(test)]
mod locator_scratch_format_tests;
#[cfg(test)]
mod locator_scratch_writer_tests;
#[cfg(test)]
mod table_kernel_tests;
pub(crate) use external::validate_sort_io;
pub use external::{
    ProfiledRetentionGenerationSources, RetentionExternalGenerationBuildPlan,
    RetentionExternalGenerationBuildReceipt, RetentionExternalGenerationBuildRequest,
    RetentionExternalGenerationPolicies, RetentionExternalGenerationSources,
    RetentionExternalRecordSink, RetentionExternalRecordSource, RetentionExternalTableBuildPlan,
    RetentionExternalTableBuildReceipt, RetentionExternalTableBuildRequest,
    RetentionExternalTableSource, RetentionExternalTableSourceShape,
    build_external_retention_generation, build_external_retention_table,
    plan_external_retention_generation, plan_external_retention_table,
    plan_external_retention_table_with_resources, profile_external_retention_source,
    profile_retention_generation_source,
};
pub use generation_plan::{
    RetentionGenerationBuildConfig, RetentionGenerationBuildPlan, RetentionTableBuildConfig,
    RetentionTableBuildPlan, plan_retention_generation, plan_retention_table,
};
