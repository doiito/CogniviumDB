mod generation;
mod plan;
mod profile;
mod sorting;
mod source;
mod table;

pub use plan::{
    RetentionExternalTableBuildPlan, plan_external_retention_table,
    plan_external_retention_table_with_resources,
};
pub use profile::{ProfiledRetentionGenerationSources, profile_retention_generation_source};
pub use source::{
    RetentionExternalRecordSink, RetentionExternalRecordSource, RetentionExternalTableSource,
    RetentionExternalTableSourceShape, profile_external_retention_source,
};
pub(crate) use table::validate_sort_io;
pub use table::{
    RetentionExternalTableBuildReceipt, RetentionExternalTableBuildRequest,
    build_external_retention_table,
};

#[cfg(test)]
mod profile_tests;
#[cfg(test)]
mod tests;
pub use generation::{
    RetentionExternalGenerationBuildPlan, RetentionExternalGenerationBuildReceipt,
    RetentionExternalGenerationBuildRequest, RetentionExternalGenerationPolicies,
    RetentionExternalGenerationSources, build_external_retention_generation,
    plan_external_retention_generation,
};
