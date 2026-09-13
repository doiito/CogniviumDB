mod generation;
mod plan;
mod source;
mod table;

pub use plan::{RetentionExternalTableBuildPlan, plan_external_retention_table};
pub use source::{
    RetentionExternalRecordSink, RetentionExternalRecordSource, RetentionExternalTableSource,
    RetentionExternalTableSourceShape, profile_external_retention_source,
};
pub use table::{
    RetentionExternalTableBuildReceipt, RetentionExternalTableBuildRequest,
    build_external_retention_table,
};

#[cfg(test)]
mod tests;
pub use generation::{
    RetentionExternalGenerationBuildPlan, RetentionExternalGenerationBuildReceipt,
    RetentionExternalGenerationBuildRequest, RetentionExternalGenerationPolicies,
    RetentionExternalGenerationSources, build_external_retention_generation,
    plan_external_retention_generation,
};
