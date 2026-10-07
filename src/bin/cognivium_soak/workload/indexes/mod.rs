mod analytics_oracle;
mod executor;
mod graph_maintenance;
mod graph_oracle;
mod lifecycle;
mod lifecycle_progress;
mod memory_oracle;
mod memory_query;
#[cfg(test)]
mod memory_query_tests;
mod memory_temporal_oracle;
mod oracle;
mod resource_oracle;
mod sparse_oracle;
mod vector_base_oracle;

#[cfg(test)]
pub(crate) use executor::collect_active_expectations;
pub(crate) use executor::execute;
pub(crate) use graph_oracle::SaturatedGraphProof;
pub(crate) use oracle::{ActiveIndexExpectations, GraphAnalyticsEvidence};
