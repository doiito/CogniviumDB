use cognivium_common::{Deadline, Result, StableError};
use cognivium_external_sort::{ExternalSortIoStats, ScratchRoot, SortPolicy};
use cognivium_index_api::ArtifactBuildWorkspace;

use super::{
    RetentionExternalTableBuildPlan, RetentionExternalTableSource, plan_external_retention_table,
};
use crate::build::{
    RetentionBuildResources, RetentionTableBuildConfig, RetentionTableBuildReceipt,
    build_retention_table,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetentionExternalTableBuildReceipt {
    pub source_snapshot: u64,
    pub source_records: u64,
    pub sort_io: ExternalSortIoStats,
    pub table: RetentionTableBuildReceipt,
}

#[derive(Debug, Clone)]
pub struct RetentionExternalTableBuildRequest {
    pub source: RetentionExternalTableSource,
    pub policy: SortPolicy,
    pub config: RetentionTableBuildConfig,
    pub expected: RetentionExternalTableBuildPlan,
    pub emergency_reserve_bytes: u64,
    pub deadline: Deadline,
}

pub fn build_external_retention_table(
    request: RetentionExternalTableBuildRequest,
    resources: &RetentionBuildResources,
    scratch: &ScratchRoot,
    workspace: &mut dyn ArtifactBuildWorkspace,
) -> Result<RetentionExternalTableBuildReceipt> {
    let RetentionExternalTableBuildRequest {
        source,
        policy,
        config,
        expected,
        emergency_reserve_bytes,
        deadline,
    } = request;
    let actual = plan_external_retention_table(source.shape(), policy, config, resources.codecs())?;
    if actual != expected {
        return Err(contract(
            "retention external table plan changed after admission",
        ));
    }
    let combined = usize::try_from(expected.maximum_combined_memory_bytes)
        .map_err(|_| limit("retention external combined memory exceeds address space"))?;
    drop(resources.memory().reserve(combined)?);

    let (sorted, telemetry) = super::sorting::sort_source(
        &source,
        expected,
        resources,
        scratch,
        emergency_reserve_bytes,
        deadline,
    )?;
    let table = build_retention_table(sorted.clone(), config, expected.table, resources, workspace);
    drop(sorted);
    let table = table?;
    let sort_io = telemetry.snapshot()?;
    Ok(RetentionExternalTableBuildReceipt {
        source_snapshot: expected.source.snapshot,
        source_records: expected.source.records,
        sort_io,
        table,
    })
}

pub(super) fn contract(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_RETENTION_EXTERNAL_BUILD_CONTRACT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_RETENTION_EXTERNAL_BUILD_LIMIT", message)
}
