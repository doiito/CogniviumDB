use cognivium_common::{Deadline, Result, StableError};
use cognivium_external_sort::{ExternalSortIoStats, ScratchRoot, SortPolicy};
use cognivium_index_api::ArtifactBuildWorkspace;

use super::{
    RetentionExternalTableBuildPlan, RetentionExternalTableSource,
    plan_external_retention_table_with_resources,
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
    let actual =
        plan_external_retention_table_with_resources(source.shape(), policy, config, resources)?;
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
    // Last-reader cleanup can block after emission has succeeded. An expired
    // task must not report success or replace expiry with a durability receipt
    // mismatch when the original I/O scope could not finish that cleanup.
    deadline.check()?;
    let sort_io = telemetry.snapshot()?;
    validate_sort_io(expected, sort_io)?;
    Ok(RetentionExternalTableBuildReceipt {
        source_snapshot: expected.source.snapshot,
        source_records: expected.source.records,
        sort_io,
        table,
    })
}

pub(crate) fn validate_sort_io(
    expected: RetentionExternalTableBuildPlan,
    sort_io: ExternalSortIoStats,
) -> Result<()> {
    use cognivium_external_sort::ScratchRunDurability;

    if sort_io.runs_created == 0 {
        if sort_io.runs_verified != 0
            || sort_io.runs_removed != 0
            || sort_io.file_sync_calls != 0
            || sort_io.recomputable_run_sync_skips != 0
            || sort_io.directory_sync_calls != 0
            || sort_io.workspaces_created != 0
            || sort_io.workspaces_removed != 0
            || sort_io.workspace_parent_syncs_completed != 0
            || sort_io.owner_markers_installed != 0
            || sort_io.peak_live_run_files != 0
            || sort_io.peak_live_run_bytes != 0
        {
            return Err(contract(
                "resident retention sort reported run durability work",
            ));
        }
        return Ok(());
    }
    let (file_sync_calls, skips) = match expected.sort.policy.scratch_run_durability {
        ScratchRunDurability::Durable => (
            sort_io
                .runs_created
                .checked_add(1)
                .ok_or_else(|| limit("retention sort sync count overflows"))?,
            0,
        ),
        ScratchRunDurability::Recomputable => (1, sort_io.runs_created),
    };
    let removed = sort_io
        .runs_created
        .checked_sub(1)
        .ok_or_else(|| contract("retention sort reported an invalid run chain"))?;
    let checks = [
        (
            sort_io.workspaces_created == 1,
            "retention sort workspace-create receipt disagrees with its frozen plan",
        ),
        (
            sort_io.workspaces_removed == 1,
            "retention sort workspace-remove receipt disagrees with its frozen plan",
        ),
        (
            sort_io.workspace_parent_syncs_completed == 1,
            "retention sort parent-sync receipt disagrees with its frozen plan",
        ),
        (
            sort_io.owner_markers_installed == 1,
            "retention sort owner receipt disagrees with its frozen plan",
        ),
        (
            sort_io.runs_verified == sort_io.runs_created,
            "retention sort run-verification receipt disagrees with its frozen plan",
        ),
        (
            sort_io.runs_removed == removed,
            "retention sort run-removal receipt disagrees with its frozen plan",
        ),
        (
            sort_io.file_sync_calls == file_sync_calls,
            "retention sort file-sync receipt disagrees with its frozen plan",
        ),
        (
            sort_io.recomputable_run_sync_skips == skips,
            "retention sort sync-skip receipt disagrees with its frozen plan",
        ),
        (
            sort_io.peak_live_run_files > 0
                && sort_io.peak_live_run_files <= expected.sort.maximum_live_files,
            "retention sort live-file receipt disagrees with its frozen plan",
        ),
        (
            sort_io.peak_live_run_bytes > 0
                && sort_io.peak_live_run_bytes <= expected.maximum_external_scratch_bytes,
            "retention sort live-byte receipt disagrees with its frozen plan",
        ),
    ];
    if let Some((_, message)) = checks.into_iter().find(|(valid, _)| !valid) {
        return Err(contract(message));
    }
    if sort_io.directory_sync_calls != 2 {
        return Err(contract(
            "retention sort directory-sync receipt disagrees with its frozen plan",
        ));
    }
    Ok(())
}

pub(super) fn contract(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_RETENTION_EXTERNAL_BUILD_CONTRACT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_RETENTION_EXTERNAL_BUILD_LIMIT", message)
}
