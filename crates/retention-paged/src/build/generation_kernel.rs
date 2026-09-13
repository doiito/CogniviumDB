use std::sync::Arc;

use cognivium_common::{Digest, Result, StableError};
use cognivium_index_api::ArtifactBuildWorkspace;

use crate::RetentionRecordSource;

use super::workspace_tracker::TrackedRetentionWorkspace;
use super::{
    RetentionBuildResources, RetentionGenerationBuildConfig, RetentionGenerationBuildPlan,
    RetentionTableBuildReceipt, RetentionVerificationDepth, RetentionWorkspaceUsage,
    build_retention_table, plan_retention_generation,
};

#[derive(Debug, Clone)]
pub struct RetentionSortedGenerationSources {
    pub schedule: Arc<dyn RetentionRecordSource>,
    pub chunk: Arc<dyn RetentionRecordSource>,
    pub evidence: Arc<dyn RetentionRecordSource>,
    pub claim: Arc<dyn RetentionRecordSource>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetentionGenerationBuildReceipt {
    pub generation: u64,
    pub base_seq: u64,
    pub verification: RetentionVerificationDepth,
    pub tables: [RetentionTableBuildReceipt; 4],
    pub records: u64,
    pub pages: u64,
    pub nodes: u64,
    pub leaves: u64,
    pub scratch_read_calls: u64,
    pub scratch_read_bytes: u64,
    pub scratch_completed_cursors: u64,
    pub workspace: RetentionWorkspaceUsage,
    pub run_chain_digest: Digest,
}

/// Builds all four sorted retention tables into one unpublished eight-file set.
///
/// The caller must admit the generation workspace capacity before invoking the
/// kernel and must reopen/scrub final storage before publication.
pub fn build_retention_generation(
    sources: RetentionSortedGenerationSources,
    config: RetentionGenerationBuildConfig,
    expected: RetentionGenerationBuildPlan,
    resources: &RetentionBuildResources,
    workspace: &mut dyn ArtifactBuildWorkspace,
) -> Result<RetentionGenerationBuildReceipt> {
    let actual = plan_retention_generation(config, resources.codecs())?;
    if actual != expected {
        return Err(contract(
            "retention generation build plan changed after admission",
        ));
    }
    drop(
        resources
            .memory()
            .reserve(expected.maximum_operation_memory_bytes)?,
    );

    let mut tracked = TrackedRetentionWorkspace::new(workspace, expected);
    let schedule = build_retention_table(
        sources.schedule,
        config.schedule,
        expected.tables[0],
        resources,
        &mut tracked,
    )?;
    let chunk = build_retention_table(
        sources.chunk,
        config.chunk,
        expected.tables[1],
        resources,
        &mut tracked,
    )?;
    let evidence = build_retention_table(
        sources.evidence,
        config.evidence,
        expected.tables[2],
        resources,
        &mut tracked,
    )?;
    let claim = build_retention_table(
        sources.claim,
        config.claim,
        expected.tables[3],
        resources,
        &mut tracked,
    )?;
    let workspace = tracked.finish()?;
    finish_retention_generation(expected, [schedule, chunk, evidence, claim], workspace)
}

pub(super) fn finish_retention_generation(
    expected: RetentionGenerationBuildPlan,
    tables: [RetentionTableBuildReceipt; 4],
    workspace: RetentionWorkspaceUsage,
) -> Result<RetentionGenerationBuildReceipt> {
    let records = sum(&tables, |table| table.records, "record count")?;
    let pages = sum(&tables, |table| table.pages, "page count")?;
    let nodes = sum(&tables, |table| table.nodes, "node count")?;
    let leaves = sum(&tables, |table| table.leaves, "leaf count")?;
    let scratch_read_calls = sum(
        &tables,
        |table| table.scratch_read_calls,
        "scratch read call count",
    )?;
    let scratch_read_bytes = sum(
        &tables,
        |table| table.scratch_read_bytes,
        "scratch read byte count",
    )?;
    let scratch_completed_cursors = sum(
        &tables,
        |table| table.scratch_completed_cursors,
        "scratch completed cursor count",
    )?;
    let run_chain_digest = generation_digest(expected, &tables, workspace);
    Ok(RetentionGenerationBuildReceipt {
        generation: expected.generation,
        base_seq: expected.base_seq,
        verification: RetentionVerificationDepth::EmittedStructural,
        tables,
        records,
        pages,
        nodes,
        leaves,
        scratch_read_calls,
        scratch_read_bytes,
        scratch_completed_cursors,
        workspace,
        run_chain_digest,
    })
}

fn sum(
    tables: &[RetentionTableBuildReceipt; 4],
    value: impl Fn(&RetentionTableBuildReceipt) -> u64,
    label: &'static str,
) -> Result<u64> {
    tables.iter().try_fold(0_u64, |total, table| {
        total
            .checked_add(value(table))
            .ok_or_else(|| limit(format!("retention generation {label} overflow")))
    })
}

fn generation_digest(
    plan: RetentionGenerationBuildPlan,
    tables: &[RetentionTableBuildReceipt; 4],
    workspace: RetentionWorkspaceUsage,
) -> Digest {
    let mut digest = blake3::Hasher::new();
    digest.update(b"cognivium-retention-generation-build-v1\0");
    for value in [
        plan.generation,
        plan.base_seq,
        workspace.workspace_peak_bytes,
        workspace.final_bytes,
        workspace.final_write_calls,
        workspace.scratch_peak_bytes,
        workspace.scratch_written_bytes,
        workspace.scratch_write_calls,
        workspace.scratch_open_calls,
        workspace.scratch_remove_calls,
    ] {
        digest.update(&value.to_be_bytes());
    }
    for table in tables {
        digest.update(&[table.table as u8]);
        digest.update(&(table.run_chain_digest.algorithm.len() as u64).to_be_bytes());
        digest.update(table.run_chain_digest.algorithm.as_bytes());
        digest.update(&(table.run_chain_digest.value.len() as u64).to_be_bytes());
        digest.update(table.run_chain_digest.value.as_bytes());
    }
    Digest::from_blake3_bytes(*digest.finalize().as_bytes())
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_RETENTION_GENERATION_CONTRACT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_RETENTION_GENERATION_LIMIT", message)
}
