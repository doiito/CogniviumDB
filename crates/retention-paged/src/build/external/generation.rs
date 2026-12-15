use cognivium_common::{Deadline, Digest, Result, StableError};
use cognivium_external_sort::{ScratchRoot, SortPolicy};
use cognivium_index_api::ArtifactBuildWorkspace;

use super::{
    RetentionExternalTableBuildPlan, RetentionExternalTableBuildReceipt,
    RetentionExternalTableBuildRequest, RetentionExternalTableSource,
    build_external_retention_table, plan_external_retention_table_with_resources,
};
use crate::build::generation_kernel::finish_retention_generation;
use crate::build::workspace_tracker::TrackedRetentionWorkspace;
use crate::build::{
    RetentionBuildResources, RetentionGenerationBuildConfig, RetentionGenerationBuildPlan,
    RetentionGenerationBuildReceipt, plan_retention_generation,
};

#[derive(Debug, Clone)]
pub struct RetentionExternalGenerationSources {
    pub schedule: RetentionExternalTableSource,
    pub chunk: RetentionExternalTableSource,
    pub evidence: RetentionExternalTableSource,
    pub claim: RetentionExternalTableSource,
}

impl RetentionExternalGenerationSources {
    fn tables(&self) -> [&RetentionExternalTableSource; 4] {
        [&self.schedule, &self.chunk, &self.evidence, &self.claim]
    }

    fn into_tables(self) -> [RetentionExternalTableSource; 4] {
        [self.schedule, self.chunk, self.evidence, self.claim]
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetentionExternalGenerationPolicies {
    pub schedule: SortPolicy,
    pub chunk: SortPolicy,
    pub evidence: SortPolicy,
    pub claim: SortPolicy,
}

impl RetentionExternalGenerationPolicies {
    const fn tables(self) -> [SortPolicy; 4] {
        [self.schedule, self.chunk, self.evidence, self.claim]
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetentionExternalGenerationBuildPlan {
    pub generation: RetentionGenerationBuildPlan,
    /// Physical reservation for this fixed source. The static layout remains
    /// part of the versioned build receipt.
    pub publication_workspace: cognivium_index_api::ArtifactWorkspacePlan,
    pub tables: [RetentionExternalTableBuildPlan; 4],
    pub maximum_external_scratch_bytes: u64,
    pub maximum_combined_device_bytes: u64,
    pub maximum_combined_memory_bytes: u64,
    pub maximum_active_sorters: u32,
}

pub fn plan_external_retention_generation(
    sources: &RetentionExternalGenerationSources,
    policies: RetentionExternalGenerationPolicies,
    config: RetentionGenerationBuildConfig,
    resources: &RetentionBuildResources,
) -> Result<RetentionExternalGenerationBuildPlan> {
    let generation = plan_retention_generation(config, resources.codecs())?;
    let source_tables = sources.tables();
    let policy_tables = policies.tables();
    let config_tables = config.tables();
    let mut tables = Vec::new();
    tables
        .try_reserve_exact(4)
        .map_err(|_| limit("retention external generation plan allocation failed"))?;
    let mut maximum_external_scratch_bytes = 0_u64;
    let mut maximum_combined_memory_bytes = 0_u64;
    for index in 0..4 {
        let (expected_table, table_config) = config_tables[index];
        if source_tables[index].shape().table != expected_table {
            return Err(contract(
                "retention external generation source order is invalid",
            ));
        }
        let table = plan_external_retention_table_with_resources(
            source_tables[index].shape(),
            policy_tables[index],
            table_config,
            resources,
        )?;
        maximum_external_scratch_bytes =
            maximum_external_scratch_bytes.max(table.maximum_external_scratch_bytes);
        maximum_combined_memory_bytes =
            maximum_combined_memory_bytes.max(table.maximum_combined_memory_bytes);
        tables.push(table);
    }
    let maximum_combined_device_bytes = generation
        .maximum_workspace_bytes
        .checked_add(maximum_external_scratch_bytes)
        .ok_or_else(|| limit("retention external generation device bound overflow"))?;
    let publication_workspace = config.publication_workspace(
        source_tables.map(|source| source.shape().records),
        generation,
    )?;
    Ok(RetentionExternalGenerationBuildPlan {
        generation,
        publication_workspace,
        tables: tables
            .try_into()
            .map_err(|_| contract("retention external generation table count is invalid"))?,
        maximum_external_scratch_bytes,
        maximum_combined_device_bytes,
        maximum_combined_memory_bytes,
        maximum_active_sorters: 1,
    })
}

#[derive(Debug, Clone)]
pub struct RetentionExternalGenerationBuildRequest {
    pub sources: RetentionExternalGenerationSources,
    pub policies: RetentionExternalGenerationPolicies,
    pub config: RetentionGenerationBuildConfig,
    pub expected: RetentionExternalGenerationBuildPlan,
    pub emergency_reserve_bytes: u64,
    pub deadline: Deadline,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetentionExternalGenerationBuildReceipt {
    pub generation: RetentionGenerationBuildReceipt,
    pub tables: [RetentionExternalTableBuildReceipt; 4],
    pub run_chain_digest: Digest,
}

pub fn build_external_retention_generation(
    request: RetentionExternalGenerationBuildRequest,
    resources: &RetentionBuildResources,
    scratch: &ScratchRoot,
    workspace: &mut dyn ArtifactBuildWorkspace,
) -> Result<RetentionExternalGenerationBuildReceipt> {
    let RetentionExternalGenerationBuildRequest {
        sources,
        policies,
        config,
        expected,
        emergency_reserve_bytes,
        deadline,
    } = request;
    let actual = plan_external_retention_generation(&sources, policies, config, resources)?;
    if actual != expected {
        return Err(contract(
            "retention external generation plan changed after admission",
        ));
    }
    let memory = usize::try_from(expected.maximum_combined_memory_bytes)
        .map_err(|_| limit("retention external generation memory exceeds address space"))?;
    drop(resources.memory().reserve(memory)?);

    let source_tables = sources.into_tables();
    let policy_tables = policies.tables();
    let config_tables = config.tables();
    let mut tracked = TrackedRetentionWorkspace::new(workspace, expected.generation);
    let mut receipts = Vec::new();
    receipts
        .try_reserve_exact(4)
        .map_err(|_| limit("retention external generation receipt allocation failed"))?;
    for index in 0..4 {
        let receipt = build_external_retention_table(
            RetentionExternalTableBuildRequest {
                source: source_tables[index].clone(),
                policy: policy_tables[index],
                config: config_tables[index].1,
                expected: expected.tables[index],
                emergency_reserve_bytes,
                deadline,
            },
            resources,
            scratch,
            &mut tracked,
        )?;
        receipts.push(receipt);
    }
    let tables: [RetentionExternalTableBuildReceipt; 4] = receipts
        .try_into()
        .map_err(|_| contract("retention external generation receipt count is invalid"))?;
    let workspace = tracked.finish()?;
    let generation = finish_retention_generation(
        expected.generation,
        tables.clone().map(|receipt| receipt.table),
        workspace,
    )?;
    let run_chain_digest = external_digest(&expected, &generation, &tables);
    Ok(RetentionExternalGenerationBuildReceipt {
        generation,
        tables,
        run_chain_digest,
    })
}

fn external_digest(
    plan: &RetentionExternalGenerationBuildPlan,
    generation: &RetentionGenerationBuildReceipt,
    tables: &[RetentionExternalTableBuildReceipt; 4],
) -> Digest {
    let mut digest = legacy_external_digest_hasher(plan, generation, tables);
    for (plan, receipt) in plan.tables.iter().zip(tables) {
        if plan.sort.policy.scratch_run_durability
            == cognivium_external_sort::ScratchRunDurability::Recomputable
        {
            digest.update(b"cognivium-retention-recomputable-run-sync-v1\0");
            digest.update(&[plan.source.table as u8]);
            digest.update(
                &u64::from(plan.sort.policy.scratch_run_durability.digest_tag()).to_be_bytes(),
            );
            digest.update(&receipt.sort_io.recomputable_run_sync_skips.to_be_bytes());
        }
    }
    Digest::from_blake3_bytes(*digest.finalize().as_bytes())
}

fn legacy_external_digest_hasher(
    plan: &RetentionExternalGenerationBuildPlan,
    generation: &RetentionGenerationBuildReceipt,
    tables: &[RetentionExternalTableBuildReceipt; 4],
) -> blake3::Hasher {
    let mut digest = blake3::Hasher::new();
    digest.update(b"cognivium-retention-external-generation-v1\0");
    for value in [
        plan.maximum_external_scratch_bytes,
        plan.maximum_combined_device_bytes,
        plan.maximum_combined_memory_bytes,
        u64::from(plan.maximum_active_sorters),
    ] {
        digest.update(&value.to_be_bytes());
    }
    update_digest(&mut digest, &generation.run_chain_digest);
    for (plan, receipt) in plan.tables.iter().zip(tables) {
        digest.update(&[plan.source.table as u8]);
        for value in [
            plan.source.snapshot,
            plan.source.records,
            plan.source.key_bytes,
            plan.source.value_bytes,
            receipt.sort_io.data_read_bytes,
            receipt.sort_io.data_write_bytes,
            u64::from(receipt.sort_io.peak_live_run_files),
            receipt.sort_io.peak_live_run_bytes,
        ] {
            digest.update(&value.to_be_bytes());
        }
    }
    digest
}

#[cfg(test)]
pub(super) fn legacy_external_digest_for_test(
    plan: &RetentionExternalGenerationBuildPlan,
    generation: &RetentionGenerationBuildReceipt,
    tables: &[RetentionExternalTableBuildReceipt; 4],
) -> Digest {
    Digest::from_blake3_bytes(
        *legacy_external_digest_hasher(plan, generation, tables)
            .finalize()
            .as_bytes(),
    )
}

#[cfg(test)]
pub(super) fn external_digest_for_test(
    plan: &RetentionExternalGenerationBuildPlan,
    generation: &RetentionGenerationBuildReceipt,
    tables: &[RetentionExternalTableBuildReceipt; 4],
) -> Digest {
    external_digest(plan, generation, tables)
}

fn update_digest(hasher: &mut blake3::Hasher, digest: &Digest) {
    hasher.update(&(digest.algorithm.len() as u64).to_be_bytes());
    hasher.update(digest.algorithm.as_bytes());
    hasher.update(&(digest.value.len() as u64).to_be_bytes());
    hasher.update(digest.value.as_bytes());
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_RETENTION_EXTERNAL_GENERATION_CONTRACT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_RETENTION_EXTERNAL_GENERATION_LIMIT", message)
}
