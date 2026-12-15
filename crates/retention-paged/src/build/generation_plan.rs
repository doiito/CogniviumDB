use std::mem::size_of;

use cognivium_common::{Result, StableError};
use cognivium_page_codec::PageCodecRuntime;
use serde::{Deserialize, Serialize};

use crate::format::{
    DataConfig, DataPlan, MAX_KEY_BYTES, MAX_VALUE_BYTES, RetentionRecord, RetentionTable,
    RouteEntry, TreeConfig,
};

use super::{LocatorScratchConfig, LocatorScratchPlan, plan_locator_scratch};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetentionTableBuildConfig {
    pub data: DataConfig,
    pub tree: TreeConfig,
    pub scratch: LocatorScratchConfig,
}

impl RetentionTableBuildConfig {
    pub fn validate(self, expected_table: RetentionTable) -> Result<()> {
        self.data.validate()?;
        self.tree.validate()?;
        self.scratch.validate()?;
        if self.data.table != expected_table
            || self.tree.table != expected_table
            || self.scratch.table != expected_table
            || self.data.generation != self.tree.generation
            || self.data.generation != self.scratch.generation
            || self.data.base_seq != self.tree.base_seq
            || self.data.base_seq != self.scratch.base_seq
            || self.data.delta_seq != self.tree.delta_seq
            || self.data.delta_seq != self.scratch.delta_seq
            || self.data.base_seq != self.data.delta_seq
        {
            return Err(contract(
                "retention table build identities are inconsistent",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetentionGenerationBuildConfig {
    pub schedule: RetentionTableBuildConfig,
    pub chunk: RetentionTableBuildConfig,
    pub evidence: RetentionTableBuildConfig,
    pub claim: RetentionTableBuildConfig,
}

impl RetentionGenerationBuildConfig {
    pub fn validate(self) -> Result<()> {
        self.schedule.validate(RetentionTable::Schedule)?;
        self.chunk.validate(RetentionTable::Chunk)?;
        self.evidence.validate(RetentionTable::Evidence)?;
        self.claim.validate(RetentionTable::Claim)?;
        let authority = self.schedule.data;
        for table in [self.chunk.data, self.evidence.data, self.claim.data] {
            if table.generation != authority.generation
                || table.base_seq != authority.base_seq
                || table.delta_seq != authority.delta_seq
            {
                return Err(contract(
                    "retention generation tables do not share one identity",
                ));
            }
        }
        Ok(())
    }

    pub(crate) fn publication_workspace(
        self,
        records: [u64; 4],
        layout: RetentionGenerationBuildPlan,
    ) -> Result<cognivium_index_api::ArtifactWorkspacePlan> {
        let mut finals = 0_u64;
        let mut scratch = 0_u64;
        for ((_, config), records) in self.tables().into_iter().zip(records) {
            // A successfully emitted page always contains at least one record.
            let pages = config.data.maximum_pages.min(records);
            finals = finals
                .checked_add(config.data.file_bound_for_pages(pages))
                .and_then(|sum| sum.checked_add(config.tree.file_bound_for_pages(pages)))
                .ok_or_else(|| limit("retention publication final byte bound overflow"))?;
            let locators = super::locator_scratch_format::locator_scratch_for_page_count(
                pages,
                config.scratch,
            )?;
            scratch = scratch.max(locators.maximum_file_bytes);
        }
        cognivium_index_api::ArtifactWorkspacePlan {
            maximum_final_bytes: finals,
            maximum_scratch_bytes: scratch,
            maximum_workspace_bytes: finals
                .checked_add(scratch)
                .ok_or_else(|| limit("retention publication workspace bound overflow"))?,
            ..layout.workspace_plan()
        }
        .validate()
    }

    pub const fn generation(self) -> u64 {
        self.schedule.data.generation
    }

    pub const fn base_seq(self) -> u64 {
        self.schedule.data.base_seq
    }

    pub(crate) fn tables(self) -> [(RetentionTable, RetentionTableBuildConfig); 4] {
        [
            (RetentionTable::Schedule, self.schedule),
            (RetentionTable::Chunk, self.chunk),
            (RetentionTable::Evidence, self.evidence),
            (RetentionTable::Claim, self.claim),
        ]
    }
}

impl RetentionGenerationBuildPlan {
    pub fn workspace_plan(self) -> cognivium_index_api::ArtifactWorkspacePlan {
        cognivium_index_api::ArtifactWorkspacePlan {
            maximum_scratch_bytes: self.maximum_scratch_bytes,
            maximum_workspace_bytes: self.maximum_workspace_bytes,
            maximum_scratch_entries: self.maximum_scratch_entries,
            maximum_final_bytes: self.maximum_final_bytes,
            final_file_count: self.final_file_count,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetentionTableBuildPlan {
    pub table: RetentionTable,
    pub maximum_final_bytes: u64,
    pub scratch: LocatorScratchPlan,
    pub data_stage_memory_bytes: usize,
    pub tree_stage_memory_bytes: usize,
    pub maximum_operation_memory_bytes: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetentionGenerationBuildPlan {
    pub generation: u64,
    pub base_seq: u64,
    pub tables: [RetentionTableBuildPlan; 4],
    pub maximum_scratch_bytes: u64,
    pub maximum_final_bytes: u64,
    pub maximum_workspace_bytes: u64,
    pub maximum_scratch_entries: u32,
    pub final_file_count: u32,
    pub maximum_operation_memory_bytes: usize,
}

pub fn plan_retention_generation(
    config: RetentionGenerationBuildConfig,
    codecs: &PageCodecRuntime,
) -> Result<RetentionGenerationBuildPlan> {
    config.validate()?;
    let inputs = config.tables();
    let mut tables = Vec::new();
    tables
        .try_reserve_exact(inputs.len())
        .map_err(|_| limit("retention generation table plan allocation failed"))?;
    let mut maximum_scratch_bytes = 0_u64;
    let mut maximum_final_bytes = 0_u64;
    let mut maximum_operation_memory_bytes = 0_usize;
    for (table, item) in inputs {
        let plan = plan_retention_table(table, item, codecs)?;
        maximum_scratch_bytes = maximum_scratch_bytes.max(plan.scratch.maximum_file_bytes);
        maximum_final_bytes = maximum_final_bytes
            .checked_add(plan.maximum_final_bytes)
            .ok_or_else(|| limit("retention generation final byte bound overflow"))?;
        maximum_operation_memory_bytes =
            maximum_operation_memory_bytes.max(plan.maximum_operation_memory_bytes);
        tables.push(plan);
    }
    let maximum_workspace_bytes = maximum_final_bytes
        .checked_add(maximum_scratch_bytes)
        .ok_or_else(|| limit("retention generation workspace byte bound overflow"))?;
    Ok(RetentionGenerationBuildPlan {
        generation: config.generation(),
        base_seq: config.base_seq(),
        tables: tables
            .try_into()
            .map_err(|_| contract("retention generation table count is inconsistent"))?,
        maximum_scratch_bytes,
        maximum_final_bytes,
        maximum_workspace_bytes,
        maximum_scratch_entries: 1,
        final_file_count: 8,
        maximum_operation_memory_bytes,
    })
}

pub fn plan_retention_table(
    table: RetentionTable,
    config: RetentionTableBuildConfig,
    codecs: &PageCodecRuntime,
) -> Result<RetentionTableBuildPlan> {
    let worst_data = DataPlan {
        page_count: config.data.maximum_pages,
        record_count: config.data.maximum_records,
        file_bytes: config.data.maximum_file_bytes,
        payload_digest: [0; 32],
    };
    let scratch = plan_locator_scratch(&worst_data, config.scratch)?;
    let maximum_final_bytes = config
        .data
        .maximum_file_bytes
        .checked_add(config.tree.maximum_file_bytes)
        .ok_or_else(|| limit("retention table final byte bound overflow"))?;
    let codec = codecs
        .codec(config.data.codec)
        .ok_or_else(|| limit("retention table page codec is unavailable"))?;
    let codec_memory =
        codec.encoder_session_memory_bound(config.data.page_limits.maximum_decoded_bytes)?;
    if codec_memory == 0 {
        return Err(limit("retention table codec memory bound is zero"));
    }
    let record_slots = config
        .data
        .page_limits
        .maximum_records
        .checked_mul(size_of::<RetentionRecord>())
        .ok_or_else(|| limit("retention data record directory memory overflow"))?;
    let data_stage_memory_bytes = checked_sum(&[
        config.data.page_limits.maximum_decoded_bytes,
        config.data.page_limits.maximum_encoded_bytes,
        config.data.page_limits.maximum_encoded_bytes,
        record_slots,
        MAX_KEY_BYTES,
        MAX_VALUE_BYTES,
    ])?;
    let tree_entries = config
        .tree
        .node_limits
        .maximum_entries
        .checked_mul(size_of::<RouteEntry>())
        .and_then(|bytes| bytes.checked_mul(2))
        .ok_or_else(|| limit("retention tree entry directory memory overflow"))?;
    let level_summaries = usize::from(config.tree.maximum_levels)
        .checked_mul(64)
        .ok_or_else(|| limit("retention tree level summary memory overflow"))?;
    let tree_stage_memory_bytes = checked_sum(&[
        config.tree.node_limits.maximum_node_bytes,
        config.tree.node_limits.maximum_node_bytes,
        config.tree.node_limits.maximum_node_bytes,
        tree_entries,
        level_summaries,
    ])?;
    let data_peak = checked_sum(&[
        data_stage_memory_bytes,
        codec_memory,
        config.scratch.maximum_block_bytes,
    ])?;
    let tree_peak = tree_stage_memory_bytes
        .checked_add(scratch.cursor_memory_bytes)
        .ok_or_else(|| limit("retention tree and scratch memory peak overflow"))?;
    Ok(RetentionTableBuildPlan {
        table,
        maximum_final_bytes,
        scratch,
        data_stage_memory_bytes,
        tree_stage_memory_bytes,
        maximum_operation_memory_bytes: data_peak.max(tree_peak),
    })
}

fn checked_sum(values: &[usize]) -> Result<usize> {
    values.iter().try_fold(0_usize, |total, value| {
        total
            .checked_add(*value)
            .ok_or_else(|| limit("retention build memory bound overflow"))
    })
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_RETENTION_BUILD_CONTRACT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_RETENTION_BUILD_LIMIT", message)
}
