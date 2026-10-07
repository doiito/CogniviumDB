use cognivium_common::{ResourceBudget, Result, SharedMemoryBudget, StableError};
use cognivium_index_api::{ArtifactBuildWorkspace, ArtifactRangeSnapshot, scrub_range_artifact};
use cognivium_page_codec::PageCodecRuntime;
use serde::{Deserialize, Serialize};

use crate::build::{RetentionGenerationBuildConfig, RetentionTableBuildConfig};
use crate::format::{
    DataReadLimits, RetentionFilePairScrubReport, RetentionRecord, RetentionScrubConfig,
    RetentionTable, TreeReadLimits, scrub_retention_files_with_visitor,
};

use super::relationships::{RelationshipProof, prove_reachable_relationships};
use super::{
    RETENTION_GENERATION_FILE_COUNT, RetentionGenerationFiles, RetentionRelationshipScrubConfig,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetentionGenerationScrubConfig {
    pub generation: RetentionGenerationBuildConfig,
    /// Per file-pair limits for the sequential physical/semantic pass.
    pub tree_reads: TreeReadLimits,
    pub data_reads: DataReadLimits,
    /// Explicit working buffer for the manifest-bound full-file digest pass.
    pub artifact_hash_buffer_bytes: usize,
    /// Separate aggregate limits for the seek-heavy reachable relationship pass.
    pub relationships: RetentionRelationshipScrubConfig,
}

#[derive(Debug, Clone)]
pub struct RetentionScrubResources {
    memory: SharedMemoryBudget,
    codecs: PageCodecRuntime,
}

impl RetentionScrubResources {
    pub fn new(memory: SharedMemoryBudget, codecs: PageCodecRuntime) -> Result<Self> {
        if !codecs.session_memory_charges_to(&memory) {
            return Err(StableError::new(
                "PAGED_RETENTION_GENERATION_CONTRACT",
                "retention scrub codec sessions must debit the aggregate memory account",
            ));
        }
        Ok(Self { memory, codecs })
    }

    pub fn memory(&self) -> &SharedMemoryBudget {
        &self.memory
    }

    pub fn codecs(&self) -> &PageCodecRuntime {
        &self.codecs
    }
}

impl RetentionGenerationScrubConfig {
    pub fn validate(self) -> Result<()> {
        self.generation.validate()?;
        self.tree_reads.validate()?;
        self.data_reads.validate()?;
        if self.artifact_hash_buffer_bytes == 0 {
            return Err(StableError::new(
                "PAGED_RETENTION_GENERATION_LIMIT",
                "retention artifact hash buffer must be non-zero",
            ));
        }
        self.relationships.validate()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetentionGenerationScrubReport {
    pub tables: [RetentionFilePairScrubReport; 4],
    pub checked_files: u32,
    pub checked_artifacts: u64,
    pub checked_dependencies: u64,
    pub checked_records: u64,
    pub checked_pages: u64,
    pub checked_nodes: u64,
    pub sequential_read_bytes: u64,
    pub manifest_digest_read_bytes: u64,
    pub relationship_read_bytes: u64,
    pub full_artifact: bool,
    /// Historical URI/digest authenticity and records not reachable from the
    /// current schedule require the authoritative Engine snapshot.
    pub authority_cross_check_required: bool,
}

pub fn scrub_retention_workspace(
    workspace: &dyn ArtifactBuildWorkspace,
    resources: &RetentionScrubResources,
    config: RetentionGenerationScrubConfig,
    budget: &mut ResourceBudget,
) -> Result<RetentionGenerationScrubReport> {
    config.validate()?;
    let files = RetentionGenerationFiles::from_workspace(workspace)?;
    scrub_files(&files, resources, config, budget, 0)
}

pub fn scrub_retention_generation(
    snapshot: &ArtifactRangeSnapshot,
    resources: &RetentionScrubResources,
    config: RetentionGenerationScrubConfig,
    budget: &mut ResourceBudget,
) -> Result<RetentionGenerationScrubReport> {
    config.validate()?;
    let seed = &snapshot.manifest.body.seed;
    if seed.key.generation.0 != config.generation.generation()
        || seed.watermark.base_seq.0 != config.generation.base_seq()
        || seed.watermark.delta_seq.0 != config.generation.base_seq()
    {
        return Err(corrupt(
            "retention manifest identity or watermark disagrees with the frozen generation",
        ));
    }
    let artifact = {
        let _hash_memory = resources
            .memory()
            .reserve(config.artifact_hash_buffer_bytes)?;
        scrub_range_artifact(snapshot, budget, config.artifact_hash_buffer_bytes)?
    };
    if artifact.checked_files != RETENTION_GENERATION_FILE_COUNT as u32 {
        return Err(corrupt(
            "retention artifact digest pass did not verify eight files",
        ));
    }
    let files = RetentionGenerationFiles::from_snapshot(snapshot)?;
    scrub_files(&files, resources, config, budget, artifact.checked_bytes)
}

fn scrub_files(
    files: &RetentionGenerationFiles,
    resources: &RetentionScrubResources,
    config: RetentionGenerationScrubConfig,
    budget: &mut ResourceBudget,
    manifest_digest_read_bytes: u64,
) -> Result<RetentionGenerationScrubReport> {
    let inputs = [
        (RetentionTable::Schedule, config.generation.schedule),
        (RetentionTable::Chunk, config.generation.chunk),
        (RetentionTable::Evidence, config.generation.evidence),
        (RetentionTable::Claim, config.generation.claim),
    ];
    let mut reports = Vec::with_capacity(inputs.len());
    let mut checked_records = 0_u64;
    let mut checked_pages = 0_u64;
    let mut checked_nodes = 0_u64;
    let mut sequential_read_bytes = 0_u64;
    for (table, table_config) in inputs {
        let mut visitor =
            |record: &RetentionRecord| validate_record(record, table, config.generation.base_seq());
        let report = scrub_retention_files_with_visitor(
            files.tree(table),
            files.data(table),
            resources.codecs().clone(),
            pair_config(table_config, config),
            budget,
            &mut visitor,
        )?;
        checked_records = add(checked_records, report.checked_records, "record")?;
        checked_pages = add(checked_pages, report.checked_pages, "page")?;
        checked_nodes = add(checked_nodes, report.checked_nodes, "node")?;
        sequential_read_bytes = add(sequential_read_bytes, report.tree_read_bytes, "tree byte")?;
        sequential_read_bytes = add(sequential_read_bytes, report.data_read_bytes, "data byte")?;
        reports.push(report);
    }
    let relationships = prove_reachable_relationships(
        files,
        config.generation,
        resources.codecs().clone(),
        config.relationships,
        budget,
    )?;
    finish_report(
        reports,
        checked_records,
        checked_pages,
        checked_nodes,
        sequential_read_bytes,
        relationships,
        manifest_digest_read_bytes,
    )
}

fn pair_config(
    table: RetentionTableBuildConfig,
    generation: RetentionGenerationScrubConfig,
) -> RetentionScrubConfig {
    RetentionScrubConfig {
        tree: table.tree,
        data: table.data,
        tree_reads: generation.tree_reads,
        data_reads: generation.data_reads,
    }
}

fn validate_record(record: &RetentionRecord, table: RetentionTable, base_seq: u64) -> Result<()> {
    if record.table() != table {
        return Err(corrupt("retention file pair decoded another table kind"));
    }
    let system_from = match record {
        RetentionRecord::Schedule { value, .. } => value.artifact_system_from,
        RetentionRecord::Chunk { value, .. } => value.chunk_system_from,
        RetentionRecord::Evidence { value, .. } => {
            value.artifact_system_from.max(value.evidence_system_from)
        }
        RetentionRecord::Claim { value, .. } => value.claim_system_from,
    };
    if system_from > base_seq {
        return Err(corrupt(
            "retention record system_from exceeds generation base",
        ));
    }
    Ok(())
}

fn finish_report(
    reports: Vec<RetentionFilePairScrubReport>,
    checked_records: u64,
    checked_pages: u64,
    checked_nodes: u64,
    sequential_read_bytes: u64,
    relationships: RelationshipProof,
    manifest_digest_read_bytes: u64,
) -> Result<RetentionGenerationScrubReport> {
    let tables: [RetentionFilePairScrubReport; 4] = reports
        .try_into()
        .map_err(|_| corrupt("retention scrub table count is inconsistent"))?;
    if tables.iter().any(|report| !report.full_file_pair) {
        return Err(corrupt(
            "retention generation contains a partial file-pair scrub",
        ));
    }
    let checked_dependencies = add(relationships.chunks, relationships.claims, "dependency")?;
    Ok(RetentionGenerationScrubReport {
        tables,
        checked_files: RETENTION_GENERATION_FILE_COUNT as u32,
        checked_artifacts: relationships.artifacts,
        checked_dependencies,
        checked_records,
        checked_pages: add(checked_pages, relationships.pages, "checked page")?,
        checked_nodes,
        sequential_read_bytes,
        manifest_digest_read_bytes,
        relationship_read_bytes: relationships.bytes,
        full_artifact: true,
        authority_cross_check_required: true,
    })
}

fn add(current: u64, value: u64, label: &'static str) -> Result<u64> {
    current.checked_add(value).ok_or_else(|| {
        StableError::new(
            "PAGED_RETENTION_GENERATION_LIMIT",
            format!("retention generation {label} count overflow"),
        )
    })
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_RETENTION_GENERATION_CORRUPT", message)
}
