use std::sync::Arc;

use cognivium_common::{Digest, Result, SharedMemoryBudget, StableError};
use cognivium_external_sort::ScratchEncryption;
use cognivium_index_api::{ArtifactBuildWorkspace, ArtifactFile, ScratchArtifact};
use cognivium_page_codec::PageCodecRuntime;

use crate::RetentionRecordSource;
use crate::format::{
    DataPlan, DataStreamEmitter, RetentionTable, TreePlan, TreeStreamEmitter, plan_data, plan_tree,
};

use super::{
    LocatorScratchEmitter, LocatorScratchReadLimits, LocatorScratchSource,
    LocatorScratchSourceUsage, RetentionTableBuildConfig, RetentionTableBuildPlan,
    plan_retention_table,
};

#[derive(Debug, Clone)]
pub struct RetentionBuildResources {
    memory: SharedMemoryBudget,
    codecs: PageCodecRuntime,
    scratch_reads: LocatorScratchReadLimits,
    scratch_encryption: Option<ScratchEncryption>,
}

impl RetentionBuildResources {
    pub fn new(
        memory: SharedMemoryBudget,
        codecs: PageCodecRuntime,
        scratch_reads: LocatorScratchReadLimits,
    ) -> Result<Self> {
        scratch_reads.validate()?;
        if !codecs.session_memory_charges_to(&memory) {
            return Err(contract(
                "retention build codec sessions must debit the aggregate memory account",
            ));
        }
        Ok(Self {
            memory,
            codecs,
            scratch_reads,
            scratch_encryption: None,
        })
    }

    pub fn memory(&self) -> &SharedMemoryBudget {
        &self.memory
    }

    pub fn codecs(&self) -> &PageCodecRuntime {
        &self.codecs
    }

    pub const fn scratch_reads(&self) -> LocatorScratchReadLimits {
        self.scratch_reads
    }

    /// Protect external sort runs from their first persisted byte. Locator
    /// scratch remains owned by the caller's ArtifactBuildWorkspace.
    pub fn with_scratch_encryption(mut self, encryption: ScratchEncryption) -> Self {
        self.scratch_encryption = Some(encryption);
        self
    }

    pub(crate) fn scratch_encryption(&self) -> Option<&ScratchEncryption> {
        self.scratch_encryption.as_ref()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetentionVerificationDepth {
    /// The immutable bytes were emitted from replay-checked streams, but have
    /// not yet been reopened from final storage and scrubbed as a file pair.
    EmittedStructural,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetentionTableBuildReceipt {
    pub table: RetentionTable,
    pub verification: RetentionVerificationDepth,
    pub records: u64,
    pub pages: u64,
    pub nodes: u64,
    pub leaves: u64,
    pub scratch_bytes: u64,
    pub scratch_read_calls: u64,
    pub scratch_read_bytes: u64,
    pub scratch_completed_cursors: u64,
    pub data_file: ArtifactFile,
    pub tree_file: ArtifactFile,
    pub run_chain_digest: Digest,
    pub data_plan: DataPlan,
    pub tree_plan: TreePlan,
}

/// Builds one already sorted retention table into its immutable data/tree pair.
///
/// This is intentionally a single-table kernel. Generation publication and
/// full final-storage readback remain the responsibility of the generation
/// coordinator, so this function never reports full-artifact verification.
pub fn build_retention_table(
    source: Arc<dyn RetentionRecordSource>,
    config: RetentionTableBuildConfig,
    expected: RetentionTableBuildPlan,
    resources: &RetentionBuildResources,
    workspace: &mut dyn ArtifactBuildWorkspace,
) -> Result<RetentionTableBuildReceipt> {
    let actual_plan = plan_retention_table(expected.table, config, resources.codecs())?;
    if actual_plan != expected {
        return Err(contract(
            "retention table build plan changed after admission",
        ));
    }
    // Probe the complete operation peak before opening the caller's source.
    // Individual stage reservations below remain the live concurrency gates.
    drop(
        resources
            .memory
            .reserve(expected.maximum_operation_memory_bytes)?,
    );

    let data_plan = {
        let _stage = resources.memory.reserve(expected.data_stage_memory_bytes)?;
        plan_data(source.as_ref(), config.data, resources.codecs(), |_| Ok(()))?
    };

    let scratch = {
        let _stage = resources.memory.reserve(expected.data_stage_memory_bytes)?;
        let mut emitter = LocatorScratchEmitter::new(
            source.clone(),
            config.data,
            data_plan.clone(),
            resources.codecs.clone(),
            config.scratch,
            &resources.memory,
        )?;
        workspace.write_scratch(&mut emitter)?
    };

    let built = build_from_scratch(
        source, config, expected, resources, workspace, data_plan, &scratch,
    );
    let cleanup = workspace.remove_scratch(scratch.id);
    combine_cleanup(built, cleanup)
}

#[allow(clippy::too_many_arguments)]
fn build_from_scratch(
    source: Arc<dyn RetentionRecordSource>,
    config: RetentionTableBuildConfig,
    expected: RetentionTableBuildPlan,
    resources: &RetentionBuildResources,
    workspace: &mut dyn ArtifactBuildWorkspace,
    data_plan: DataPlan,
    scratch: &ScratchArtifact,
) -> Result<RetentionTableBuildReceipt> {
    let reopened = workspace.open_scratch(scratch.id)?;
    if reopened.id != scratch.id
        || reopened.bytes != scratch.bytes
        || reopened.digest != scratch.digest
        || reopened.bytes > expected.scratch.maximum_file_bytes
        || reopened.bytes != reopened.source.len()
    {
        return Err(limit(
            "retention locator scratch exceeds or disagrees with its frozen plan",
        ));
    }
    let locator_source = Arc::new(LocatorScratchSource::open(
        reopened.source.clone(),
        config.scratch,
        data_plan.clone(),
        resources.memory.clone(),
        resources.scratch_reads,
    )?);
    let tree_plan = {
        let _stage = resources.memory.reserve(expected.tree_stage_memory_bytes)?;
        plan_tree(locator_source.as_ref(), &data_plan, config.tree)?
    };

    let data_file = {
        let _stage = resources.memory.reserve(expected.data_stage_memory_bytes)?;
        let mut emitter = DataStreamEmitter::new(
            source,
            config.data,
            resources.codecs.clone(),
            data_plan.clone(),
        )?;
        workspace.write_final(
            crate::generation::retention_data_file_name(expected.table),
            &mut emitter,
        )?
    };
    if data_file.bytes != data_plan.file_bytes {
        return Err(corrupt(
            "retention final data bytes disagree with the frozen layout",
        ));
    }

    let tree_file = {
        let _stage = resources.memory.reserve(expected.tree_stage_memory_bytes)?;
        let mut emitter = TreeStreamEmitter::new(
            locator_source.clone(),
            data_plan.clone(),
            config.tree,
            tree_plan.clone(),
        )?;
        workspace.write_final(
            crate::generation::retention_tree_file_name(expected.table),
            &mut emitter,
        )?
    };
    if tree_file.bytes != tree_plan.file_bytes {
        return Err(corrupt(
            "retention final tree bytes disagree with the frozen layout",
        ));
    }

    let scratch_usage = locator_source.usage();

    let run_chain_digest = run_chain_digest(
        expected.table,
        &data_plan,
        &tree_plan,
        &reopened,
        &data_file,
        &tree_file,
        scratch_usage,
    );
    Ok(RetentionTableBuildReceipt {
        table: expected.table,
        verification: RetentionVerificationDepth::EmittedStructural,
        records: data_plan.record_count,
        pages: data_plan.page_count,
        nodes: tree_plan.node_count,
        leaves: tree_plan.leaf_count,
        scratch_bytes: reopened.bytes,
        scratch_read_calls: scratch_usage.read_calls,
        scratch_read_bytes: scratch_usage.read_bytes,
        scratch_completed_cursors: scratch_usage.completed_cursors,
        data_file,
        tree_file,
        run_chain_digest,
        data_plan,
        tree_plan,
    })
}

fn run_chain_digest(
    table: RetentionTable,
    data: &DataPlan,
    tree: &TreePlan,
    scratch: &ScratchArtifact,
    data_file: &ArtifactFile,
    tree_file: &ArtifactFile,
    scratch_usage: LocatorScratchSourceUsage,
) -> Digest {
    let mut digest = blake3::Hasher::new();
    digest.update(b"cognivium-retention-table-build-v1\0");
    digest.update(&[table as u8]);
    for value in [
        data.page_count,
        data.record_count,
        data.file_bytes,
        tree.node_count,
        tree.leaf_count,
        tree.data_page_count,
        tree.root_offset,
        u64::from(tree.root_bytes),
        u64::from(tree.root_level),
        u64::from(tree.root_crc),
        tree.file_bytes,
        scratch.bytes,
        data_file.bytes,
        tree_file.bytes,
        scratch_usage.read_calls,
        scratch_usage.read_bytes,
        scratch_usage.completed_cursors,
    ] {
        digest.update(&value.to_be_bytes());
    }
    digest.update(&data.payload_digest);
    digest.update(&tree.payload_digest);
    update_digest(&mut digest, &scratch.digest);
    update_digest(&mut digest, &data_file.digest);
    update_digest(&mut digest, &tree_file.digest);
    Digest::from_blake3_bytes(*digest.finalize().as_bytes())
}

fn update_digest(hasher: &mut blake3::Hasher, digest: &Digest) {
    hasher.update(&(digest.algorithm.len() as u64).to_be_bytes());
    hasher.update(digest.algorithm.as_bytes());
    hasher.update(&(digest.value.len() as u64).to_be_bytes());
    hasher.update(digest.value.as_bytes());
}

fn combine_cleanup<T>(primary: Result<T>, cleanup: Result<()>) -> Result<T> {
    match (primary, cleanup) {
        (Ok(value), Ok(())) => Ok(value),
        (Err(error), Ok(())) => Err(error),
        (Ok(_), Err(error)) => Err(error),
        (Err(primary), Err(cleanup)) => Err(StableError::new(
            "PAGED_RETENTION_BUILD_CLEANUP",
            format!(
                "{}: {}; scratch cleanup also failed ({}): {}",
                primary.code, primary.message, cleanup.code, cleanup.message
            ),
        )),
    }
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_RETENTION_BUILD_CONTRACT", message)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_RETENTION_BUILD_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_RETENTION_BUILD_LIMIT", message)
}
