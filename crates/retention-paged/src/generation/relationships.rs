use cognivium_common::{ResourceBudget, Result, StableError};
use cognivium_page_codec::PageCodecRuntime;
use serde::{Deserialize, Serialize};

use crate::build::{RetentionGenerationBuildConfig, RetentionTableBuildConfig};
use crate::format::{
    ClaimValue, DataIndex, DataReadLimits, DataReadReceipt, DataReadSession, EvidenceValue,
    RetentionKey, RetentionRecord, RetentionTable, ScheduleValue, TreeIndex, TreeReadLimits,
    TreeReadReceipt, TreeReadSession,
};
use crate::query::{RetentionRange, RetentionRangeCursor, RetentionRangeLimits};

use super::RetentionGenerationFiles;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetentionRelationshipScrubConfig {
    /// Aggregate limit for all relationship-proof tree reads per table.
    pub tree_reads: TreeReadLimits,
    /// Aggregate limit for all relationship-proof data reads per table.
    pub data_reads: DataReadLimits,
    /// Per owner/range fail-closed limit. The caller's ResourceBudget remains
    /// the aggregate candidate and I/O authority.
    pub range: RetentionRangeLimits,
}

impl RetentionRelationshipScrubConfig {
    pub fn validate(self) -> Result<()> {
        self.tree_reads.validate()?;
        self.data_reads.validate()?;
        self.range.validate()
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct RelationshipProof {
    pub artifacts: u64,
    pub chunks: u64,
    pub evidence: u64,
    pub claims: u64,
    pub pages: u64,
    pub bytes: u64,
}

struct TableReader {
    tree: TreeIndex,
    data: DataIndex,
    tree_reads: TreeReadSession,
    data_reads: DataReadSession,
}

impl TableReader {
    fn open(
        files: &RetentionGenerationFiles,
        config: RetentionTableBuildConfig,
        codecs: PageCodecRuntime,
        limits: RetentionRelationshipScrubConfig,
        budget: &mut ResourceBudget,
    ) -> Result<Self> {
        let mut tree_reads = TreeReadSession::new(limits.tree_reads)?;
        let tree = TreeIndex::open(
            files.tree(config.data.table),
            config.tree,
            budget,
            &mut tree_reads,
        )?;
        let mut data_reads = DataReadSession::new(limits.data_reads, codecs, config.data)?;
        let data = DataIndex::open(
            files.data(config.data.table),
            config.data,
            budget,
            &mut data_reads,
        )?;
        Ok(Self {
            tree,
            data,
            tree_reads,
            data_reads,
        })
    }

    fn cursor<'a>(
        &'a mut self,
        range: RetentionRange,
        budget: &mut ResourceBudget,
        limits: RetentionRangeLimits,
    ) -> Result<RetentionRangeCursor<'a>> {
        RetentionRangeCursor::open(
            range,
            &self.tree,
            &self.data,
            budget,
            &mut self.tree_reads,
            &mut self.data_reads,
            limits,
        )
    }

    fn receipts(&self) -> (TreeReadReceipt, DataReadReceipt) {
        (self.tree_reads.receipt(), self.data_reads.receipt())
    }
}

pub(super) fn prove_reachable_relationships(
    files: &RetentionGenerationFiles,
    generation: RetentionGenerationBuildConfig,
    codecs: PageCodecRuntime,
    config: RetentionRelationshipScrubConfig,
    budget: &mut ResourceBudget,
) -> Result<RelationshipProof> {
    config.validate()?;
    let mut schedule =
        TableReader::open(files, generation.schedule, codecs.clone(), config, budget)?;
    let mut chunk = TableReader::open(files, generation.chunk, codecs.clone(), config, budget)?;
    let mut evidence =
        TableReader::open(files, generation.evidence, codecs.clone(), config, budget)?;
    let mut claim = TableReader::open(files, generation.claim, codecs, config, budget)?;
    let schedule_limits = RetentionRangeLimits {
        maximum_pages: generation.schedule.data.maximum_pages,
        maximum_records: generation.schedule.data.maximum_records,
        maximum_coalesced_pages: config.range.maximum_coalesced_pages,
        maximum_coalesced_bytes: config.range.maximum_coalesced_bytes,
    };
    let mut schedules = schedule.cursor(
        RetentionRange::all(RetentionTable::Schedule),
        budget,
        schedule_limits,
    )?;
    let mut proof = RelationshipProof::default();
    while let Some(record) = schedules.next_record(budget)? {
        let RetentionRecord::Schedule { key, value } = record else {
            return Err(corrupt("schedule traversal returned another table kind"));
        };
        let RetentionKey::Schedule {
            tenant,
            artifact_id,
            ..
        } = key
        else {
            return Err(corrupt("schedule record contains another key kind"));
        };
        proof.artifacts = add(proof.artifacts, 1, "artifact")?;
        prove_chunks(
            &mut chunk,
            &tenant,
            &artifact_id,
            generation.base_seq(),
            config,
            budget,
            &mut proof,
        )?;
        prove_evidence(
            &mut evidence,
            &mut claim,
            &tenant,
            &artifact_id,
            &value,
            generation.base_seq(),
            config,
            budget,
            &mut proof,
        )?;
    }
    drop(schedules);
    for reader in [&schedule, &chunk, &evidence, &claim] {
        let (tree, data) = reader.receipts();
        proof.pages = add(proof.pages, data.verified_pages, "relationship page")?;
        proof.bytes = add(proof.bytes, tree.read_bytes, "relationship tree byte")?;
        proof.bytes = add(proof.bytes, data.read_bytes, "relationship data byte")?;
    }
    Ok(proof)
}

fn prove_chunks(
    reader: &mut TableReader,
    tenant: &str,
    artifact_id: &str,
    base_seq: u64,
    config: RetentionRelationshipScrubConfig,
    budget: &mut ResourceBudget,
    proof: &mut RelationshipProof,
) -> Result<()> {
    let mut cursor = reader.cursor(
        RetentionRange::relationships(RetentionTable::Chunk, tenant, artifact_id)?,
        budget,
        config.range,
    )?;
    while let Some(record) = cursor.next_record(budget)? {
        let RetentionRecord::Chunk { value, .. } = record else {
            return Err(corrupt("chunk traversal returned another table kind"));
        };
        if value.chunk_system_from > base_seq {
            return Err(corrupt("chunk system_from exceeds generation base"));
        }
        proof.chunks = add(proof.chunks, 1, "chunk")?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn prove_evidence(
    evidence_reader: &mut TableReader,
    claim_reader: &mut TableReader,
    tenant: &str,
    artifact_id: &str,
    artifact: &ScheduleValue,
    base_seq: u64,
    config: RetentionRelationshipScrubConfig,
    budget: &mut ResourceBudget,
    proof: &mut RelationshipProof,
) -> Result<()> {
    let mut cursor = evidence_reader.cursor(
        RetentionRange::relationships(RetentionTable::Evidence, tenant, artifact_id)?,
        budget,
        config.range,
    )?;
    while let Some(record) = cursor.next_record(budget)? {
        let RetentionRecord::Evidence { key, value } = record else {
            return Err(corrupt("evidence traversal returned another table kind"));
        };
        validate_evidence(artifact, &value, base_seq)?;
        let RetentionKey::Evidence { evidence_id, .. } = key else {
            return Err(corrupt("evidence record contains another key kind"));
        };
        proof.evidence = add(proof.evidence, 1, "evidence")?;
        prove_claims(
            claim_reader,
            tenant,
            &evidence_id,
            value,
            config,
            budget,
            proof,
        )?;
    }
    Ok(())
}

fn validate_evidence(
    artifact: &ScheduleValue,
    evidence: &EvidenceValue,
    base_seq: u64,
) -> Result<()> {
    if evidence.artifact_version > artifact.artifact_version
        || evidence.artifact_system_from > artifact.artifact_system_from
        || evidence.artifact_system_from > base_seq
        || evidence.evidence_system_from > base_seq
    {
        return Err(corrupt(
            "evidence historical artifact reference exceeds its scheduled artifact or base",
        ));
    }
    if evidence.artifact_version == artifact.artifact_version
        && evidence.artifact_system_from != artifact.artifact_system_from
    {
        return Err(corrupt(
            "evidence current artifact version has a different system_from",
        ));
    }
    Ok(())
}

fn prove_claims(
    reader: &mut TableReader,
    tenant: &str,
    evidence_id: &str,
    evidence: EvidenceValue,
    config: RetentionRelationshipScrubConfig,
    budget: &mut ResourceBudget,
    proof: &mut RelationshipProof,
) -> Result<()> {
    let mut cursor = reader.cursor(
        RetentionRange::relationships(RetentionTable::Claim, tenant, evidence_id)?,
        budget,
        config.range,
    )?;
    while let Some(record) = cursor.next_record(budget)? {
        let RetentionRecord::Claim { value, .. } = record else {
            return Err(corrupt("claim traversal returned another table kind"));
        };
        validate_claim(evidence, value)?;
        proof.claims = add(proof.claims, 1, "claim")?;
    }
    Ok(())
}

fn validate_claim(evidence: EvidenceValue, claim: ClaimValue) -> Result<()> {
    if claim.claim_system_from < evidence.evidence_system_from {
        return Err(corrupt("claim predates the evidence that it references"));
    }
    Ok(())
}

fn add(current: u64, value: u64, label: &'static str) -> Result<u64> {
    current.checked_add(value).ok_or_else(|| {
        StableError::new(
            "PAGED_RETENTION_GENERATION_LIMIT",
            format!("{label} count overflow"),
        )
    })
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_RETENTION_GENERATION_CORRUPT", message)
}
