use cognivium_common::{Result, StableError};
use cognivium_index_api::memory::index_delta_memory_bytes;
use cognivium_index_api::{
    Analyzer, ArtifactBuildWorkspace, DeltaOperation, ExternalBuildPlan, IndexDeltaSource,
    ScratchArtifact,
};

use super::profile::ProjectionDigest;
use super::record::RunRecord;
use super::run::{RunEmitter, RunSpec, RunSummary};
use super::workspace::TrackedWorkspace;
use crate::PagedFullTextConfig;
use crate::model::Posting;

const RECORD_OWNER_BYTES: u64 = 192;
const SORT_POINTER_BYTES: u64 = 8;

#[derive(Debug, Clone)]
pub(crate) struct SpillRun {
    pub(crate) artifact: ScratchArtifact,
    pub(crate) summary: RunSummary,
}

#[derive(Debug)]
pub(crate) struct SpillResult {
    pub(crate) runs: Vec<SpillRun>,
    pub(crate) source_records: u64,
    pub(crate) source_bytes: u64,
    pub(crate) primary_records: u64,
    pub(crate) primary_payload_bytes: u64,
    pub(crate) projection_digest: Option<cognivium_common::Digest>,
}

pub(crate) fn spill_chunks(
    source: &mut dyn IndexDeltaSource,
    workspace: &mut TrackedWorkspace<'_>,
    analyzer: &dyn Analyzer,
    config: &PagedFullTextConfig,
    spec: RunSpec,
    plan: ExternalBuildPlan,
) -> Result<SpillResult> {
    let shape = source.shape().validate()?;
    if shape.snapshot != spec.snapshot {
        return Err(contract("external source and run snapshots disagree"));
    }
    let mut chunk = Vec::new();
    let mut chunk_bytes = 0_u64;
    let mut runs = Vec::new();
    let mut source_records = 0_u64;
    let mut source_bytes = 0_u64;
    let mut previous_commit = None;
    let analyzer_bound = analyzer.analyze_memory_bound(shape.maximum_text_bytes)?;
    let projection = source.projection().cloned();
    let mut projection_digest = projection
        .as_ref()
        .map(|value| ProjectionDigest::new(&value.provider, &value.config_digest));
    let mut primary_records = 0_u64;
    let mut primary_payload_bytes = 0_u64;

    while let Some(delta) = source.next()? {
        if delta.commit_seq > spec.snapshot
            || previous_commit.is_some_and(|previous| delta.commit_seq < previous)
        {
            return Err(corrupt("external source watermark is invalid"));
        }
        let delta_bytes = index_delta_memory_bytes(&delta)?;
        if delta_bytes > shape.maximum_record_bytes {
            return Err(limit("external source exceeds its single-record shape"));
        }
        if u64::try_from(delta.text.as_ref().map_or(0, String::len)).unwrap_or(u64::MAX)
            > shape.maximum_text_bytes
        {
            return Err(limit("external source exceeds its text shape"));
        }
        source_records = source_records
            .checked_add(1)
            .filter(|value| *value <= shape.maximum_records)
            .ok_or_else(|| limit("external source exceeds its record shape"))?;
        source_bytes = source_bytes
            .checked_add(delta_bytes)
            .filter(|value| *value <= shape.maximum_input_bytes)
            .ok_or_else(|| limit("external source exceeds its byte shape"))?;
        previous_commit = Some(delta.commit_seq);
        if let Some(digest) = &mut projection_digest {
            digest.update(&delta);
        }
        if delta.operation == DeltaOperation::Upsert {
            let observed = analyzer.analyze_memory(delta.text.as_deref().unwrap_or_default())?;
            if observed.peak_bytes > analyzer_bound.peak_bytes
                || observed.retained_bytes > analyzer_bound.retained_bytes
            {
                return Err(contract(
                    "analyzer per-input memory estimate exceeds its frozen upper bound",
                ));
            }
        }
        let records = expand(delta, analyzer, config)?;
        if records.is_empty() {
            continue;
        }
        let encoded = records.iter().try_fold(0_u64, |total, record| {
            total
                .checked_add(record.encoded_bytes()? as u64)
                .ok_or_else(|| limit("external expanded byte count overflow"))
        })?;
        primary_records = primary_records
            .checked_add(records.len() as u64)
            .ok_or_else(|| limit("external expanded record count overflow"))?;
        primary_payload_bytes = primary_payload_bytes
            .checked_add(encoded)
            .ok_or_else(|| limit("external expanded byte count overflow"))?;
        let charge = encoded
            .checked_mul(2)
            .and_then(|value| value.checked_add(delta_bytes))
            .and_then(|value| {
                value.checked_add((records.len() as u64).saturating_mul(RECORD_OWNER_BYTES))
            })
            .and_then(|value| {
                value.checked_add((records.len() as u64).saturating_mul(SORT_POINTER_BYTES))
            })
            .ok_or_else(|| limit("external expanded memory charge overflow"))?;
        if charge > plan.run_memory_bytes {
            return Err(limit("one analyzed document exceeds the run memory pool"));
        }
        if !chunk.is_empty()
            && chunk_bytes
                .checked_add(charge)
                .is_none_or(|value| value > plan.run_memory_bytes)
        {
            spill_chunk(&mut chunk, workspace, spec, plan, &mut runs)?;
            chunk_bytes = 0;
        }
        chunk_bytes = chunk_bytes
            .checked_add(charge)
            .ok_or_else(|| limit("external chunk memory charge overflow"))?;
        chunk.extend(records);
    }
    if !chunk.is_empty() {
        spill_chunk(&mut chunk, workspace, spec, plan, &mut runs)?;
    }
    Ok(SpillResult {
        runs,
        source_records,
        source_bytes,
        primary_records,
        primary_payload_bytes,
        projection_digest: projection_digest.map(ProjectionDigest::finish),
    })
}

fn expand(
    delta: cognivium_index_api::IndexDelta,
    analyzer: &dyn Analyzer,
    config: &PagedFullTextConfig,
) -> Result<Vec<RunRecord>> {
    if delta.operation == DeltaOperation::Noop {
        return Ok(Vec::new());
    }
    let tenant = delta.tenant.as_str();
    let document_id = delta.resource_id.as_str();
    if delta.operation == DeltaOperation::Delete {
        return Ok(vec![RunRecord::document(
            tenant,
            document_id,
            None,
            delta.commit_seq,
        )]);
    }
    let document = cognivium_index_bm25_core::index_document(
        analyzer,
        delta.text.as_deref().unwrap_or_default(),
        delta.commit_seq,
        config.bm25.max_positions_per_document,
    )?;
    let mut records = Vec::new();
    records
        .try_reserve_exact(document.terms.len().saturating_add(1))
        .map_err(|_| limit("external expanded record allocation failed"))?;
    for (term, positions) in &document.terms {
        records.push(RunRecord::posting(
            tenant,
            term,
            Posting {
                document_id: document_id.to_owned(),
                source_commit: document.source_commit,
                document_length: document.length,
                positions: positions.clone(),
            },
        ));
    }
    records.push(RunRecord::document(
        tenant,
        document_id,
        Some(document.clone()),
        document.source_commit,
    ));
    Ok(records)
}

fn spill_chunk(
    chunk: &mut Vec<RunRecord>,
    workspace: &mut TrackedWorkspace<'_>,
    spec: RunSpec,
    plan: ExternalBuildPlan,
    runs: &mut Vec<SpillRun>,
) -> Result<()> {
    if runs.len() >= plan.maximum_runs as usize {
        return Err(limit("external build exceeds its initial run count"));
    }
    chunk.sort_unstable_by(|left, right| left.key.cmp(&right.key));
    if chunk.windows(2).any(|pair| pair[0].key >= pair[1].key) {
        return Err(corrupt(
            "external source contains a duplicate document projection",
        ));
    }
    let records = std::mem::take(chunk);
    let mut emitter = RunEmitter::from_records(spec, records)?;
    let artifact = workspace.write_scratch(&mut emitter)?;
    let summary = emitter
        .summary()
        .cloned()
        .ok_or_else(|| corrupt("external spill emitter returned no summary"))?;
    if artifact.bytes != summary.file_bytes {
        return Err(corrupt("external spill bytes disagree with workspace"));
    }
    runs.push(SpillRun { artifact, summary });
    Ok(())
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_FULLTEXT_EXTERNAL_CONTRACT", message)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_FULLTEXT_EXTERNAL_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_FULLTEXT_LIMIT", message)
}
