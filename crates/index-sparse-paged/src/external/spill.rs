use cognivium_common::Result;
use cognivium_index_api::sparse::SparseDocument;
use cognivium_index_api::{
    ArtifactBuildWorkspace, ExternalBuildPlan, IndexDeltaSource, ScratchArtifact,
};

use crate::PagedSparseConfig;
use crate::complete_artifact::canonical_sparse_embedding_digest;
use crate::posting_page::PagedWeightedPosting;
use crate::term_directory::TermKey;

use super::run::{RunEmitter, RunKey, RunRecord, RunSpec, RunSummary, RunValue, compare_records};
use super::{corrupt, limit};

const SORT_SLOT_BYTES: u64 = 16;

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
    pub(crate) output_records: u64,
}

pub(crate) fn spill_chunks(
    source: &mut dyn IndexDeltaSource,
    workspace: &mut cognivium_index_api::TrackedArtifactBuildWorkspace<'_>,
    config: &PagedSparseConfig,
    spec: RunSpec,
    plan: ExternalBuildPlan,
) -> Result<SpillResult> {
    let shape = source.shape();
    let mut chunk = Vec::new();
    let mut chunk_bytes = 0_u64;
    let mut runs = Vec::new();
    let mut source_records = 0_u64;
    let mut source_bytes = 0_u64;
    let mut output_records = 0_u64;

    while let Some(document) = source.next_sparse()? {
        validate_document(&document, config, spec)?;
        source_records = source_records
            .checked_add(1)
            .ok_or_else(|| limit("sparse external source count overflows"))?;
        let document_bytes = document
            .embedding
            .usage
            .input_bytes
            .checked_add(document.key.tenant.as_str().len() as u64)
            .and_then(|bytes| bytes.checked_add(document.key.resource_id.as_str().len() as u64))
            .and_then(|bytes| {
                (document.embedding.entries.len() as u64)
                    .checked_mul(8)
                    .and_then(|entries| bytes.checked_add(entries))
            })
            .and_then(|bytes| bytes.checked_add(512))
            .ok_or_else(|| limit("sparse external source record bytes overflow"))?;
        source_bytes = source_bytes
            .checked_add(document_bytes)
            .ok_or_else(|| limit("sparse external source bytes overflow"))?;
        if source_records > shape.maximum_records || source_bytes > shape.maximum_input_bytes {
            return Err(limit("sparse external source exceeds its frozen shape"));
        }
        let records = records_for_document(document)?;
        let batch_bytes = records.iter().try_fold(0_u64, |total, record| {
            total
                .checked_add(record.owned_memory_bytes()?)
                .and_then(|value| value.checked_add(record.encoded_bytes().ok()?))
                .and_then(|value| value.checked_add(SORT_SLOT_BYTES))
                .ok_or_else(|| limit("sparse external chunk memory overflows"))
        })?;
        if batch_bytes > plan.run_memory_bytes {
            return Err(limit(
                "one sparse document fanout exceeds the external run memory pool",
            ));
        }
        if !chunk.is_empty()
            && chunk_bytes
                .checked_add(batch_bytes)
                .is_none_or(|value| value > plan.run_memory_bytes)
        {
            spill_chunk(&mut chunk, workspace, spec, plan, &mut runs)?;
            chunk_bytes = 0;
        }
        output_records = output_records
            .checked_add(records.len() as u64)
            .ok_or_else(|| limit("sparse external output count overflows"))?;
        chunk_bytes = chunk_bytes
            .checked_add(batch_bytes)
            .ok_or_else(|| limit("sparse external chunk memory overflows"))?;
        chunk.extend(records);
    }
    if !chunk.is_empty() {
        spill_chunk(&mut chunk, workspace, spec, plan, &mut runs)?;
    }
    Ok(SpillResult {
        runs,
        source_records,
        source_bytes,
        output_records,
    })
}

fn validate_document(
    document: &SparseDocument,
    config: &PagedSparseConfig,
    spec: RunSpec,
) -> Result<()> {
    if document.source_commit > spec.snapshot
        || document.embedding.identity != config.model
        || document.embedding.entries.len() > config.build.maximum_entries_per_document as usize
        || document.embedding.usage.output_non_zero as usize != document.embedding.entries.len()
        || document.key.tenant.as_str().len() > spec.maximum_tenant_bytes as usize
        || document.key.resource_id.as_str().len() > spec.maximum_resource_id_bytes as usize
    {
        return Err(corrupt("sparse external document shape is invalid"));
    }
    let mut previous = None;
    for entry in &document.embedding.entries {
        if entry.term_id >= config.model.vocabulary_size
            || !entry.weight.is_finite()
            || entry.weight <= 0.0
            || previous.is_some_and(|term| term >= entry.term_id)
        {
            return Err(corrupt("sparse external embedding is not canonical"));
        }
        previous = Some(entry.term_id);
    }
    Ok(())
}

fn records_for_document(document: SparseDocument) -> Result<Vec<RunRecord>> {
    let sparse_entry_count = u32::try_from(document.embedding.entries.len())
        .map_err(|_| limit("sparse external entry count exceeds u32"))?;
    let digest = canonical_sparse_embedding_digest(&document);
    let mut records = Vec::new();
    records
        .try_reserve_exact(document.embedding.entries.len() + 1)
        .map_err(|_| limit("sparse external fanout allocation failed"))?;
    records.push(RunRecord {
        key: RunKey::Document(document.key.clone()),
        value: RunValue::Document {
            source_commit: document.source_commit,
            sparse_entry_count,
            sparse_digest: digest,
        },
    });
    for entry in document.embedding.entries {
        let resource_id = document.key.resource_id.clone();
        records.push(RunRecord {
            key: RunKey::Posting(
                TermKey {
                    tenant: document.key.tenant.clone(),
                    term_id: entry.term_id,
                },
                resource_id.clone(),
            ),
            value: RunValue::Posting(PagedWeightedPosting {
                resource_id,
                source_commit: document.source_commit,
                weight: entry.weight,
            }),
        });
    }
    Ok(records)
}

fn spill_chunk(
    chunk: &mut Vec<RunRecord>,
    workspace: &mut cognivium_index_api::TrackedArtifactBuildWorkspace<'_>,
    spec: RunSpec,
    plan: ExternalBuildPlan,
    runs: &mut Vec<SpillRun>,
) -> Result<()> {
    if runs.len() >= plan.maximum_runs as usize {
        return Err(limit("sparse external build exceeds its run bound"));
    }
    chunk.sort_unstable_by(compare_records);
    if chunk.windows(2).any(|pair| pair[0].key == pair[1].key) {
        return Err(corrupt("sparse external source contains a duplicate key"));
    }
    let records = std::mem::take(chunk);
    let mut emitter = RunEmitter::from_records(spec, records)?;
    let artifact = workspace.write_scratch(&mut emitter)?;
    let summary = emitter
        .summary()
        .cloned()
        .ok_or_else(|| corrupt("sparse spill emitter returned no summary"))?;
    if artifact.bytes != summary.file_bytes {
        return Err(corrupt("sparse spill bytes disagree with workspace"));
    }
    runs.push(SpillRun { artifact, summary });
    Ok(())
}
