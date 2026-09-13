use cognivium_common::Result;
use cognivium_index_api::memory::{
    IndexMemoryEstimate, MemoryEstimator, checked_add, checked_mul, contract,
    index_deltas_memory_bytes,
};
use cognivium_index_api::{Analyzer, ArtifactRangeSnapshot, DeltaOperation, IndexDelta};

use crate::config::{MAX_METADATA_BYTES, MAX_STRING_BYTES, PagedFullTextConfig};
use crate::model::{DocumentKey, MemoryBase};
use crate::overlay::OverlayData;

const INDEX_FIXED_BYTES: u64 = 8 * 1024;
const SCRUB_HASH_BUFFER_BYTES: usize = 256 * 1024;

pub(crate) fn base_bytes(base: &MemoryBase) -> Result<u64> {
    let mut memory = MemoryEstimator::new();
    memory.add_btree_entries(base.documents.len())?;
    memory.add_btree_entries(base.postings.len())?;
    memory.add_btree_entries(base.tenants.len())?;
    for (key, document) in &base.documents {
        document_bytes(&mut memory, key, document)?;
    }
    for ((tenant, term), postings) in &base.postings {
        memory.add_string_len(tenant.len())?;
        memory.add_string_len(term.len())?;
        memory.add_vec_capacity(postings.capacity(), 64)?;
        for posting in postings {
            memory.add_string_capacity(posting.document_id.capacity())?;
            memory.add_vec_capacity(posting.positions.capacity(), 4)?;
        }
    }
    Ok(memory.bytes())
}

pub(crate) fn overlay_bytes(overlay: &OverlayData) -> Result<u64> {
    let mut memory = MemoryEstimator::new();
    memory.add(256)?;
    memory.add_btree_entries(overlay.changes.len())?;
    for (key, change) in &overlay.changes {
        if let Some(base) = &change.base {
            document_bytes(&mut memory, key, base)?;
        }
        if let Some(current) = &change.current {
            document_bytes(&mut memory, key, current)?;
        }
    }
    Ok(memory.bytes())
}

pub(crate) fn build(
    config: &PagedFullTextConfig,
    analyzer: &dyn Analyzer,
    deltas: &[IndexDelta],
) -> Result<IndexMemoryEstimate> {
    let source = index_deltas_memory_bytes(deltas)?;
    let mut documents = MemoryEstimator::new();
    let mut count = 0_u64;
    let mut analyzer_scratch = 0_u64;
    for delta in deltas {
        if delta.operation != DeltaOperation::Upsert {
            continue;
        }
        count = count
            .checked_add(1)
            .ok_or_else(|| contract("paged full-text document count overflow"))?;
        documents.add_btree_entries(1)?;
        documents.add_string_len(delta.tenant.as_str().len())?;
        documents.add_string_len(delta.resource_id.as_str().len())?;
        let analyzed = analyzer.analyze_memory(delta.text.as_deref().unwrap_or_default())?;
        documents.add(analyzed.retained_bytes)?;
        analyzer_scratch = analyzer_scratch.max(
            analyzed
                .peak_bytes
                .checked_sub(analyzed.retained_bytes)
                .ok_or_else(|| contract("analyzer peak is below retained bytes"))?,
        );
    }
    if count > config.bm25.max_documents {
        return Err(contract("paged full-text build exceeds document limit"));
    }
    let retained = checked_add(INDEX_FIXED_BYTES, checked_mul(documents.bytes(), 8)?)?;
    let artifact = checked_mul(documents.bytes(), 12)?;
    let peak = checked_add(
        checked_mul(source, 2)?,
        checked_add(
            checked_mul(retained, 2)?,
            checked_add(checked_mul(artifact, 2)?, analyzer_scratch)?,
        )?,
    )?;
    IndexMemoryEstimate::new(peak.max(retained), retained)
}

pub(crate) fn open_range(
    config: &PagedFullTextConfig,
    artifact: &ArtifactRangeSnapshot,
    root_bytes: u64,
) -> Result<IndexMemoryEstimate> {
    let metadata = artifact
        .files
        .get(crate::META_FILE)
        .ok_or_else(|| contract("paged full-text metadata is missing"))?
        .metadata
        .bytes;
    if metadata > MAX_METADATA_BYTES as u64 {
        return Err(contract("paged full-text metadata exceeds limit"));
    }
    let retained = checked_add(checked_add(INDEX_FIXED_BYTES, root_bytes)?, 256)?;
    let scratch = checked_add(
        checked_mul(root_bytes, 2)?,
        checked_add(
            checked_mul(config.directory_leaf_bytes as u64, 4)?,
            checked_mul(config.max_document_metadata_bytes as u64, 3)?,
        )?,
    )?;
    IndexMemoryEstimate::new(checked_add(retained, scratch)?, retained)
}

pub(crate) fn query_scratch(config: &PagedFullTextConfig, terms: usize) -> Result<usize> {
    let document = config
        .max_document_metadata_bytes
        .checked_mul(2)
        .ok_or_else(|| contract("paged full-text document scratch overflow"))?;
    let directory = config
        .directory_leaf_bytes
        .checked_mul(4)
        .ok_or_else(|| contract("paged full-text directory scratch overflow"))?;
    config
        .data_page_bytes
        .checked_mul(4)
        .and_then(|bytes| bytes.checked_add(document))
        .and_then(|bytes| bytes.checked_add(directory))
        .and_then(|bytes| bytes.checked_add(terms.saturating_mul(MAX_STRING_BYTES + 512)))
        .and_then(|bytes| bytes.checked_add(128 * 1024))
        .ok_or_else(|| contract("paged full-text query memory overflow"))
}

pub(crate) fn scrub_scratch(config: &PagedFullTextConfig) -> Result<usize> {
    let directory = config
        .directory_leaf_bytes
        .checked_mul(3)
        .ok_or_else(|| contract("paged full-text scrub directory memory overflow"))?;
    let data_extent = config
        .data_page_bytes
        .saturating_mul(4)
        .clamp(256 * 1024, 1024 * 1024);
    let data = config
        .max_document_metadata_bytes
        .checked_mul(3)
        .and_then(|bytes| bytes.checked_add(data_extent))
        .ok_or_else(|| contract("paged full-text scrub data memory overflow"))?;
    SCRUB_HASH_BUFFER_BYTES
        .checked_add(directory)
        .and_then(|bytes| bytes.checked_add(data))
        .and_then(|bytes| bytes.checked_add(MAX_STRING_BYTES.saturating_mul(8)))
        .and_then(|bytes| bytes.checked_add(64 * 1024))
        .ok_or_else(|| contract("paged full-text scrub memory overflow"))
}

pub(crate) fn apply(
    current: u64,
    config: &PagedFullTextConfig,
    analyzer: &dyn Analyzer,
    deltas: &[IndexDelta],
) -> Result<IndexMemoryEstimate> {
    let source = index_deltas_memory_bytes(deltas)?;
    let mut analyzed = 0_u64;
    let mut scratch = 0_u64;
    for delta in deltas
        .iter()
        .filter(|delta| delta.operation == DeltaOperation::Upsert)
    {
        let estimate = analyzer.analyze_memory(delta.text.as_deref().unwrap_or_default())?;
        analyzed = checked_add(analyzed, estimate.retained_bytes)?;
        scratch = scratch.max(
            estimate
                .peak_bytes
                .checked_sub(estimate.retained_bytes)
                .ok_or_else(|| contract("analyzer peak is below retained bytes"))?,
        );
    }
    let changed_documents = deltas
        .iter()
        .filter(|delta| delta.operation != DeltaOperation::Noop)
        .count() as u64;
    let base_metadata = checked_mul(changed_documents, config.max_document_metadata_bytes as u64)?;
    let growth = checked_add(
        checked_mul(checked_add(source, analyzed)?, 8)?,
        checked_mul(base_metadata, 2)?,
    )?;
    let retained = checked_add(current, growth)?;
    IndexMemoryEstimate::new(
        checked_add(
            retained,
            checked_add(current, checked_add(source, scratch)?)?,
        )?,
        retained,
    )
}

fn document_bytes(
    memory: &mut MemoryEstimator,
    key: &DocumentKey,
    document: &cognivium_index_bm25_core::IndexedDocument,
) -> Result<()> {
    memory.add(96)?;
    memory.add_string_capacity(key.tenant.capacity())?;
    memory.add_string_capacity(key.id.capacity())?;
    memory.add_btree_entries(document.terms.len())?;
    for (term, positions) in &document.terms {
        memory.add_string_capacity(term.capacity())?;
        memory.add_vec_capacity(positions.capacity(), 4)?;
    }
    Ok(())
}
