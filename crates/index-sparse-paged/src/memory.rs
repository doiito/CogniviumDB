use cognivium_common::{Result, StableError};
use cognivium_index_api::memory::{IndexMemoryEstimate, MemoryEstimator, checked_add, checked_mul};
use cognivium_index_api::sparse::{SparseDocument, SparseMutation};

use crate::{PagedSparseConfig, PagedSparseIndex};

const ADAPTER_FIXED_BYTES: u64 = 8 * 1024;
const EMPTY_OVERLAY_BYTES: u64 = 256;

pub(crate) fn build(
    config: &PagedSparseConfig,
    documents: &[SparseDocument],
) -> Result<IndexMemoryEstimate> {
    config.validate()?;
    let (document_bytes, entries) = document_input_bytes(config, documents)?;
    let artifact = artifact_upper_bound(config, documents.len() as u64, entries)?;
    let root = root_upper_bound(config)?;
    let retained = checked_add(
        checked_add(artifact, root)?,
        checked_add(EMPTY_OVERLAY_BYTES, ADAPTER_FIXED_BYTES)?,
    )?;
    let peak = checked_add(
        checked_mul(document_bytes, 4)?,
        checked_add(
            checked_mul(artifact, 6)?,
            checked_add(root, ADAPTER_FIXED_BYTES)?,
        )?,
    )?;
    IndexMemoryEstimate::new(peak.max(retained), retained)
}

pub(crate) fn open(config: &PagedSparseConfig) -> Result<IndexMemoryEstimate> {
    config.validate()?;
    let root = root_upper_bound(config)?;
    let retained = checked_add(checked_add(root, EMPTY_OVERLAY_BYTES)?, ADAPTER_FIXED_BYTES)?;
    let transient = checked_add(
        checked_mul(u64::from(config.build.meta.maximum_meta_bytes), 2)?,
        checked_add(
            u64::from(config.query.terms.leaf_page_bytes),
            u64::from(config.query.documents.leaf_page_bytes),
        )?,
    )?;
    IndexMemoryEstimate::new(checked_add(retained, transient)?, retained)
}

pub(crate) fn apply(
    index: &PagedSparseIndex,
    mutations: &[SparseMutation],
) -> Result<IndexMemoryEstimate> {
    index.apply_memory_estimate(mutations)
}

fn document_input_bytes(
    config: &PagedSparseConfig,
    documents: &[SparseDocument],
) -> Result<(u64, u64)> {
    if documents.len() as u64 > config.build.documents.maximum_entries {
        return Err(contract("sparse build document count exceeds its limit"));
    }
    let mut estimate = MemoryEstimator::new();
    estimate.add_btree_entries(documents.len())?;
    let identity_bytes = config.model.cloned_memory_bytes()?;
    let mut entries = 0_u64;
    for document in documents {
        if document.embedding.identity != config.model
            || document.embedding.entries.len() > config.build.maximum_entries_per_document as usize
            || document.embedding.usage.output_non_zero as usize != document.embedding.entries.len()
            || document.key.tenant.as_str().len()
                > config.build.documents.maximum_tenant_bytes as usize
            || document.key.resource_id.as_str().len()
                > config.build.documents.maximum_resource_id_bytes as usize
        {
            return Err(contract("sparse build document shape is invalid"));
        }
        let mut previous = None;
        for entry in &document.embedding.entries {
            if entry.term_id >= config.model.vocabulary_size
                || !entry.weight.is_finite()
                || entry.weight <= 0.0
                || previous.is_some_and(|term_id| term_id >= entry.term_id)
            {
                return Err(contract("sparse build entries are not canonical"));
            }
            previous = Some(entry.term_id);
        }
        entries = checked_add(entries, document.embedding.entries.len() as u64)?;
        estimate.add(2_048)?;
        estimate.add(identity_bytes)?;
        estimate.add_string_len(document.key.tenant.as_str().len())?;
        estimate.add_string_len(document.key.resource_id.as_str().len())?;
        estimate.add_vec_capacity(document.embedding.entries.len(), 8)?;
    }
    if entries > config.build.documents.maximum_total_sparse_entries
        || entries > config.build.postings.maximum_total_postings
    {
        return Err(contract("sparse build entry count exceeds its limit"));
    }
    Ok((estimate.bytes(), entries))
}

fn artifact_upper_bound(config: &PagedSparseConfig, documents: u64, entries: u64) -> Result<u64> {
    let posting_bytes = checked_mul(
        entries,
        u64::from(config.build.postings.page.maximum_page_bytes),
    )?
    .min(config.build.postings.maximum_postings_bytes);
    let term_leaves = entries.min(u64::from(config.build.postings.directory.maximum_leaves));
    let term_bytes = checked_add(
        72,
        checked_add(
            u64::from(config.build.postings.directory.maximum_root_bytes),
            checked_mul(
                term_leaves,
                u64::from(config.build.postings.directory.leaf_page_bytes),
            )?,
        )?,
    )?
    .min(config.build.postings.directory.maximum_directory_bytes);
    let document_leaves = documents.min(u64::from(config.build.documents.maximum_leaves));
    let document_bytes = checked_add(
        80,
        checked_add(
            u64::from(config.build.documents.maximum_root_bytes),
            checked_mul(
                document_leaves,
                u64::from(config.build.documents.leaf_page_bytes),
            )?,
        )?,
    )?
    .min(config.build.documents.maximum_directory_bytes);
    checked_add(
        u64::from(config.build.meta.maximum_meta_bytes),
        checked_add(posting_bytes, checked_add(term_bytes, document_bytes)?)?,
    )
}

fn root_upper_bound(config: &PagedSparseConfig) -> Result<u64> {
    let root = checked_add(
        checked_mul(u64::from(config.query.terms.maximum_root_bytes), 8)?,
        checked_add(
            checked_mul(u64::from(config.query.documents.maximum_root_bytes), 8)?,
            ADAPTER_FIXED_BYTES,
        )?,
    )?;
    // Runtime adapter configuration and base metadata each own one identity.
    checked_add(root, checked_mul(config.model.cloned_memory_bytes()?, 2)?)
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("INDEX_MEMORY_CONTRACT", message)
}
