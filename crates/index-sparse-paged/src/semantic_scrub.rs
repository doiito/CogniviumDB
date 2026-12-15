//! Bounded full semantic verification for immutable learned-sparse artifacts.

use std::collections::BTreeMap;
use std::io::Write;
use std::mem::size_of;

use cognivium_common::{Digest, ResourceBudget, Result, StableError, stream_io::DigestWriter};
use cognivium_index_api::sparse::SparseDocumentKey;
use cognivium_types::CommitSeq;

use crate::{PagedSparseBase, PagedSparseReadBudget, PagedWeightedPosting};

const MAP_NODE_OVERHEAD_BYTES: u64 = 4 * size_of::<usize>() as u64;
const FIXED_SCRUB_MEMORY_BYTES: u64 = 4_096;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SparseSemanticScrubReport {
    pub(crate) checked_entries: u64,
    pub(crate) checked_pages: u64,
    pub(crate) checked_bytes: u64,
}

#[derive(Debug)]
struct DocumentWitness {
    source_commit: CommitSeq,
    expected_count: u32,
    expected_digest: Digest,
    observed_count: u32,
    previous_term: Option<u32>,
    digest: DigestWriter,
}

pub(crate) fn scrub(
    base: &PagedSparseBase,
    budget: &mut ResourceBudget,
) -> Result<SparseSemanticScrubReport> {
    budget.check_deadline()?;
    let meta = base.metadata();
    let limits = base.limits();
    let memory_bytes = memory_upper_bound(
        meta.document_count,
        limits.documents.maximum_tenant_bytes,
        limits.documents.maximum_resource_id_bytes,
        limits.documents.leaf_page_bytes,
        limits.terms.leaf_page_bytes,
        limits.postings.maximum_extent_bytes,
        limits.postings.maximum_postings,
        limits.postings.page.maximum_resource_id_bytes,
    )?;
    let memory_bytes = usize::try_from(memory_bytes)
        .map_err(|_| limit("semantic scrub memory does not fit this architecture"))?;
    let _memory = base.query_memory().reserve(memory_bytes)?;

    let provider_io = meta
        .terms
        .length
        .checked_add(meta.postings.length)
        .and_then(|value| value.checked_add(meta.documents.length))
        .ok_or_else(|| limit("semantic scrub I/O bound overflows"))?;
    if provider_io == 0 {
        return Err(corrupt("semantic scrub artifact lengths are invalid"));
    }
    let mut read_budget = PagedSparseReadBudget::new(budget, provider_io)?;
    let mut documents = BTreeMap::<SparseDocumentKey, DocumentWitness>::new();
    let document_pages =
        base.document_directory()
            .visit_entries(&mut read_budget, |entry, _| {
                let witness = DocumentWitness {
                    source_commit: entry.source_commit,
                    expected_count: entry.sparse_entry_count,
                    expected_digest: entry.sparse_digest.clone(),
                    observed_count: 0,
                    previous_term: None,
                    digest: DigestWriter::default(),
                };
                if documents.insert(entry.key.clone(), witness).is_some() {
                    return Err(corrupt("semantic scrub found a duplicate document"));
                }
                Ok(())
            })?;
    if documents.len() as u64 != meta.document_count {
        return Err(corrupt("semantic scrub document count is inconsistent"));
    }

    let mut term_count = 0_u64;
    let mut posting_count = 0_u64;
    let mut posting_pages = 0_u64;
    let mut expected_offset = 0_u64;
    let mut expected_page_ordinal = 0_u64;
    let mut expected_previous_crc = 0_u32;
    let mut postings = base
        .posting_reader()
        .scrub_reader(meta.model.vocabulary_size);
    let term_pages = base.term_directory().visit_with_following(
        &mut read_budget,
        |entry, following, read_budget| {
            if entry.key.term_id >= meta.model.vocabulary_size
                || entry.extent.offset != expected_offset
                || entry.extent.first_page_ordinal != expected_page_ordinal
                || entry.extent.first_previous_page_crc != expected_previous_crc
            {
                return Err(corrupt(
                    "semantic scrub term or posting-chain identity is inconsistent",
                ));
            }
            let mut consumer_error = None;
            let verified =
                postings.visit_verified(entry, following, read_budget, |posting, _| {
                    if consumer_error.is_none() {
                        // Reader errors still precede document witness errors.
                        consumer_error = record_posting(&mut documents, &entry.key, posting).err();
                    }
                })?;
            if let Some(error) = consumer_error {
                return Err(error);
            }
            term_count = term_count
                .checked_add(1)
                .ok_or_else(|| corrupt("semantic scrub term count overflows"))?;
            posting_count = posting_count
                .checked_add(u64::from(entry.extent.posting_count))
                .ok_or_else(|| corrupt("semantic scrub posting count overflows"))?;
            posting_pages = posting_pages
                .checked_add(u64::from(verified.page_count))
                .ok_or_else(|| corrupt("semantic scrub page count overflows"))?;
            expected_offset = entry
                .extent
                .offset
                .checked_add(entry.extent.length)
                .ok_or_else(|| corrupt("semantic scrub posting offset overflows"))?;
            expected_page_ordinal = expected_page_ordinal
                .checked_add(u64::from(verified.page_count))
                .ok_or_else(|| corrupt("semantic scrub page ordinal overflows"))?;
            expected_previous_crc = verified.final_page_crc;
            Ok(())
        },
    )?;

    if term_count != meta.term_count
        || posting_count != meta.posting_count
        || posting_pages != meta.page_count
        || expected_offset != meta.postings.length
    {
        return Err(corrupt("semantic scrub metadata totals are inconsistent"));
    }

    let mut observed_entries = 0_u64;
    for (_, witness) in documents {
        let (digest, bytes) = witness.digest.finish();
        let expected_bytes = u64::from(witness.observed_count)
            .checked_mul(8)
            .ok_or_else(|| corrupt("semantic scrub digest byte count overflows"))?;
        if witness.observed_count != witness.expected_count
            || bytes != expected_bytes
            || Digest::from_blake3_bytes(digest) != witness.expected_digest
        {
            return Err(corrupt(
                "semantic scrub document count or sparse digest is inconsistent",
            ));
        }
        observed_entries = observed_entries
            .checked_add(u64::from(witness.observed_count))
            .ok_or_else(|| corrupt("semantic scrub entry total overflows"))?;
    }
    if observed_entries != meta.total_sparse_entries || observed_entries != posting_count {
        return Err(corrupt(
            "semantic scrub sparse entry totals are inconsistent",
        ));
    }
    let checked_pages = document_pages
        .checked_add(term_pages)
        .and_then(|value| value.checked_add(posting_pages))
        .ok_or_else(|| corrupt("semantic scrub checked page count overflows"))?;
    Ok(SparseSemanticScrubReport {
        checked_entries: meta.document_count,
        checked_pages,
        checked_bytes: read_budget.consumed_provider_io(),
    })
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn memory_upper_bound(
    documents: u64,
    maximum_tenant_bytes: u32,
    maximum_document_resource_id_bytes: u32,
    document_leaf_bytes: u32,
    term_leaf_bytes: u32,
    posting_extent_bytes: u64,
    maximum_extent_postings: u32,
    maximum_posting_resource_id_bytes: u32,
) -> Result<u64> {
    let per_document = (size_of::<SparseDocumentKey>() as u64)
        .checked_add(size_of::<DocumentWitness>() as u64)
        .and_then(|value| value.checked_add(MAP_NODE_OVERHEAD_BYTES))
        .and_then(|value| value.checked_add(u64::from(maximum_tenant_bytes)))
        .and_then(|value| value.checked_add(u64::from(maximum_document_resource_id_bytes)))
        .ok_or_else(|| limit("semantic scrub document memory bound overflows"))?;
    let decoded_posting_bytes = (size_of::<PagedWeightedPosting>() as u64)
        .checked_add(MAP_NODE_OVERHEAD_BYTES)
        .and_then(|value| value.checked_add(u64::from(maximum_posting_resource_id_bytes)))
        .and_then(|value| value.checked_mul(u64::from(maximum_extent_postings)))
        .ok_or_else(|| limit("semantic scrub decoded posting bound overflows"))?;
    let decoded_leaf_bytes = u64::from(document_leaf_bytes)
        .checked_add(u64::from(term_leaf_bytes))
        .and_then(|value| value.checked_mul(8))
        .ok_or_else(|| limit("semantic scrub decoded leaf bound overflows"))?;
    documents
        .checked_mul(per_document)
        .and_then(|value| value.checked_add(decoded_leaf_bytes))
        .and_then(|value| value.checked_add(posting_extent_bytes))
        .and_then(|value| value.checked_add(decoded_posting_bytes))
        .and_then(|value| value.checked_add(FIXED_SCRUB_MEMORY_BYTES))
        .ok_or_else(|| limit("semantic scrub memory bound overflows"))
}

fn hash_error(error: std::io::Error) -> StableError {
    corrupt(format!("semantic scrub digest update failed: {error}"))
}

fn record_posting(
    documents: &mut BTreeMap<SparseDocumentKey, DocumentWitness>,
    term_key: &crate::TermKey,
    posting: PagedWeightedPosting,
) -> Result<()> {
    let key = SparseDocumentKey {
        tenant: term_key.tenant.clone(),
        resource_id: posting.resource_id,
    };
    let witness = documents
        .get_mut(&key)
        .ok_or_else(|| corrupt("semantic scrub posting references an unknown document"))?;
    if witness.source_commit != posting.source_commit
        || witness
            .previous_term
            .is_some_and(|term| term >= term_key.term_id)
    {
        return Err(corrupt(
            "semantic scrub posting commit or document term order is invalid",
        ));
    }
    witness
        .digest
        .write_all(&term_key.term_id.to_le_bytes())
        .map_err(hash_error)?;
    witness
        .digest
        .write_all(&posting.weight.to_bits().to_le_bytes())
        .map_err(hash_error)?;
    witness.previous_term = Some(term_key.term_id);
    witness.observed_count = witness
        .observed_count
        .checked_add(1)
        .ok_or_else(|| corrupt("semantic scrub document entry count overflows"))?;
    Ok(())
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_SPARSE_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_SPARSE_LIMIT", message)
}
