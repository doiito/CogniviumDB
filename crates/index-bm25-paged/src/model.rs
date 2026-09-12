use std::collections::BTreeMap;

use cognivium_common::{Result, StableError};
pub(crate) use cognivium_index_bm25_core::{DocumentKey, IndexedDocument};
use cognivium_types::CommitSeq;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Posting {
    pub(crate) document_id: String,
    pub(crate) source_commit: CommitSeq,
    pub(crate) document_length: u32,
    pub(crate) positions: Vec<u32>,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct MemoryBase {
    pub(crate) documents: BTreeMap<DocumentKey, IndexedDocument>,
    pub(crate) postings: BTreeMap<(String, String), Vec<Posting>>,
    pub(crate) tenants: BTreeMap<String, TenantStatistics>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct TenantStatistics {
    pub(crate) document_count: u64,
    pub(crate) total_document_length: u64,
}

pub(crate) fn build_base(documents: BTreeMap<DocumentKey, IndexedDocument>) -> Result<MemoryBase> {
    let mut postings = BTreeMap::<(String, String), Vec<Posting>>::new();
    let mut tenants = BTreeMap::<String, TenantStatistics>::new();
    for (key, document) in &documents {
        let statistics = tenants.entry(key.tenant.clone()).or_default();
        statistics.document_count = statistics
            .document_count
            .checked_add(1)
            .ok_or_else(|| StableError::new("PAGED_FULLTEXT_LIMIT", "tenant count overflow"))?;
        statistics.total_document_length = statistics
            .total_document_length
            .checked_add(u64::from(document.length))
            .ok_or_else(|| StableError::new("PAGED_FULLTEXT_LIMIT", "tenant length overflow"))?;
        for (term, positions) in &document.terms {
            postings
                .entry((key.tenant.clone(), term.clone()))
                .or_default()
                .push(Posting {
                    document_id: key.id.clone(),
                    source_commit: document.source_commit,
                    document_length: document.length,
                    positions: positions.clone(),
                });
        }
    }
    Ok(MemoryBase {
        documents,
        postings,
        tenants,
    })
}
