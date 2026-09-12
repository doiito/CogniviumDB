use std::collections::BTreeMap;

pub(crate) use cognivium_index_bm25_core::{DocumentKey, IndexedDocument};
use cognivium_types::CommitSeq;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct BaseDocument {
    pub length: u32,
    pub source_commit: CommitSeq,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Posting {
    pub document_id: String,
    pub positions: Vec<u32>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct BaseData {
    pub documents: BTreeMap<DocumentKey, BaseDocument>,
    pub postings: BTreeMap<(String, String), Vec<Posting>>,
    /// Derived at build/open time; it is not a separately encoded format field.
    pub tenant_statistics: BTreeMap<String, (u64, u64)>,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct OverlayData {
    pub changes: BTreeMap<DocumentKey, Option<IndexedDocument>>,
    pub watermark: CommitSeq,
}
