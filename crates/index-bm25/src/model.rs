use std::collections::BTreeMap;

use cognivium_types::CommitSeq;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct DocumentKey {
    pub tenant: String,
    pub id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct IndexedDocument {
    pub length: u32,
    pub source_commit: CommitSeq,
    pub terms: BTreeMap<String, Vec<u32>>,
}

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
