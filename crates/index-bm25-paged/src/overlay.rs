use std::collections::BTreeMap;

use cognivium_index_bm25_core::{DocumentKey, IndexedDocument};
use cognivium_types::CommitSeq;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DocumentChange {
    pub(crate) base: Option<IndexedDocument>,
    pub(crate) current: Option<IndexedDocument>,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct OverlayData {
    pub(crate) changes: BTreeMap<DocumentKey, DocumentChange>,
    pub(crate) watermark: CommitSeq,
}
