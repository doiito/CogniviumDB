use std::collections::BTreeMap;

use cognivium_types::CommitSeq;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct DocumentKey {
    pub tenant_digest: [u8; 32],
    pub tenant: String,
    pub id: String,
}

impl DocumentKey {
    pub(crate) fn new(tenant: impl Into<String>, id: impl Into<String>) -> Self {
        let tenant = tenant.into();
        Self {
            tenant_digest: *blake3::hash(tenant.as_bytes()).as_bytes(),
            tenant,
            id: id.into(),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct VectorRecord {
    pub vector: Vec<f32>,
    pub source_commit: CommitSeq,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct OverlayData {
    pub changes: BTreeMap<DocumentKey, Option<VectorRecord>>,
    pub entry_delta: i64,
}
