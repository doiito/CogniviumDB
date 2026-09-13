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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TenantLocation {
    pub data_start: u64,
    pub data_end: u64,
    pub page_count: u32,
    pub record_count: u64,
    pub route: Option<RouteLocation>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RouteLocation {
    pub route_start: u64,
    pub route_end: u64,
    pub root_offset: u64,
    pub root_bytes: u32,
    pub height: u16,
    pub leaf_count: u32,
    pub entry_count: u32,
}
