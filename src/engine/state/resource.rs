use super::*;

#[derive(Debug, Default)]
pub(crate) struct ResourceState {
    pub resources: HashMap<String, ResourceObject>,
    pub resource_versions: Vec<ResourceObject>,
    pub memories: HashMap<String, MemoryRecord>,
    pub memory_versions: Vec<MemoryRecord>,
    pub memory_expirations: BTreeMap<(String, TimestampMillis, String), u64>,
    pub provenance: HashMap<String, ExternalProvenanceRef>,
    pub receipts: HashMap<String, ExecutionReceipt>,
    pub integration_idempotency: HashMap<(String, String), ManagedWriteResponse>,
}
