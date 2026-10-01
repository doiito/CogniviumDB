use super::*;

#[derive(Debug, Default)]
pub(crate) struct ResourceState {
    pub resources: HashMap<String, ResourceObject>,
    pub resource_versions: Vec<ResourceObject>,
    pub memories: HashMap<String, MemoryRecord>,
    pub memory_versions: Vec<MemoryRecord>,
    pub memory_expirations: BTreeMap<(String, TimestampMillis, String), u64>,
    pub memory_ttl_idempotency: HashMap<(String, String), MemoryTtlReplayReceipt>,
    pub memory_feedback: HashMap<String, MemoryFeedbackRecord>,
    pub memory_feedback_by_target: BTreeMap<(String, MemoryFeedbackTarget, u64, String), String>,
    pub memory_feedback_by_actor: BTreeMap<(String, MemoryFeedbackTarget, String), String>,
    pub memory_consolidations: HashMap<String, MemoryConsolidationRecord>,
    pub provenance: HashMap<String, ExternalProvenanceRef>,
    pub receipts: HashMap<String, ExecutionReceipt>,
    pub integration_idempotency: HashMap<(String, String), ManagedWriteResponse>,
    pub integration_request_digests: HashMap<(String, String), String>,
}
