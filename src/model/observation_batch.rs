//! Wire data for a single atomic knowledge ingestion transaction.
use super::*;

/// Initial state is uniform across every item. A client cannot get a mixture
/// of automatic promotion and review from per-item confidence thresholds.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ObservationBatchDisposition {
    ReviewRequired,
    Committed,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ObservationBatchItem {
    pub idempotency_key: String,
    pub input: ObservationInput,
}

/// Binding is application-owned frozen context, not a business-schema field.
/// No default items array: an explicit empty list is distinct from omission.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ObservationBatchRequest {
    pub binding: BTreeMap<String, serde_json::Value>,
    pub disposition: ObservationBatchDisposition,
    pub actor: String,
    pub reason: String,
    pub items: Vec<ObservationBatchItem>,
}

/// Pre-persistence IDs and one sequence are supplied to the pure projection
/// factory. Replays use the original preview, not current promoted statuses.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObservationBatchPreview {
    pub tenant_id: String,
    pub batch_key: String,
    pub request_digest: String,
    pub commit_seq: u64,
    pub items: Vec<IngestResponse>,
}

/// Resource projection is created or asserted byte-for-byte after canonical
/// object-key normalization. An explicit expected_version requests a live
/// ordinary Resource CAS instead. Deleted or foreign predecessors are rejected.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObservationBatchResource {
    pub idempotency_key: String,
    pub request: ResourceWriteRequest,
}

/// An immutable original transaction receipt. The replay flag describes the
/// current API call; original item IDs, statuses and sequences are unchanged.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObservationBatchReceipt {
    pub format_version: u16,
    pub tenant_id: String,
    pub batch_key: String,
    pub request_digest: String,
    pub projection_digest: String,
    pub transaction_digest: String,
    pub disposition: ObservationBatchDisposition,
    pub commit_seq: u64,
    pub items: Vec<IngestResponse>,
    pub resources: Vec<ManagedWriteResponse>,
    pub idempotent_replay: bool,
}

/// One WAL payload, with each input represented only by its Observation.
/// Operational deadlines are never persisted as replay identity.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObservationBatchPublication {
    pub binding: BTreeMap<String, serde_json::Value>,
    pub actor: String,
    pub reason: String,
    pub observations: Vec<TransactionRecord>,
    pub resources: Vec<ObservationBatchProjection>,
    pub receipt: ObservationBatchReceipt,
}

/// Ordinary Resource projection; reuse does not create another version.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObservationBatchProjection {
    pub idempotency_key: String,
    pub object: ResourceObject,
    /// A new version was written by this transaction, including an update.
    pub created: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_version: Option<u64>,
    /// False when an unchanged legacy alias already binds this exact version.
    pub alias_created: bool,
}

/// Original application context, returned with a private receipt so its caller
/// can check project/physical-target bindings instead of inventing them from
/// the current request. Keys remain application-owned and model-independent.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ObservationBatchContext {
    pub binding: BTreeMap<String, serde_json::Value>,
    pub actor: String,
    pub reason: String,
}

impl ObservationBatchPublication {
    pub(crate) fn writes(&self) -> impl Iterator<Item = &ResourceObject> {
        self.resources
            .iter()
            .filter(|r| r.created)
            .map(|r| &r.object)
    }
}
impl DurableRecord {
    pub(crate) fn knowledge_entries(&self) -> &[TransactionRecord] {
        match self {
            Self::Knowledge(entry) => std::slice::from_ref(entry.as_ref()),
            Self::Integration(record) => match &record.operation {
                IntegrationOperation::IngestObservationBatch { publication } => {
                    &publication.observations
                }
                _ => &[],
            },
            _ => &[],
        }
    }
}
