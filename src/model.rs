use std::collections::BTreeMap;

use cognivium_common::MemoryReservation;
use cognivium_semantic::BoundedProcessedDocument;
use serde::{Deserialize, Serialize};

mod hook_trust;
mod integration_format;
pub(crate) use integration_format::ENCRYPTED_RETENTION_RECORD_FORMAT;
mod object_labels;
mod object_policy;
mod object_security_anchor;
pub use hook_trust::{HookTrustTransitionChange, HookTrustTransitionRequest};
pub use object_labels::*;
pub use object_policy::{ObjectPolicyPublication, ObjectPolicyPublishRequest};
pub use object_security_anchor::*;

pub use cognivium_deletion_api::DeletionRecord;
pub use cognivium_index_catalog::{
    Activation as IndexActivation, GenerationRecord, IndexGenerationArtifactRebinding,
    LifecycleState, Reclamation as IndexReclamation,
};
pub use cognivium_query::{ExplainMode, LogicalOperator, PhysicalOperator, StatisticsSource};
pub use cognivium_resource_api::{
    ArtifactRetentionCursor, ArtifactRetentionReapRequest, ArtifactRetentionReapResponse,
    ExecutionReceipt, ExecutionReceiptWriteRequest, ExternalProvenanceRef, MAX_IDENTIFIER_BYTES,
    MAX_MEMORY_CONSOLIDATION_SOURCES, MAX_MEMORY_FEEDBACK_ADJUDICATIONS,
    MAX_MEMORY_FEEDBACK_PER_TARGET, ManagedWriteResponse, MemoryConsolidationMode,
    MemoryConsolidationRecord, MemoryConsolidationRequest, MemoryDerivation, MemoryExpiryCursor,
    MemoryFeedbackActorKind, MemoryFeedbackAdjudicationCursor, MemoryFeedbackAdjudicationRecord,
    MemoryFeedbackAdjudicationRequest, MemoryFeedbackAdjudicationSearchRequest,
    MemoryFeedbackAdjudicationSearchResponse, MemoryFeedbackAdjudicationState,
    MemoryFeedbackAuthority, MemoryFeedbackCursor, MemoryFeedbackDisposition, MemoryFeedbackRecord,
    MemoryFeedbackSearchRequest, MemoryFeedbackSearchResponse, MemoryFeedbackSignal,
    MemoryFeedbackTarget, MemoryFeedbackWriteRequest, MemoryKind, MemoryRecord,
    MemorySearchRequest, MemorySearchResponse, MemorySearchTrace, MemoryTextMode,
    MemoryTtlReapRequest, MemoryTtlReapResponse, MemoryVersionRef, MemoryWriteRequest,
    ProvenanceWriteRequest, ResourceFilter, ResourceObject, ResourcePayload, ResourceSearchRequest,
    ResourceWriteRequest,
};
pub use cognivium_retention_catalog::{
    RetentionActivation, RetentionArtifactBinding, RetentionArtifactEncryption,
    RetentionFailedDiscard, RetentionGenerationRecord, RetentionLifecycleState,
    RetentionReclamation,
};
pub use cognivium_semantic::ProcessedDocument;
pub use cognivium_semantic::{
    CompiledOntology, CompiledProjectionSet, CompiledShapeSet, DerivedStatement, ProjectedRow,
    ValidationReport,
};

pub type TimestampMillis = i64;

/// Owns cloned Memory authority rows and their retained-memory reservation
/// until every borrower, including a serializer, has finished with them.
///
/// The response is intentionally not `Clone` and exposes no owned extraction
/// path, so rows cannot outlive the reservation that admitted them.
#[derive(Debug)]
pub struct EncryptedMemoryList {
    records: Vec<MemoryRecord>,
    _memory: MemoryReservation,
}

impl EncryptedMemoryList {
    pub(crate) fn new(records: Vec<MemoryRecord>, memory: MemoryReservation) -> Self {
        Self {
            records,
            _memory: memory,
        }
    }

    pub fn records(&self) -> &[MemoryRecord] {
        &self.records
    }
}

impl AsRef<[MemoryRecord]> for EncryptedMemoryList {
    fn as_ref(&self) -> &[MemoryRecord] {
        &self.records
    }
}

impl std::ops::Deref for EncryptedMemoryList {
    type Target = [MemoryRecord];

    fn deref(&self) -> &Self::Target {
        &self.records
    }
}

impl Serialize for EncryptedMemoryList {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        self.records.serialize(serializer)
    }
}

/// Owns one Memory search response and all cloned row allocations until the
/// embedded caller or wire serializer releases it.
#[derive(Debug)]
pub struct EncryptedMemorySearchResponse {
    response: MemorySearchResponse,
    _memory: MemoryReservation,
}

impl EncryptedMemorySearchResponse {
    pub(crate) fn new(response: MemorySearchResponse, memory: MemoryReservation) -> Self {
        Self {
            response,
            _memory: memory,
        }
    }

    pub fn response(&self) -> &MemorySearchResponse {
        &self.response
    }
}

impl std::ops::Deref for EncryptedMemorySearchResponse {
    type Target = MemorySearchResponse;

    fn deref(&self) -> &Self::Target {
        &self.response
    }
}

impl Serialize for EncryptedMemorySearchResponse {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        self.response.serialize(serializer)
    }
}

/// Owns one cloned immutable feedback record and its retained-memory charge.
///
/// The owner is intentionally not `Clone`, so embedded callers and the HTTP
/// serializer cannot detach the record from the reservation that admitted it.
#[derive(Debug)]
pub struct EncryptedMemoryFeedbackRecord {
    record: MemoryFeedbackRecord,
    _memory: MemoryReservation,
}

impl EncryptedMemoryFeedbackRecord {
    pub(crate) fn new(record: MemoryFeedbackRecord, memory: MemoryReservation) -> Self {
        Self {
            record,
            _memory: memory,
        }
    }

    pub fn record(&self) -> &MemoryFeedbackRecord {
        &self.record
    }
}

impl std::ops::Deref for EncryptedMemoryFeedbackRecord {
    type Target = MemoryFeedbackRecord;

    fn deref(&self) -> &Self::Target {
        &self.record
    }
}

impl Serialize for EncryptedMemoryFeedbackRecord {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        self.record.serialize(serializer)
    }
}

/// Owns one bounded target-only feedback page until every borrower releases
/// both the records and their memory reservation.
#[derive(Debug)]
pub struct EncryptedMemoryFeedbackSearchResponse {
    response: MemoryFeedbackSearchResponse,
    _memory: MemoryReservation,
}

/// Owns the effective feedback disposition and its query-memory reservation.
#[derive(Debug)]
pub struct EncryptedMemoryFeedbackAdjudicationState {
    state: MemoryFeedbackAdjudicationState,
    _memory: MemoryReservation,
}

impl EncryptedMemoryFeedbackAdjudicationState {
    pub(crate) fn new(state: MemoryFeedbackAdjudicationState, memory: MemoryReservation) -> Self {
        Self {
            state,
            _memory: memory,
        }
    }

    pub fn state(&self) -> &MemoryFeedbackAdjudicationState {
        &self.state
    }
}

impl std::ops::Deref for EncryptedMemoryFeedbackAdjudicationState {
    type Target = MemoryFeedbackAdjudicationState;

    fn deref(&self) -> &Self::Target {
        &self.state
    }
}

impl Serialize for EncryptedMemoryFeedbackAdjudicationState {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        self.state.serialize(serializer)
    }
}

/// Owns one bounded adjudication history page and every cloned row.
#[derive(Debug)]
pub struct EncryptedMemoryFeedbackAdjudicationSearchResponse {
    response: MemoryFeedbackAdjudicationSearchResponse,
    _memory: MemoryReservation,
}

impl EncryptedMemoryFeedbackAdjudicationSearchResponse {
    pub(crate) fn new(
        response: MemoryFeedbackAdjudicationSearchResponse,
        memory: MemoryReservation,
    ) -> Self {
        Self {
            response,
            _memory: memory,
        }
    }

    pub fn response(&self) -> &MemoryFeedbackAdjudicationSearchResponse {
        &self.response
    }
}

impl std::ops::Deref for EncryptedMemoryFeedbackAdjudicationSearchResponse {
    type Target = MemoryFeedbackAdjudicationSearchResponse;

    fn deref(&self) -> &Self::Target {
        &self.response
    }
}

impl Serialize for EncryptedMemoryFeedbackAdjudicationSearchResponse {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        self.response.serialize(serializer)
    }
}

impl EncryptedMemoryFeedbackSearchResponse {
    pub(crate) fn new(response: MemoryFeedbackSearchResponse, memory: MemoryReservation) -> Self {
        Self {
            response,
            _memory: memory,
        }
    }

    pub fn response(&self) -> &MemoryFeedbackSearchResponse {
        &self.response
    }
}

impl std::ops::Deref for EncryptedMemoryFeedbackSearchResponse {
    type Target = MemoryFeedbackSearchResponse;

    fn deref(&self) -> &Self::Target {
        &self.response
    }
}

impl Serialize for EncryptedMemoryFeedbackSearchResponse {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        self.response.serialize(serializer)
    }
}

/// Owns one immutable consolidation proof and the query-memory reservation
/// that admitted every cloned container and string.
#[derive(Debug)]
pub struct EncryptedMemoryConsolidationRecord {
    record: MemoryConsolidationRecord,
    _memory: MemoryReservation,
}

impl EncryptedMemoryConsolidationRecord {
    pub(crate) fn new(record: MemoryConsolidationRecord, memory: MemoryReservation) -> Self {
        Self {
            record,
            _memory: memory,
        }
    }

    pub fn record(&self) -> &MemoryConsolidationRecord {
        &self.record
    }
}

impl std::ops::Deref for EncryptedMemoryConsolidationRecord {
    type Target = MemoryConsolidationRecord;

    fn deref(&self) -> &Self::Target {
        &self.record
    }
}

impl Serialize for EncryptedMemoryConsolidationRecord {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        self.record.serialize(serializer)
    }
}

/// Owns one immutable external provenance row and its query-memory charge.
/// The row cannot be detached from the reservation by cloning the wrapper.
#[derive(Debug)]
pub struct EncryptedExternalProvenanceRef {
    reference: ExternalProvenanceRef,
    _memory: MemoryReservation,
}

impl EncryptedExternalProvenanceRef {
    pub(crate) fn new(reference: ExternalProvenanceRef, memory: MemoryReservation) -> Self {
        Self {
            reference,
            _memory: memory,
        }
    }

    pub fn reference(&self) -> &ExternalProvenanceRef {
        &self.reference
    }
}

impl std::ops::Deref for EncryptedExternalProvenanceRef {
    type Target = ExternalProvenanceRef;

    fn deref(&self) -> &Self::Target {
        &self.reference
    }
}

impl Serialize for EncryptedExternalProvenanceRef {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        self.reference.serialize(serializer)
    }
}

/// Owns one immutable execution receipt and every cloned reference string
/// under the same query-memory reservation.
#[derive(Debug)]
pub struct EncryptedExecutionReceipt {
    receipt: ExecutionReceipt,
    _memory: MemoryReservation,
}

impl EncryptedExecutionReceipt {
    pub(crate) fn new(receipt: ExecutionReceipt, memory: MemoryReservation) -> Self {
        Self {
            receipt,
            _memory: memory,
        }
    }

    pub fn receipt(&self) -> &ExecutionReceipt {
        &self.receipt
    }
}

impl std::ops::Deref for EncryptedExecutionReceipt {
    type Target = ExecutionReceipt;

    fn deref(&self) -> &Self::Target {
        &self.receipt
    }
}

impl Serialize for EncryptedExecutionReceipt {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        self.receipt.serialize(serializer)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "type", content = "value", rename_all = "snake_case")]
pub enum TypedValue {
    String(String),
    Integer(i64),
    Float(f64),
    Boolean(bool),
    Resource(String),
    Json(serde_json::Value),
}

impl TypedValue {
    pub fn as_search_text(&self) -> String {
        match self {
            Self::String(v) | Self::Resource(v) => v.clone(),
            Self::Integer(v) => v.to_string(),
            Self::Float(v) => v.to_string(),
            Self::Boolean(v) => v.to_string(),
            Self::Json(v) => v.to_string(),
        }
    }

    pub fn resource_id(&self) -> Option<&str> {
        match self {
            Self::Resource(value) => Some(value),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct EvidenceInput {
    #[serde(default)]
    pub artifact_id: Option<String>,
    pub artifact_uri: String,
    pub content_hash: String,
    pub locator: String,
    #[serde(default = "default_trust")]
    pub trust: f32,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ArtifactEvidenceRef {
    pub artifact_id: String,
    pub artifact_version: u64,
    pub artifact_system_from: u64,
}

const fn default_trust() -> f32 {
    1.0
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ObservationInput {
    pub subject: String,
    pub predicate: String,
    pub object: TypedValue,
    #[serde(default)]
    pub valid_from: TimestampMillis,
    #[serde(default)]
    pub valid_to: Option<TimestampMillis>,
    #[serde(default = "default_confidence")]
    pub confidence: f32,
    pub evidence: EvidenceInput,
    #[serde(default)]
    pub text: String,
    #[serde(default)]
    pub embedding: Vec<f32>,
    #[serde(default)]
    pub context_hash: Option<String>,
    #[serde(default)]
    pub attributes: BTreeMap<String, serde_json::Value>,
}

const fn default_confidence() -> f32 {
    1.0
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ObservationStatus {
    Committed,
    ReviewRequired,
    Rejected,
    Expired,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ObservationQuarantine {
    pub retention_class: String,
    pub expires_at: TimestampMillis,
    pub policy_version: u32,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ClaimStatus {
    Proposed,
    Verified,
    Contested,
    Rejected,
    Superseded,
    Expired,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct GateViolation {
    pub rule_id: String,
    pub rule_version: u32,
    pub reason_code: String,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Observation {
    pub id: String,
    pub tenant_id: String,
    pub idempotency_key: String,
    pub status: ObservationStatus,
    pub input: ObservationInput,
    pub violations: Vec<GateViolation>,
    pub created_at: TimestampMillis,
    pub commit_seq: u64,
    #[serde(default)]
    pub artifact_ref: Option<ArtifactEvidenceRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quarantine: Option<ObservationQuarantine>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Evidence {
    pub id: String,
    pub tenant_id: String,
    pub artifact_uri: String,
    pub content_hash: String,
    pub locator: String,
    pub trust: f32,
    pub commit_seq: u64,
    #[serde(default)]
    pub artifact_ref: Option<ArtifactEvidenceRef>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Claim {
    pub id: String,
    pub tenant_id: String,
    pub subject: String,
    pub predicate: String,
    pub object: TypedValue,
    pub status: ClaimStatus,
    pub valid_from: TimestampMillis,
    pub valid_to: Option<TimestampMillis>,
    pub system_from: u64,
    pub system_to: Option<u64>,
    pub evidence_ids: Vec<String>,
    pub confidence: f32,
    pub text: String,
    pub embedding: Vec<f32>,
    pub observation_id: String,
    pub attributes: BTreeMap<String, serde_json::Value>,
    #[serde(default)]
    pub superseded_by: Option<String>,
}

impl Claim {
    pub fn visible_at(&self, snapshot: u64, valid_time: TimestampMillis) -> bool {
        self.system_from <= snapshot
            && self.system_to.is_none_or(|end| snapshot < end)
            && self.valid_from <= valid_time
            && self.valid_to.is_none_or(|end| valid_time < end)
            && matches!(self.status, ClaimStatus::Verified | ClaimStatus::Contested)
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum ContradictionEvidencePolarity {
    Support,
    Refute,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct ContradictionEvidenceLink {
    pub claim_id: String,
    pub evidence_id: String,
    pub polarity: ContradictionEvidencePolarity,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ContradictionStatus {
    Open,
    Resolved,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ContradictionResolutionKind {
    DominantClaim,
    ContextDependent,
    FalsePositive,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ContradictionResolverKind {
    Reviewer,
    Policy,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ContradictionResolver {
    pub kind: ContradictionResolverKind,
    pub id: String,
    #[serde(default)]
    pub version: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ContradictionResolution {
    pub kind: ContradictionResolutionKind,
    #[serde(default)]
    pub dominant_claim_id: Option<String>,
    pub resolver: ContradictionResolver,
    pub reason_code: String,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ContradictionRelation {
    pub id: String,
    pub tenant_id: String,
    pub left_claim_id: String,
    pub right_claim_id: String,
    pub status: ContradictionStatus,
    pub evidence_links: Vec<ContradictionEvidenceLink>,
    pub reason_code: String,
    pub reason: String,
    pub created_commit_seq: u64,
    pub opened_commit_seq: u64,
    pub system_from: u64,
    pub system_to: Option<u64>,
    #[serde(default)]
    pub resolution: Option<ContradictionResolution>,
    #[serde(default)]
    pub resolved_commit_seq: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ContradictionClaimRef {
    pub claim_id: String,
    pub expected_system_from: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OpenContradictionRequest {
    pub claims: [ContradictionClaimRef; 2],
    #[serde(default)]
    pub evidence_links: Vec<ContradictionEvidenceLink>,
    #[serde(default)]
    pub expected_relation_system_from: Option<u64>,
    pub actor: String,
    pub reason_code: String,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResolveContradictionRequest {
    pub expected_relation_system_from: u64,
    pub claims: [ContradictionClaimRef; 2],
    pub resolution: ContradictionResolution,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ContradictionClaimTransition {
    pub claim_id: String,
    pub expected_system_from: u64,
    pub new_status: ClaimStatus,
    #[serde(default)]
    pub superseded_by: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ContradictionPageRequest {
    pub claim_id: String,
    #[serde(default)]
    pub snapshot_seq: Option<u64>,
    #[serde(default)]
    pub include_resolved: bool,
    #[serde(default)]
    pub after: Option<String>,
    pub max_rows: usize,
    pub max_materialized_bytes: usize,
    pub deadline_ms: u64,
}

#[derive(Debug, Serialize)]
pub struct ContradictionPage {
    pub snapshot_seq: u64,
    pub relations: Vec<ContradictionRelation>,
    pub next_after: Option<String>,
    pub read: cognivium_storage_api::StorageReadReceipt,
    #[serde(skip)]
    pub(crate) _memory: Option<MemoryReservation>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuditEvent {
    pub id: String,
    pub tenant_id: String,
    pub action: String,
    pub subject: String,
    pub object_ids: Vec<String>,
    pub outcome: String,
    pub timestamp: TimestampMillis,
    pub commit_seq: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hook: Option<AuditHookTag>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct AuditHookTag {
    pub stamp: cognivium_hook_ir::RuleStamp,
    pub tag: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OutboxEvent {
    pub id: String,
    pub tenant_id: String,
    pub event_type: String,
    pub aggregate_id: String,
    pub commit_seq: u64,
    pub created_at: TimestampMillis,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hook: Option<OutboxHookRoute>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct OutboxHookRoute {
    pub stamp: cognivium_hook_ir::RuleStamp,
    pub route: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransactionRecord {
    pub format_version: u16,
    pub commit_seq: u64,
    pub committed_at: TimestampMillis,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub knowledge_promotion_hook: Option<cognivium_hook_ir::RuleStamp>,
    pub observation: Observation,
    pub evidence: Option<Evidence>,
    pub claim: Option<Claim>,
    pub audit: AuditEvent,
    pub outbox: Option<OutboxEvent>,
}

impl TransactionRecord {
    pub(crate) fn supported_format_pair(&self) -> bool {
        let event_hook = self.outbox.as_ref().and_then(|outbox| outbox.hook.as_ref());
        let complete_promotion = || {
            self.audit.action == "knowledge.promote"
                && self.evidence.is_some()
                && self.claim.is_some()
                && self.outbox.is_some()
        };
        match (
            self.format_version,
            self.knowledge_promotion_hook,
            event_hook,
        ) {
            (1, None, None) => true,
            (2, Some(_), None) => complete_promotion(),
            (3, _, Some(_)) => complete_promotion(),
            _ => false,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IngestResponse {
    pub status: ObservationStatus,
    pub external_observation_id: String,
    pub claim_ids: Vec<String>,
    pub commit_seq: u64,
    pub violations: Vec<GateViolation>,
    pub trace_id: String,
    pub idempotent_replay: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RetrievalRequest {
    pub query: String,
    #[serde(default)]
    pub query_vector: Vec<f32>,
    #[serde(default = "default_hops")]
    pub max_hops: u8,
    #[serde(default = "default_candidates")]
    pub max_candidates: usize,
    /// Shared SPI work across all index channels, not the returned result count.
    #[serde(default = "default_index_work")]
    pub max_index_work: usize,
    #[serde(default = "default_evidence")]
    pub max_evidence: usize,
    /// Cumulative physical source rows plus source-open units admitted for
    /// authoritative fallback scans. This is not a returned-row limit.
    #[serde(default = "default_retrieval_scan_work")]
    pub max_scan_work: usize,
    /// Cumulative decoded authority payload bytes, including historical
    /// closure and Evidence point reads.
    #[serde(default = "default_retrieval_materialized_bytes")]
    pub max_materialized_bytes: usize,
    #[serde(default = "default_retrieval_deadline_ms")]
    pub deadline_ms: u64,
    #[serde(default)]
    pub valid_time: Option<TimestampMillis>,
    #[serde(default)]
    pub snapshot_seq: Option<u64>,
    #[serde(default)]
    pub mode: RetrievalMode,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RetrievalMode {
    #[default]
    Strict,
    BestEffort,
}

const fn default_hops() -> u8 {
    2
}
const fn default_candidates() -> usize {
    500
}
impl RetrievalRequest {
    pub const DEFAULT_MAX_INDEX_WORK: usize = 1_000_000;
    pub const MAX_INDEX_WORK: usize = 100_000_000;
    pub const DEFAULT_MAX_SCAN_WORK: usize = 1_000_000;
    pub const MAX_SCAN_WORK: usize = 100_000_000;
    pub const DEFAULT_MAX_MATERIALIZED_BYTES: usize = 256 * 1024 * 1024;
    pub const MAX_MATERIALIZED_BYTES: usize = 1024 * 1024 * 1024;
    pub const DEFAULT_DEADLINE_MS: u64 = 1_000;
    pub const MAX_DEADLINE_MS: u64 = 30_000;
}
const fn default_index_work() -> usize {
    RetrievalRequest::DEFAULT_MAX_INDEX_WORK
}
const fn default_evidence() -> usize {
    30
}

const fn default_retrieval_scan_work() -> usize {
    RetrievalRequest::DEFAULT_MAX_SCAN_WORK
}

const fn default_retrieval_materialized_bytes() -> usize {
    RetrievalRequest::DEFAULT_MAX_MATERIALIZED_BYTES
}

const fn default_retrieval_deadline_ms() -> u64 {
    RetrievalRequest::DEFAULT_DEADLINE_MS
}

impl Default for RetrievalRequest {
    fn default() -> Self {
        Self {
            query: String::new(),
            query_vector: Vec::new(),
            max_hops: default_hops(),
            max_candidates: default_candidates(),
            max_index_work: default_index_work(),
            max_evidence: default_evidence(),
            max_scan_work: default_retrieval_scan_work(),
            max_materialized_bytes: default_retrieval_materialized_bytes(),
            deadline_ms: default_retrieval_deadline_ms(),
            valid_time: None,
            snapshot_seq: None,
            mode: RetrievalMode::default(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RankedFact {
    pub claim: Claim,
    pub score: f32,
    pub channels: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RetrievalTrace {
    pub trace_id: String,
    pub snapshot_seq: u64,
    pub text_candidates: usize,
    pub vector_candidates: usize,
    #[serde(default)]
    pub sparse_candidates: usize,
    pub expanded_candidates: usize,
    pub filtered_candidates: usize,
    pub elapsed_micros: u64,
    #[serde(default)]
    pub text_index_generation: u64,
    #[serde(default)]
    pub vector_index_generation: u64,
    #[serde(default)]
    pub sparse_index_generation: Option<u64>,
    #[serde(default)]
    pub sparse_index_watermark: Option<u64>,
    #[serde(default)]
    pub graph_index_generation: u64,
    #[serde(default)]
    pub graph_access_operator: Option<String>,
    #[serde(default)]
    pub graph_adjacency_visits: Option<u64>,
    #[serde(default)]
    pub index_degradation_reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EvidenceBundle {
    pub snapshot_seq: u64,
    pub valid_time: TimestampMillis,
    pub facts: Vec<RankedFact>,
    pub evidence: Vec<Evidence>,
    pub conflicts: Vec<String>,
    #[serde(default)]
    pub conflict_relations: Vec<ContradictionRelation>,
    pub missing_evidence: Vec<String>,
    pub truncated: bool,
    pub degradation: Vec<String>,
    pub trace: RetrievalTrace,
    #[serde(skip)]
    pub(crate) _result_memory: Option<QueryResultLease>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VerifyClaimInput {
    pub subject: String,
    pub predicate: String,
    pub object: TypedValue,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VerifyAnswerRequest {
    pub claims: Vec<VerifyClaimInput>,
    #[serde(default)]
    pub valid_time: Option<TimestampMillis>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VerifyAnswerItem {
    pub input: VerifyClaimInput,
    pub verdict: String,
    pub supporting_claim_ids: Vec<String>,
    #[serde(default)]
    pub refuting_claim_ids: Vec<String>,
    #[serde(default)]
    pub contradiction_relation_ids: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PromotionRequest {
    pub expected_commit_seq: u64,
    pub reviewer: String,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ObservationExpiryCursor {
    pub token: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ObservationQuarantineReapRequest {
    #[serde(default)]
    pub cutoff: Option<TimestampMillis>,
    #[serde(default)]
    pub after: Option<ObservationExpiryCursor>,
    #[serde(default = "default_observation_reap_items")]
    pub max_items: usize,
    #[serde(default = "default_observation_schedule_bytes")]
    pub max_schedule_materialized_bytes: usize,
    #[serde(default = "default_observation_validation_bytes")]
    pub max_authority_validation_bytes: usize,
    #[serde(default = "default_observation_reap_deadline_ms")]
    pub deadline_ms: u64,
}

impl Default for ObservationQuarantineReapRequest {
    fn default() -> Self {
        Self {
            cutoff: None,
            after: None,
            max_items: default_observation_reap_items(),
            max_schedule_materialized_bytes: default_observation_schedule_bytes(),
            max_authority_validation_bytes: default_observation_validation_bytes(),
            deadline_ms: default_observation_reap_deadline_ms(),
        }
    }
}

const fn default_observation_reap_items() -> usize {
    100
}

const fn default_observation_schedule_bytes() -> usize {
    1024 * 1024
}

const fn default_observation_validation_bytes() -> usize {
    4 * 1024 * 1024
}

const fn default_observation_reap_deadline_ms() -> u64 {
    1_000
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ObservationQuarantineReapResponse {
    pub authority_head: u64,
    pub cutoff: TimestampMillis,
    pub scanned: usize,
    pub reaped: usize,
    pub concurrent_skips: usize,
    pub last_commit_seq: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_after: Option<ObservationExpiryCursor>,
    pub deadline_exhausted: bool,
    pub authority_validation_bytes: usize,
    pub read: cognivium_storage_api::StorageReadReceipt,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClaimTransitionRequest {
    pub expected_system_from: u64,
    pub new_status: ClaimStatus,
    #[serde(default)]
    pub superseded_by: Option<String>,
    pub actor: String,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ClaimBatchTransitionItem {
    pub claim_id: String,
    pub expected_system_from: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ObservationExpiryTransition {
    pub observation_id: String,
    pub expected_commit_seq: u64,
    pub expected_status: ObservationStatus,
    pub expected_expires_at: TimestampMillis,
    pub expected_policy_version: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClaimBatchTransitionRequest {
    pub items: Vec<ClaimBatchTransitionItem>,
    pub new_status: ClaimStatus,
    pub actor: String,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ManagementResponse {
    pub commit_seq: u64,
    pub resource_id: String,
    pub trace_id: String,
    pub idempotent_replay: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ManagementRecord {
    pub format_version: u16,
    pub commit_seq: u64,
    pub committed_at: TimestampMillis,
    pub tenant_id: String,
    pub idempotency_key: String,
    pub operation: ManagementOperation,
    pub audit: AuditEvent,
    pub outbox: OutboxEvent,
}

impl ManagementRecord {
    pub(crate) fn supported_format_pair(&self) -> bool {
        if self.audit.hook.is_some() {
            return false;
        }
        let event_hook = self.outbox.hook.as_ref();
        match (&self.operation, self.format_version, event_hook) {
            (ManagementOperation::ClaimTransition { .. }, 1, None) => true,
            (ManagementOperation::ClaimTransition { .. }, 2, Some(_)) => true,
            (ManagementOperation::ClaimTransition { .. }, _, _) => false,
            (ManagementOperation::ClaimBatchTransition { .. }, 1, None) => true,
            (ManagementOperation::ClaimBatchTransition { .. }, 3, Some(_)) => true,
            (ManagementOperation::ClaimBatchTransition { .. }, _, _) => false,
            (ManagementOperation::ApplyContradiction { .. }, 1, None) => true,
            (ManagementOperation::ApplyContradiction { .. }, 4, Some(_)) => true,
            (ManagementOperation::ApplyContradiction { .. }, _, _) => false,
            (ManagementOperation::ExpireObservationBatch { .. }, 1, None) => true,
            (ManagementOperation::ExpireObservationBatch { .. }, 5, Some(_)) => true,
            (ManagementOperation::ExpireObservationBatch { .. }, _, _) => false,
            (ManagementOperation::RegisterContext { .. }, 1, None) => true,
            (ManagementOperation::RegisterContext { .. }, 6, Some(_)) => true,
            (ManagementOperation::RegisterContext { .. }, _, _) => false,
            (_, 6, _) => false,
            (
                ManagementOperation::RegisterShapeSet { .. }
                | ManagementOperation::ActivateShapeSet { .. },
                1,
                None,
            ) => true,
            (
                ManagementOperation::RegisterShapeSet { .. }
                | ManagementOperation::ActivateShapeSet { .. },
                7,
                Some(_),
            ) => true,
            (
                ManagementOperation::RegisterShapeSet { .. }
                | ManagementOperation::ActivateShapeSet { .. },
                _,
                _,
            ) => false,
            (_, 7, _) => false,
            (
                ManagementOperation::RegisterOntology { .. }
                | ManagementOperation::ActivateOntology { .. },
                1,
                None,
            ) => true,
            (
                ManagementOperation::RegisterOntology { .. }
                | ManagementOperation::ActivateOntology { .. },
                8,
                Some(_),
            ) => true,
            (
                ManagementOperation::RegisterOntology { .. }
                | ManagementOperation::ActivateOntology { .. },
                _,
                _,
            ) => false,
            (_, 8, _) => false,
            (
                ManagementOperation::RegisterProjectionSet { .. }
                | ManagementOperation::BuildProjectionSet { .. }
                | ManagementOperation::ActivateProjectionSet { .. },
                1,
                None,
            ) => true,
            (
                ManagementOperation::RegisterProjectionSet { .. }
                | ManagementOperation::BuildProjectionSet { .. }
                | ManagementOperation::ActivateProjectionSet { .. },
                9,
                Some(_),
            ) => true,
            (
                ManagementOperation::RegisterProjectionSet { .. }
                | ManagementOperation::BuildProjectionSet { .. }
                | ManagementOperation::ActivateProjectionSet { .. },
                _,
                _,
            ) => false,
            (_, 9, _) => false,
            (_, 1, None) => true,
            _ => false,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ManagementOperation {
    ExpireObservation {
        observation_id: String,
        expected_commit_seq: u64,
        expected_status: ObservationStatus,
        expected_expires_at: TimestampMillis,
        expected_policy_version: u32,
    },
    ExpireObservationBatch {
        cutoff: TimestampMillis,
        transitions: Vec<ObservationExpiryTransition>,
    },
    ClaimTransition {
        claim_id: String,
        expected_system_from: u64,
        new_status: ClaimStatus,
        superseded_by: Option<String>,
        reason: String,
    },
    ClaimBatchTransition {
        transitions: Vec<ClaimBatchTransitionItem>,
        new_status: ClaimStatus,
        reason: String,
    },
    ApplyContradiction {
        expected_relation_system_from: Option<u64>,
        relation: Box<ContradictionRelation>,
        claim_expectations: [ContradictionClaimRef; 2],
        claim_transitions: Vec<ContradictionClaimTransition>,
    },
    RegisterContext {
        context: ContextRecord,
    },
    RegisterShapeSet {
        shape_set: ShapeSetRecord,
    },
    ActivateShapeSet {
        shape_set_id: String,
        generation: u64,
        expected_active_generation: Option<u64>,
    },
    RegisterOntology {
        ontology: OntologyRecord,
    },
    ActivateOntology {
        ontology_id: String,
        generation: u64,
        expected_active_generation: Option<u64>,
    },
    RegisterProjectionSet {
        projection_set: ProjectionSetRecord,
    },
    BuildProjectionSet {
        projection_set_id: String,
        generation: u64,
        snapshot_seq: u64,
        rows: Vec<TypedProjectionRecord>,
        failure_count: usize,
        result_digest: String,
    },
    ActivateProjectionSet {
        projection_set_id: String,
        generation: u64,
        expected_active_generation: Option<u64>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IntegrationRecord {
    pub format_version: u16,
    pub commit_seq: u64,
    pub committed_at: TimestampMillis,
    pub tenant_id: String,
    pub idempotency_key: String,
    /// Optional domain-separated digest for APIs that enforce exact request
    /// replay. Older records and operations with a domain-owned replay
    /// envelope leave this absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_digest: Option<String>,
    /// The active signed Hook generation for a Resource write, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hook_stamp: Option<cognivium_hook_ir::RuleStamp>,
    pub operation: IntegrationOperation,
    pub audit: AuditEvent,
    pub outbox: Option<OutboxEvent>,
    // Keep this last: the complete decoded envelope dies before its sponsor.
    #[serde(skip)]
    pub(crate) decoded_memory: Option<std::sync::Arc<MemoryReservation>>,
}

/// Content-free receipt for one query page prepared for publication.
/// Digest domains and canonical row encoding are defined by the query publisher.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct QueryAuditPage {
    pub execution_id: String,
    pub page_ordinal: u32,
    pub identity_digest: [u8; 32],
    pub rule_stamp: cognivium_hook_ir::RuleStamp,
    pub authorization_digest: [u8; 32],
    pub plan_digest: [u8; 32],
    pub snapshot_seq: u64,
    pub request_digest: [u8; 32],
    pub publication: QueryAuditPublication,
    pub row_count: u32,
    pub result_digest: [u8; 32],
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueryAuditHistoryRequest {
    #[serde(default)]
    pub through_seq: Option<u64>,
    pub after_seq: u64,
    pub max_rows: usize,
    pub max_materialized_bytes: usize,
    pub deadline_ms: u64,
}

#[derive(Debug, Serialize)]
pub struct QueryAuditHistoryEntry {
    pub audit: AuditEvent,
    pub page: QueryAuditPage,
}

#[derive(Debug, Serialize)]
pub struct QueryAuditHistoryPage {
    pub through_seq: u64,
    pub entries: Vec<QueryAuditHistoryEntry>,
    pub next_after_seq: Option<u64>,
    #[serde(skip)]
    pub(crate) _memory: Option<MemoryReservation>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum QueryAuditPublication {
    Atomic,
    MaterializedPage,
    StreamingPage,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HookRuleChange {
    /// Exact signed UTF-8 JSON bytes; no canonicalization after signature check.
    pub document: String,
    pub signature_base64: String,
    pub key_id: String,
    pub stage: cognivium_hook_ir::Stage,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HookRulePublishRequest {
    pub change: HookRuleChange,
    pub deadline_ms: u64,
}

/// Immutable identity of one Working Memory selected under the commit guard.
/// The durable batch deliberately stores no user content.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MemoryExpiryTransition {
    pub memory_id: String,
    pub expected_version: u64,
    pub expected_expires_at: TimestampMillis,
}

/// Canonical, single-commit Memory TTL batch envelope.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MemoryExpiryBatch {
    pub batch_id: String,
    pub request_digest: String,
    pub candidate_digest: String,
    pub requested_cutoff: Option<TimestampMillis>,
    pub cutoff: TimestampMillis,
    pub after: Option<MemoryExpiryCursor>,
    pub max_items: u32,
    pub deadline_ms: u64,
    pub transitions: Vec<MemoryExpiryTransition>,
    pub next_after: Option<MemoryExpiryCursor>,
}

#[derive(Debug, Clone)]
pub(crate) struct MemoryTtlReplayReceipt {
    pub request_digest: String,
    pub response: MemoryTtlReapResponse,
}

/// Immutable concurrency identity of the Artifact selected by the retention
/// provider.  It is stored in the durable operation so recovery can repeat the
/// same authority checks without trusting process-local worker state.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ArtifactRetentionIdentity {
    pub artifact_id: String,
    pub artifact_version: u64,
    pub artifact_system_from: u64,
    pub retention_until: TimestampMillis,
    pub retention_class: String,
}

/// Minimal exact Evidence proof for one Claim expired by an Artifact
/// retention transaction.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ArtifactRetentionClaim {
    pub claim: Claim,
    pub evidence_id: String,
    pub evidence_commit_seq: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ArtifactRetentionApplication {
    pub candidate: ArtifactRetentionIdentity,
    pub cutoff: TimestampMillis,
    pub artifact: ResourceObject,
    pub chunks: Vec<ResourceObject>,
    pub claims: Vec<ArtifactRetentionClaim>,
    /// Present for every record produced after the durable deletion-ledger
    /// cutover. `None` is accepted only while replaying older WAL records.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deletion: Option<DeletionRecord>,
    pub reason: String,
}

/// Internal-only durable application produced after a domain-specific proof
/// provider has verified one deletion obligation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeletionRevisionApplication {
    pub expected_revision: u64,
    pub expected_revision_commit_seq: u64,
    pub record: DeletionRecord,
}

/// Internal-only durable retry schedule update. This advances no deletion
/// proof revision and is guarded independently from the immutable intent.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeletionRetryApplication {
    pub deletion_id: String,
    pub domain: cognivium_deletion_api::DeletionDomain,
    pub source_commit_seq: u64,
    pub target_digest: cognivium_common::Digest,
    pub expected_deletion_revision: u64,
    pub expected_deletion_revision_commit_seq: u64,
    pub expected_retry_attempt: Option<u32>,
    pub expected_retry_commit_seq: Option<u64>,
    pub attempt: u32,
    pub next_at_millis: TimestampMillis,
    pub error_code: String,
    pub error_digest: cognivium_common::Digest,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum IntegrationOperation {
    IngestObservationBatch {
        publication: Box<ObservationBatchPublication>,
    },
    RecordQueryAudit {
        page: Box<QueryAuditPage>,
    },
    PublishHookRule {
        change: Box<HookRuleChange>,
    },
    RotateHookTrust {
        change: Box<HookTrustTransitionChange>,
    },
    CreateLabeledResource {
        object: ResourceObject,
        application: Box<AtomicCreateApplication>,
        security_outbox: OutboxEvent,
    },
    UpdateObjectLabels {
        application: Box<ObjectLabelApplication>,
    },
    PublishObjectPolicy {
        publication: Box<ObjectPolicyPublication>,
    },
    PublishLinkedObjectPolicy {
        publication: Box<LinkedObjectPolicyPublication>,
    },
    BindObjectSecurityAnchor {
        binding: Box<ObjectSecurityAnchorBinding>,
    },
    UpsertResource {
        object: ResourceObject,
    },
    DeleteResource {
        object: ResourceObject,
    },
    WriteAuthorizedResource {
        object: ResourceObject,
        authorization: Box<ResourceWriteAuthorization>,
    },
    ApplyArtifactRetention {
        application: Box<ArtifactRetentionApplication>,
    },
    ApplyDeletionRevision {
        application: Box<DeletionRevisionApplication>,
    },
    ApplyDeletionRetry {
        application: Box<DeletionRetryApplication>,
    },
    UpsertMemory {
        memory: MemoryRecord,
    },
    DeleteMemory {
        memory: MemoryRecord,
    },
    ExpireMemoryBatch {
        batch: Box<MemoryExpiryBatch>,
    },
    RecordMemoryFeedback {
        feedback: MemoryFeedbackRecord,
    },
    AdjudicateMemoryFeedback {
        adjudication: MemoryFeedbackAdjudicationRecord,
    },
    ConsolidateMemory {
        consolidation: Box<MemoryConsolidationRecord>,
        memory: Box<MemoryRecord>,
    },
    RegisterProvenance {
        reference: ExternalProvenanceRef,
    },
    RecordExecution {
        receipt: ExecutionReceipt,
    },
    AckOutbox {
        consumer: String,
        acknowledged_seq: u64,
    },
    PublishIndexGeneration {
        generation: GenerationRecord,
    },
    RebindIndexGenerationArtifact {
        rebinding: IndexGenerationArtifactRebinding,
    },
    ActivateIndexGeneration {
        activation: IndexActivation,
    },
    RollbackIndexGeneration {
        activation: IndexActivation,
    },
    ReclaimIndexGenerations {
        reclamation: IndexReclamation,
    },
    RegisterRetentionGeneration {
        generation: RetentionGenerationRecord,
    },
    PublishRetentionGeneration {
        generation: RetentionGenerationRecord,
    },
    FailRetentionGeneration {
        generation: u64,
        failure_code: String,
    },
    ActivateRetentionGeneration {
        activation: RetentionActivation,
    },
    RollbackRetentionGeneration {
        activation: RetentionActivation,
    },
    ReclaimRetentionGenerations {
        reclamation: RetentionReclamation,
    },
    DiscardFailedRetentionGenerations {
        discard: RetentionFailedDiscard,
    },
    UpsertSemanticDocument {
        document: Box<SemanticDocumentRecord>,
        derived: Vec<DerivedSemanticRecord>,
        rows: Vec<TypedProjectionRecord>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexBuildRequest {
    pub index_id: String,
    pub provider: String,
    #[serde(default)]
    pub config: serde_json::Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GraphAnalyticsReadRequest {
    pub job_id: String,
    #[serde(default)]
    pub offset: u64,
    #[serde(default = "default_graph_analytics_limit")]
    pub limit: u32,
    #[serde(default = "default_graph_analytics_io_bytes")]
    pub maximum_io_bytes: u64,
    #[serde(default)]
    pub expected_source_snapshot: Option<u64>,
}

const fn default_graph_analytics_limit() -> u32 {
    100
}

const fn default_graph_analytics_io_bytes() -> u64 {
    2 * 1024 * 1024 * 1024
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexActivationRequest {
    pub generation: u64,
    #[serde(default)]
    pub expected_active_generation: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexRollbackRequest {
    pub target_generation: u64,
    pub expected_active_generation: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexReclaimRequest {
    #[serde(default = "default_retired_generations")]
    pub retain_retired_generations: usize,
    #[serde(default = "default_retired_commits")]
    pub minimum_retired_commits: u64,
    #[serde(default = "default_reclaims")]
    pub max_reclaims: usize,
    #[serde(default = "default_quarantine_grace_seconds")]
    pub quarantine_grace_seconds: u64,
}

const fn default_retired_generations() -> usize {
    1
}

const fn default_retired_commits() -> u64 {
    1_000
}

const fn default_reclaims() -> usize {
    16
}

const fn default_quarantine_grace_seconds() -> u64 {
    86_400
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexReclaimResponse {
    pub transaction: ManagedWriteResponse,
    pub reclaimed_generations: Vec<u64>,
    pub leased_generations: Vec<u64>,
    pub retained_by_policy: usize,
    pub physical_pending: usize,
    pub quarantined_bytes: u64,
    pub quarantine_purged: u32,
    pub purged_bytes: u64,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum IndexHealthStatus {
    Healthy,
    DegradedExact,
    RebuildPending,
    Rebuilding,
    Blocked,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexHealthRecord {
    pub index_id: String,
    pub status: IndexHealthStatus,
    pub runtime_generation: u64,
    pub runtime_watermark: u64,
    pub catalog_generation: Option<u64>,
    pub catalog_watermark: Option<u64>,
    pub reason_code: Option<String>,
    pub trigger_seq: Option<u64>,
    pub attempts: u32,
    pub next_retry_at: Option<TimestampMillis>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexMaintenanceResponse {
    pub attempted: bool,
    pub index_id: Option<String>,
    pub previous_generation: Option<u64>,
    pub current_generation: Option<u64>,
    pub success: bool,
    pub reason_code: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueryRequest {
    pub cypher: String,
    #[serde(default)]
    pub parameters: BTreeMap<String, serde_json::Value>,
    #[serde(default)]
    pub valid_time: Option<TimestampMillis>,
    #[serde(default = "default_query_rows")]
    pub max_rows: usize,
    #[serde(default = "default_query_scan_rows")]
    pub max_scan_rows: usize,
    #[serde(default = "default_query_join_build_rows")]
    pub max_join_build_rows: usize,
    #[serde(default = "default_query_path_frontier")]
    pub max_path_frontier: usize,
    #[serde(default = "default_query_expanded_edges")]
    pub max_expanded_edges: usize,
    #[serde(default = "default_query_sort_rows")]
    pub max_sort_rows: usize,
    #[serde(default = "default_query_deadline")]
    pub deadline_ms: u64,
    #[serde(default = "default_query_consistency")]
    pub consistency: String,
}

const fn default_query_rows() -> usize {
    1_000
}

const fn default_query_scan_rows() -> usize {
    1_000_000
}

const fn default_query_join_build_rows() -> usize {
    100_000
}

const fn default_query_path_frontier() -> usize {
    100_000
}

const fn default_query_expanded_edges() -> usize {
    1_000_000
}

const fn default_query_sort_rows() -> usize {
    100_000
}

const fn default_query_deadline() -> u64 {
    1_000
}

fn default_query_consistency() -> String {
    "strict".into()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueryPlanTrace {
    pub plan_digest: String,
    pub physical_plan_digest: String,
    pub planner_profile: String,
    pub operators: Vec<LogicalOperator>,
    pub physical_operators: Vec<PhysicalOperator>,
    pub estimated_rows: usize,
    pub estimated_cost: u64,
    pub statistics_snapshot: u64,
    pub statistics_stale: bool,
    pub statistics_source: StatisticsSource,
    pub actual_rows: Option<usize>,
    pub filtered_rows: Option<usize>,
    #[serde(default)]
    pub actual_access_operator: Option<PhysicalOperator>,
    #[serde(default)]
    pub candidate_rows: Option<usize>,
    #[serde(default)]
    pub candidate_rows_by_path: Vec<usize>,
    #[serde(default)]
    pub scanned_rows: Option<usize>,
    #[serde(default)]
    pub join_build_rows: Option<usize>,
    #[serde(default)]
    pub join_probe_rows: Option<usize>,
    #[serde(default)]
    pub path_frontier_rows: Option<usize>,
    #[serde(default)]
    pub expanded_edges: Option<usize>,
    #[serde(default)]
    pub sort_rows: Option<usize>,
    #[serde(default)]
    pub result_admitted_bytes: Option<usize>,
    #[serde(default)]
    pub result_retained_bytes: Option<usize>,
    #[serde(default)]
    pub storage_typed_scan: Option<StorageTypedScanTrace>,
    pub elapsed_micros: Option<u64>,
    pub claim_index_generation: u64,
    #[serde(default)]
    pub claim_vector_index_generation: u64,
    pub resource_index_generation: u64,
    pub index_watermarks: BTreeMap<String, u64>,
    pub degraded: bool,
    pub degradation_reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ReadBackendTrace {
    pub calls: u64,
    pub bytes: u64,
    pub interrupts: u64,
    pub short_progress: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ReadSourceTrace {
    pub resident_calls: u64,
    pub resident_bytes: u64,
    pub source_calls: u64,
    pub source_requested_bytes: u64,
    pub source_completed_bytes: u64,
    pub source_errors: u64,
    /// `None` means the backend evidence was unavailable, not measured zero.
    pub backend: Option<ReadBackendTrace>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StorageTypedScanTrace {
    #[serde(default)]
    pub pages: u64,
    #[serde(default)]
    pub continuation_pages: u64,
    pub eligible_bases: u64,
    pub unavailable_bases: u64,
    pub eligible_runs: u64,
    pub unavailable_runs: u64,
    pub delta_rows_considered: u64,
    #[serde(default)]
    pub schema_pruned_file_rows: u64,
    #[serde(default)]
    pub schema_pruned_delta_rows: u64,
    #[serde(default)]
    pub schema_summary_pruned_file_groups: u64,
    #[serde(default)]
    pub schema_summary_pruned_file_rows: u64,
    pub groups_considered: u64,
    pub groups_pruned_by_statistics: u64,
    pub groups_evaluated: u64,
    pub groups_requiring_fallback: u64,
    pub typed_rows_tested: u64,
    pub typed_rows_matched: u64,
    pub typed_statistics_read_calls: u64,
    pub typed_statistics_read_bytes: u64,
    pub typed_value_read_calls: u64,
    pub typed_value_read_bytes: u64,
    #[serde(default)]
    pub typed_pack_read_calls: u64,
    #[serde(default)]
    pub typed_pack_read_bytes: u64,
    #[serde(default)]
    pub typed_pack_coalesced_groups: u64,
    #[serde(default)]
    pub typed_pack_fragmented_groups: u64,
    #[serde(default)]
    pub typed_pack_coalesced_extra_read_bytes: u64,
    pub authority_header_read_calls: u64,
    pub authority_header_read_bytes: u64,
    #[serde(default)]
    pub cursor_skipped_file_groups: u64,
    #[serde(default)]
    pub cursor_skipped_file_rows: u64,
    #[serde(default)]
    pub cursor_skipped_delta_boundary_versions: u64,
    #[serde(default)]
    pub candidate_lookahead: u64,
    #[serde(default)]
    pub candidate_source_early_stops: u64,
    #[serde(default)]
    pub candidate_window_capacity: u64,
    pub physical_candidates: u64,
    pub fallback_candidates: u64,
    pub unique_candidates: u64,
    pub fallback_unique_candidates: u64,
    pub point_resolved_winners: u64,
    pub fallback_winners: u64,
    pub projected_winners: u64,
    pub predicate_evaluations: u64,
    pub matched_winners: u64,
    pub candidate_admitted_bytes: u64,
    pub candidate_retained_bytes: u64,
    pub authority_materialized_bytes: u64,
    pub maximum_projector_memory_bytes: u64,
    pub result_bytes: u64,
    pub resolve_admitted_bytes: u64,
    #[serde(default)]
    pub continuation_admitted_bytes: u64,
    #[serde(default)]
    pub continuation_retained_bytes: u64,
    #[serde(default)]
    pub continuation_id_bytes: u64,
    pub authority_point_batch_calls: u64,
    pub authority_point_batch_ids: u64,
    pub authority_point_batch_groups: u64,
    pub authority_payload_materializations: u64,
    pub authority_payload_read_pages: u64,
    pub authority_payload_read_extents: u64,
    pub authority_payload_extent_cache_hits: u64,
    pub authority_payload_read_bytes: u64,
    pub authority_payload_decoded_bytes: u64,
    pub authority_payload_materialized_bytes: u64,
    pub authority_payload_errors: u64,
    pub closure_lookups: u64,
    pub candidate_source: ReadSourceTrace,
    pub authority_source: ReadSourceTrace,
    pub closure_source: ReadSourceTrace,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum QueryFailureStage {
    Execution,
    CandidateScan,
    AuthorityResolve,
    Continuation,
    RowProcessing,
    Finalization,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct QueryFailureReceipt {
    pub version: u16,
    pub stage: QueryFailureStage,
    pub work_complete: bool,
    pub snapshot_seq: u64,
    pub valid_time: TimestampMillis,
    pub plan_digest: String,
    pub physical_plan_digest: String,
    pub completed_pages: u64,
    pub failed_page_ordinal: Option<u64>,
    pub scanned_rows: Option<usize>,
    pub discarded_rows: Option<usize>,
    pub storage_typed_scan: Option<Box<StorageTypedScanTrace>>,
    pub elapsed_micros: u64,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct QueryResponse {
    pub mode: ExplainMode,
    pub snapshot_seq: u64,
    pub valid_time: TimestampMillis,
    pub rows: Vec<serde_json::Value>,
    pub plan: QueryPlanTrace,
    #[serde(skip)]
    pub(crate) _result_memory: Option<QueryResultLease>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueryPageRequest {
    #[serde(default)]
    pub query: Option<QueryRequest>,
    #[serde(default)]
    pub continuation: Option<String>,
    #[serde(default)]
    pub page_rows: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution: Option<QueryPageExecution>,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum QueryPageExecution {
    #[default]
    Materialized,
    Streaming,
    Auto,
}

impl QueryPageExecution {
    fn is_materialized(value: &Self) -> bool {
        *value == Self::Materialized
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct QueryPageReceipt {
    pub ordinal: u64,
    pub row_offset: usize,
    pub next_row_offset: usize,
    pub total_rows: Option<usize>,
    pub source_plan_digest: String,
    pub source_physical_plan_digest: String,
    pub source_scanned_rows: Option<usize>,
    #[serde(default)]
    pub storage_typed_scan: Option<StorageTypedScanTrace>,
    #[serde(default)]
    pub result_admitted_bytes: usize,
    #[serde(default)]
    pub result_retained_bytes: usize,
    #[serde(default, skip_serializing_if = "QueryPageExecution::is_materialized")]
    pub execution: QueryPageExecution,
    #[serde(
        default = "query_page_source_complete",
        skip_serializing_if = "is_true"
    )]
    pub source_complete: bool,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub ordered_identity_candidates: usize,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub authority_point_reads: usize,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub authority_point_batch_calls: usize,
}

const fn query_page_source_complete() -> bool {
    true
}

const fn is_true(value: &bool) -> bool {
    *value
}

const fn is_zero_usize(value: &usize) -> bool {
    *value == 0
}

#[derive(Debug, Serialize, Deserialize)]
pub struct QueryPageResponse {
    pub mode: ExplainMode,
    pub snapshot_seq: u64,
    pub valid_time: TimestampMillis,
    pub rows: Vec<serde_json::Value>,
    pub continuation: Option<String>,
    pub complete: bool,
    pub receipt: QueryPageReceipt,
    #[serde(skip)]
    pub(crate) _result_memory: Option<QueryResultLease>,
    #[serde(skip)]
    pub(crate) _continuation_newly_published: bool,
    #[serde(skip)]
    pub(crate) _predecessor: Option<String>,
}

#[derive(Debug, Clone)]
pub(crate) struct QueryResultLease {
    _reservation: std::sync::Arc<MemoryReservation>,
}

impl QueryResultLease {
    pub(crate) fn new(reservation: MemoryReservation) -> Self {
        Self {
            _reservation: std::sync::Arc::new(reservation),
        }
    }

    #[cfg(test)]
    pub(crate) fn bytes(&self) -> usize {
        self._reservation.bytes()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeleteRequest {
    pub expected_version: u64,
    #[serde(default)]
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OutboxAckRequest {
    pub consumer: String,
    pub acknowledged_seq: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OutboxCursor {
    pub consumer: String,
    pub acknowledged_seq: u64,
    pub commit_seq: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ContextRegistrationRequest {
    pub context_id: String,
    pub document: serde_json::Value,
    pub actor: String,
    #[serde(default = "default_semantic_deadline")]
    pub deadline_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ContextRecord {
    pub context_id: String,
    pub tenant_id: String,
    pub content_hash: String,
    pub document: serde_json::Value,
    #[serde(default)]
    pub compiled_digest: String,
    #[serde(default)]
    pub processing_profile: String,
    pub generation: u64,
    pub registered_at: TimestampMillis,
    pub active: bool,
}

#[derive(Debug)]
pub struct SchemaListResponse<T> {
    records: Vec<T>,
    _memory: MemoryReservation,
}

pub const MAX_SCHEMA_PAGE_ROWS: usize = 64;
pub const MAX_SCHEMA_PAGE_QUERY_BYTES: usize = 4 * 1024;
pub const MAX_SCHEMA_PAGE_CONTINUATION_BYTES: usize = 4 * 1024;
pub const MAX_SCHEMA_PAGE_OUTPUT_BYTES: usize = 16 * 1024 * 1024;

pub const MAX_SEMANTIC_PAGE_ROWS: usize = 64;
pub const MAX_SEMANTIC_PAGE_EXAMINED: usize = 65_536;
pub const MAX_SEMANTIC_PAGE_QUERY_BYTES: usize = 4 * 1024;
pub const MAX_SEMANTIC_PAGE_CONTINUATION_BYTES: usize = 256;
pub const MAX_SEMANTIC_PAGE_OUTPUT_BYTES: usize = 16 * 1024 * 1024;

const fn default_semantic_page_rows() -> usize {
    16
}

const fn default_semantic_page_examined() -> usize {
    4_096
}

const fn default_semantic_page_output_bytes() -> usize {
    4 * 1024 * 1024
}

const fn default_semantic_page_deadline_ms() -> u64 {
    1_000
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct SemanticDerivedPageRequest {
    pub snapshot_seq: Option<u64>,
    pub continuation: Option<String>,
    pub limit: usize,
    pub maximum_examined: usize,
    pub maximum_output_bytes: usize,
    pub deadline_ms: u64,
}

impl Default for SemanticDerivedPageRequest {
    fn default() -> Self {
        Self {
            snapshot_seq: None,
            continuation: None,
            limit: default_semantic_page_rows(),
            maximum_examined: default_semantic_page_examined(),
            maximum_output_bytes: default_semantic_page_output_bytes(),
            deadline_ms: default_semantic_page_deadline_ms(),
        }
    }
}

impl SemanticDerivedPageRequest {
    pub fn validate(&self) -> crate::Result<()> {
        validate_semantic_page_request(
            self.continuation.as_deref(),
            self.limit,
            self.maximum_examined,
            self.maximum_output_bytes,
            self.deadline_ms,
        )
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct ProjectionRowsPageRequest {
    pub generation: Option<u64>,
    pub continuation: Option<String>,
    pub limit: usize,
    pub maximum_examined: usize,
    pub maximum_output_bytes: usize,
    pub deadline_ms: u64,
}

impl Default for ProjectionRowsPageRequest {
    fn default() -> Self {
        Self {
            generation: None,
            continuation: None,
            limit: default_semantic_page_rows(),
            maximum_examined: default_semantic_page_examined(),
            maximum_output_bytes: default_semantic_page_output_bytes(),
            deadline_ms: default_semantic_page_deadline_ms(),
        }
    }
}

impl ProjectionRowsPageRequest {
    pub fn validate(&self) -> crate::Result<()> {
        validate_semantic_page_request(
            self.continuation.as_deref(),
            self.limit,
            self.maximum_examined,
            self.maximum_output_bytes,
            self.deadline_ms,
        )
    }
}

fn validate_semantic_page_request(
    continuation: Option<&str>,
    limit: usize,
    maximum_examined: usize,
    maximum_output_bytes: usize,
    deadline_ms: u64,
) -> crate::Result<()> {
    if !(1..=MAX_SEMANTIC_PAGE_ROWS).contains(&limit)
        || !(1..=MAX_SEMANTIC_PAGE_EXAMINED).contains(&maximum_examined)
        || !(2 * 1024..=MAX_SEMANTIC_PAGE_OUTPUT_BYTES).contains(&maximum_output_bytes)
        || !(1..=30_000).contains(&deadline_ms)
        || continuation.is_some_and(|token| {
            token.is_empty()
                || token.len() > MAX_SEMANTIC_PAGE_CONTINUATION_BYTES
                || !token.is_ascii()
        })
    {
        return Err(crate::Error::InvalidInput(
            "semantic page limits or continuation are invalid".into(),
        ));
    }
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct SchemaPageRequest {
    pub continuation: Option<String>,
    pub limit: usize,
    pub maximum_output_bytes: usize,
    pub deadline_ms: u64,
}

impl Default for SchemaPageRequest {
    fn default() -> Self {
        Self {
            continuation: None,
            limit: 16,
            maximum_output_bytes: 4 * 1024 * 1024,
            deadline_ms: 1_000,
        }
    }
}

impl SchemaPageRequest {
    pub fn validate(&self) -> crate::Result<()> {
        if !(1..=MAX_SCHEMA_PAGE_ROWS).contains(&self.limit)
            || !(2 * 1024..=MAX_SCHEMA_PAGE_OUTPUT_BYTES).contains(&self.maximum_output_bytes)
            || !(1..=30_000).contains(&self.deadline_ms)
            || self.continuation.as_ref().is_some_and(|token| {
                token.is_empty()
                    || token.len() > MAX_SCHEMA_PAGE_CONTINUATION_BYTES
                    || !token.is_ascii()
            })
        {
            return Err(crate::Error::InvalidInput(
                "schema page limits or continuation are invalid".into(),
            ));
        }
        Ok(())
    }
}

/// Owns every cloned row and continuation allocation until the page is
/// dropped. It is intentionally not Clone and exposes no owned escape hatch.
#[derive(Debug)]
pub struct SchemaPage<T> {
    rows: Vec<T>,
    revision: u64,
    examined: usize,
    continuation: Option<String>,
    _memory: MemoryReservation,
}

impl<T> SchemaPage<T> {
    pub(crate) fn new(
        rows: Vec<T>,
        revision: u64,
        examined: usize,
        continuation: Option<String>,
        memory: MemoryReservation,
    ) -> Self {
        Self {
            rows,
            revision,
            examined,
            continuation,
            _memory: memory,
        }
    }

    pub fn rows(&self) -> &[T] {
        &self.rows
    }

    pub const fn revision(&self) -> u64 {
        self.revision
    }

    pub const fn examined(&self) -> usize {
        self.examined
    }

    pub fn continuation(&self) -> Option<&str> {
        self.continuation.as_deref()
    }

    #[cfg(test)]
    pub(crate) fn memory_bytes(&self) -> usize {
        self._memory.bytes()
    }
}

impl<T: Serialize> Serialize for SchemaPage<T> {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        #[derive(Serialize)]
        struct View<'a, T> {
            rows: &'a [T],
            revision: u64,
            examined: usize,
            continuation: Option<&'a str>,
        }
        View {
            rows: &self.rows,
            revision: self.revision,
            examined: self.examined,
            continuation: self.continuation.as_deref(),
        }
        .serialize(serializer)
    }
}

impl<T> SchemaListResponse<T> {
    pub(crate) fn new(records: Vec<T>, memory: MemoryReservation) -> Self {
        Self {
            records,
            _memory: memory,
        }
    }

    pub fn records(&self) -> &[T] {
        &self.records
    }

    #[cfg(test)]
    pub(crate) fn memory_bytes(&self) -> usize {
        self._memory.bytes()
    }
}

impl<T> AsRef<[T]> for SchemaListResponse<T> {
    fn as_ref(&self) -> &[T] {
        &self.records
    }
}

impl<T> std::ops::Deref for SchemaListResponse<T> {
    type Target = [T];

    fn deref(&self) -> &Self::Target {
        &self.records
    }
}

impl<T: Serialize> Serialize for SchemaListResponse<T> {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        self.records.serialize(serializer)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SemanticProcessRequest {
    pub context_hash: String,
    pub document: serde_json::Value,
    #[serde(default = "default_semantic_deadline")]
    pub deadline_ms: u64,
}

/// Keeps the processed document charged to the retained-memory governor until
/// the caller, or the HTTP serializer borrowing it, has finished.
///
/// This type is intentionally not `Clone` and exposes no owned extraction
/// method. Its serialized representation is exactly `ProcessedDocument`.
#[derive(Debug)]
pub struct SemanticProcessResponse {
    processed: BoundedProcessedDocument,
    encoded_upper_bytes: usize,
}

impl SemanticProcessResponse {
    pub(crate) const fn new(
        processed: BoundedProcessedDocument,
        encoded_upper_bytes: usize,
    ) -> Self {
        Self {
            processed,
            encoded_upper_bytes,
        }
    }

    pub const fn document(&self) -> &ProcessedDocument {
        self.processed.document()
    }

    #[cfg(test)]
    pub(crate) const fn memory_bytes(&self) -> usize {
        self.processed.memory_bytes()
    }

    pub(crate) const fn encoded_upper_bytes(&self) -> usize {
        self.encoded_upper_bytes
    }
}

impl AsRef<ProcessedDocument> for SemanticProcessResponse {
    fn as_ref(&self) -> &ProcessedDocument {
        self.document()
    }
}

impl std::ops::Deref for SemanticProcessResponse {
    type Target = ProcessedDocument;

    fn deref(&self) -> &Self::Target {
        self.document()
    }
}

impl Serialize for SemanticProcessResponse {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        self.document().serialize(serializer)
    }
}

const fn default_semantic_deadline() -> u64 {
    1_000
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShapeSetRegistrationRequest {
    pub shape_set_id: String,
    pub document: serde_json::Value,
    pub actor: String,
    #[serde(default = "default_semantic_deadline")]
    pub deadline_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShapeSetActivationRequest {
    pub generation: u64,
    #[serde(default)]
    pub expected_active_generation: Option<u64>,
    pub actor: String,
    #[serde(default = "default_semantic_deadline")]
    pub deadline_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShapeSetRecord {
    pub shape_set_id: String,
    pub tenant_id: String,
    pub document: serde_json::Value,
    pub content_hash: String,
    pub compiled_digest: String,
    pub processing_profile: String,
    pub generation: u64,
    pub registered_at: TimestampMillis,
    pub active: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OntologyRegistrationRequest {
    pub ontology_id: String,
    pub document: serde_json::Value,
    pub actor: String,
    #[serde(default = "default_semantic_deadline")]
    pub deadline_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OntologyActivationRequest {
    pub generation: u64,
    #[serde(default)]
    pub expected_active_generation: Option<u64>,
    pub actor: String,
    #[serde(default = "default_semantic_deadline")]
    pub deadline_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OntologyRecord {
    pub ontology_id: String,
    pub tenant_id: String,
    pub document: serde_json::Value,
    pub content_hash: String,
    pub compiled_digest: String,
    pub processing_profile: String,
    pub generation: u64,
    pub registered_at: TimestampMillis,
    pub active: bool,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ProjectionGenerationStatus {
    Registered,
    Ready,
    Active,
    Retired,
    Failed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProjectionSetRegistrationRequest {
    pub projection_set_id: String,
    pub document: serde_json::Value,
    pub actor: String,
    #[serde(default = "default_semantic_deadline")]
    pub deadline_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProjectionSetActivationRequest {
    pub generation: u64,
    #[serde(default)]
    pub expected_active_generation: Option<u64>,
    pub actor: String,
    #[serde(default = "default_semantic_deadline")]
    pub deadline_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProjectionSetBuildRequest {
    pub generation: u64,
    pub actor: String,
    #[serde(default = "default_semantic_deadline")]
    pub deadline_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProjectionSetRecord {
    pub projection_set_id: String,
    pub tenant_id: String,
    pub document: serde_json::Value,
    pub content_hash: String,
    pub compiled_digest: String,
    pub processing_profile: String,
    pub generation: u64,
    pub registered_at: TimestampMillis,
    pub status: ProjectionGenerationStatus,
    #[serde(default)]
    pub build_snapshot: Option<u64>,
    #[serde(default)]
    pub row_count: usize,
    #[serde(default)]
    pub failure_count: usize,
    #[serde(default)]
    pub result_digest: Option<String>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SemanticProjectionStatus {
    NotRequested,
    Succeeded,
    Failed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SemanticDocumentWriteRequest {
    #[serde(default)]
    pub id: Option<String>,
    pub context_hash: String,
    pub document: serde_json::Value,
    #[serde(default)]
    pub ontology_id: Option<String>,
    #[serde(default)]
    pub projection_set_id: Option<String>,
    #[serde(default)]
    pub expected_version: Option<u64>,
    #[serde(default = "default_semantic_deadline")]
    pub deadline_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SemanticDocumentRecord {
    pub id: String,
    pub tenant_id: String,
    pub source_document: serde_json::Value,
    pub context_hash: String,
    pub context_generation: u64,
    pub processed: ProcessedDocument,
    pub shape_generations: BTreeMap<String, u64>,
    pub ontology_id: Option<String>,
    pub ontology_generation: Option<u64>,
    pub ontology_digest: Option<String>,
    pub projection_set_id: Option<String>,
    pub projection_generation: Option<u64>,
    pub projection_digest: Option<String>,
    pub projection_status: SemanticProjectionStatus,
    pub projection_error_code: Option<String>,
    pub version: u64,
    pub system_from: u64,
    pub system_to: Option<u64>,
    pub deleted: bool,
}

pub const DEFAULT_SEMANTIC_EXPORT_MAXIMUM_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_SEMANTIC_EXPORT_MAXIMUM_BYTES: usize = 64 * 1024 * 1024;

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SemanticExportFormat {
    #[default]
    CompactedJsonLd,
    NQuads,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct SemanticExportRequest {
    #[serde(default)]
    pub format: SemanticExportFormat,
    #[serde(default)]
    pub snapshot_seq: Option<u64>,
    #[serde(default = "default_semantic_export_maximum_bytes")]
    pub maximum_bytes: usize,
    #[serde(default = "default_semantic_deadline")]
    pub deadline_ms: u64,
}

impl Default for SemanticExportRequest {
    fn default() -> Self {
        Self {
            format: SemanticExportFormat::default(),
            snapshot_seq: None,
            maximum_bytes: DEFAULT_SEMANTIC_EXPORT_MAXIMUM_BYTES,
            deadline_ms: default_semantic_deadline(),
        }
    }
}

const fn default_semantic_export_maximum_bytes() -> usize {
    DEFAULT_SEMANTIC_EXPORT_MAXIMUM_BYTES
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SemanticDocumentExport<T = String> {
    pub profile: String,
    pub format: SemanticExportFormat,
    pub media_type: String,
    pub semantic_document_id: String,
    pub semantic_document_version: u64,
    pub snapshot_seq: u64,
    pub context_hash: String,
    pub context_generation: u64,
    pub dataset_digest: String,
    pub content_digest: String,
    pub content_bytes: usize,
    pub content: T,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DerivedSemanticRecord {
    pub tenant_id: String,
    pub semantic_document_id: String,
    pub semantic_document_version: u64,
    pub ontology_id: String,
    pub ontology_generation: u64,
    pub statement: DerivedStatement,
    pub system_from: u64,
    pub system_to: Option<u64>,
}

/// Owns cloned semantic read records and their retained-memory reservation
/// until every borrower, including a serializer, has finished with them.
///
/// The response is intentionally not `Clone` and exposes no owned extraction
/// path, so records cannot outlive the reservation that admitted them.
#[derive(Debug)]
pub struct SemanticReadResponse<T> {
    records: Vec<T>,
    _memory: MemoryReservation,
}

impl<T> SemanticReadResponse<T> {
    pub(crate) fn new(records: Vec<T>, memory: MemoryReservation) -> Self {
        Self {
            records,
            _memory: memory,
        }
    }

    pub fn records(&self) -> &[T] {
        &self.records
    }

    #[cfg(test)]
    pub(crate) fn memory_bytes(&self) -> usize {
        self._memory.bytes()
    }
}

impl<T> AsRef<[T]> for SemanticReadResponse<T> {
    fn as_ref(&self) -> &[T] {
        &self.records
    }
}

impl<T> std::ops::Deref for SemanticReadResponse<T> {
    type Target = [T];

    fn deref(&self) -> &Self::Target {
        &self.records
    }
}

impl<T: Serialize> Serialize for SemanticReadResponse<T> {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        self.records.serialize(serializer)
    }
}

/// Owns a frozen derived-semantics page and every allocation reachable from it.
/// It is intentionally not `Clone` and exposes no owned extraction path.
#[derive(Debug)]
pub struct SemanticDerivedPage<T> {
    rows: Vec<T>,
    snapshot_seq: u64,
    examined: usize,
    continuation: Option<String>,
    _memory: MemoryReservation,
}

impl<T> SemanticDerivedPage<T> {
    pub(crate) fn new(
        rows: Vec<T>,
        snapshot_seq: u64,
        examined: usize,
        continuation: Option<String>,
        memory: MemoryReservation,
    ) -> Self {
        Self {
            rows,
            snapshot_seq,
            examined,
            continuation,
            _memory: memory,
        }
    }

    pub fn rows(&self) -> &[T] {
        &self.rows
    }

    pub const fn snapshot_seq(&self) -> u64 {
        self.snapshot_seq
    }

    pub const fn examined(&self) -> usize {
        self.examined
    }

    pub fn continuation(&self) -> Option<&str> {
        self.continuation.as_deref()
    }

    #[cfg(test)]
    pub(crate) fn memory_bytes(&self) -> usize {
        self._memory.bytes()
    }
}

impl<T: Serialize> Serialize for SemanticDerivedPage<T> {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        #[derive(Serialize)]
        struct View<'a, T> {
            rows: &'a [T],
            snapshot_seq: u64,
            examined: usize,
            continuation: Option<&'a str>,
        }
        View {
            rows: &self.rows,
            snapshot_seq: self.snapshot_seq,
            examined: self.examined,
            continuation: self.continuation.as_deref(),
        }
        .serialize(serializer)
    }
}

/// Owns a frozen projection-generation page and its retained-memory charge.
#[derive(Debug)]
pub struct ProjectionRowsPage<T> {
    rows: Vec<T>,
    snapshot_seq: u64,
    generation: u64,
    examined: usize,
    continuation: Option<String>,
    _memory: MemoryReservation,
}

impl<T> ProjectionRowsPage<T> {
    pub(crate) fn new(
        rows: Vec<T>,
        snapshot_seq: u64,
        generation: u64,
        examined: usize,
        continuation: Option<String>,
        memory: MemoryReservation,
    ) -> Self {
        Self {
            rows,
            snapshot_seq,
            generation,
            examined,
            continuation,
            _memory: memory,
        }
    }

    pub fn rows(&self) -> &[T] {
        &self.rows
    }

    pub const fn snapshot_seq(&self) -> u64 {
        self.snapshot_seq
    }

    pub const fn generation(&self) -> u64 {
        self.generation
    }

    pub const fn examined(&self) -> usize {
        self.examined
    }

    pub fn continuation(&self) -> Option<&str> {
        self.continuation.as_deref()
    }

    #[cfg(test)]
    pub(crate) fn memory_bytes(&self) -> usize {
        self._memory.bytes()
    }
}

impl<T: Serialize> Serialize for ProjectionRowsPage<T> {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        #[derive(Serialize)]
        struct View<'a, T> {
            rows: &'a [T],
            snapshot_seq: u64,
            generation: u64,
            examined: usize,
            continuation: Option<&'a str>,
        }
        View {
            rows: &self.rows,
            snapshot_seq: self.snapshot_seq,
            generation: self.generation,
            examined: self.examined,
            continuation: self.continuation.as_deref(),
        }
        .serialize(serializer)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TypedProjectionRecord {
    pub tenant_id: String,
    pub semantic_document_id: String,
    pub semantic_document_version: u64,
    pub projection_set_id: String,
    pub projection_generation: u64,
    pub row: ProjectedRow,
    pub system_from: u64,
    pub system_to: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum DurableRecord {
    Knowledge(Box<TransactionRecord>),
    Management(Box<ManagementRecord>),
    Integration(Box<IntegrationRecord>),
}

mod observation_batch;
pub use observation_batch::{
    ObservationBatchContext, ObservationBatchDisposition, ObservationBatchItem,
    ObservationBatchPreview, ObservationBatchProjection, ObservationBatchPublication,
    ObservationBatchReceipt, ObservationBatchRequest, ObservationBatchResource,
};
impl DurableRecord {
    pub(crate) fn supported_format_pair(&self) -> bool {
        match self {
            Self::Knowledge(record) => record.supported_format_pair(),
            Self::Management(record) => record.supported_format_pair(),
            Self::Integration(record) => record.supported_format_pair(),
        }
    }
    pub const fn commit_seq(&self) -> u64 {
        match self {
            Self::Knowledge(record) => record.commit_seq,
            Self::Management(record) => record.commit_seq,
            Self::Integration(record) => record.commit_seq,
        }
    }

    pub const fn format_version(&self) -> u16 {
        match self {
            Self::Knowledge(record) => record.format_version,
            Self::Management(record) => record.format_version,
            Self::Integration(record) => record.format_version,
        }
    }
}
