#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Write};

use cognivium_common::{Result, StableError};
use serde::{Deserialize, Serialize};

pub type TimestampMillis = i64;

pub const MAX_IDENTIFIER_BYTES: usize = 4_096;
pub const MAX_MEMORY_FEEDBACK_PER_TARGET: usize = 256;
pub const MAX_MEMORY_FEEDBACK_ADJUDICATIONS: usize = 64;
pub const MAX_MEMORY_CONSOLIDATION_SOURCES: usize = 64;
const MAX_MEMORY_FEEDBACK_EVIDENCE: usize = 32;
const MAX_MEMORY_FEEDBACK_REASON_BYTES: usize = 16 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ResourcePayload {
    Resource {
        iri: String,
        #[serde(default)]
        types: Vec<String>,
        scope: String,
    },
    Entity {
        canonical_id: String,
        entity_type: String,
        state: String,
        #[serde(default)]
        aliases: Vec<String>,
    },
    Artifact {
        uri: String,
        content_digest: String,
        mime_type: String,
        #[serde(default)]
        license: Option<String>,
        #[serde(default)]
        retention_class: Option<String>,
        #[serde(default)]
        retention_until: Option<TimestampMillis>,
        #[serde(default)]
        legal_hold: bool,
    },
    Chunk {
        artifact_id: String,
        locator: String,
        #[serde(default)]
        text: String,
        #[serde(default)]
        content_digest: Option<String>,
    },
}

impl ResourcePayload {
    pub const fn type_name(&self) -> &'static str {
        match self {
            Self::Resource { .. } => "resource",
            Self::Entity { .. } => "entity",
            Self::Artifact { .. } => "artifact",
            Self::Chunk { .. } => "chunk",
        }
    }

    pub fn validate(&self) -> Result<()> {
        match self {
            Self::Resource { iri, types, scope } => {
                non_empty(iri, "resource IRI")?;
                non_empty(scope, "resource scope")?;
                bounded_strings(types, "resource type")
            }
            Self::Entity {
                canonical_id,
                entity_type,
                state,
                aliases,
            } => {
                non_empty(canonical_id, "canonical ID")?;
                non_empty(entity_type, "entity type")?;
                non_empty(state, "entity state")?;
                bounded_strings(aliases, "entity alias")
            }
            Self::Artifact {
                uri,
                content_digest,
                mime_type,
                retention_class,
                retention_until,
                ..
            } => {
                non_empty(uri, "artifact URI")?;
                digest(content_digest)?;
                non_empty(mime_type, "artifact MIME type")?;
                validate_artifact_retention(retention_class, *retention_until, false)
            }
            Self::Chunk {
                artifact_id,
                locator,
                text,
                content_digest,
            } => {
                non_empty(artifact_id, "chunk artifact ID")?;
                non_empty(locator, "chunk locator")?;
                if text.len() > 1024 * 1024 {
                    return Err(invalid("chunk text exceeds 1 MiB"));
                }
                if let Some(value) = content_digest {
                    digest(value)?;
                }
                Ok(())
            }
        }
    }

    /// Validates a resource decoded from durable formats written by earlier
    /// releases. Legacy Artifacts could carry a policy class without an
    /// executable deadline; they remain readable but are never schedulable.
    pub fn validate_persisted(&self) -> Result<()> {
        match self {
            Self::Artifact {
                uri,
                content_digest,
                mime_type,
                retention_class,
                retention_until,
                ..
            } => {
                non_empty(uri, "artifact URI")?;
                digest(content_digest)?;
                non_empty(mime_type, "artifact MIME type")?;
                validate_artifact_retention(retention_class, *retention_until, true)
            }
            _ => self.validate(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ResourceWriteRequest {
    #[serde(default)]
    pub id: Option<String>,
    pub payload: ResourcePayload,
    #[serde(default)]
    pub attributes: BTreeMap<String, serde_json::Value>,
    #[serde(default)]
    pub expected_version: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ResourceObject {
    pub id: String,
    pub tenant_id: String,
    pub payload: ResourcePayload,
    pub attributes: BTreeMap<String, serde_json::Value>,
    pub version: u64,
    pub system_from: u64,
    pub system_to: Option<u64>,
    pub deleted: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "operator", rename_all = "snake_case")]
pub enum ResourceFilter {
    Exact {
        field: String,
        value: String,
    },
    Range {
        field: String,
        #[serde(default)]
        lower: Option<String>,
        #[serde(default)]
        upper: Option<String>,
        #[serde(default = "yes")]
        include_lower: bool,
        #[serde(default = "yes")]
        include_upper: bool,
    },
    Prefix {
        field: String,
        prefix: String,
    },
    Temporal {
        valid_at: TimestampMillis,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ResourceSearchRequest {
    pub filter: ResourceFilter,
    #[serde(default)]
    pub snapshot_seq: Option<u64>,
    #[serde(default = "default_limit")]
    pub limit: usize,
}

const fn yes() -> bool {
    true
}

const fn default_limit() -> usize {
    100
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[serde(rename_all = "snake_case")]
pub enum MemoryKind {
    Working,
    Episodic,
    Procedural,
    Reflective,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct MemoryWriteRequest {
    #[serde(default)]
    pub id: Option<String>,
    pub kind: MemoryKind,
    pub agent_id: String,
    pub content: serde_json::Value,
    #[serde(default)]
    pub text: String,
    #[serde(default)]
    pub source_digest: Option<String>,
    #[serde(default)]
    pub provenance_ids: Vec<String>,
    #[serde(default)]
    pub event_time: Option<TimestampMillis>,
    #[serde(default)]
    pub expires_at: Option<TimestampMillis>,
    #[serde(default)]
    pub expected_version: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[serde(deny_unknown_fields)]
pub struct MemoryVersionRef {
    pub memory_id: String,
    pub version: u64,
}

impl MemoryVersionRef {
    pub fn validate(&self) -> Result<()> {
        non_empty(&self.memory_id, "memory reference ID")?;
        if self.version == 0 {
            return Err(invalid("memory reference version must be positive"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct MemoryDerivation {
    pub consolidation_id: String,
    pub policy_id: String,
    pub policy_version: u32,
    pub source_memories: Vec<MemoryVersionRef>,
    pub proof_digest: cognivium_common::Digest,
}

impl MemoryWriteRequest {
    pub fn validate(&self, now: TimestampMillis) -> Result<()> {
        if let Some(id) = &self.id {
            non_empty(id, "memory ID")?;
        }
        non_empty(&self.agent_id, "agent ID")?;
        if self.content.is_null() {
            return Err(invalid("memory content is required"));
        }
        if self.text.len() > 1024 * 1024 {
            return Err(invalid("memory text exceeds 1 MiB"));
        }
        if self.kind == MemoryKind::Working {
            let expiry = self
                .expires_at
                .ok_or_else(|| invalid("working memory requires expires_at"))?;
            if expiry <= now {
                return Err(invalid("working memory expiry must be in the future"));
            }
        }
        if let Some(value) = &self.source_digest {
            digest(value)?;
        }
        if self.kind != MemoryKind::Working
            && self.source_digest.is_none()
            && self.provenance_ids.is_empty()
        {
            return Err(invalid(
                "non-working memory requires a source digest or provenance reference",
            ));
        }
        bounded_strings(&self.provenance_ids, "provenance ID")
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct MemoryRecord {
    pub id: String,
    pub tenant_id: String,
    pub kind: MemoryKind,
    pub agent_id: String,
    pub content: serde_json::Value,
    pub text: String,
    pub source_digest: Option<String>,
    pub provenance_ids: Vec<String>,
    #[serde(default)]
    pub event_time: Option<TimestampMillis>,
    pub expires_at: Option<TimestampMillis>,
    pub version: u64,
    pub system_from: u64,
    pub system_to: Option<u64>,
    pub deleted: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub derivation: Option<MemoryDerivation>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[serde(tag = "target_type", rename_all = "snake_case", deny_unknown_fields)]
pub enum MemoryFeedbackTarget {
    Memory {
        memory_id: String,
        version: u64,
    },
    Claim {
        claim_id: String,
        system_from: u64,
    },
    Evidence {
        evidence_id: String,
        commit_seq: u64,
    },
    QueryAnswer {
        query_digest: String,
        answer_digest: String,
        snapshot_seq: u64,
    },
}

impl MemoryFeedbackTarget {
    pub fn validate(&self) -> Result<()> {
        match self {
            Self::Memory { memory_id, version } => {
                non_empty(memory_id, "feedback memory ID")?;
                positive(*version, "feedback memory version")
            }
            Self::Claim {
                claim_id,
                system_from,
            } => {
                non_empty(claim_id, "feedback claim ID")?;
                positive(*system_from, "feedback claim system_from")
            }
            Self::Evidence {
                evidence_id,
                commit_seq,
            } => {
                non_empty(evidence_id, "feedback evidence ID")?;
                positive(*commit_seq, "feedback evidence commit_seq")
            }
            Self::QueryAnswer {
                query_digest,
                answer_digest,
                ..
            } => {
                digest(query_digest)?;
                digest(answer_digest)
            }
        }
    }

    pub fn memory_ref(&self) -> Option<MemoryVersionRef> {
        match self {
            Self::Memory { memory_id, version } => Some(MemoryVersionRef {
                memory_id: memory_id.clone(),
                version: *version,
            }),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[serde(rename_all = "snake_case")]
pub enum MemoryFeedbackActorKind {
    User,
    Agent,
    Reviewer,
    System,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[serde(rename_all = "snake_case")]
pub enum MemoryFeedbackAuthority {
    Authenticated,
    Reviewed,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[serde(rename_all = "snake_case")]
pub enum MemoryFeedbackSignal {
    Helpful,
    Unhelpful,
    Correct,
    Incorrect,
    TaskSucceeded,
    TaskFailed,
    Harmful,
    Duplicate,
}

impl MemoryFeedbackSignal {
    pub const fn is_positive(self) -> bool {
        matches!(self, Self::Helpful | Self::Correct | Self::TaskSucceeded)
    }

    pub const fn is_negative(self) -> bool {
        matches!(
            self,
            Self::Unhelpful | Self::Incorrect | Self::TaskFailed | Self::Harmful | Self::Duplicate
        )
    }

    pub const fn requires_execution_receipt(self) -> bool {
        matches!(self, Self::TaskSucceeded | Self::TaskFailed)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct MemoryFeedbackWriteRequest {
    pub target: MemoryFeedbackTarget,
    pub actor_kind: MemoryFeedbackActorKind,
    pub signal: MemoryFeedbackSignal,
    pub reason: String,
    #[serde(default)]
    pub evidence_ids: Vec<String>,
    #[serde(default)]
    pub execution_receipt_id: Option<String>,
}

impl MemoryFeedbackWriteRequest {
    pub fn validate(&self) -> Result<()> {
        self.target.validate()?;
        bounded_text(
            &self.reason,
            MAX_MEMORY_FEEDBACK_REASON_BYTES,
            "feedback reason",
        )?;
        if self.evidence_ids.len() > MAX_MEMORY_FEEDBACK_EVIDENCE {
            return Err(invalid("feedback evidence exceeds 32 items"));
        }
        let mut evidence = BTreeSet::new();
        for id in &self.evidence_ids {
            non_empty(id, "feedback evidence ID")?;
            if !evidence.insert(id) {
                return Err(invalid("feedback evidence IDs must be unique"));
            }
        }
        if let Some(id) = &self.execution_receipt_id {
            non_empty(id, "feedback execution receipt ID")?;
        }
        if self.signal.requires_execution_receipt() && self.execution_receipt_id.is_none() {
            return Err(invalid("task feedback requires an execution receipt"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MemoryFeedbackRecord {
    pub id: String,
    pub tenant_id: String,
    pub target: MemoryFeedbackTarget,
    pub actor_kind: MemoryFeedbackActorKind,
    pub actor_subject: String,
    pub authority: MemoryFeedbackAuthority,
    pub policy_generation: u64,
    pub security_context_digest: cognivium_common::Digest,
    pub signal: MemoryFeedbackSignal,
    pub reason: String,
    pub evidence_ids: Vec<String>,
    pub execution_receipt_id: Option<String>,
    pub commit_seq: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct MemoryFeedbackCursor {
    pub commit_seq: u64,
    pub feedback_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct MemoryFeedbackSearchRequest {
    pub target: MemoryFeedbackTarget,
    #[serde(default)]
    pub after: Option<MemoryFeedbackCursor>,
    #[serde(default = "default_memory_feedback_limit")]
    pub limit: usize,
    #[serde(default = "default_memory_feedback_deadline_ms")]
    pub deadline_ms: u64,
}

impl MemoryFeedbackSearchRequest {
    pub fn validate(&self) -> Result<()> {
        self.target.validate()?;
        if let Some(after) = &self.after {
            positive(after.commit_seq, "feedback cursor commit_seq")?;
            non_empty(&after.feedback_id, "feedback cursor ID")?;
        }
        if !(1..=MAX_MEMORY_FEEDBACK_PER_TARGET).contains(&self.limit) {
            return Err(invalid("feedback search limit must be within 1..256"));
        }
        if !(1..=30_000).contains(&self.deadline_ms) {
            return Err(invalid(
                "feedback search deadline_ms must be within 1..30000",
            ));
        }
        Ok(())
    }
}

const fn default_memory_feedback_limit() -> usize {
    100
}

const fn default_memory_feedback_deadline_ms() -> u64 {
    1_000
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MemoryFeedbackSearchResponse {
    pub records: Vec<MemoryFeedbackRecord>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_after: Option<MemoryFeedbackCursor>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum MemoryFeedbackDisposition {
    Active,
    Invalidated,
    Revoked,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct MemoryFeedbackAdjudicationRequest {
    pub disposition: MemoryFeedbackDisposition,
    pub expected_revision: u64,
    pub expected_revision_commit_seq: u64,
    pub reason: String,
    #[serde(default)]
    pub evidence_ids: Vec<String>,
    #[serde(default = "default_memory_feedback_adjudication_deadline_ms")]
    pub deadline_ms: u64,
}

impl MemoryFeedbackAdjudicationRequest {
    pub fn validate(&self) -> Result<()> {
        positive(
            self.expected_revision_commit_seq,
            "feedback adjudication predecessor commit_seq",
        )?;
        bounded_text(
            &self.reason,
            MAX_MEMORY_FEEDBACK_REASON_BYTES,
            "feedback adjudication reason",
        )?;
        if self.evidence_ids.len() > MAX_MEMORY_FEEDBACK_EVIDENCE {
            return Err(invalid("feedback adjudication evidence exceeds 32 items"));
        }
        let mut evidence = BTreeSet::new();
        for id in &self.evidence_ids {
            non_empty(id, "feedback adjudication evidence ID")?;
            if !evidence.insert(id) {
                return Err(invalid("feedback adjudication evidence IDs must be unique"));
            }
        }
        if !(1..=30_000).contains(&self.deadline_ms) {
            return Err(invalid(
                "feedback adjudication deadline_ms must be within 1..30000",
            ));
        }
        Ok(())
    }
}

const fn default_memory_feedback_adjudication_deadline_ms() -> u64 {
    1_000
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MemoryFeedbackAdjudicationRecord {
    pub id: String,
    pub tenant_id: String,
    pub feedback_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub previous_adjudication_id: Option<String>,
    pub previous_revision: u64,
    pub previous_revision_commit_seq: u64,
    pub revision: u64,
    pub disposition: MemoryFeedbackDisposition,
    pub reviewer_subject: String,
    pub authority: MemoryFeedbackAuthority,
    pub policy_generation: u64,
    pub security_context_digest: cognivium_common::Digest,
    pub reason: String,
    pub evidence_ids: Vec<String>,
    pub commit_seq: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MemoryFeedbackAdjudicationState {
    pub tenant_id: String,
    pub feedback_id: String,
    pub disposition: MemoryFeedbackDisposition,
    pub revision: u64,
    pub revision_commit_seq: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub adjudication_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct MemoryFeedbackAdjudicationCursor {
    pub revision: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct MemoryFeedbackAdjudicationSearchRequest {
    #[serde(default)]
    pub after: Option<MemoryFeedbackAdjudicationCursor>,
    #[serde(default = "default_memory_feedback_adjudication_limit")]
    pub limit: usize,
    #[serde(default = "default_memory_feedback_adjudication_deadline_ms")]
    pub deadline_ms: u64,
}

impl MemoryFeedbackAdjudicationSearchRequest {
    pub fn validate(&self) -> Result<()> {
        if let Some(after) = &self.after {
            positive(after.revision, "feedback adjudication cursor revision")?;
            if after.revision > MAX_MEMORY_FEEDBACK_ADJUDICATIONS as u64 {
                return Err(invalid("feedback adjudication cursor revision exceeds 64"));
            }
        }
        if !(1..=MAX_MEMORY_FEEDBACK_ADJUDICATIONS).contains(&self.limit) {
            return Err(invalid(
                "feedback adjudication search limit must be within 1..64",
            ));
        }
        if !(1..=30_000).contains(&self.deadline_ms) {
            return Err(invalid(
                "feedback adjudication search deadline_ms must be within 1..30000",
            ));
        }
        Ok(())
    }
}

const fn default_memory_feedback_adjudication_limit() -> usize {
    32
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MemoryFeedbackAdjudicationSearchResponse {
    pub records: Vec<MemoryFeedbackAdjudicationRecord>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_after: Option<MemoryFeedbackAdjudicationCursor>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum MemoryConsolidationMode {
    DeriveLesson,
    ReinforceProcedure,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct MemoryConsolidationRequest {
    #[serde(default)]
    pub id: Option<String>,
    pub mode: MemoryConsolidationMode,
    pub source_memories: Vec<MemoryVersionRef>,
    pub agent_id: String,
    pub content: serde_json::Value,
    #[serde(default)]
    pub text: String,
    #[serde(default)]
    pub event_time: Option<TimestampMillis>,
    #[serde(default = "default_memory_consolidation_deadline_ms")]
    pub deadline_ms: u64,
}

impl MemoryConsolidationRequest {
    pub fn validate(&self) -> Result<()> {
        if let Some(id) = &self.id {
            non_empty(id, "consolidated memory ID")?;
        }
        if self.source_memories.is_empty()
            || self.source_memories.len() > MAX_MEMORY_CONSOLIDATION_SOURCES
        {
            return Err(invalid("memory consolidation sources must be within 1..64"));
        }
        let mut sources = BTreeSet::new();
        for source in &self.source_memories {
            source.validate()?;
            if !sources.insert(source) {
                return Err(invalid("memory consolidation sources must be unique"));
            }
        }
        non_empty(&self.agent_id, "memory consolidation agent ID")?;
        if self.content.is_null() {
            return Err(invalid("memory consolidation content is required"));
        }
        let mut content_bytes = JsonByteCounter::default();
        serde_json::to_writer(&mut content_bytes, &self.content).map_err(|error| {
            invalid(format!("memory consolidation content is invalid: {error}"))
        })?;
        if content_bytes.bytes > 1024 * 1024 {
            return Err(invalid("memory consolidation content exceeds 1 MiB"));
        }
        if self.text.len() > 1024 * 1024 {
            return Err(invalid("memory consolidation text exceeds 1 MiB"));
        }
        if !(1..=60_000).contains(&self.deadline_ms) {
            return Err(invalid(
                "memory consolidation deadline_ms must be within 1..60000",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Default)]
struct JsonByteCounter {
    bytes: usize,
}

impl Write for JsonByteCounter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.bytes = self
            .bytes
            .checked_add(bytes.len())
            .ok_or_else(|| io::Error::other("JSON byte count overflow"))?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

const fn default_memory_consolidation_deadline_ms() -> u64 {
    5_000
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MemoryConsolidationRecord {
    pub id: String,
    pub tenant_id: String,
    pub mode: MemoryConsolidationMode,
    pub source_memories: Vec<MemoryVersionRef>,
    pub feedback_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub feedback_adjudication_ids: Vec<String>,
    pub execution_receipt_ids: Vec<String>,
    pub evidence_ids: Vec<String>,
    pub target_memory_id: String,
    pub target_memory_version: u64,
    pub authority_snapshot: u64,
    pub evaluated_at: TimestampMillis,
    pub policy_id: String,
    pub policy_version: u32,
    pub proof_digest: cognivium_common::Digest,
    pub commit_seq: u64,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum MemoryTextMode {
    Any,
    #[default]
    All,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct MemorySearchRequest {
    #[serde(default)]
    pub agent_id: Option<String>,
    #[serde(default)]
    pub kinds: Vec<MemoryKind>,
    #[serde(default)]
    pub text: Option<String>,
    #[serde(default)]
    pub text_mode: MemoryTextMode,
    #[serde(default)]
    pub event_from: Option<TimestampMillis>,
    #[serde(default)]
    pub event_to: Option<TimestampMillis>,
    #[serde(default)]
    pub snapshot_seq: Option<u64>,
    #[serde(default)]
    pub effective_at: Option<TimestampMillis>,
    #[serde(default = "default_limit")]
    pub limit: usize,
    #[serde(default = "default_memory_max_candidates")]
    pub max_candidates: usize,
    #[serde(default = "default_memory_deadline_ms")]
    pub deadline_ms: u64,
    #[serde(default)]
    pub trace: bool,
}

impl Default for MemorySearchRequest {
    fn default() -> Self {
        Self {
            agent_id: None,
            kinds: Vec::new(),
            text: None,
            text_mode: MemoryTextMode::All,
            event_from: None,
            event_to: None,
            snapshot_seq: None,
            effective_at: None,
            limit: default_limit(),
            max_candidates: default_memory_max_candidates(),
            deadline_ms: default_memory_deadline_ms(),
            trace: false,
        }
    }
}

impl MemorySearchRequest {
    pub fn validate(&self) -> Result<()> {
        if let Some(agent_id) = &self.agent_id {
            non_empty(agent_id, "agent ID")?;
        }
        if self.kinds.len() > 4 {
            return Err(invalid("memory kinds exceed the supported set"));
        }
        let mut kinds = self.kinds.clone();
        kinds.sort_unstable();
        kinds.dedup();
        if kinds.len() != self.kinds.len() {
            return Err(invalid("memory kinds cannot contain duplicates"));
        }
        if let Some(text) = &self.text
            && (text.trim().is_empty() || text.len() > 1024 * 1024)
        {
            return Err(invalid("memory search text is empty or exceeds 1 MiB"));
        }
        if let (Some(start), Some(end)) = (self.event_from, self.event_to)
            && start >= end
        {
            return Err(invalid("memory event range must be non-empty"));
        }
        if self.limit == 0 || self.limit > 1_000 {
            return Err(invalid("memory search limit must be within 1..1000"));
        }
        if self.max_candidates == 0 || self.max_candidates > 100_000 {
            return Err(invalid("memory max_candidates must be within 1..100000"));
        }
        if self.deadline_ms == 0 || self.deadline_ms > 30_000 {
            return Err(invalid("memory deadline_ms must be within 1..30000"));
        }
        Ok(())
    }
}

const fn default_memory_max_candidates() -> usize {
    10_000
}

const fn default_memory_deadline_ms() -> u64 {
    1_000
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MemorySearchTrace {
    pub access_operator: String,
    pub fulltext_generation: Option<u64>,
    pub fulltext_watermark: Option<u64>,
    pub temporal_generation: Option<u64>,
    pub temporal_watermark: Option<u64>,
    pub fulltext_candidates: Option<usize>,
    pub attribute_candidates: Option<usize>,
    pub temporal_candidates: Option<usize>,
    pub intersection_candidates: Option<usize>,
    pub authority_examined: usize,
    pub authority_matched: usize,
    pub expired_filtered: usize,
    pub fallback_reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct MemorySearchResponse {
    pub snapshot_seq: u64,
    pub effective_at: TimestampMillis,
    pub records: Vec<MemoryRecord>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trace: Option<MemorySearchTrace>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct MemoryExpiryCursor {
    pub expires_at: TimestampMillis,
    pub memory_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct MemoryTtlReapRequest {
    #[serde(default)]
    pub cutoff: Option<TimestampMillis>,
    #[serde(default)]
    pub after: Option<MemoryExpiryCursor>,
    #[serde(default = "default_memory_ttl_reap_items")]
    pub max_items: usize,
    #[serde(default = "default_memory_ttl_reap_deadline_ms")]
    pub deadline_ms: u64,
}

impl Default for MemoryTtlReapRequest {
    fn default() -> Self {
        Self {
            cutoff: None,
            after: None,
            max_items: default_memory_ttl_reap_items(),
            deadline_ms: default_memory_ttl_reap_deadline_ms(),
        }
    }
}

impl MemoryTtlReapRequest {
    pub fn validate(&self, now: TimestampMillis) -> Result<()> {
        if self.cutoff.is_some_and(|cutoff| cutoff > now) {
            return Err(invalid("memory TTL cutoff cannot be in the future"));
        }
        if let Some(after) = &self.after {
            non_empty(&after.memory_id, "memory TTL cursor ID")?;
        }
        if !(1..=1_000).contains(&self.max_items) {
            return Err(invalid("memory TTL max_items must be within 1..1000"));
        }
        if !(1..=60_000).contains(&self.deadline_ms) {
            return Err(invalid("memory TTL deadline_ms must be within 1..60000"));
        }
        Ok(())
    }
}

const fn default_memory_ttl_reap_items() -> usize {
    100
}

const fn default_memory_ttl_reap_deadline_ms() -> u64 {
    1_000
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MemoryTtlReapResponse {
    pub batch_id: String,
    pub request_digest: String,
    pub candidate_digest: String,
    pub cutoff: TimestampMillis,
    pub scanned: usize,
    pub reaped: usize,
    pub concurrent_skips: usize,
    pub commit_seq: u64,
    pub last_commit_seq: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_after: Option<MemoryExpiryCursor>,
    pub deadline_exhausted: bool,
    pub idempotent_replay: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(deny_unknown_fields)]
pub struct ArtifactRetentionCursor {
    pub retention_until: TimestampMillis,
    pub artifact_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ArtifactRetentionReapRequest {
    pub cutoff: TimestampMillis,
    #[serde(default)]
    pub after: Option<ArtifactRetentionCursor>,
    #[serde(default = "default_artifact_retention_reap_items")]
    pub max_artifacts: usize,
    #[serde(default = "default_artifact_retention_dependencies")]
    pub max_dependencies_per_artifact: usize,
    #[serde(default = "default_artifact_retention_deadline_ms")]
    pub deadline_ms: u64,
}

impl ArtifactRetentionReapRequest {
    pub fn validate(&self, now: TimestampMillis) -> Result<()> {
        if self.cutoff <= 0 || self.cutoff > now {
            return Err(invalid(
                "artifact retention cutoff must be positive and cannot be in the future",
            ));
        }
        if let Some(after) = &self.after {
            if after.retention_until <= 0 {
                return Err(invalid(
                    "artifact retention cursor timestamp must be positive",
                ));
            }
            non_empty(&after.artifact_id, "artifact retention cursor ID")?;
        }
        if !(1..=1_000).contains(&self.max_artifacts) {
            return Err(invalid(
                "artifact retention max_artifacts must be within 1..1000",
            ));
        }
        if !(1..=100_000).contains(&self.max_dependencies_per_artifact) {
            return Err(invalid(
                "artifact retention max_dependencies_per_artifact must be within 1..100000",
            ));
        }
        if !(1..=60_000).contains(&self.deadline_ms) {
            return Err(invalid(
                "artifact retention deadline_ms must be within 1..60000",
            ));
        }
        Ok(())
    }
}

const fn default_artifact_retention_reap_items() -> usize {
    100
}

const fn default_artifact_retention_dependencies() -> usize {
    10_000
}

const fn default_artifact_retention_deadline_ms() -> u64 {
    1_000
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ArtifactRetentionReapResponse {
    pub cutoff: TimestampMillis,
    pub scanned: usize,
    pub reaped: usize,
    pub concurrent_skips: usize,
    pub legal_hold_skips: usize,
    pub dependency_limit_skips: usize,
    pub expired_claims: usize,
    pub deleted_chunks: usize,
    /// Durable deletion-ledger IDs created by this page, in candidate order.
    #[serde(default)]
    pub deletion_ids: Vec<String>,
    pub last_commit_seq: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_after: Option<ArtifactRetentionCursor>,
    pub deadline_exhausted: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ProvenanceWriteRequest {
    #[serde(default)]
    pub id: Option<String>,
    pub kind: String,
    pub external_id: String,
    pub version: String,
    pub digest: String,
    #[serde(default)]
    pub uri: Option<String>,
    pub producer_system: String,
}

impl ProvenanceWriteRequest {
    pub fn validate(&self) -> Result<()> {
        if let Some(id) = &self.id {
            non_empty(id, "provenance ID")?;
        }
        non_empty(&self.kind, "provenance kind")?;
        non_empty(&self.external_id, "external ID")?;
        non_empty(&self.version, "provenance version")?;
        non_empty(&self.producer_system, "producer system")?;
        if let Some(uri) = &self.uri {
            non_empty(uri, "provenance URI")?;
        }
        digest(&self.digest)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ExternalProvenanceRef {
    pub id: String,
    pub tenant_id: String,
    pub kind: String,
    pub external_id: String,
    pub version: String,
    pub digest: String,
    pub uri: Option<String>,
    pub producer_system: String,
    pub commit_seq: u64,
}

impl ExternalProvenanceRef {
    pub fn validate(&self) -> Result<()> {
        non_empty(&self.id, "provenance ID")?;
        non_empty(&self.tenant_id, "provenance tenant")?;
        non_empty(&self.kind, "provenance kind")?;
        non_empty(&self.external_id, "external ID")?;
        non_empty(&self.version, "provenance version")?;
        non_empty(&self.producer_system, "producer system")?;
        if let Some(uri) = &self.uri {
            non_empty(uri, "provenance URI")?;
        }
        digest(&self.digest)?;
        positive(self.commit_seq, "provenance commit sequence")
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ExecutionReceiptWriteRequest {
    #[serde(default)]
    pub id: Option<String>,
    pub invocation_id: String,
    pub producer_system: String,
    pub started_at: TimestampMillis,
    pub finished_at: TimestampMillis,
    pub input_digest: String,
    pub output_digest: String,
    #[serde(default)]
    pub external_provenance_ids: Vec<String>,
    #[serde(default)]
    pub knowledge_snapshot: Option<u64>,
    pub status: String,
    #[serde(default)]
    pub signature: Option<String>,
}

impl ExecutionReceiptWriteRequest {
    pub fn validate(&self) -> Result<()> {
        if let Some(id) = &self.id {
            non_empty(id, "execution receipt ID")?;
        }
        non_empty(&self.invocation_id, "invocation ID")?;
        non_empty(&self.producer_system, "producer system")?;
        non_empty(&self.status, "execution status")?;
        if self.finished_at < self.started_at {
            return Err(invalid("finished_at is before started_at"));
        }
        digest(&self.input_digest)?;
        digest(&self.output_digest)?;
        bounded_strings(&self.external_provenance_ids, "provenance ID")?;
        let mut provenance = BTreeSet::new();
        for id in &self.external_provenance_ids {
            if !provenance.insert(id) {
                return Err(invalid("execution provenance IDs must be unique"));
            }
        }
        if let Some(signature) = &self.signature {
            non_empty(signature, "execution signature")?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ExecutionReceipt {
    pub id: String,
    pub tenant_id: String,
    pub invocation_id: String,
    pub producer_system: String,
    pub started_at: TimestampMillis,
    pub finished_at: TimestampMillis,
    pub input_digest: String,
    pub output_digest: String,
    pub external_provenance_ids: Vec<String>,
    pub knowledge_snapshot: Option<u64>,
    pub status: String,
    pub signature: Option<String>,
    pub commit_seq: u64,
}

impl ExecutionReceipt {
    pub fn validate(&self) -> Result<()> {
        non_empty(&self.id, "execution receipt ID")?;
        non_empty(&self.tenant_id, "execution receipt tenant")?;
        non_empty(&self.invocation_id, "invocation ID")?;
        non_empty(&self.producer_system, "producer system")?;
        non_empty(&self.status, "execution status")?;
        if self.finished_at < self.started_at {
            return Err(invalid("finished_at is before started_at"));
        }
        digest(&self.input_digest)?;
        digest(&self.output_digest)?;
        bounded_strings(&self.external_provenance_ids, "provenance ID")?;
        let mut provenance = BTreeSet::new();
        for id in &self.external_provenance_ids {
            if !provenance.insert(id) {
                return Err(invalid("execution provenance IDs must be unique"));
            }
        }
        if let Some(signature) = &self.signature {
            non_empty(signature, "execution signature")?;
        }
        positive(self.commit_seq, "execution receipt commit sequence")
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ManagedWriteResponse {
    pub id: String,
    pub version: u64,
    pub commit_seq: u64,
    pub trace_id: String,
    pub idempotent_replay: bool,
}

fn non_empty(value: &str, field: &str) -> Result<()> {
    if value.trim().is_empty() || value.len() > MAX_IDENTIFIER_BYTES {
        return Err(invalid(format!(
            "{field} is empty or exceeds {MAX_IDENTIFIER_BYTES} bytes"
        )));
    }
    Ok(())
}

fn bounded_text(value: &str, maximum_bytes: usize, field: &str) -> Result<()> {
    if value.trim().is_empty() || value.len() > maximum_bytes {
        return Err(invalid(format!(
            "{field} is empty or exceeds {maximum_bytes} bytes"
        )));
    }
    Ok(())
}

fn positive(value: u64, field: &str) -> Result<()> {
    if value == 0 {
        return Err(invalid(format!("{field} must be positive")));
    }
    Ok(())
}

fn bounded_strings(values: &[String], field: &str) -> Result<()> {
    if values.len() > 1024 {
        return Err(invalid(format!("too many {field} values")));
    }
    for value in values {
        non_empty(value, field)?;
    }
    Ok(())
}

fn digest(value: &str) -> Result<()> {
    let Some((algorithm, encoded)) = value.split_once(':') else {
        return Err(invalid("digest must include an algorithm prefix"));
    };
    if algorithm.is_empty() || encoded.len() < 8 || encoded.len() > 512 {
        return Err(invalid("digest format is invalid"));
    }
    Ok(())
}

fn validate_artifact_retention(
    retention_class: &Option<String>,
    retention_until: Option<TimestampMillis>,
    allow_legacy_class_only: bool,
) -> Result<()> {
    if retention_class.is_none() && retention_until.is_some() {
        return Err(invalid("artifact retention_until requires retention_class"));
    }
    if retention_class.is_some() && retention_until.is_none() && !allow_legacy_class_only {
        return Err(invalid(
            "artifact retention_class and retention_until must be set together",
        ));
    }
    if let Some(value) = retention_class {
        non_empty(value, "artifact retention class")?;
    }
    if retention_until.is_some_and(|value| value <= 0) {
        return Err(invalid("artifact retention_until must be positive"));
    }
    Ok(())
}

fn invalid(message: impl Into<String>) -> StableError {
    StableError::new("INVALID_RESOURCE", message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn working_memory_requires_future_expiry() {
        let request = MemoryWriteRequest {
            id: None,
            kind: MemoryKind::Working,
            agent_id: "agent-a".into(),
            content: serde_json::json!({"task": "inspect"}),
            text: String::new(),
            source_digest: None,
            provenance_ids: Vec::new(),
            event_time: None,
            expires_at: Some(99),
            expected_version: None,
        };
        assert!(request.validate(100).is_err());
    }

    #[test]
    fn memory_ttl_reap_request_is_strict_bounded_and_compatible_by_default() {
        let request: MemoryTtlReapRequest = serde_json::from_value(serde_json::json!({})).unwrap();
        assert_eq!(request, MemoryTtlReapRequest::default());
        assert!(request.validate(10).is_ok());
        assert!(
            serde_json::from_value::<MemoryTtlReapRequest>(serde_json::json!({
                "unexpected": true
            }))
            .is_err()
        );
        assert!(
            MemoryTtlReapRequest {
                cutoff: Some(11),
                ..MemoryTtlReapRequest::default()
            }
            .validate(10)
            .is_err()
        );
    }

    fn feedback_request() -> MemoryFeedbackWriteRequest {
        MemoryFeedbackWriteRequest {
            target: MemoryFeedbackTarget::Memory {
                memory_id: "memory-a".into(),
                version: 3,
            },
            actor_kind: MemoryFeedbackActorKind::User,
            signal: MemoryFeedbackSignal::Helpful,
            reason: "explicitly useful result".into(),
            evidence_ids: vec!["evidence-a".into()],
            execution_receipt_id: None,
        }
    }

    #[test]
    fn memory_feedback_wire_is_strict_bounded_and_task_bound() {
        assert!(feedback_request().validate().is_ok());
        let mut task = feedback_request();
        task.signal = MemoryFeedbackSignal::TaskSucceeded;
        assert!(task.validate().is_err());
        task.execution_receipt_id = Some("receipt-a".into());
        assert!(task.validate().is_ok());

        let mut duplicate = feedback_request();
        duplicate.evidence_ids.push("evidence-a".into());
        assert!(duplicate.validate().is_err());

        let mut exact = feedback_request();
        exact.reason = "x".repeat(MAX_MEMORY_FEEDBACK_REASON_BYTES);
        assert!(exact.validate().is_ok());
        exact.reason.push('x');
        assert!(exact.validate().is_err());

        assert!(
            serde_json::from_value::<MemoryFeedbackWriteRequest>(serde_json::json!({
                "target":{"target_type":"memory","memory_id":"memory-a","version":3},
                "actor_kind":"user",
                "signal":"helpful",
                "reason":"ok",
                "authority":"reviewed"
            }))
            .is_err()
        );
    }

    #[test]
    fn memory_feedback_target_and_search_cursor_fail_closed() {
        let query = MemoryFeedbackTarget::QueryAnswer {
            query_digest: "blake3:12345678".into(),
            answer_digest: "sha256:abcdefgh".into(),
            snapshot_seq: 0,
        };
        assert!(query.validate().is_ok());
        assert!(
            MemoryFeedbackTarget::Claim {
                claim_id: "claim-a".into(),
                system_from: 0,
            }
            .validate()
            .is_err()
        );
        assert!(
            MemoryFeedbackSearchRequest {
                target: query.clone(),
                after: None,
                limit: MAX_MEMORY_FEEDBACK_PER_TARGET,
                deadline_ms: 30_000,
            }
            .validate()
            .is_ok()
        );
        assert!(
            MemoryFeedbackSearchRequest {
                target: query,
                after: Some(MemoryFeedbackCursor {
                    commit_seq: 0,
                    feedback_id: "feedback-a".into(),
                }),
                limit: 1,
                deadline_ms: 1,
            }
            .validate()
            .is_err()
        );
    }

    #[test]
    fn memory_feedback_adjudication_wire_is_strict_and_bounded() {
        let mut request = MemoryFeedbackAdjudicationRequest {
            disposition: MemoryFeedbackDisposition::Invalidated,
            expected_revision: 0,
            expected_revision_commit_seq: 7,
            reason: "independent evidence disproves the signal".into(),
            evidence_ids: vec!["evidence-a".into()],
            deadline_ms: 30_000,
        };
        assert!(request.validate().is_ok());
        request.evidence_ids.push("evidence-a".into());
        assert!(request.validate().is_err());
        request.evidence_ids.pop();
        request.reason = "x".repeat(MAX_MEMORY_FEEDBACK_REASON_BYTES);
        assert!(request.validate().is_ok());
        request.reason.push('x');
        assert!(request.validate().is_err());
        request.reason = "valid".into();
        request.expected_revision_commit_seq = 0;
        assert!(request.validate().is_err());
        assert!(
            serde_json::from_value::<MemoryFeedbackAdjudicationRequest>(serde_json::json!({
                "disposition":"revoked",
                "expected_revision":0,
                "expected_revision_commit_seq":7,
                "reason":"credential revoked",
                "reviewer_subject":"forged"
            }))
            .is_err()
        );

        let search: MemoryFeedbackAdjudicationSearchRequest =
            serde_json::from_value(serde_json::json!({})).unwrap();
        assert_eq!(search.limit, 32);
        assert!(search.validate().is_ok());
        assert!(
            MemoryFeedbackAdjudicationSearchRequest {
                after: Some(MemoryFeedbackAdjudicationCursor { revision: 65 }),
                limit: 1,
                deadline_ms: 1,
            }
            .validate()
            .is_err()
        );
    }

    #[test]
    fn memory_consolidation_sources_are_unique_and_bounded() {
        let sources = (1..=MAX_MEMORY_CONSOLIDATION_SOURCES)
            .map(|version| MemoryVersionRef {
                memory_id: format!("memory-{version}"),
                version: version as u64,
            })
            .collect::<Vec<_>>();
        let mut request = MemoryConsolidationRequest {
            id: Some("consolidation-a".into()),
            mode: MemoryConsolidationMode::DeriveLesson,
            source_memories: sources,
            agent_id: "agent-a".into(),
            content: serde_json::json!({"lesson":"verify before acting"}),
            text: "verify before acting".into(),
            event_time: Some(7),
            deadline_ms: 60_000,
        };
        assert!(request.validate().is_ok());
        request
            .source_memories
            .push(request.source_memories[0].clone());
        assert!(request.validate().is_err());
        request.source_memories.pop();
        request.source_memories[1] = request.source_memories[0].clone();
        assert!(request.validate().is_err());
        request.source_memories[1].memory_id = "memory-2".into();
        request.content = serde_json::Value::String("x".repeat(1024 * 1024 - 2));
        assert!(request.validate().is_ok());
        request.content = serde_json::Value::String("x".repeat(1024 * 1024 - 1));
        assert!(request.validate().is_err());
    }

    #[test]
    fn memory_feedback_record_has_frozen_cross_architecture_json() {
        let record = MemoryFeedbackRecord {
            id: "feedback-a".into(),
            tenant_id: "tenant-a".into(),
            target: MemoryFeedbackTarget::Memory {
                memory_id: "memory-a".into(),
                version: 3,
            },
            actor_kind: MemoryFeedbackActorKind::Reviewer,
            actor_subject: "reviewer-a".into(),
            authority: MemoryFeedbackAuthority::Reviewed,
            policy_generation: 9,
            security_context_digest: cognivium_common::Digest::from_blake3_bytes([7; 32]),
            signal: MemoryFeedbackSignal::Correct,
            reason: "independently checked".into(),
            evidence_ids: vec!["evidence-a".into()],
            execution_receipt_id: None,
            commit_seq: 11,
        };
        assert_eq!(
            serde_json::to_string(&record).unwrap(),
            r#"{"id":"feedback-a","tenant_id":"tenant-a","target":{"target_type":"memory","memory_id":"memory-a","version":3},"actor_kind":"reviewer","actor_subject":"reviewer-a","authority":"reviewed","policy_generation":9,"security_context_digest":{"algorithm":"blake3","value":"0707070707070707070707070707070707070707070707070707070707070707"},"signal":"correct","reason":"independently checked","evidence_ids":["evidence-a"],"execution_receipt_id":null,"commit_seq":11}"#
        );
    }

    #[test]
    fn artifact_retention_fields_are_paired_and_legacy_json_remains_valid() {
        let legacy: ResourcePayload = serde_json::from_value(serde_json::json!({
            "kind": "artifact",
            "uri": "file:///evidence.bin",
            "content_digest": "blake3:01234567",
            "mime_type": "application/octet-stream"
        }))
        .unwrap();
        assert!(legacy.validate().is_ok());

        let missing_deadline: ResourcePayload = serde_json::from_value(serde_json::json!({
            "kind": "artifact",
            "uri": "file:///evidence.bin",
            "content_digest": "blake3:01234567",
            "mime_type": "application/octet-stream",
            "retention_class": "short"
        }))
        .unwrap();
        assert_eq!(
            missing_deadline.validate().unwrap_err().code,
            "INVALID_RESOURCE"
        );
        assert!(missing_deadline.validate_persisted().is_ok());

        let retained: ResourcePayload = serde_json::from_value(serde_json::json!({
            "kind": "artifact",
            "uri": "file:///evidence.bin",
            "content_digest": "blake3:01234567",
            "mime_type": "application/octet-stream",
            "retention_class": "short",
            "retention_until": 123,
            "legal_hold": true
        }))
        .unwrap();
        assert!(retained.validate().is_ok());
    }

    #[test]
    fn artifact_retention_reap_request_is_strict_and_bounded() {
        let request: ArtifactRetentionReapRequest =
            serde_json::from_value(serde_json::json!({"cutoff": 10})).unwrap();
        assert_eq!(request.max_artifacts, 100);
        assert_eq!(request.max_dependencies_per_artifact, 10_000);
        assert_eq!(request.deadline_ms, 1_000);
        assert!(request.validate(10).is_ok());
        assert!(
            serde_json::from_value::<ArtifactRetentionReapRequest>(serde_json::json!({
                "cutoff": 10,
                "unexpected": true
            }))
            .is_err()
        );
        assert!(
            ArtifactRetentionReapRequest {
                cutoff: 11,
                after: None,
                max_artifacts: 100,
                max_dependencies_per_artifact: 10_000,
                deadline_ms: 1_000,
            }
            .validate(10)
            .is_err()
        );
    }

    #[test]
    fn receipt_rejects_reversed_time() {
        let mut request = ExecutionReceiptWriteRequest {
            id: None,
            invocation_id: "inv-1".into(),
            producer_system: "runtime".into(),
            started_at: 2,
            finished_at: 1,
            input_digest: "sha256:12345678".into(),
            output_digest: "sha256:12345678".into(),
            external_provenance_ids: Vec::new(),
            knowledge_snapshot: None,
            status: "failed".into(),
            signature: None,
        };
        assert!(request.validate().is_err());
        request.finished_at = 3;
        request.external_provenance_ids = vec!["provenance-a".into(), "provenance-a".into()];
        assert!(request.validate().is_err());
        request.external_provenance_ids.pop();
        request.signature = Some(String::new());
        assert!(request.validate().is_err());
        assert!(
            serde_json::from_value::<ExecutionReceiptWriteRequest>(serde_json::json!({
                "invocation_id":"inv-1",
                "producer_system":"runtime",
                "started_at":1,
                "finished_at":2,
                "input_digest":"sha256:12345678",
                "output_digest":"sha256:12345678",
                "status":"succeeded",
                "unknown":true
            }))
            .is_err()
        );
    }
}
