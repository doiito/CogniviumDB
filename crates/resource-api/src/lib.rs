#![forbid(unsafe_code)]

use std::collections::BTreeMap;

use cognivium_common::{Result, StableError};
use serde::{Deserialize, Serialize};

pub type TimestampMillis = i64;

pub const MAX_IDENTIFIER_BYTES: usize = 4_096;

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
    pub cutoff: TimestampMillis,
    pub scanned: usize,
    pub reaped: usize,
    pub concurrent_skips: usize,
    pub last_commit_seq: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_after: Option<MemoryExpiryCursor>,
    pub deadline_exhausted: bool,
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
pub struct ProvenanceWriteRequest {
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
        non_empty(&self.kind, "provenance kind")?;
        non_empty(&self.external_id, "external ID")?;
        non_empty(&self.version, "provenance version")?;
        non_empty(&self.producer_system, "producer system")?;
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

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ExecutionReceiptWriteRequest {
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
        non_empty(&self.invocation_id, "invocation ID")?;
        non_empty(&self.producer_system, "producer system")?;
        non_empty(&self.status, "execution status")?;
        if self.finished_at < self.started_at {
            return Err(invalid("finished_at is before started_at"));
        }
        digest(&self.input_digest)?;
        digest(&self.output_digest)?;
        bounded_strings(&self.external_provenance_ids, "provenance ID")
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
        let request = ExecutionReceiptWriteRequest {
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
    }
}
