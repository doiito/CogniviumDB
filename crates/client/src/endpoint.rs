use crate::ClientError;

const MAX_PATH_SEGMENT_BYTES: usize = 4096;
const MAX_QUERY_VALUE_BYTES: usize = 16 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HttpMethod {
    Get,
    Post,
    Delete,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BodyPolicy {
    Required,
    Forbidden,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Endpoint {
    method: HttpMethod,
    path_and_query: String,
    requires_idempotency: bool,
    body_policy: BodyPolicy,
    requires_approval: bool,
}

impl Endpoint {
    pub fn readiness() -> Self {
        Self::fixed(
            HttpMethod::Get,
            "/health/ready",
            false,
            BodyPolicy::Forbidden,
        )
    }

    pub fn metrics() -> Self {
        Self::fixed(HttpMethod::Get, "/metrics", false, BodyPolicy::Forbidden)
    }

    pub fn ingest() -> Self {
        Self::fixed(
            HttpMethod::Post,
            "/v1/knowledge/external-observations",
            true,
            BodyPolicy::Required,
        )
    }

    pub fn graph_rag() -> Self {
        Self::fixed(
            HttpMethod::Post,
            "/v1/retrieval/graph-rag",
            false,
            BodyPolicy::Required,
        )
    }

    pub fn build_index_generation() -> Self {
        Self::fixed(
            HttpMethod::Post,
            "/v1/indexes/generations",
            true,
            BodyPolicy::Required,
        )
    }

    pub fn active_index_generation(index_id: &str) -> Result<Self, ClientError> {
        Ok(Self::fixed(
            HttpMethod::Get,
            format!(
                "/v1/indexes/{}/active-generation",
                encode_path_segment(index_id)?
            ),
            false,
            BodyPolicy::Forbidden,
        ))
    }

    pub fn index_generation(index_id: &str, generation: u64) -> Result<Self, ClientError> {
        if generation == 0 {
            return Err(ClientError::request("index generation must be nonzero"));
        }
        Ok(Self::fixed(
            HttpMethod::Get,
            format!(
                "/v1/indexes/{}/generations/{generation}",
                encode_path_segment(index_id)?
            ),
            false,
            BodyPolicy::Forbidden,
        ))
    }

    pub fn activate_index_generation(index_id: &str) -> Result<Self, ClientError> {
        Self::index_mutation(index_id, "activate")
    }

    pub fn rollback_index_generation(index_id: &str) -> Result<Self, ClientError> {
        Self::index_mutation(index_id, "rollback")
    }

    pub fn reclaim_index_generations(index_id: &str) -> Result<Self, ClientError> {
        Self::index_mutation(index_id, "reclaim")
    }

    fn index_mutation(index_id: &str, operation: &str) -> Result<Self, ClientError> {
        Ok(Self::fixed(
            HttpMethod::Post,
            format!("/v1/indexes/{}/{operation}", encode_path_segment(index_id)?),
            true,
            BodyPolicy::Required,
        ))
    }

    pub fn verify_answer() -> Self {
        Self::fixed(
            HttpMethod::Post,
            "/v1/knowledge/verify-answer",
            false,
            BodyPolicy::Required,
        )
    }

    pub fn batch_transition_claims() -> Self {
        Self::fixed(
            HttpMethod::Post,
            "/v1/knowledge/claims/batch-transitions",
            true,
            BodyPolicy::Required,
        )
    }

    pub fn open_contradiction() -> Self {
        Self::fixed(
            HttpMethod::Post,
            "/v1/knowledge/contradictions",
            true,
            BodyPolicy::Required,
        )
    }

    pub fn resolve_contradiction(id: &str) -> Result<Self, ClientError> {
        Ok(Self::fixed(
            HttpMethod::Post,
            format!(
                "/v1/knowledge/contradictions/{}/resolutions",
                encode_path_segment(id)?
            ),
            true,
            BodyPolicy::Required,
        ))
    }

    pub fn get_contradiction(id: &str, snapshot_seq: Option<u64>) -> Result<Self, ClientError> {
        let mut path = format!("/v1/knowledge/contradictions/{}", encode_path_segment(id)?);
        if let Some(snapshot_seq) = snapshot_seq {
            path.push_str("?snapshot_seq=");
            path.push_str(&snapshot_seq.to_string());
        }
        Ok(Self::fixed(
            HttpMethod::Get,
            path,
            false,
            BodyPolicy::Forbidden,
        ))
    }

    pub fn contradictions_for_claim(
        claim_id: &str,
        include_resolved: bool,
        after: Option<&str>,
        max_rows: usize,
    ) -> Result<Self, ClientError> {
        if max_rows == 0 || max_rows > 256 {
            return Err(ClientError::InvalidRequest(
                "contradiction max_rows must be within 1..256".into(),
            ));
        }
        let mut path = format!(
            "/v1/knowledge/contradictions?claim_id={}&include_resolved={include_resolved}&max_rows={max_rows}",
            encode_query_value(claim_id)?
        );
        if let Some(after) = after {
            path.push_str("&after=");
            path.push_str(&encode_query_value(after)?);
        }
        Ok(Self::fixed(
            HttpMethod::Get,
            path,
            false,
            BodyPolicy::Forbidden,
        ))
    }

    pub fn query() -> Self {
        Self::fixed(HttpMethod::Post, "/v1/query", false, BodyPolicy::Required)
    }

    pub fn query_sql() -> Self {
        Self::fixed(
            HttpMethod::Post,
            "/v1/query/sql",
            false,
            BodyPolicy::Required,
        )
    }

    pub fn query_page() -> Self {
        Self::fixed(
            HttpMethod::Post,
            "/v1/query/pages",
            false,
            BodyPolicy::Required,
        )
    }

    pub fn schema_page(
        kind: crate::SchemaCatalogKind,
        request: &crate::SchemaPageRequest,
    ) -> Result<Self, ClientError> {
        request.validate()?;
        let mut query = vec![
            format!("limit={}", request.limit),
            format!("maximum_output_bytes={}", request.maximum_output_bytes),
            format!("deadline_ms={}", request.deadline_ms),
        ];
        if let Some(continuation) = request.continuation.as_deref() {
            query.push(format!(
                "continuation={}",
                encode_query_value(continuation)?
            ));
        }
        Ok(Self::with_query(
            HttpMethod::Get,
            kind.path(),
            query,
            false,
            BodyPolicy::Forbidden,
        ))
    }

    pub fn semantic_derived_page(
        document_id: &str,
        request: &crate::SemanticDerivedPageRequest,
    ) -> Result<Self, ClientError> {
        request.validate()?;
        let mut query = Vec::new();
        if let Some(snapshot) = request.snapshot_seq {
            query.push(format!("snapshot_seq={snapshot}"));
        }
        query.extend([
            format!("limit={}", request.limit),
            format!("maximum_examined={}", request.maximum_examined),
            format!("maximum_output_bytes={}", request.maximum_output_bytes),
            format!("deadline_ms={}", request.deadline_ms),
        ]);
        if let Some(continuation) = request.continuation.as_deref() {
            query.push(format!(
                "continuation={}",
                encode_query_value(continuation)?
            ));
        }
        Ok(Self::with_query(
            HttpMethod::Get,
            &format!(
                "/v1/semantic/documents/{}/derived/pages",
                encode_path_segment(document_id)?
            ),
            query,
            false,
            BodyPolicy::Forbidden,
        ))
    }

    pub fn projection_rows_page(
        projection_set_id: &str,
        request: &crate::ProjectionRowsPageRequest,
    ) -> Result<Self, ClientError> {
        request.validate()?;
        let mut query = Vec::new();
        if let Some(generation) = request.generation {
            query.push(format!("generation={generation}"));
        }
        query.extend([
            format!("limit={}", request.limit),
            format!("maximum_examined={}", request.maximum_examined),
            format!("maximum_output_bytes={}", request.maximum_output_bytes),
            format!("deadline_ms={}", request.deadline_ms),
        ]);
        if let Some(continuation) = request.continuation.as_deref() {
            query.push(format!(
                "continuation={}",
                encode_query_value(continuation)?
            ));
        }
        Ok(Self::with_query(
            HttpMethod::Get,
            &format!(
                "/v1/projections/{}/rows/pages",
                encode_path_segment(projection_set_id)?
            ),
            query,
            false,
            BodyPolicy::Forbidden,
        ))
    }

    pub fn query_audit_history(
        request: &crate::QueryAuditReadRequest,
    ) -> Result<Self, ClientError> {
        request.validate()?;
        let mut path = format!(
            "/v1/audit/query-pages?after_seq={}&max_rows={}&max_materialized_bytes={}&deadline_ms={}",
            request.after_seq,
            request.max_rows,
            request.max_materialized_bytes,
            request.deadline_ms
        );
        if let Some(through_seq) = request.through_seq {
            path.push_str("&through_seq=");
            path.push_str(&through_seq.to_string());
        }
        Ok(Self::fixed(
            HttpMethod::Get,
            path,
            false,
            BodyPolicy::Forbidden,
        ))
    }

    pub fn upsert_resource() -> Self {
        Self::fixed(
            HttpMethod::Post,
            "/v1/resources",
            true,
            BodyPolicy::Required,
        )
    }

    pub fn get_resource(id: &str, snapshot_seq: Option<u64>) -> Result<Self, ClientError> {
        let mut path = format!("/v1/resources/{}", encode_path_segment(id)?);
        if let Some(snapshot_seq) = snapshot_seq {
            path.push_str("?snapshot_seq=");
            path.push_str(&snapshot_seq.to_string());
        }
        Ok(Self::fixed(
            HttpMethod::Get,
            path,
            false,
            BodyPolicy::Forbidden,
        ))
    }

    pub fn delete_resource(id: &str) -> Result<Self, ClientError> {
        Ok(Self::fixed(
            HttpMethod::Delete,
            format!("/v1/resources/{}", encode_path_segment(id)?),
            true,
            BodyPolicy::Required,
        ))
    }

    pub fn search_resources() -> Self {
        Self::fixed(
            HttpMethod::Post,
            "/v1/resources/search",
            false,
            BodyPolicy::Required,
        )
    }

    pub fn reap_retained_artifacts() -> Self {
        Self::fixed(
            HttpMethod::Post,
            "/v1/resources/maintenance/reap-retained",
            false,
            BodyPolicy::Required,
        )
    }

    pub fn get_deletion_record(id: &str) -> Result<Self, ClientError> {
        Ok(Self::fixed(
            HttpMethod::Get,
            format!("/v1/resources/deletions/{}", encode_path_segment(id)?),
            false,
            BodyPolicy::Forbidden,
        ))
    }

    pub fn establish_deletion_hold(id: &str) -> Result<Self, ClientError> {
        Ok(Self::approval(format!(
            "/v1/resources/deletions/{}/hold/establish",
            encode_path_segment(id)?
        )))
    }

    pub fn release_deletion_hold(id: &str) -> Result<Self, ClientError> {
        Ok(Self::approval(format!(
            "/v1/resources/deletions/{}/hold/release",
            encode_path_segment(id)?
        )))
    }

    pub fn upsert_memory() -> Self {
        Self::fixed(HttpMethod::Post, "/v1/memories", true, BodyPolicy::Required)
    }

    pub fn search_memories() -> Self {
        Self::fixed(
            HttpMethod::Post,
            "/v1/memories/search",
            false,
            BodyPolicy::Required,
        )
    }

    pub fn record_memory_feedback() -> Self {
        Self::fixed(
            HttpMethod::Post,
            "/v1/memory-feedback",
            true,
            BodyPolicy::Required,
        )
    }

    pub fn record_reviewed_memory_feedback() -> Self {
        Self::fixed(
            HttpMethod::Post,
            "/v1/memory-feedback/reviewed",
            true,
            BodyPolicy::Required,
        )
    }

    pub fn search_memory_feedback() -> Self {
        Self::fixed(
            HttpMethod::Post,
            "/v1/memory-feedback/search",
            false,
            BodyPolicy::Required,
        )
    }

    pub fn get_memory_feedback(id: &str) -> Result<Self, ClientError> {
        Ok(Self::fixed(
            HttpMethod::Get,
            format!("/v1/memory-feedback/{}", encode_path_segment(id)?),
            false,
            BodyPolicy::Forbidden,
        ))
    }

    pub fn adjudicate_memory_feedback(id: &str) -> Result<Self, ClientError> {
        Ok(Self::fixed(
            HttpMethod::Post,
            format!(
                "/v1/memory-feedback/{}/adjudications",
                encode_path_segment(id)?
            ),
            true,
            BodyPolicy::Required,
        ))
    }

    pub fn get_memory_feedback_adjudication(id: &str) -> Result<Self, ClientError> {
        Ok(Self::fixed(
            HttpMethod::Get,
            format!(
                "/v1/memory-feedback/{}/adjudication",
                encode_path_segment(id)?
            ),
            false,
            BodyPolicy::Forbidden,
        ))
    }

    pub fn search_memory_feedback_adjudications(id: &str) -> Result<Self, ClientError> {
        Ok(Self::fixed(
            HttpMethod::Post,
            format!(
                "/v1/memory-feedback/{}/adjudications/search",
                encode_path_segment(id)?
            ),
            false,
            BodyPolicy::Required,
        ))
    }

    pub fn consolidate_memory() -> Self {
        Self::fixed(
            HttpMethod::Post,
            "/v1/memory-consolidations",
            true,
            BodyPolicy::Required,
        )
    }

    pub fn get_memory_consolidation(id: &str) -> Result<Self, ClientError> {
        Ok(Self::fixed(
            HttpMethod::Get,
            format!("/v1/memory-consolidations/{}", encode_path_segment(id)?),
            false,
            BodyPolicy::Forbidden,
        ))
    }

    pub fn register_provenance() -> Self {
        Self::fixed(
            HttpMethod::Post,
            "/v1/provenance/refs",
            true,
            BodyPolicy::Required,
        )
    }

    pub fn get_provenance(id: &str) -> Result<Self, ClientError> {
        Ok(Self::fixed(
            HttpMethod::Get,
            format!("/v1/provenance/refs/{}", encode_path_segment(id)?),
            false,
            BodyPolicy::Forbidden,
        ))
    }

    pub fn record_execution() -> Self {
        Self::fixed(
            HttpMethod::Post,
            "/v1/execution-receipts",
            true,
            BodyPolicy::Required,
        )
    }

    pub fn get_execution(id: &str) -> Result<Self, ClientError> {
        Ok(Self::fixed(
            HttpMethod::Get,
            format!("/v1/execution-receipts/{}", encode_path_segment(id)?),
            false,
            BodyPolicy::Forbidden,
        ))
    }

    pub fn reap_expired_memories() -> Self {
        Self::fixed(
            HttpMethod::Post,
            "/v1/memories/maintenance/reap-expired",
            true,
            BodyPolicy::Required,
        )
    }

    pub fn list_memories(agent_id: Option<&str>) -> Result<Self, ClientError> {
        let mut query = Vec::new();
        if let Some(value) = agent_id {
            query.push(format!("agent_id={}", encode_query_value(value)?));
        }
        Ok(Self::with_query(
            HttpMethod::Get,
            "/v1/memories",
            query,
            false,
            BodyPolicy::Forbidden,
        ))
    }

    pub fn delete_memory(id: &str) -> Result<Self, ClientError> {
        Ok(Self::fixed(
            HttpMethod::Delete,
            format!("/v1/memories/{}", encode_path_segment(id)?),
            true,
            BodyPolicy::Required,
        ))
    }

    pub fn outbox(
        consumer: Option<&str>,
        after_seq: Option<u64>,
        limit: Option<usize>,
    ) -> Result<Self, ClientError> {
        let mut query = Vec::new();
        if let Some(value) = consumer {
            query.push(format!("consumer={}", encode_query_value(value)?));
        }
        if let Some(value) = after_seq {
            query.push(format!("after_seq={value}"));
        }
        if let Some(value) = limit {
            if !(1..=10_000).contains(&value) {
                return Err(ClientError::request(
                    "outbox limit must be within 1..=10000",
                ));
            }
            query.push(format!("limit={value}"));
        }
        Ok(Self::with_query(
            HttpMethod::Get,
            "/v1/events/outbox",
            query,
            false,
            BodyPolicy::Forbidden,
        ))
    }

    pub fn ack_outbox() -> Self {
        Self::fixed(
            HttpMethod::Post,
            "/v1/events/outbox/ack",
            true,
            BodyPolicy::Required,
        )
    }

    pub fn semantic_export(
        document_id: &str,
        format: &str,
        snapshot_seq: Option<u64>,
        maximum_bytes: usize,
        deadline_ms: u64,
    ) -> Result<Self, ClientError> {
        if !matches!(format, "compacted_json_ld" | "n_quads") {
            return Err(ClientError::request(
                "semantic export format is unsupported",
            ));
        }
        if !(1..=64 * 1024 * 1024).contains(&maximum_bytes) {
            return Err(ClientError::request(
                "semantic export maximum_bytes must be within 1..=67108864",
            ));
        }
        if !(1..=30_000).contains(&deadline_ms) {
            return Err(ClientError::request(
                "semantic export deadline_ms must be within 1..=30000",
            ));
        }
        let mut query = vec![format!("format={format}")];
        if let Some(value) = snapshot_seq {
            query.push(format!("snapshot_seq={value}"));
        }
        query.push(format!("maximum_bytes={maximum_bytes}"));
        query.push(format!("deadline_ms={deadline_ms}"));
        Ok(Self::with_query(
            HttpMethod::Get,
            &format!(
                "/v1/semantic/documents/{}/export",
                encode_path_segment(document_id)?
            ),
            query,
            false,
            BodyPolicy::Forbidden,
        ))
    }

    pub const fn method(&self) -> HttpMethod {
        self.method
    }

    pub fn path_and_query(&self) -> &str {
        &self.path_and_query
    }

    pub const fn requires_idempotency(&self) -> bool {
        self.requires_idempotency
    }

    pub(crate) const fn body_policy(&self) -> BodyPolicy {
        self.body_policy
    }

    pub const fn requires_approval(&self) -> bool {
        self.requires_approval
    }

    pub(crate) fn accepts_status(&self, status: u16) -> bool {
        (200..300).contains(&status)
            || (self.method == HttpMethod::Get
                && self.path_and_query == "/health/ready"
                && status == 503)
    }

    pub(crate) fn fixed(
        method: HttpMethod,
        path: impl Into<String>,
        requires_idempotency: bool,
        body_policy: BodyPolicy,
    ) -> Self {
        Self {
            method,
            path_and_query: path.into(),
            requires_idempotency,
            body_policy,
            requires_approval: false,
        }
    }

    fn approval(path: impl Into<String>) -> Self {
        Self {
            method: HttpMethod::Post,
            path_and_query: path.into(),
            requires_idempotency: false,
            body_policy: BodyPolicy::Required,
            requires_approval: true,
        }
    }

    fn with_query(
        method: HttpMethod,
        path: &str,
        query: Vec<String>,
        requires_idempotency: bool,
        body_policy: BodyPolicy,
    ) -> Self {
        let path_and_query = if query.is_empty() {
            path.to_owned()
        } else {
            format!("{path}?{}", query.join("&"))
        };
        Self::fixed(method, path_and_query, requires_idempotency, body_policy)
    }
}

fn encode_path_segment(value: &str) -> Result<String, ClientError> {
    encode_component(value, MAX_PATH_SEGMENT_BYTES, "path segment")
}

pub(crate) fn encode_query_value(value: &str) -> Result<String, ClientError> {
    encode_component(value, MAX_QUERY_VALUE_BYTES, "query value")
}

fn encode_component(value: &str, max_bytes: usize, name: &str) -> Result<String, ClientError> {
    if value.is_empty() || value.len() > max_bytes {
        return Err(ClientError::request(format!(
            "{name} length must be within 1..={max_bytes} bytes"
        )));
    }
    if value.bytes().any(|byte| byte < 0x20 || byte == 0x7f) {
        return Err(ClientError::request(format!(
            "{name} must not contain control characters"
        )));
    }
    let mut encoded = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~' | b':') {
            encoded.push(char::from(byte));
        } else {
            use std::fmt::Write;
            write!(encoded, "%{byte:02X}").expect("writing to String cannot fail");
        }
    }
    Ok(encoded)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dynamic_segments_and_queries_are_encoded_without_authority_escape() {
        let endpoint = Endpoint::get_resource("urn:资源/a?x#y", Some(7)).unwrap();
        assert_eq!(
            endpoint.path_and_query(),
            "/v1/resources/urn:%E8%B5%84%E6%BA%90%2Fa%3Fx%23y?snapshot_seq=7"
        );
        let endpoint = Endpoint::outbox(Some("worker/a & b"), Some(3), Some(10)).unwrap();
        assert_eq!(
            endpoint.path_and_query(),
            "/v1/events/outbox?consumer=worker%2Fa%20%26%20b&after_seq=3&limit=10"
        );
        assert_eq!(
            Endpoint::resolve_contradiction("contradiction:a/b?x")
                .unwrap()
                .path_and_query(),
            "/v1/knowledge/contradictions/contradiction:a%2Fb%3Fx/resolutions"
        );
        assert_eq!(
            Endpoint::get_contradiction("contradiction:a/b", Some(9))
                .unwrap()
                .path_and_query(),
            "/v1/knowledge/contradictions/contradiction:a%2Fb?snapshot_seq=9"
        );
        assert_eq!(
            Endpoint::contradictions_for_claim("claim:a/b", true, Some("system:cursor/a"), 256,)
                .unwrap()
                .path_and_query(),
            "/v1/knowledge/contradictions?claim_id=claim:a%2Fb&include_resolved=true&max_rows=256&after=system:cursor%2Fa"
        );
        assert!(Endpoint::contradictions_for_claim("claim:a", false, None, 0).is_err());
        assert!(Endpoint::contradictions_for_claim("claim:a", false, None, 257).is_err());
        assert_eq!(
            Endpoint::semantic_export("document/a", "n_quads", Some(7), 4096, 800)
                .unwrap()
                .path_and_query(),
            "/v1/semantic/documents/document%2Fa/export?format=n_quads&snapshot_seq=7&maximum_bytes=4096&deadline_ms=800"
        );
        assert!(Endpoint::semantic_export("document", "rdf_xml", None, 1, 1).is_err());
        assert!(Endpoint::semantic_export("document", "n_quads", None, 0, 1).is_err());
        assert_eq!(
            Endpoint::adjudicate_memory_feedback("feedback/a?b")
                .unwrap()
                .path_and_query(),
            "/v1/memory-feedback/feedback%2Fa%3Fb/adjudications"
        );
        assert_eq!(
            Endpoint::get_memory_feedback_adjudication("feedback/a?b")
                .unwrap()
                .path_and_query(),
            "/v1/memory-feedback/feedback%2Fa%3Fb/adjudication"
        );
        assert_eq!(
            Endpoint::search_memory_feedback_adjudications("feedback/a?b")
                .unwrap()
                .path_and_query(),
            "/v1/memory-feedback/feedback%2Fa%3Fb/adjudications/search"
        );
    }

    #[test]
    fn mutation_idempotency_contract_is_explicit() {
        assert!(Endpoint::ingest().requires_idempotency());
        assert!(Endpoint::upsert_resource().requires_idempotency());
        assert!(Endpoint::ack_outbox().requires_idempotency());
        assert!(Endpoint::batch_transition_claims().requires_idempotency());
        assert!(Endpoint::open_contradiction().requires_idempotency());
        assert!(
            Endpoint::resolve_contradiction("relation-1")
                .unwrap()
                .requires_idempotency()
        );
        assert_eq!(
            Endpoint::batch_transition_claims().path_and_query(),
            "/v1/knowledge/claims/batch-transitions"
        );
        assert!(!Endpoint::query().requires_idempotency());
        assert_eq!(Endpoint::query_sql().path_and_query(), "/v1/query/sql");
        assert!(!Endpoint::query_sql().requires_idempotency());
        assert_eq!(Endpoint::metrics().method(), HttpMethod::Get);
        assert_eq!(Endpoint::metrics().path_and_query(), "/metrics");
        assert_eq!(Endpoint::metrics().body_policy, BodyPolicy::Forbidden);
        assert!(!Endpoint::metrics().requires_idempotency());
        assert_eq!(Endpoint::query_page().path_and_query(), "/v1/query/pages");
        assert!(!Endpoint::query_page().requires_idempotency());
        let audit = Endpoint::query_audit_history(&crate::QueryAuditReadRequest {
            through_seq: Some(42),
            after_seq: 11,
            max_rows: 16,
            max_materialized_bytes: 65536,
            deadline_ms: 30000,
        })
        .unwrap();
        assert_eq!(audit.method(), HttpMethod::Get);
        assert_eq!(audit.body_policy, BodyPolicy::Forbidden);
        assert!(!audit.requires_idempotency());
        assert_eq!(
            audit.path_and_query(),
            "/v1/audit/query-pages?after_seq=11&max_rows=16&max_materialized_bytes=65536&deadline_ms=30000&through_seq=42"
        );
        assert!(
            !Endpoint::get_resource("id", None)
                .unwrap()
                .requires_idempotency()
        );
        assert!(Endpoint::outbox(None, None, Some(0)).is_err());
        assert_eq!(
            Endpoint::list_memories(Some("agent/a"))
                .unwrap()
                .path_and_query(),
            "/v1/memories?agent_id=agent%2Fa"
        );
        assert_eq!(
            Endpoint::search_memories().path_and_query(),
            "/v1/memories/search"
        );
        assert_eq!(
            Endpoint::reap_expired_memories().path_and_query(),
            "/v1/memories/maintenance/reap-expired"
        );
        assert!(Endpoint::reap_expired_memories().requires_idempotency());
        assert!(Endpoint::register_provenance().requires_idempotency());
        assert!(Endpoint::record_execution().requires_idempotency());
        assert!(
            Endpoint::adjudicate_memory_feedback("feedback-1")
                .unwrap()
                .requires_idempotency()
        );
        assert!(
            !Endpoint::get_memory_feedback_adjudication("feedback-1")
                .unwrap()
                .requires_idempotency()
        );
        assert!(
            !Endpoint::search_memory_feedback_adjudications("feedback-1")
                .unwrap()
                .requires_idempotency()
        );
        assert_eq!(
            Endpoint::get_provenance("provenance/a?b")
                .unwrap()
                .path_and_query(),
            "/v1/provenance/refs/provenance%2Fa%3Fb"
        );
        assert_eq!(
            Endpoint::get_execution("receipt/a?b")
                .unwrap()
                .path_and_query(),
            "/v1/execution-receipts/receipt%2Fa%3Fb"
        );
        assert!(
            !Endpoint::get_provenance("id")
                .unwrap()
                .requires_idempotency()
        );
        assert!(
            !Endpoint::get_execution("id")
                .unwrap()
                .requires_idempotency()
        );
        assert!(!Endpoint::reap_retained_artifacts().requires_idempotency());
        assert!(Endpoint::build_index_generation().requires_idempotency());
        assert_eq!(
            Endpoint::active_index_generation("claim/fulltext")
                .unwrap()
                .path_and_query(),
            "/v1/indexes/claim%2Ffulltext/active-generation"
        );
        assert_eq!(
            Endpoint::index_generation("claim-fulltext", u64::MAX)
                .unwrap()
                .path_and_query(),
            "/v1/indexes/claim-fulltext/generations/18446744073709551615"
        );
        assert!(Endpoint::index_generation("claim-fulltext", 0).is_err());
        assert!(Endpoint::active_index_generation("bad\nindex").is_err());
        for endpoint in [
            Endpoint::activate_index_generation("claim-fulltext").unwrap(),
            Endpoint::rollback_index_generation("claim-fulltext").unwrap(),
            Endpoint::reclaim_index_generations("claim-fulltext").unwrap(),
        ] {
            assert!(endpoint.requires_idempotency());
            assert_eq!(endpoint.method(), HttpMethod::Post);
        }
    }

    #[test]
    fn query_audit_read_rejects_invalid_local_bounds() {
        let valid = crate::QueryAuditReadRequest {
            through_seq: None,
            after_seq: 0,
            max_rows: 256,
            max_materialized_bytes: 16 * 1024 * 1024,
            deadline_ms: 30_000,
        };
        assert!(Endpoint::query_audit_history(&valid).is_ok());
        for invalid in [
            crate::QueryAuditReadRequest {
                max_rows: 0,
                ..valid
            },
            crate::QueryAuditReadRequest {
                max_rows: 257,
                ..valid
            },
            crate::QueryAuditReadRequest {
                max_materialized_bytes: 0,
                ..valid
            },
            crate::QueryAuditReadRequest {
                max_materialized_bytes: 16 * 1024 * 1024 + 1,
                ..valid
            },
            crate::QueryAuditReadRequest {
                deadline_ms: 0,
                ..valid
            },
            crate::QueryAuditReadRequest {
                deadline_ms: 30_001,
                ..valid
            },
            crate::QueryAuditReadRequest {
                through_seq: Some(2),
                after_seq: 3,
                ..valid
            },
        ] {
            assert!(Endpoint::query_audit_history(&invalid).is_err());
        }
    }

    #[test]
    fn deletion_hold_paths_require_approval_and_encode_the_id() {
        let establish = Endpoint::establish_deletion_hold("deletion:a/b").unwrap();
        assert_eq!(
            establish.path_and_query(),
            "/v1/resources/deletions/deletion:a%2Fb/hold/establish"
        );
        assert!(establish.requires_approval());
        assert!(!establish.requires_idempotency());
        let release = Endpoint::release_deletion_hold("deletion:a/b").unwrap();
        assert_eq!(
            release.path_and_query(),
            "/v1/resources/deletions/deletion:a%2Fb/hold/release"
        );
        assert!(release.requires_approval());
    }
}
