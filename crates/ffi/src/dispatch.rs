use std::io::{self, Write};
use std::path::PathBuf;

use cogniviumdb::model::{
    ArtifactRetentionReapRequest, DeleteRequest, MemoryConsolidationRequest,
    MemoryFeedbackSearchRequest, MemoryFeedbackWriteRequest, MemorySearchRequest,
    MemoryTtlReapRequest, MemoryWriteRequest, ObservationInput, OutboxAckRequest,
    ResourceSearchRequest, ResourceWriteRequest, RetrievalRequest, VerifyAnswerRequest,
};
use cogniviumdb::{
    Database, DatabaseConfig, DeletionHoldReleaseRequest, DeletionHoldRequest,
    MemoryFeedbackPrincipal, api::ApiKeys,
};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::Operation;
use crate::failure::Failure;
use crate::types::MAX_RESULT_BYTES;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OpenConfig {
    data_dir: String,
    #[serde(default)]
    api_keys: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ExecuteEnvelope {
    tenant: String,
    #[serde(default)]
    idempotency_key: Option<String>,
    #[serde(default)]
    initiator_bearer_token: Option<String>,
    #[serde(default)]
    approval_bearer_token: Option<String>,
    request: Value,
}

#[derive(Debug)]
pub(crate) struct FfiDatabase {
    database: Database,
    governance: Option<ApiKeys>,
}

impl std::ops::Deref for FfiDatabase {
    type Target = Database;

    fn deref(&self) -> &Self::Target {
        &self.database
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ResourceRead {
    id: String,
    #[serde(default)]
    snapshot_seq: Option<u64>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct DeletionRead {
    id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EstablishDeletionHold {
    id: String,
    source: String,
    reason: String,
    expected_revision: u64,
    expected_revision_commit_seq: u64,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReleaseDeletionHold {
    id: String,
    expected_revision: u64,
    expected_revision_commit_seq: u64,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ResourceDelete {
    id: String,
    expected_version: u64,
    #[serde(default)]
    reason: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct MemoryList {
    #[serde(default)]
    agent_id: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct MemoryDelete {
    id: String,
    expected_version: u64,
    #[serde(default)]
    reason: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct MemoryFeedbackRead {
    id: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct MemoryConsolidationRead {
    id: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct OutboxRead {
    #[serde(default)]
    consumer: Option<String>,
    #[serde(default)]
    after_seq: Option<u64>,
    #[serde(default = "default_limit")]
    limit: usize,
}

const fn default_limit() -> usize {
    100
}

pub(crate) fn open_database(config: &[u8]) -> Result<FfiDatabase, Failure> {
    let config: OpenConfig = serde_json::from_slice(config)?;
    if config.data_dir.trim().is_empty()
        || config.data_dir.len() > 16 * 1024
        || config.data_dir.contains('\0')
    {
        return Err(Failure::invalid(
            "INVALID_CONFIG",
            "data_dir must contain 1..=16384 bytes without NUL",
        ));
    }
    let governance = config
        .api_keys
        .map(|keys| ApiKeys::parse(&keys))
        .transpose()?;
    let database = Database::open(DatabaseConfig::new(PathBuf::from(config.data_dir)))?;
    Ok(FfiDatabase {
        database,
        governance,
    })
}

pub(crate) fn execute(
    database: &FfiDatabase,
    operation: Operation,
    input: &[u8],
) -> Result<Vec<u8>, Failure> {
    let ExecuteEnvelope {
        tenant,
        idempotency_key,
        initiator_bearer_token,
        approval_bearer_token,
        request: request_value,
    } = serde_json::from_slice(input)?;
    validate_identity(
        &tenant,
        idempotency_key.as_deref(),
        initiator_bearer_token.as_deref(),
        approval_bearer_token.as_deref(),
        operation,
    )?;
    match operation {
        Operation::Query => {
            let request = request(request_value)?;
            success(database.query(&tenant, &request)?)
        }
        Operation::Ingest => {
            let request = request::<ObservationInput>(request_value)?;
            success(database.ingest(&tenant, required_key(idempotency_key.as_deref())?, request)?)
        }
        Operation::GraphRag => {
            let request = request::<RetrievalRequest>(request_value)?;
            success(database.retrieve(&tenant, &request)?)
        }
        Operation::VerifyAnswer => {
            let request = request::<VerifyAnswerRequest>(request_value)?;
            success(database.verify_answer(&tenant, &request)?)
        }
        Operation::UpsertResource => {
            let request = request::<ResourceWriteRequest>(request_value)?;
            success(database.upsert_resource(
                &tenant,
                required_key(idempotency_key.as_deref())?,
                &request,
            )?)
        }
        Operation::GetResource => {
            let request = request::<ResourceRead>(request_value)?;
            success(database.resource(&tenant, &request.id, request.snapshot_seq)?)
        }
        Operation::DeleteResource => {
            let request = request::<ResourceDelete>(request_value)?;
            success(database.delete_resource(
                &tenant,
                &request.id,
                required_key(idempotency_key.as_deref())?,
                &DeleteRequest {
                    expected_version: request.expected_version,
                    reason: request.reason,
                },
            )?)
        }
        Operation::SearchResources => {
            let request = request::<ResourceSearchRequest>(request_value)?;
            success(database.search_resources(&tenant, &request)?)
        }
        Operation::UpsertMemory => {
            let request = request::<MemoryWriteRequest>(request_value)?;
            success(database.upsert_memory(
                &tenant,
                required_key(idempotency_key.as_deref())?,
                &request,
            )?)
        }
        Operation::ListMemories => {
            let request = request::<MemoryList>(request_value)?;
            success(database.memories(&tenant, request.agent_id.as_deref())?)
        }
        Operation::SearchMemories => {
            let request = request::<MemorySearchRequest>(request_value)?;
            success(database.search_memories(&tenant, &request)?)
        }
        Operation::ReapExpiredMemories => {
            let request = request::<MemoryTtlReapRequest>(request_value)?;
            success(database.reap_expired_memories(
                &tenant,
                required_key(idempotency_key.as_deref())?,
                &request,
            )?)
        }
        Operation::ReapRetainedArtifacts => {
            let request = request::<ArtifactRetentionReapRequest>(request_value)?;
            success(database.reap_retained_artifacts(&tenant, &request)?)
        }
        Operation::GetDeletionRecord => {
            let request = request::<DeletionRead>(request_value)?;
            success(database.deletion_record(&tenant, &request.id)?)
        }
        Operation::EstablishDeletionHold => {
            let approval = authorize_governance(
                database,
                &tenant,
                initiator_bearer_token.as_deref(),
                approval_bearer_token.as_deref(),
            )?;
            let request = request::<EstablishDeletionHold>(request_value)?;
            success(database.establish_deletion_hold_approved(
                &tenant,
                &request.id,
                &DeletionHoldRequest {
                    source: request.source,
                    reason: request.reason,
                    expected_revision: request.expected_revision,
                    expected_revision_commit_seq: request.expected_revision_commit_seq,
                },
                &approval,
            )?)
        }
        Operation::ReleaseDeletionHold => {
            let approval = authorize_governance(
                database,
                &tenant,
                initiator_bearer_token.as_deref(),
                approval_bearer_token.as_deref(),
            )?;
            let request = request::<ReleaseDeletionHold>(request_value)?;
            success(database.release_deletion_hold_approved(
                &tenant,
                &request.id,
                &DeletionHoldReleaseRequest {
                    expected_revision: request.expected_revision,
                    expected_revision_commit_seq: request.expected_revision_commit_seq,
                },
                &approval,
            )?)
        }
        Operation::DeleteMemory => {
            let request = request::<MemoryDelete>(request_value)?;
            success(database.delete_memory(
                &tenant,
                &request.id,
                required_key(idempotency_key.as_deref())?,
                &DeleteRequest {
                    expected_version: request.expected_version,
                    reason: request.reason,
                },
            )?)
        }
        Operation::RecordMemoryFeedback => {
            let principal = authorize_memory_feedback(
                database,
                &tenant,
                initiator_bearer_token.as_deref(),
                false,
            )?;
            let request = request::<MemoryFeedbackWriteRequest>(request_value)?;
            success(database.record_memory_feedback(
                &tenant,
                required_key(idempotency_key.as_deref())?,
                &request,
                &principal,
            )?)
        }
        Operation::RecordReviewedMemoryFeedback => {
            let principal = authorize_memory_feedback(
                database,
                &tenant,
                initiator_bearer_token.as_deref(),
                true,
            )?;
            let request = request::<MemoryFeedbackWriteRequest>(request_value)?;
            success(database.record_memory_feedback(
                &tenant,
                required_key(idempotency_key.as_deref())?,
                &request,
                &principal,
            )?)
        }
        Operation::SearchMemoryFeedback => {
            let request = request::<MemoryFeedbackSearchRequest>(request_value)?;
            success(database.search_memory_feedback(&tenant, &request)?)
        }
        Operation::GetMemoryFeedback => {
            let request = request::<MemoryFeedbackRead>(request_value)?;
            success(database.memory_feedback(&tenant, &request.id)?)
        }
        Operation::ConsolidateMemory => {
            let principal = authorize_memory_feedback(
                database,
                &tenant,
                initiator_bearer_token.as_deref(),
                true,
            )?;
            let request = request::<MemoryConsolidationRequest>(request_value)?;
            success(database.consolidate_memory(
                &tenant,
                required_key(idempotency_key.as_deref())?,
                &request,
                &principal,
            )?)
        }
        Operation::GetMemoryConsolidation => {
            let request = request::<MemoryConsolidationRead>(request_value)?;
            success(database.memory_consolidation(&tenant, &request.id)?)
        }
        Operation::Outbox => {
            let request = request::<OutboxRead>(request_value)?;
            if !(1..=10_000).contains(&request.limit) {
                return Err(Failure::invalid(
                    "INVALID_REQUEST",
                    "outbox limit must be within 1..=10000",
                ));
            }
            let events = if let Some(consumer) = request.consumer {
                database.outbox_for_consumer(
                    &tenant,
                    &consumer,
                    request.after_seq,
                    request.limit,
                )?
            } else {
                database.outbox(&tenant, request.after_seq.unwrap_or(0), request.limit)?
            };
            success(events)
        }
        Operation::AckOutbox => {
            let request = request::<OutboxAckRequest>(request_value)?;
            success(database.ack_outbox(
                &tenant,
                required_key(idempotency_key.as_deref())?,
                &request,
            )?)
        }
    }
}

fn success<T: Serialize>(result: T) -> Result<Vec<u8>, Failure> {
    encode_success(result, MAX_RESULT_BYTES)
}

fn encode_success<T: Serialize>(result: T, maximum: usize) -> Result<Vec<u8>, Failure> {
    let mut output = BoundedJson::new(maximum);
    let encoded = serde_json::to_writer(&mut output, &SuccessEnvelope { ok: true, result });
    if output.overflowed {
        return Err(Failure::exhausted(format!(
            "JSON result exceeds {maximum} bytes"
        )));
    }
    encoded.map_err(|error| Failure::internal(format!("result serialization failed: {error}")))?;
    Ok(output.bytes)
}

#[derive(Serialize)]
struct SuccessEnvelope<T> {
    ok: bool,
    result: T,
}

#[derive(Debug)]
struct BoundedJson {
    bytes: Vec<u8>,
    maximum: usize,
    overflowed: bool,
}

impl BoundedJson {
    fn new(maximum: usize) -> Self {
        Self {
            bytes: Vec::new(),
            maximum,
            overflowed: false,
        }
    }
}

impl Write for BoundedJson {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let Some(next) = self.bytes.len().checked_add(bytes.len()) else {
            self.overflowed = true;
            return Err(io::Error::new(
                io::ErrorKind::FileTooLarge,
                "JSON result overflow",
            ));
        };
        if next > self.maximum {
            self.overflowed = true;
            return Err(io::Error::new(
                io::ErrorKind::FileTooLarge,
                "JSON result exceeds configured limit",
            ));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn request<T: DeserializeOwned>(value: Value) -> Result<T, Failure> {
    serde_json::from_value(value).map_err(Failure::from)
}

fn required_key(idempotency_key: Option<&str>) -> Result<&str, Failure> {
    idempotency_key.ok_or_else(|| {
        Failure::invalid(
            "INVALID_IDEMPOTENCY_KEY",
            "this operation requires idempotency_key",
        )
    })
}

fn validate_identity(
    tenant: &str,
    idempotency_key: Option<&str>,
    initiator_bearer_token: Option<&str>,
    approval_bearer_token: Option<&str>,
    operation: Operation,
) -> Result<(), Failure> {
    if tenant.trim().is_empty()
        || tenant.len() > 4_096
        || tenant.bytes().any(|byte| byte.is_ascii_control())
    {
        return Err(Failure::invalid(
            "INVALID_TENANT",
            "tenant must contain 1..=4096 bytes without controls",
        ));
    }
    let requires_key = matches!(
        operation,
        Operation::Ingest
            | Operation::UpsertResource
            | Operation::DeleteResource
            | Operation::UpsertMemory
            | Operation::DeleteMemory
            | Operation::AckOutbox
            | Operation::RecordMemoryFeedback
            | Operation::RecordReviewedMemoryFeedback
            | Operation::ConsolidateMemory
            | Operation::ReapExpiredMemories
    );
    let requires_dual_approval = matches!(
        operation,
        Operation::EstablishDeletionHold | Operation::ReleaseDeletionHold
    );
    let requires_initiator = matches!(
        operation,
        Operation::RecordMemoryFeedback
            | Operation::RecordReviewedMemoryFeedback
            | Operation::ConsolidateMemory
    );
    let valid_credentials = if requires_dual_approval {
        initiator_bearer_token.is_some() && approval_bearer_token.is_some()
    } else if requires_initiator {
        initiator_bearer_token.is_some() && approval_bearer_token.is_none()
    } else {
        initiator_bearer_token.is_none() && approval_bearer_token.is_none()
    };
    if !valid_credentials {
        return Err(Failure::invalid(
            "INVALID_APPROVAL",
            "operation bearer-token requirements are not satisfied",
        ));
    }
    match idempotency_key {
        Some(key)
            if key.is_empty()
                || key.len() > 512
                || key.bytes().any(|byte| byte.is_ascii_control()) =>
        {
            Err(Failure::invalid(
                "INVALID_IDEMPOTENCY_KEY",
                "idempotency_key must contain 1..=512 bytes without controls",
            ))
        }
        None if requires_key => Err(Failure::invalid(
            "INVALID_IDEMPOTENCY_KEY",
            "this operation requires idempotency_key",
        )),
        Some(_) if !requires_key => Err(Failure::invalid(
            "INVALID_IDEMPOTENCY_KEY",
            "read operations do not accept idempotency_key",
        )),
        _ => Ok(()),
    }
}

fn authorize_governance(
    database: &FfiDatabase,
    tenant: &str,
    initiator: Option<&str>,
    approver: Option<&str>,
) -> Result<cogniviumdb::DeletionGovernanceApproval, Failure> {
    let keys = database.governance.as_ref().ok_or_else(|| {
        Failure::invalid(
            "GOVERNANCE_NOT_CONFIGURED",
            "FFI deletion governance requires api_keys in the open configuration",
        )
    })?;
    let (authorized_tenant, approval) = keys.authorize_deletion_governance(
        initiator.ok_or_else(|| Failure::invalid("INVALID_APPROVAL", "missing initiator"))?,
        approver.ok_or_else(|| Failure::invalid("INVALID_APPROVAL", "missing approver"))?,
    )?;
    if authorized_tenant != tenant {
        return Err(Failure::from(cogniviumdb::Error::Forbidden));
    }
    Ok(approval)
}

fn authorize_memory_feedback(
    database: &FfiDatabase,
    tenant: &str,
    initiator: Option<&str>,
    reviewed: bool,
) -> Result<MemoryFeedbackPrincipal, Failure> {
    let keys = database.governance.as_ref().ok_or_else(|| {
        Failure::invalid(
            "GOVERNANCE_NOT_CONFIGURED",
            "FFI memory feedback requires api_keys in the open configuration",
        )
    })?;
    let principal = keys.authorize_memory_feedback(
        initiator.ok_or_else(|| Failure::invalid("INVALID_APPROVAL", "missing initiator"))?,
        reviewed,
    )?;
    if principal.tenant() != tenant {
        return Err(Failure::from(cogniviumdb::Error::Forbidden));
    }
    let context_digest = *principal.context_digest();
    if reviewed {
        MemoryFeedbackPrincipal::reviewed(
            principal.subject(),
            principal.policy_generation(),
            context_digest,
        )
        .map_err(Failure::from)
    } else {
        MemoryFeedbackPrincipal::authenticated(
            principal.subject(),
            principal.policy_generation(),
            context_digest,
        )
        .map_err(Failure::from)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn database(path: &std::path::Path) -> FfiDatabase {
        FfiDatabase {
            database: Database::open(DatabaseConfig::new(path)).unwrap(),
            governance: None,
        }
    }

    fn call(
        database: &FfiDatabase,
        operation: Operation,
        key: Option<&str>,
        request: Value,
    ) -> Value {
        let mut envelope = serde_json::json!({"tenant": "tenant-a", "request": request});
        if let Some(key) = key {
            envelope["idempotency_key"] = Value::String(key.to_owned());
        }
        let input = serde_json::to_vec(&envelope).unwrap();
        serde_json::from_slice(&execute(database, operation, &input).unwrap()).unwrap()
    }

    fn call_as(
        database: &FfiDatabase,
        operation: Operation,
        key: Option<&str>,
        bearer_token: &str,
        request: Value,
    ) -> Value {
        let mut envelope = serde_json::json!({
            "tenant": "tenant-a",
            "initiator_bearer_token": bearer_token,
            "request": request
        });
        if let Some(key) = key {
            envelope["idempotency_key"] = Value::String(key.to_owned());
        }
        let input = serde_json::to_vec(&envelope).unwrap();
        serde_json::from_slice(&execute(database, operation, &input).unwrap()).unwrap()
    }

    #[test]
    fn dispatch_preserves_resource_idempotency_and_read_back() {
        let directory = tempfile::tempdir().unwrap();
        let database = database(directory.path());
        let write = br#"{
          "tenant":"tenant-a",
          "idempotency_key":"ffi-resource-1",
          "request":{"id":"ffi-resource","payload":{"kind":"resource","iri":"urn:ffi","scope":"test"}}
        }"#;
        let first: Value =
            serde_json::from_slice(&execute(&database, Operation::UpsertResource, write).unwrap())
                .unwrap();
        let replay: Value =
            serde_json::from_slice(&execute(&database, Operation::UpsertResource, write).unwrap())
                .unwrap();
        assert_eq!(
            first["result"]["commit_seq"],
            replay["result"]["commit_seq"]
        );
        assert_eq!(first["result"]["idempotent_replay"], false);
        assert_eq!(replay["result"]["idempotent_replay"], true);

        let read = br#"{"tenant":"tenant-a","request":{"id":"ffi-resource"}}"#;
        let stored: Value =
            serde_json::from_slice(&execute(&database, Operation::GetResource, read).unwrap())
                .unwrap();
        assert_eq!(stored["result"]["id"], "ffi-resource");
    }

    #[test]
    fn dispatch_rejects_key_on_reads_and_missing_key_on_mutations() {
        let directory = tempfile::tempdir().unwrap();
        let database = database(directory.path());
        let read =
            br#"{"tenant":"tenant-a","idempotency_key":"bad","request":{"cypher":"RETURN 1"}}"#;
        assert_eq!(
            execute(&database, Operation::Query, read).unwrap_err().code,
            "INVALID_IDEMPOTENCY_KEY"
        );
        let write = br#"{"tenant":"tenant-a","request":{}}"#;
        assert_eq!(
            execute(&database, Operation::UpsertResource, write)
                .unwrap_err()
                .code,
            "INVALID_IDEMPOTENCY_KEY"
        );
    }

    #[test]
    fn deletion_governance_requires_configured_distinct_credentials_before_request_execution() {
        let directory = tempfile::tempdir().unwrap();
        let governed = FfiDatabase {
            database: Database::open(DatabaseConfig::new(directory.path())).unwrap(),
            governance: Some(
                ApiKeys::parse(
                    "primary-key=tenant-a|subject=alice|allow=deletion.govern,approval-key=tenant-a|subject=bob|allow=deletion.govern,same-key=tenant-a|subject=alice|allow=deletion.govern",
                )
                .unwrap(),
            ),
        };
        let missing_tokens = br#"{"tenant":"tenant-a","request":{}}"#;
        assert_eq!(
            execute(&governed, Operation::EstablishDeletionHold, missing_tokens)
                .unwrap_err()
                .code,
            "INVALID_APPROVAL"
        );
        let same_subject = br#"{
          "tenant":"tenant-a",
          "initiator_bearer_token":"primary-key",
          "approval_bearer_token":"same-key",
          "request":{}
        }"#;
        assert_eq!(
            execute(&governed, Operation::EstablishDeletionHold, same_subject)
                .unwrap_err()
                .code,
            "FORBIDDEN"
        );
        let valid = br#"{
          "tenant":"tenant-a",
          "initiator_bearer_token":"primary-key",
          "approval_bearer_token":"approval-key",
          "request":{"id":"deletion:00000000000000000001:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","source":"legal.case.v1","reason":"secret","expected_revision":1,"expected_revision_commit_seq":1}
        }"#;
        assert_eq!(
            execute(&governed, Operation::EstablishDeletionHold, valid)
                .unwrap_err()
                .code,
            "NOT_FOUND"
        );
        assert_eq!(governed.metrics().unwrap().commit_seq, 0);

        let ungoverned_directory = tempfile::tempdir().unwrap();
        let no_governance = database(ungoverned_directory.path());
        assert_eq!(
            execute(&no_governance, Operation::EstablishDeletionHold, valid)
                .unwrap_err()
                .code,
            "GOVERNANCE_NOT_CONFIGURED"
        );
    }

    #[test]
    fn success_serialization_is_hard_bounded() {
        let failure = encode_success("result larger than limit", 8).unwrap_err();
        assert_eq!(failure.status, crate::Status::ResourceExhausted);
        assert_eq!(failure.code, "RESOURCE_EXHAUSTED");
    }

    #[test]
    fn memory_feedback_and_consolidation_operations_enforce_identity_and_dispatch() {
        let directory = tempfile::tempdir().unwrap();
        let database = FfiDatabase {
            database: Database::open(DatabaseConfig::new(directory.path())).unwrap(),
            governance: Some(
                ApiKeys::parse(
                    "writer-key=tenant-a|subject=alice|allow=memory.write,manager-key=tenant-a|subject=bob|allow=memory.manage",
                )
                .unwrap(),
            ),
        };
        for (key, id) in [
            ("ffi-feedback-source-one", "ffi-episode-1"),
            ("ffi-feedback-source-two", "ffi-episode-2"),
        ] {
            let written = call(
                &database,
                Operation::UpsertMemory,
                Some(key),
                serde_json::json!({
                    "id": id,
                    "kind": "episodic",
                    "agent_id": "ffi-agent",
                    "content": {"source": id},
                    "text": id,
                    "source_digest": "sha256:12345678"
                }),
            );
            assert_eq!(written["result"]["version"], 1);
        }

        let target = serde_json::json!({
            "target_type": "memory",
            "memory_id": "ffi-episode-1",
            "version": 1
        });
        let ordinary = call_as(
            &database,
            Operation::RecordMemoryFeedback,
            Some("ffi-feedback-ordinary"),
            "writer-key",
            serde_json::json!({
                "target": target,
                "actor_kind": "user",
                "signal": "helpful",
                "reason": "validated by the task owner"
            }),
        );
        let feedback_id = ordinary["result"]["id"].as_str().unwrap();
        let ordinary_record = call(
            &database,
            Operation::GetMemoryFeedback,
            None,
            serde_json::json!({"id": feedback_id}),
        );
        assert_eq!(ordinary_record["result"]["authority"], "authenticated");
        assert_eq!(ordinary_record["result"]["actor_subject"], "alice");

        let reviewed = call_as(
            &database,
            Operation::RecordReviewedMemoryFeedback,
            Some("ffi-feedback-reviewed"),
            "manager-key",
            serde_json::json!({
                "target": {
                    "target_type": "memory",
                    "memory_id": "ffi-episode-2",
                    "version": 1
                },
                "actor_kind": "reviewer",
                "signal": "correct",
                "reason": "reviewed independently"
            }),
        );
        let reviewed_id = reviewed["result"]["id"].as_str().unwrap();
        let reviewed_record = call(
            &database,
            Operation::GetMemoryFeedback,
            None,
            serde_json::json!({"id": reviewed_id}),
        );
        assert_eq!(reviewed_record["result"]["authority"], "reviewed");
        assert_eq!(reviewed_record["result"]["actor_subject"], "bob");

        let searched = call(
            &database,
            Operation::SearchMemoryFeedback,
            None,
            serde_json::json!({"target": target, "limit": 10}),
        );
        assert_eq!(searched["result"]["records"][0]["id"], feedback_id);
        let fetched = call(
            &database,
            Operation::GetMemoryFeedback,
            None,
            serde_json::json!({"id": feedback_id}),
        );
        assert_eq!(fetched["result"]["actor_subject"], "alice");

        let consolidated = call_as(
            &database,
            Operation::ConsolidateMemory,
            Some("ffi-consolidate-lesson"),
            "manager-key",
            serde_json::json!({
                "id": "ffi-derived-lesson",
                "mode": "derive_lesson",
                "source_memories": [
                    {"memory_id": "ffi-episode-1", "version": 1},
                    {"memory_id": "ffi-episode-2", "version": 1}
                ],
                "agent_id": "ffi-agent",
                "content": {"lesson": "validated"},
                "text": "validated lesson"
            }),
        );
        let consolidation_id = consolidated["result"]["id"].as_str().unwrap();
        let proof = call(
            &database,
            Operation::GetMemoryConsolidation,
            None,
            serde_json::json!({"id": consolidation_id}),
        );
        assert_eq!(proof["result"]["target_memory_id"], "ffi-derived-lesson");
        assert_eq!(proof["result"]["feedback_ids"].as_array().unwrap().len(), 2);

        let spoofed_body = serde_json::to_vec(&serde_json::json!({
            "tenant": "tenant-a",
            "idempotency_key": "ffi-feedback-spoof",
            "initiator_bearer_token": "writer-key",
            "request": {
                "target": target,
                "actor_kind": "user",
                "actor_subject": "mallory",
                "signal": "helpful",
                "reason": "must not control the authenticated subject"
            }
        }))
        .unwrap();
        assert_eq!(
            execute(&database, Operation::RecordMemoryFeedback, &spoofed_body)
                .unwrap_err()
                .code,
            "INVALID_JSON"
        );
    }

    #[test]
    fn all_v1_operation_ids_dispatch_to_real_engine_paths() {
        let directory = tempfile::tempdir().unwrap();
        let database = database(directory.path());
        let typed_value = serde_json::json!({"type": "string", "value": "ready"});
        let ingest = call(
            &database,
            Operation::Ingest,
            Some("ffi-all-ingest"),
            serde_json::json!({
                "subject": "ffi-subject",
                "predicate": "state",
                "object": typed_value,
                "confidence": 0.95,
                "evidence": {
                    "artifact_uri": "urn:ffi:evidence",
                    "content_hash": "sha256:12345678",
                    "locator": "line:1",
                    "trust": 0.95
                }
            }),
        );
        assert_eq!(ingest["ok"], true);
        assert_eq!(ingest["result"]["status"], "committed");

        let graph = call(
            &database,
            Operation::GraphRag,
            None,
            serde_json::json!({"query": "ffi-subject", "max_hops": 0}),
        );
        assert!(!graph["result"]["facts"].as_array().unwrap().is_empty());
        let verified = call(
            &database,
            Operation::VerifyAnswer,
            None,
            serde_json::json!({
                "claims": [{
                    "subject": "ffi-subject",
                    "predicate": "state",
                    "object": {"type": "string", "value": "ready"}
                }]
            }),
        );
        assert_eq!(verified["result"][0]["verdict"], "supported");

        let resource = serde_json::json!({
            "id": "ffi-all-resource",
            "payload": {"kind": "resource", "iri": "urn:ffi:all", "scope": "test"},
            "attributes": {"language": "c"}
        });
        let written = call(
            &database,
            Operation::UpsertResource,
            Some("ffi-all-resource-write"),
            resource,
        );
        assert_eq!(written["result"]["version"], 1);
        let fetched = call(
            &database,
            Operation::GetResource,
            None,
            serde_json::json!({"id": "ffi-all-resource"}),
        );
        assert_eq!(fetched["result"]["attributes"]["language"], "c");
        let searched = call(
            &database,
            Operation::SearchResources,
            None,
            serde_json::json!({
                "filter": {"operator": "exact", "field": "kind", "value": "resource"},
                "limit": 10
            }),
        );
        assert_eq!(searched["result"][0]["id"], "ffi-all-resource");
        let queried = call(
            &database,
            Operation::Query,
            None,
            serde_json::json!({
                "cypher": "MATCH (r:Resource) RETURN r.id LIMIT 10"
            }),
        );
        assert_eq!(queried["result"]["rows"][0]["id"], "ffi-all-resource");

        let memory = call(
            &database,
            Operation::UpsertMemory,
            Some("ffi-all-memory-write"),
            serde_json::json!({
                "id": "ffi-all-memory",
                "kind": "episodic",
                "agent_id": "ffi-agent",
                "content": {"result": "ok"},
                "source_digest": "sha256:12345678"
            }),
        );
        assert_eq!(memory["result"]["version"], 1);
        let memories = call(
            &database,
            Operation::ListMemories,
            None,
            serde_json::json!({"agent_id": "ffi-agent"}),
        );
        assert_eq!(memories["result"][0]["id"], "ffi-all-memory");
        let searched_memories = call(
            &database,
            Operation::SearchMemories,
            None,
            serde_json::json!({"agent_id": "ffi-agent"}),
        );
        assert_eq!(
            searched_memories["result"]["records"][0]["id"],
            "ffi-all-memory"
        );
        let ttl_maintenance = call(
            &database,
            Operation::ReapExpiredMemories,
            Some("ffi-all-memory-ttl"),
            serde_json::json!({"cutoff": i64::MIN, "max_items": 1}),
        );
        assert_eq!(ttl_maintenance["result"]["reaped"], 0);
        let retention_input = serde_json::to_vec(&serde_json::json!({
            "tenant": "tenant-a",
            "request": {
                "cutoff": cogniviumdb::engine::now_millis(),
                "max_artifacts": 1,
                "max_dependencies_per_artifact": 1,
                "deadline_ms": 1000
            }
        }))
        .unwrap();
        let retention = execute(
            &database,
            Operation::ReapRetainedArtifacts,
            &retention_input,
        )
        .unwrap_err();
        assert_eq!(retention.code, "RETENTION_RUNTIME_UNAVAILABLE");
        let deletion_input = serde_json::to_vec(&serde_json::json!({
            "tenant": "tenant-a",
            "request": {
                "id": "deletion:00000000000000000001:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
            }
        }))
        .unwrap();
        let deletion =
            execute(&database, Operation::GetDeletionRecord, &deletion_input).unwrap_err();
        assert_eq!(deletion.code, "NOT_FOUND");

        let events = call(
            &database,
            Operation::Outbox,
            None,
            serde_json::json!({"consumer": "ffi-consumer", "limit": 100}),
        );
        assert!(events["result"].as_array().unwrap().len() >= 3);
        let head = database.metrics().unwrap().commit_seq;
        let acknowledged = call(
            &database,
            Operation::AckOutbox,
            Some("ffi-all-outbox-ack"),
            serde_json::json!({"consumer": "ffi-consumer", "acknowledged_seq": head}),
        );
        assert_eq!(acknowledged["ok"], true);
        let memory_deleted = call(
            &database,
            Operation::DeleteMemory,
            Some("ffi-all-memory-delete"),
            serde_json::json!({"id": "ffi-all-memory", "expected_version": 1}),
        );
        assert_eq!(memory_deleted["result"]["version"], 2);
        let resource_deleted = call(
            &database,
            Operation::DeleteResource,
            Some("ffi-all-resource-delete"),
            serde_json::json!({"id": "ffi-all-resource", "expected_version": 1}),
        );
        assert_eq!(resource_deleted["result"]["version"], 2);
    }
}
