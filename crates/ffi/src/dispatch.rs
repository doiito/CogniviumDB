use std::io::{self, Write};
use std::path::PathBuf;

use cogniviumdb::model::{
    ArtifactRetentionReapRequest, DeleteRequest, MemorySearchRequest, MemoryTtlReapRequest,
    MemoryWriteRequest, ObservationInput, OutboxAckRequest, ResourceSearchRequest,
    ResourceWriteRequest, RetrievalRequest, VerifyAnswerRequest,
};
use cogniviumdb::{Database, DatabaseConfig};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::Operation;
use crate::failure::Failure;
use crate::types::MAX_RESULT_BYTES;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct OpenConfig {
    data_dir: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ExecuteEnvelope {
    tenant: String,
    #[serde(default)]
    idempotency_key: Option<String>,
    request: Value,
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

pub(crate) fn open_database(config: &[u8]) -> Result<Database, Failure> {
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
    Database::open(DatabaseConfig::new(PathBuf::from(config.data_dir))).map_err(Failure::from)
}

pub(crate) fn execute(
    database: &Database,
    operation: Operation,
    input: &[u8],
) -> Result<Vec<u8>, Failure> {
    let ExecuteEnvelope {
        tenant,
        idempotency_key,
        request: request_value,
    } = serde_json::from_slice(input)?;
    validate_identity(&tenant, idempotency_key.as_deref(), operation)?;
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
            success(database.reap_expired_memories(&tenant, &request)?)
        }
        Operation::ReapRetainedArtifacts => {
            let request = request::<ArtifactRetentionReapRequest>(request_value)?;
            success(database.reap_retained_artifacts(&tenant, &request)?)
        }
        Operation::GetDeletionRecord => {
            let request = request::<DeletionRead>(request_value)?;
            success(database.deletion_record(&tenant, &request.id)?)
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
    );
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

#[cfg(test)]
mod tests {
    use super::*;

    fn call(database: &Database, operation: Operation, key: Option<&str>, request: Value) -> Value {
        let mut envelope = serde_json::json!({"tenant": "tenant-a", "request": request});
        if let Some(key) = key {
            envelope["idempotency_key"] = Value::String(key.to_owned());
        }
        let input = serde_json::to_vec(&envelope).unwrap();
        serde_json::from_slice(&execute(database, operation, &input).unwrap()).unwrap()
    }

    #[test]
    fn dispatch_preserves_resource_idempotency_and_read_back() {
        let directory = tempfile::tempdir().unwrap();
        let database = Database::open(DatabaseConfig::new(directory.path())).unwrap();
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
        let database = Database::open(DatabaseConfig::new(directory.path())).unwrap();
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
    fn success_serialization_is_hard_bounded() {
        let failure = encode_success("result larger than limit", 8).unwrap_err();
        assert_eq!(failure.status, crate::Status::ResourceExhausted);
        assert_eq!(failure.code, "RESOURCE_EXHAUSTED");
    }

    #[test]
    fn all_v1_operation_ids_dispatch_to_real_engine_paths() {
        let directory = tempfile::tempdir().unwrap();
        let database = Database::open(DatabaseConfig::new(directory.path())).unwrap();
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
            None,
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
