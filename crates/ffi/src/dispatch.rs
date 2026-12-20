use std::io::{self, Write};
use std::path::PathBuf;

use cogniviumdb::model::{
    ArtifactRetentionReapRequest, DeleteRequest, MemoryConsolidationRequest,
    MemoryFeedbackAdjudicationRequest, MemoryFeedbackAdjudicationSearchRequest,
    MemoryFeedbackSearchRequest, MemoryFeedbackWriteRequest, MemorySearchRequest,
    MemoryTtlReapRequest, MemoryWriteRequest, ObservationInput, OutboxAckRequest,
    ResourceSearchRequest, ResourceWriteRequest, RetrievalRequest, VerifyAnswerRequest,
};
use cogniviumdb::{
    Database, DatabaseConfig, Deadline, DeletionHoldReleaseRequest, DeletionHoldRequest,
    MemoryFeedbackPrincipal, SecurityQueryContext, api::ApiKeys,
};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use zeroize::Zeroize;

use crate::Operation;
use crate::failure::Failure;
use crate::security::{FfiSecurity, SecurityRefreshReport};
use crate::types::MAX_RESULT_BYTES;

#[derive(Deserialize)]
#[serde(transparent)]
struct SensitiveString(String);

impl SensitiveString {
    fn as_str(&self) -> &str {
        &self.0
    }
}

impl Drop for SensitiveString {
    fn drop(&mut self) {
        self.0.zeroize();
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OpenConfig {
    data_dir: String,
    #[serde(default)]
    api_keys: Option<SensitiveString>,
    #[serde(default)]
    security_anchor_control_file: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ExecuteEnvelope {
    tenant: String,
    #[serde(default)]
    idempotency_key: Option<String>,
    #[serde(default)]
    initiator_bearer_token: Option<SensitiveString>,
    #[serde(default)]
    approval_bearer_token: Option<SensitiveString>,
    #[serde(default)]
    purpose: Option<String>,
    #[serde(default)]
    workspace: Option<String>,
    request: Value,
}

#[derive(Debug)]
pub(crate) struct FfiDatabase {
    database: Database,
    governance: Option<ApiKeys>,
    security: Option<FfiSecurity>,
}

impl std::ops::Deref for FfiDatabase {
    type Target = Database;

    fn deref(&self) -> &Self::Target {
        &self.database
    }
}

impl FfiDatabase {
    pub(crate) fn authorize_query(
        &self,
        credential: &[u8],
        purpose: Option<&str>,
        workspace: Option<&str>,
        deadline: Deadline,
    ) -> Result<SecurityQueryContext, Failure> {
        self.security
            .as_ref()
            .ok_or_else(|| Failure::invalid("SECURITY_REQUIRED", "query security is required"))?
            .authorize_query(&self.database, credential, purpose, workspace, deadline)
    }

    pub(crate) fn shutdown(&self) {
        if let Some(security) = &self.security {
            security.shutdown();
        }
    }

    fn security_enabled(&self) -> bool {
        self.security.is_some()
    }
}

impl Drop for FfiDatabase {
    fn drop(&mut self) {
        self.shutdown();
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
struct MemoryFeedbackAdjudicationWrite {
    feedback_id: String,
    adjudication: MemoryFeedbackAdjudicationRequest,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct MemoryFeedbackAdjudicationSearch {
    feedback_id: String,
    search: MemoryFeedbackAdjudicationSearchRequest,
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
    if config.security_anchor_control_file.is_some() && config.api_keys.is_none() {
        return Err(Failure::invalid(
            "INVALID_CONFIG",
            "security_anchor_control_file requires api_keys",
        ));
    }
    if let Some(path) = &config.security_anchor_control_file
        && (path.is_empty() || path.len() > 4096 || path.contains('\0'))
    {
        return Err(Failure::invalid(
            "INVALID_CONFIG",
            "security_anchor_control_file must contain 1..=4096 bytes without NUL",
        ));
    }
    let governance = config
        .api_keys
        .as_ref()
        .map(|keys| ApiKeys::parse(keys.as_str()))
        .transpose()?;
    let database = Database::open(DatabaseConfig::new(PathBuf::from(config.data_dir)))?;
    let security = match (&config.security_anchor_control_file, &governance) {
        (Some(path), Some(keys)) => Some(FfiSecurity::prepare(
            &database,
            keys,
            PathBuf::from(path).as_path(),
        )?),
        (None, _) => None,
        (Some(_), None) => unreachable!("validated security identity provider"),
    };
    Ok(FfiDatabase {
        database,
        governance,
        security,
    })
}

pub(crate) fn refresh_security(database: &FfiDatabase) -> Result<Vec<u8>, Failure> {
    let report: SecurityRefreshReport = database
        .security
        .as_ref()
        .ok_or_else(|| {
            Failure::invalid(
                "SECURITY_CONTROL_NOT_CONFIGURED",
                "FFI security control is not configured",
            )
        })?
        .refresh(&database.database)?;
    encode_success(report, 16 * 1024)
}

pub(crate) fn execute(
    database: &FfiDatabase,
    operation: Operation,
    input: &[u8],
) -> Result<Vec<u8>, Failure> {
    let envelope: ExecuteEnvelope = serde_json::from_slice(input)?;
    validate_identity(&envelope, database.security_enabled(), operation)?;
    let ExecuteEnvelope {
        tenant,
        idempotency_key,
        initiator_bearer_token,
        approval_bearer_token,
        purpose,
        workspace,
        request: request_value,
    } = envelope;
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
            let authorization = database
                .security
                .as_ref()
                .map(|security| {
                    security.authorize_resource_write(
                        &database.database,
                        &tenant,
                        initiator_bearer_token
                            .as_ref()
                            .map(SensitiveString::as_str)
                            .unwrap_or_default()
                            .as_bytes(),
                        purpose.as_deref(),
                        workspace.as_deref(),
                    )
                })
                .transpose()?;
            let request = request::<ResourceWriteRequest>(request_value)?;
            let key = required_key(idempotency_key.as_deref())?;
            success(match authorization {
                Some(authorization) => authorization.upsert(&database.database, key, &request)?,
                None => database.upsert_resource(&tenant, key, &request)?,
            })
        }
        Operation::GetResource => {
            let request = request::<ResourceRead>(request_value)?;
            success(database.resource(&tenant, &request.id, request.snapshot_seq)?)
        }
        Operation::DeleteResource => {
            let authorization = database
                .security
                .as_ref()
                .map(|security| {
                    security.authorize_resource_write(
                        &database.database,
                        &tenant,
                        initiator_bearer_token
                            .as_ref()
                            .map(SensitiveString::as_str)
                            .unwrap_or_default()
                            .as_bytes(),
                        purpose.as_deref(),
                        workspace.as_deref(),
                    )
                })
                .transpose()?;
            let ResourceDelete {
                id,
                expected_version,
                reason,
            } = request::<ResourceDelete>(request_value)?;
            let key = required_key(idempotency_key.as_deref())?;
            let request = DeleteRequest {
                expected_version,
                reason,
            };
            success(match authorization {
                Some(authorization) => {
                    authorization.delete(&database.database, &id, key, &request)?
                }
                None => database.delete_resource(&tenant, &id, key, &request)?,
            })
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
                initiator_bearer_token.as_ref().map(SensitiveString::as_str),
                approval_bearer_token.as_ref().map(SensitiveString::as_str),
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
                initiator_bearer_token.as_ref().map(SensitiveString::as_str),
                approval_bearer_token.as_ref().map(SensitiveString::as_str),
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
                initiator_bearer_token.as_ref().map(SensitiveString::as_str),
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
                initiator_bearer_token.as_ref().map(SensitiveString::as_str),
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
        Operation::AdjudicateMemoryFeedback => {
            let principal = authorize_memory_feedback(
                database,
                &tenant,
                initiator_bearer_token.as_ref().map(SensitiveString::as_str),
                true,
            )?;
            let request = request::<MemoryFeedbackAdjudicationWrite>(request_value)?;
            success(database.adjudicate_memory_feedback(
                &tenant,
                required_key(idempotency_key.as_deref())?,
                &request.feedback_id,
                &request.adjudication,
                &principal,
            )?)
        }
        Operation::GetMemoryFeedbackAdjudication => {
            let request = request::<MemoryFeedbackRead>(request_value)?;
            success(database.memory_feedback_adjudication(&tenant, &request.id)?)
        }
        Operation::SearchMemoryFeedbackAdjudications => {
            let request = request::<MemoryFeedbackAdjudicationSearch>(request_value)?;
            success(database.search_memory_feedback_adjudications(
                &tenant,
                &request.feedback_id,
                &request.search,
            )?)
        }
        Operation::ConsolidateMemory => {
            let principal = authorize_memory_feedback(
                database,
                &tenant,
                initiator_bearer_token.as_ref().map(SensitiveString::as_str),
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
    envelope: &ExecuteEnvelope,
    security_enabled: bool,
    operation: Operation,
) -> Result<(), Failure> {
    let tenant = &envelope.tenant;
    let idempotency_key = envelope.idempotency_key.as_deref();
    let initiator_bearer_token = envelope
        .initiator_bearer_token
        .as_ref()
        .map(SensitiveString::as_str);
    let approval_bearer_token = envelope
        .approval_bearer_token
        .as_ref()
        .map(SensitiveString::as_str);
    let purpose = envelope.purpose.as_deref();
    let workspace = envelope.workspace.as_deref();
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
            | Operation::AdjudicateMemoryFeedback
            | Operation::ConsolidateMemory
            | Operation::ReapExpiredMemories
    );
    let requires_dual_approval = matches!(
        operation,
        Operation::EstablishDeletionHold | Operation::ReleaseDeletionHold
    );
    let authenticated_resource_write = security_enabled
        && matches!(
            operation,
            Operation::UpsertResource | Operation::DeleteResource
        );
    let requires_initiator = authenticated_resource_write
        || matches!(
            operation,
            Operation::RecordMemoryFeedback
                | Operation::RecordReviewedMemoryFeedback
                | Operation::AdjudicateMemoryFeedback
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
    if (purpose.is_some() || workspace.is_some()) && !authenticated_resource_write {
        return Err(Failure::invalid(
            "INVALID_CONTEXT",
            "purpose and workspace are accepted only by authenticated resource writes",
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

    fn run_native_arrow_consumer(
        root: &std::path::Path,
        language: &str,
        stream: &mut crate::arrow_stream::ArrowArrayStream,
    ) {
        use std::os::unix::ffi::OsStrExt;
        let (variable, driver, standard) = match language {
            "c" => ("CC", "gcc", "-std=c11"),
            "c++" => ("CXX", "g++", "-std=c++17"),
            _ => panic!("unsupported Arrow consumer language: {language}"),
        };
        // This consumer is compiled at test runtime, outside Cargo's linker configuration.
        let compiler = std::env::var_os(variable)
            .map(std::path::PathBuf::from)
            .unwrap_or_else(|| {
                let root = std::env::var_os("COGNIVIUM_NATIVE_GCC_ROOT")
                    .unwrap_or_else(|| "/usr/local/gcc-14.2.0".into());
                std::path::PathBuf::from(root).join("bin").join(driver)
            });
        assert!(
            compiler.is_absolute(),
            "{variable} must be an absolute path"
        );
        // The test process preloads ASan for its instrumented consumer. Keep
        // that preload out of the compiler process, including version probes.
        let version = std::process::Command::new(&compiler)
            .env_remove("LD_PRELOAD")
            .arg("-dumpfullversion")
            .output()
            .expect("probe the configured native compiler");
        assert!(version.status.success(), "cannot identify {compiler:?}");
        assert_eq!(version.stdout.trim_ascii(), b"14.2.0", "{compiler:?}");
        let source =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/arrow_consumer.c");
        let include = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("include");
        let library = root.join(format!("arrow-consumer-{language}.so"));
        let mut command = std::process::Command::new(compiler);
        command.env_remove("LD_PRELOAD");
        command.args(["-shared", "-fPIC", standard]);
        if std::env::var_os("COGNIVIUM_ARROW_CONSUMER_SANITIZE").is_some() {
            command.args(["-fsanitize=address,undefined", "-fno-omit-frame-pointer"]);
        }
        let output = command
            .arg("-I")
            .arg(include)
            .arg(source)
            .arg("-o")
            .arg(&library)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let path = std::ffi::CString::new(library.as_os_str().as_bytes()).unwrap();
        // SAFETY: The freshly built shared object exists and exports the named C function.
        unsafe {
            let module = libc::dlopen(path.as_ptr(), libc::RTLD_NOW);
            assert!(!module.is_null());
            let symbol = libc::dlsym(module, c"cognivium_test_consume_arrow".as_ptr());
            assert!(!symbol.is_null());
            let consume: unsafe extern "C" fn(*mut crate::arrow_stream::ArrowArrayStream) -> i32 =
                std::mem::transmute(symbol);
            assert_eq!(consume(stream), 0, "{language} Arrow consumer failed");
            assert_eq!(libc::dlclose(module), 0);
        }
    }

    fn private(path: &std::path::Path, bytes: impl AsRef<[u8]>) {
        use std::os::unix::fs::PermissionsExt;

        std::fs::write(path, bytes).unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }

    fn prepare_security_fixture(root: &std::path::Path) -> std::path::PathBuf {
        use cogniviumdb::ObjectPolicyFilePublishOptions;
        use std::os::unix::fs::PermissionsExt;
        use std::sync::atomic::AtomicBool;

        let source = root.join("source");
        std::fs::create_dir(&source).unwrap();
        std::fs::set_permissions(&source, std::fs::Permissions::from_mode(0o700)).unwrap();
        let database = Database::open(DatabaseConfig::new(root.join("db"))).unwrap();
        let control_file = root.join("control.json");
        private(
            &control_file,
            serde_json::json!({
                "format":"cognivium.security-anchor-control.v1",
                "source":source,
                "authority":"ffi-security",
                "mode":"publish",
                "refresh_interval_ms":10000,
                "tenants":[{
                    "tenant":"tenant-a",
                    "subject":"admin",
                    "identity_generation":7
                }]
            })
            .to_string(),
        );
        let control = database
            .prepare_object_security_anchor_control(
                &control_file,
                &mut cogniviumdb::ObjectSecurityAnchorControl::startup_budget(),
            )
            .unwrap();
        let policy_file = root.join("policy.json");
        private(
            &policy_file,
            serde_json::json!({
                "format":"cognivium.object-policy.v1",
                "tenant":"tenant-a",
                "generation":1,
                "create_defaults":{
                    "classification":"internal",
                    "source":"ffi",
                    "labels":{"review":"pending"}
                },
                "rules":[
                    {
                        "id":"manage",
                        "effect":"allow",
                        "actions":[
                            "security.policy.manage",
                            "security.labels.manage",
                            "security.labels.read"
                        ],
                        "selector":{"subjects":["admin"]},
                        "fields":{"all":true,"names":[]}
                    },
                    {
                        "id":"write",
                        "effect":"allow",
                        "actions":["resource.write"],
                        "selector":{
                            "subjects":["writer"],
                            "workspaces":["space-a"],
                            "purposes":["research"]
                        },
                        "fields":{"all":true,"names":[]}
                    },
                    {
                        "id":"read",
                        "effect":"allow",
                        "actions":["resource.read"],
                        "selector":{
                            "subjects":["reader"],
                            "workspaces":["space-a"],
                            "purposes":["research"],
                            "classifications":["internal"],
                            "sources":["ffi"]
                        },
                        "fields":{"all":true,"names":[]}
                    }
                ]
            })
            .to_string(),
        );
        control
            .publish_policy_file(
                &database,
                "tenant-a",
                &policy_file,
                ObjectPolicyFilePublishOptions {
                    expected_generation: None,
                    idempotency_key: "ffi-policy",
                    bootstrap: true,
                },
                &mut control.operation_budget(),
            )
            .unwrap();
        control
            .bind_tenant(&database, "tenant-a", "ffi-bind")
            .unwrap();
        control
            .initialize_source(&database, &mut control.operation_budget())
            .unwrap();
        control
            .bootstrap_tenant(&database, "tenant-a", &mut control.operation_budget())
            .unwrap();
        let report = control.refresh(&database, &AtomicBool::new(false)).unwrap();
        assert_eq!((report.current, report.failed), (1, 0));
        drop(control);
        drop(database);
        control_file
    }

    #[test]
    fn security_control_config_is_known_and_requires_an_identity_provider() {
        let directory = tempfile::tempdir().unwrap();
        let config = serde_json::to_vec(&serde_json::json!({
            "data_dir": directory.path().join("db"),
            "security_anchor_control_file": directory.path().join("control.json")
        }))
        .unwrap();
        assert_eq!(open_database(&config).unwrap_err().code, "INVALID_CONFIG");
    }

    #[test]
    fn authenticated_arrow_stream_keeps_array_lease_after_stream_release() {
        use crate::arrow_stream::ArrowArrayStream;
        use crate::registry;
        use arrow_array::ffi::from_ffi;
        use arrow_array::{StringArray, StructArray, make_array};
        use arrow_data::ffi::FFI_ArrowArray;
        use arrow_schema::ffi::FFI_ArrowSchema;

        let root = tempfile::tempdir().unwrap();
        let control_file = prepare_security_fixture(root.path());
        let config = serde_json::to_vec(&serde_json::json!({
            "data_dir":root.path().join("db"),
            "api_keys":"writer-key=tenant-a|subject=writer|allow=resource.write|workspaces=space-a|purposes=research|policy_generation=7,reader-key=tenant-a|subject=reader|allow=resource.read+query.execute|workspaces=space-a|purposes=research|resources=resource+query|policy_generation=7",
            "security_anchor_control_file":control_file
        })).unwrap();
        let handle = registry::insert_database(open_database(&config).unwrap()).unwrap();
        let db = registry::database(handle).unwrap();
        let write = br#"{"tenant":"tenant-a","idempotency_key":"arrow-write","initiator_bearer_token":"writer-key","purpose":"research","workspace":"space-a","request":{"id":"arrow-resource","payload":{"kind":"resource","iri":"urn:ffi:arrow","scope":"test"}}}"#;
        execute(&db, Operation::UpsertResource, write).unwrap();
        let write_second = br#"{"tenant":"tenant-a","idempotency_key":"arrow-write-2","initiator_bearer_token":"writer-key","purpose":"research","workspace":"space-a","request":{"id":"arrow-resource-2","payload":{"kind":"resource","iri":"urn:ffi:arrow:2","scope":"test"}}}"#;
        execute(&db, Operation::UpsertResource, write_second).unwrap();
        let baseline = db.metrics().unwrap().query_result_memory.used;
        let input = br#"{"initiator_bearer_token":"reader-key","purpose":"research","workspace":"space-a","request":{"cypher":"MATCH (r:Resource) RETURN r.id LIMIT 3","deadline_ms":30000},"page_rows":1,"execution":"streaming"}"#;
        let denied_input = br#"{"initiator_bearer_token":"unknown-key","purpose":"research","workspace":"space-a","request":{"cypher":"MATCH (r:Resource) RETURN r.id LIMIT 3","deadline_ms":30000},"page_rows":1,"execution":"streaming"}"#;
        let mut stream = ArrowArrayStream::empty();
        let mut error = crate::CogniviumBuffer::empty();
        // SAFETY: Input is live; output structures are distinct writable storage.
        let denied = unsafe {
            crate::abi::cognivium_v1_query_arrow(
                handle,
                denied_input.as_ptr(),
                denied_input.len(),
                &raw mut stream,
                &raw mut error,
            )
        };
        assert_eq!(denied, crate::Status::DatabaseError.code());
        assert!(stream.release.is_none());
        // SAFETY: The ABI returned a live error allocation.
        unsafe { crate::abi::cognivium_v1_buffer_free(&raw mut error) };
        // SAFETY: Input is live; output structures are distinct writable storage.
        let status = unsafe {
            crate::abi::cognivium_v1_query_arrow(
                handle,
                input.as_ptr(),
                input.len(),
                &raw mut stream,
                &raw mut error,
            )
        };
        assert_eq!(status, crate::Status::Ok.code(), "{:?}", error);
        assert!(error.data.is_null());
        let mut schema = FFI_ArrowSchema::empty();
        // SAFETY: Stream and schema storage are live; callbacks are serialized.
        assert_eq!(
            unsafe { stream.get_schema.unwrap()(&raw mut stream, &raw mut schema) },
            0
        );
        let schema_value = arrow_schema::Schema::try_from(&schema).unwrap();
        assert_eq!(schema_value.field(0).name(), "id");
        let mut array = FFI_ArrowArray::empty();
        // SAFETY: Stream and array storage are live; callbacks are serialized.
        assert_eq!(
            unsafe { stream.get_next.unwrap()(&raw mut stream, &raw mut array) },
            0
        );
        // SAFETY: Array and schema were produced by the Arrow C interfaces and are live.
        let data = unsafe { from_ffi(array, &schema) }.unwrap();
        let imported = make_array(data);
        let struct_array = imported.as_any().downcast_ref::<StructArray>().unwrap();
        let ids = struct_array
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(ids.value(0), "arrow-resource");
        assert!(db.metrics().unwrap().query_result_memory.used > baseline);
        // SAFETY: Live stream storage is released once, while the imported array remains live.
        let release = stream.release.unwrap();
        unsafe { release(&raw mut stream) };
        assert!(stream.release.is_none());
        // SAFETY: A repeated callback sees the already released, still-live structure.
        unsafe { release(&raw mut stream) };
        assert_eq!(db.metrics().unwrap().query_page_active_sessions, 0);
        assert!(db.metrics().unwrap().query_result_memory.used > baseline);
        drop(imported);
        assert_eq!(db.metrics().unwrap().query_result_memory.used, baseline);
        for language in ["c", "c++"] {
            // SAFETY: Input and output storage are live and distinct.
            assert_eq!(
                unsafe {
                    crate::abi::cognivium_v1_query_arrow(
                        handle,
                        input.as_ptr(),
                        input.len(),
                        &raw mut stream,
                        &raw mut error,
                    )
                },
                crate::Status::Ok.code()
            );
            run_native_arrow_consumer(root.path(), language, &mut stream);
            assert_eq!(db.metrics().unwrap().query_result_memory.used, baseline);
        }
        // SAFETY: Input and output storage are live and distinct.
        assert_eq!(
            unsafe {
                crate::abi::cognivium_v1_query_arrow(
                    handle,
                    input.as_ptr(),
                    input.len(),
                    &raw mut stream,
                    &raw mut error,
                )
            },
            crate::Status::Ok.code()
        );
        let mut page = FFI_ArrowArray::empty();
        // SAFETY: Callbacks use one live stream serially.
        assert_eq!(
            unsafe { stream.get_next.unwrap()(&raw mut stream, &raw mut page) },
            0
        );
        // SAFETY: This is a live array returned by the stream.
        unsafe { page.release().unwrap()(&raw mut page) };
        assert_eq!(
            unsafe { stream.get_next.unwrap()(&raw mut stream, &raw mut page) },
            0
        );
        assert_eq!(page.len(), 1);
        // SAFETY: This is a live second batch returned by the stream.
        unsafe { page.release().unwrap()(&raw mut page) };
        assert_eq!(
            unsafe { stream.get_next.unwrap()(&raw mut stream, &raw mut page) },
            0
        );
        assert!(page.release().is_none());
        let mut final_schema = FFI_ArrowSchema::empty();
        assert_eq!(
            unsafe { stream.get_schema.unwrap()(&raw mut stream, &raw mut final_schema) },
            0
        );
        assert_eq!(
            arrow_schema::Schema::try_from(&final_schema).unwrap(),
            schema_value
        );
        // SAFETY: The stream is live and released once after EOS.
        unsafe { stream.release.unwrap()(&raw mut stream) };
        assert_eq!(db.metrics().unwrap().query_result_memory.used, baseline);
        // SAFETY: Input and output storage are live and distinct.
        assert_eq!(
            unsafe {
                crate::abi::cognivium_v1_query_arrow(
                    handle,
                    input.as_ptr(),
                    input.len(),
                    &raw mut stream,
                    &raw mut error,
                )
            },
            crate::Status::Ok.code()
        );
        let mut retained_array = FFI_ArrowArray::empty();
        // SAFETY: A live stream returns the first governed batch.
        assert_eq!(
            unsafe { stream.get_next.unwrap()(&raw mut stream, &raw mut retained_array) },
            0
        );
        let tenant_source = std::fs::read_dir(root.path().join("source"))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| path.is_dir())
            .unwrap();
        let head_file = tenant_source.join("HEAD");
        let hidden_head = tenant_source.join("HEAD.saved-by-arrow-test");
        std::fs::rename(&head_file, &hidden_head).unwrap();
        assert_eq!(
            refresh_security(&db).unwrap_err().code,
            "OBJECT_SECURITY_ACTIVATION_STAGED"
        );
        let mut rejected_array = FFI_ArrowArray::empty();
        // SAFETY: The stale stream must fail closed before returning another page.
        assert_eq!(
            unsafe { stream.get_next.unwrap()(&raw mut stream, &raw mut rejected_array) },
            libc::EIO
        );
        assert!(rejected_array.release().is_none());
        let code =
            unsafe { std::ffi::CStr::from_ptr(stream.get_last_error.unwrap()(&raw mut stream)) };
        assert_eq!(code.to_bytes(), b"OBJECT_SECURITY_CONTROL_UNAVAILABLE");
        assert!(db.metrics().unwrap().query_result_memory.used > baseline);
        std::fs::rename(&hidden_head, &head_file).unwrap();
        refresh_security(&db).unwrap();
        // SAFETY: The failed stream and its retained array have independent owners.
        unsafe {
            stream.release.unwrap()(&raw mut stream);
            retained_array.release().unwrap()(&raw mut retained_array);
        }
        assert_eq!(db.metrics().unwrap().query_result_memory.used, baseline);
        // SAFETY: Input and output storage are live and distinct.
        assert_eq!(
            unsafe {
                crate::abi::cognivium_v1_query_arrow(
                    handle,
                    input.as_ptr(),
                    input.len(),
                    &raw mut stream,
                    &raw mut error,
                )
            },
            crate::Status::Ok.code()
        );
        let mut second_array = FFI_ArrowArray::empty();
        // SAFETY: A fresh live stream produces one governed batch.
        assert_eq!(
            unsafe { stream.get_next.unwrap()(&raw mut stream, &raw mut second_array) },
            0
        );
        let close_barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
        let closer_barrier = std::sync::Arc::clone(&close_barrier);
        let closer = std::thread::spawn(move || {
            closer_barrier.wait();
            registry::remove_database(handle)
        });
        close_barrier.wait();
        // SAFETY: The exported array owns its page independently of database close.
        unsafe { second_array.release().unwrap()(&raw mut second_array) };
        closer.join().unwrap().unwrap();
        let mut empty = FFI_ArrowArray::empty();
        // SAFETY: The still-live stream must reject continuation after close.
        assert_eq!(
            unsafe { stream.get_next.unwrap()(&raw mut stream, &raw mut empty) },
            libc::EIO
        );
        // SAFETY: get_last_error points to a live stable code until the next callback.
        let code =
            unsafe { std::ffi::CStr::from_ptr(stream.get_last_error.unwrap()(&raw mut stream)) };
        assert_eq!(code.to_bytes(), b"OBJECT_SECURITY_CONTROL_UNAVAILABLE");
        // SAFETY: The stream remains live after database close and is released once.
        unsafe { stream.release.unwrap()(&raw mut stream) };
        assert_eq!(db.metrics().unwrap().query_result_memory.used, baseline);
    }

    #[test]
    fn configured_security_dispatches_resource_writes_through_format_two_authorization() {
        let root = tempfile::tempdir().unwrap();
        let control_file = prepare_security_fixture(root.path());
        let config = serde_json::to_vec(&serde_json::json!({
            "data_dir": root.path().join("db"),
            "api_keys":"writer-key=tenant-a|subject=writer|allow=resource.write|workspaces=space-a|purposes=research|policy_generation=7",
            "security_anchor_control_file":control_file
        }))
        .unwrap();
        let database = open_database(&config).unwrap();
        let create = br#"{
          "tenant":"tenant-a",
          "idempotency_key":"ffi-secure-create",
          "initiator_bearer_token":"writer-key",
          "purpose":"research",
          "workspace":"space-a",
          "request":{"id":"secure-resource","payload":{"kind":"resource","iri":"urn:ffi:secure","scope":"test"}}
        }"#;
        let first: Value =
            serde_json::from_slice(&execute(&database, Operation::UpsertResource, create).unwrap())
                .unwrap();
        let replay: Value =
            serde_json::from_slice(&execute(&database, Operation::UpsertResource, create).unwrap())
                .unwrap();
        assert_eq!(first["result"]["version"], 1);
        assert_eq!(replay["result"]["idempotent_replay"], true);
        assert_eq!(
            first["result"]["commit_seq"],
            replay["result"]["commit_seq"]
        );
        for (id, payload) in [
            (
                "secure-entity",
                serde_json::json!({
                    "kind":"entity",
                    "canonical_id":"urn:ffi:entity",
                    "entity_type":"test",
                    "state":"active"
                }),
            ),
            (
                "secure-artifact",
                serde_json::json!({
                    "kind":"artifact",
                    "uri":"urn:ffi:artifact",
                    "content_digest":format!("sha256:{}", "ab".repeat(32)),
                    "mime_type":"text/plain"
                }),
            ),
            (
                "secure-chunk",
                serde_json::json!({
                    "kind":"chunk",
                    "artifact_id":"secure-artifact",
                    "locator":"line:1",
                    "text":"secure chunk"
                }),
            ),
        ] {
            let input = serde_json::to_vec(&serde_json::json!({
                "tenant":"tenant-a",
                "idempotency_key":format!("ffi-create-{id}"),
                "initiator_bearer_token":"writer-key",
                "purpose":"research",
                "workspace":"space-a",
                "request":{"id":id,"payload":payload}
            }))
            .unwrap();
            let created: Value = serde_json::from_slice(
                &execute(&database, Operation::UpsertResource, &input).unwrap(),
            )
            .unwrap();
            assert_eq!(created["result"]["version"], 1, "{id}");
        }

        let update = br#"{
          "tenant":"tenant-a",
          "idempotency_key":"ffi-secure-update",
          "initiator_bearer_token":"writer-key",
          "purpose":"research",
          "workspace":"space-a",
          "request":{"id":"secure-resource","expected_version":1,"payload":{"kind":"resource","iri":"urn:ffi:updated","scope":"test"}}
        }"#;
        let updated: Value =
            serde_json::from_slice(&execute(&database, Operation::UpsertResource, update).unwrap())
                .unwrap();
        assert_eq!(updated["result"]["version"], 2);

        let malformed = br#"{
          "tenant":"tenant-a",
          "idempotency_key":"ffi-secure-denied",
          "initiator_bearer_token":"wrong-key",
          "purpose":"research",
          "workspace":"space-a",
          "request":{}
        }"#;
        assert_eq!(
            execute(&database, Operation::UpsertResource, malformed)
                .unwrap_err()
                .code,
            "UNAUTHORIZED"
        );
        for denied in [
            serde_json::json!({
                "tenant":"tenant-b",
                "idempotency_key":"ffi-secure-foreign",
                "initiator_bearer_token":"writer-key",
                "purpose":"research",
                "workspace":"space-a",
                "request":{}
            }),
            serde_json::json!({
                "tenant":"tenant-a",
                "idempotency_key":"ffi-secure-purpose",
                "initiator_bearer_token":"writer-key",
                "purpose":"operations",
                "workspace":"space-a",
                "request":{}
            }),
        ] {
            let input = serde_json::to_vec(&denied).unwrap();
            assert_eq!(
                execute(&database, Operation::UpsertResource, &input)
                    .unwrap_err()
                    .code,
                "FORBIDDEN"
            );
        }

        let refresh: Value = serde_json::from_slice(&refresh_security(&database).unwrap()).unwrap();
        assert_eq!(refresh["result"]["current"], 1);
        assert_eq!(refresh["result"]["refresh_interval_ms"], 10_000);

        drop(database);
        let database = open_database(&config).unwrap();
        let replay_after_reopen: Value =
            serde_json::from_slice(&execute(&database, Operation::UpsertResource, update).unwrap())
                .unwrap();
        assert_eq!(replay_after_reopen["result"]["version"], 2);
        assert_eq!(replay_after_reopen["result"]["idempotent_replay"], true);

        let delete = br#"{
          "tenant":"tenant-a",
          "idempotency_key":"ffi-secure-delete",
          "initiator_bearer_token":"writer-key",
          "purpose":"research",
          "workspace":"space-a",
          "request":{"id":"secure-resource","expected_version":2,"reason":"done"}
        }"#;
        let deleted: Value =
            serde_json::from_slice(&execute(&database, Operation::DeleteResource, delete).unwrap())
                .unwrap();
        assert_eq!(deleted["result"]["version"], 3);
        assert!(matches!(
            database.resource("tenant-a", "secure-resource", None),
            Err(cogniviumdb::Error::NotFound)
        ));
    }

    #[test]
    fn security_shutdown_fences_an_authorized_write_before_wal() {
        let root = tempfile::tempdir().unwrap();
        let control_file = prepare_security_fixture(root.path());
        let config = serde_json::to_vec(&serde_json::json!({
            "data_dir": root.path().join("db"),
            "api_keys":"writer-key=tenant-a|subject=writer|allow=resource.write|workspaces=space-a|purposes=research|policy_generation=7",
            "security_anchor_control_file":control_file
        }))
        .unwrap();
        let database = open_database(&config).unwrap();
        let authorization = database
            .security
            .as_ref()
            .unwrap()
            .authorize_resource_write(
                &database.database,
                "tenant-a",
                b"writer-key",
                Some("research"),
                Some("space-a"),
            )
            .unwrap();
        let head = database.metrics().unwrap().commit_seq;
        database.shutdown();
        let request: ResourceWriteRequest = serde_json::from_value(serde_json::json!({
            "id":"closed-resource",
            "payload":{"kind":"resource","iri":"urn:ffi:closed","scope":"test"}
        }))
        .unwrap();
        assert!(
            authorization
                .upsert(&database.database, "closed-write", &request)
                .is_err()
        );
        assert_eq!(database.metrics().unwrap().commit_seq, head);
        assert_eq!(
            refresh_security(&database).unwrap_err().code,
            "OBJECT_SECURITY_CONTROL_UNAVAILABLE"
        );
    }

    #[test]
    fn source_refresh_failure_fences_writes_and_a_later_refresh_recovers() {
        let root = tempfile::tempdir().unwrap();
        let control_file = prepare_security_fixture(root.path());
        let config = serde_json::to_vec(&serde_json::json!({
            "data_dir": root.path().join("db"),
            "api_keys":"writer-key=tenant-a|subject=writer|allow=resource.write|workspaces=space-a|purposes=research|policy_generation=7",
            "security_anchor_control_file":control_file
        }))
        .unwrap();
        let database = open_database(&config).unwrap();
        let tenant_source = std::fs::read_dir(root.path().join("source"))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| path.is_dir())
            .unwrap();
        let head_file = tenant_source.join("HEAD");
        let hidden_head = tenant_source.join("HEAD.saved-by-test");
        std::fs::rename(&head_file, &hidden_head).unwrap();
        assert_eq!(
            refresh_security(&database).unwrap_err().code,
            "OBJECT_SECURITY_ACTIVATION_STAGED"
        );
        let before = database.metrics().unwrap().commit_seq;
        let request = br#"{
          "tenant":"tenant-a",
          "idempotency_key":"ffi-source-retry",
          "initiator_bearer_token":"writer-key",
          "purpose":"research",
          "workspace":"space-a",
          "request":{"id":"source-retry","payload":{"kind":"resource","iri":"urn:ffi:retry","scope":"test"}}
        }"#;
        assert_eq!(
            execute(&database, Operation::UpsertResource, request)
                .unwrap_err()
                .code,
            "OBJECT_SECURITY_CONTROL_UNAVAILABLE"
        );
        assert_eq!(database.metrics().unwrap().commit_seq, before);

        std::fs::rename(&hidden_head, &head_file).unwrap();
        let report: Value = serde_json::from_slice(&refresh_security(&database).unwrap()).unwrap();
        assert_eq!(report["result"]["current"], 1);
        let written: Value = serde_json::from_slice(
            &execute(&database, Operation::UpsertResource, request).unwrap(),
        )
        .unwrap();
        assert_eq!(written["result"]["version"], 1);
        assert_eq!(database.metrics().unwrap().commit_seq, before + 1);
    }

    #[test]
    fn security_lifecycle_is_isolated_between_database_handles() {
        fn open(root: &std::path::Path) -> FfiDatabase {
            let control_file = prepare_security_fixture(root);
            let config = serde_json::to_vec(&serde_json::json!({
                "data_dir": root.join("db"),
                "api_keys":"writer-key=tenant-a|subject=writer|allow=resource.write|workspaces=space-a|purposes=research|policy_generation=7",
                "security_anchor_control_file":control_file
            }))
            .unwrap();
            open_database(&config).unwrap()
        }

        let first_root = tempfile::tempdir().unwrap();
        let second_root = tempfile::tempdir().unwrap();
        let first = open(first_root.path());
        let second = open(second_root.path());
        let first_head = first.metrics().unwrap().commit_seq;
        let second_head = second.metrics().unwrap().commit_seq;
        first.shutdown();
        let request = br#"{
          "tenant":"tenant-a",
          "idempotency_key":"isolated-write",
          "initiator_bearer_token":"writer-key",
          "purpose":"research",
          "workspace":"space-a",
          "request":{"id":"isolated-resource","payload":{"kind":"resource","iri":"urn:ffi:isolated","scope":"test"}}
        }"#;
        assert_eq!(
            execute(&first, Operation::UpsertResource, request)
                .unwrap_err()
                .code,
            "OBJECT_SECURITY_CONTROL_UNAVAILABLE"
        );
        let written: Value =
            serde_json::from_slice(&execute(&second, Operation::UpsertResource, request).unwrap())
                .unwrap();
        assert_eq!(written["result"]["version"], 1);
        assert_eq!(first.metrics().unwrap().commit_seq, first_head);
        assert_eq!(second.metrics().unwrap().commit_seq, second_head + 1);
    }

    fn database(path: &std::path::Path) -> FfiDatabase {
        FfiDatabase {
            database: Database::open(DatabaseConfig::new(path)).unwrap(),
            governance: None,
            security: None,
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
    fn governed_tenant_resource_mutations_inherit_the_native_write_fence() {
        use cogniviumdb::engine::{
            ObjectPolicyPrincipal, ObjectPolicyRequestScope, ObjectSecurityAnchorAuthority,
        };
        use cogniviumdb::model::ObjectPolicyPublishRequest;

        let directory = tempfile::tempdir().unwrap();
        let database = database(directory.path());
        let original = serde_json::json!({
            "id":"ffi-governed-resource",
            "payload":{"kind":"resource","iri":"urn:ffi:governed","scope":"test"}
        });
        call(
            &database,
            Operation::UpsertResource,
            Some("ffi-before-anchor"),
            original.clone(),
        );
        let admin = ObjectPolicyPrincipal::bootstrap(
            "tenant-a",
            "ffi-admin",
            7,
            [0x53; 32],
            ObjectPolicyRequestScope {
                agent: None,
                purpose: None,
                workspace: None,
            },
        )
        .unwrap();
        let document = serde_json::json!({
            "format":"cognivium.object-policy.v1",
            "tenant":"tenant-a",
            "generation":1,
            "rules":[{"id":"manage","effect":"allow","actions":["security.policy.manage"],
                "selector":{"subjects":["ffi-admin"],"kinds":["security_policy"]},
                "fields":{"all":true,"names":[]}}]
        })
        .to_string();
        database
            .publish_object_policy(
                &admin,
                "ffi-policy",
                &ObjectPolicyPublishRequest {
                    document,
                    expected_generation: None,
                    deadline_ms: 30_000,
                },
            )
            .unwrap();
        database
            .bind_object_security_anchor(
                &admin,
                &ObjectSecurityAnchorAuthority::trusted_host("ffi-control").unwrap(),
                "ffi-anchor",
                30_000,
            )
            .unwrap();
        let head = database.metrics().unwrap().commit_seq;

        for (operation, key, request) in [
            (
                Operation::UpsertResource,
                "ffi-governed-create",
                serde_json::json!({"id":"ffi-new","payload":{"kind":"resource","iri":"urn:ffi:new","scope":"test"}}),
            ),
            (
                Operation::UpsertResource,
                "ffi-governed-update",
                serde_json::json!({"id":"ffi-governed-resource","expected_version":1,"payload":{"kind":"resource","iri":"urn:ffi:updated","scope":"test"}}),
            ),
            (
                Operation::DeleteResource,
                "ffi-governed-delete",
                serde_json::json!({"id":"ffi-governed-resource","expected_version":1,"reason":"governed"}),
            ),
            (Operation::UpsertResource, "ffi-before-anchor", original),
        ] {
            let envelope = serde_json::to_vec(&serde_json::json!({
                "tenant":"tenant-a", "idempotency_key":key, "request":request
            }))
            .unwrap();
            assert_eq!(
                execute(&database, operation, &envelope).unwrap_err().code,
                "FORBIDDEN"
            );
        }
        assert_eq!(database.metrics().unwrap().commit_seq, head);
        assert_eq!(
            database
                .resource("tenant-a", "ffi-governed-resource", None)
                .unwrap()
                .version,
            1
        );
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
            security: None,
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
            security: None,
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
        assert_eq!(
            proof["result"]["feedback_adjudication_ids"]
                .as_array()
                .map_or(0, Vec::len),
            0
        );

        let adjudication_request = serde_json::json!({
            "feedback_id": feedback_id,
            "adjudication": {
                "disposition": "invalidated",
                "expected_revision": 0,
                "expected_revision_commit_seq": ordinary["result"]["commit_seq"],
                "reason": "independent reviewer found superseding evidence"
            }
        });
        let adjudicated = call_as(
            &database,
            Operation::AdjudicateMemoryFeedback,
            Some("ffi-feedback-adjudicate"),
            "manager-key",
            adjudication_request.clone(),
        );
        assert_eq!(adjudicated["result"]["version"], 1);
        let adjudication_id = adjudicated["result"]["id"].as_str().unwrap();
        let replay = call_as(
            &database,
            Operation::AdjudicateMemoryFeedback,
            Some("ffi-feedback-adjudicate"),
            "manager-key",
            adjudication_request,
        );
        assert_eq!(replay["result"]["id"], adjudication_id);
        assert_eq!(replay["result"]["idempotent_replay"], true);
        let current = call(
            &database,
            Operation::GetMemoryFeedbackAdjudication,
            None,
            serde_json::json!({"id": feedback_id}),
        );
        assert_eq!(current["result"]["disposition"], "invalidated");
        assert_eq!(current["result"]["adjudication_id"], adjudication_id);
        let history = call(
            &database,
            Operation::SearchMemoryFeedbackAdjudications,
            None,
            serde_json::json!({
                "feedback_id": feedback_id,
                "search": {"limit": 1}
            }),
        );
        assert_eq!(history["result"]["records"][0]["id"], adjudication_id);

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
