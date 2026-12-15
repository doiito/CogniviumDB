//! Shared planning, replay, transition and governed reads for runtime-neutral
//! external provenance references and execution receipts.

use std::mem::size_of;

use cognivium_common::{MemoryReservation, SharedMemoryBudget, stream_io::DigestWriter};

use super::*;

const OPERATION_PLAN_FIXED_BYTES: usize = 32 * 1024;
const MAX_RESPONSE_BYTES: usize = 64 * 1024 * 1024;
const PROVENANCE_DIGEST_DOMAIN: &str = "cognivium.provenance.register.request.v1";
const EXECUTION_DIGEST_DOMAIN: &str = "cognivium.execution.record.request.v1";

pub(super) struct PreparedProvenanceRequest {
    request_digest: String,
    planning_memory: Option<MemoryReservation>,
}

pub(super) struct PreparedExecutionRequest {
    request_digest: String,
    planning_memory: Option<MemoryReservation>,
}

impl PreparedProvenanceRequest {
    pub(super) fn request_digest(&self) -> &str {
        &self.request_digest
    }
}

impl PreparedExecutionRequest {
    pub(super) fn request_digest(&self) -> &str {
        &self.request_digest
    }
}

pub(super) struct PlannedProvenanceExecution {
    operation: IntegrationOperation,
    id: String,
    action: &'static str,
    event_type: &'static str,
    request_digest: String,
    planning_memory: Option<MemoryReservation>,
}

impl PlannedProvenanceExecution {
    pub(super) fn operation(&self) -> &IntegrationOperation {
        &self.operation
    }

    pub(super) fn id(&self) -> &str {
        &self.id
    }

    pub(super) fn request_digest(&self) -> &str {
        &self.request_digest
    }

    pub(super) fn into_integration_record(
        self,
        tenant: &str,
        idempotency_key: &str,
        committed_at: TimestampMillis,
        commit_seq: u64,
        event: Option<OutboxHookRoute>,
    ) -> (IntegrationRecord, Option<MemoryReservation>) {
        let record = IntegrationRecord {
            decoded_memory: None,
            format_version: if event.is_some() { 12 } else { 1 },
            commit_seq,
            committed_at,
            tenant_id: tenant.to_owned(),
            idempotency_key: idempotency_key.to_owned(),
            request_digest: Some(self.request_digest),
            hook_stamp: None,
            operation: self.operation,
            audit: AuditEvent {
                id: resource_id(tenant, "audit"),
                tenant_id: tenant.to_owned(),
                action: self.action.into(),
                subject: tenant.to_owned(),
                object_ids: vec![self.id.clone()],
                outcome: "committed".into(),
                timestamp: committed_at,
                commit_seq,
                hook: None,
            },
            outbox: Some(OutboxEvent {
                id: resource_id(tenant, "outbox"),
                tenant_id: tenant.to_owned(),
                event_type: self.event_type.into(),
                aggregate_id: self.id,
                commit_seq,
                created_at: committed_at,
                hook: event,
            }),
        };
        (record, self.planning_memory)
    }
}

pub(super) fn prepare_provenance_request(
    tenant: &str,
    idempotency_key: &str,
    request: &ProvenanceWriteRequest,
    memory: Option<&SharedMemoryBudget>,
) -> Result<PreparedProvenanceRequest> {
    super::resources::validate_integration_identity(tenant, idempotency_key)?;
    request.validate().map_err(resource_error)?;
    let planning_memory = memory
        .map(|memory| {
            memory
                .reserve(provenance_plan_upper_bytes(tenant, request)?)
                .map_err(operation_memory_error)
        })
        .transpose()?;
    Ok(PreparedProvenanceRequest {
        request_digest: request_digest(PROVENANCE_DIGEST_DOMAIN, tenant, request)?,
        planning_memory,
    })
}

pub(super) fn prepare_execution_request(
    tenant: &str,
    idempotency_key: &str,
    request: &ExecutionReceiptWriteRequest,
    memory: Option<&SharedMemoryBudget>,
) -> Result<PreparedExecutionRequest> {
    super::resources::validate_integration_identity(tenant, idempotency_key)?;
    request.validate().map_err(resource_error)?;
    let planning_memory = memory
        .map(|memory| {
            memory
                .reserve(execution_plan_upper_bytes(tenant, request)?)
                .map_err(operation_memory_error)
        })
        .transpose()?;
    Ok(PreparedExecutionRequest {
        request_digest: request_digest(EXECUTION_DIGEST_DOMAIN, tenant, request)?,
        planning_memory,
    })
}

pub(super) fn plan_provenance(
    state: &State,
    tenant: &str,
    request: &ProvenanceWriteRequest,
    prepared: PreparedProvenanceRequest,
    commit_seq: u64,
) -> Result<PlannedProvenanceExecution> {
    if state.resource.provenance.values().any(|item| {
        item.tenant_id == tenant
            && item.kind == request.kind
            && item.external_id == request.external_id
            && item.version == request.version
    }) {
        return Err(Error::Conflict(
            "provenance kind/external_id/version already exists".into(),
        ));
    }
    let id = request
        .id
        .clone()
        .unwrap_or_else(|| resource_id(tenant, "provenance"));
    if state.resource.provenance.contains_key(&id) {
        return Err(Error::Conflict("provenance ID already exists".into()));
    }
    let reference = ExternalProvenanceRef {
        id: id.clone(),
        tenant_id: tenant.to_owned(),
        kind: request.kind.clone(),
        external_id: request.external_id.clone(),
        version: request.version.clone(),
        digest: request.digest.clone(),
        uri: request.uri.clone(),
        producer_system: request.producer_system.clone(),
        commit_seq,
    };
    Ok(PlannedProvenanceExecution {
        operation: IntegrationOperation::RegisterProvenance { reference },
        id,
        action: "provenance.register",
        event_type: "provenance.registered",
        request_digest: prepared.request_digest,
        planning_memory: prepared.planning_memory,
    })
}

pub(super) fn plan_execution(
    state: &State,
    tenant: &str,
    request: &ExecutionReceiptWriteRequest,
    prepared: PreparedExecutionRequest,
    commit_seq: u64,
) -> Result<PlannedProvenanceExecution> {
    validate_execution_references(state, tenant, request, commit_seq)?;
    if state
        .resource
        .receipts
        .values()
        .any(|item| item.tenant_id == tenant && item.invocation_id == request.invocation_id)
    {
        return Err(Error::Conflict("invocation ID already exists".into()));
    }
    let id = request
        .id
        .clone()
        .unwrap_or_else(|| resource_id(tenant, "execution"));
    if state.resource.receipts.contains_key(&id) {
        return Err(Error::Conflict(
            "execution receipt ID already exists".into(),
        ));
    }
    let receipt = ExecutionReceipt {
        id: id.clone(),
        tenant_id: tenant.to_owned(),
        invocation_id: request.invocation_id.clone(),
        producer_system: request.producer_system.clone(),
        started_at: request.started_at,
        finished_at: request.finished_at,
        input_digest: request.input_digest.clone(),
        output_digest: request.output_digest.clone(),
        external_provenance_ids: request.external_provenance_ids.clone(),
        knowledge_snapshot: request.knowledge_snapshot,
        status: request.status.clone(),
        signature: request.signature.clone(),
        commit_seq,
    };
    Ok(PlannedProvenanceExecution {
        operation: IntegrationOperation::RecordExecution { receipt },
        id,
        action: "execution.record",
        event_type: "execution.recorded",
        request_digest: prepared.request_digest,
        planning_memory: prepared.planning_memory,
    })
}

pub(super) fn replay_provenance(
    state: &State,
    tenant: &str,
    idempotency_key: &str,
    request_digest: &str,
) -> Result<Option<ManagedWriteResponse>> {
    replay(state, tenant, idempotency_key, request_digest, |id| {
        state
            .resource
            .provenance
            .get(id)
            .is_some_and(|item| item.tenant_id == tenant)
    })
}

pub(super) fn replay_execution(
    state: &State,
    tenant: &str,
    idempotency_key: &str,
    request_digest: &str,
) -> Result<Option<ManagedWriteResponse>> {
    replay(state, tenant, idempotency_key, request_digest, |id| {
        state
            .resource
            .receipts
            .get(id)
            .is_some_and(|item| item.tenant_id == tenant)
    })
}

fn replay(
    state: &State,
    tenant: &str,
    idempotency_key: &str,
    request_digest: &str,
    expected: impl FnOnce(&str) -> bool,
) -> Result<Option<ManagedWriteResponse>> {
    let key = (tenant.to_owned(), idempotency_key.to_owned());
    let Some(response) = state.resource.integration_idempotency.get(&key) else {
        if state
            .resource
            .integration_request_digests
            .contains_key(&key)
        {
            return Err(Error::Corruption {
                offset: 0,
                reason: "provenance request digest has no idempotency response".into(),
            });
        }
        return Ok(None);
    };
    let stored = state
        .resource
        .integration_request_digests
        .get(&key)
        .ok_or_else(|| {
            Error::Conflict(
                "idempotency key belongs to an operation without an exact request digest".into(),
            )
        })?;
    if stored != request_digest || !expected(&response.id) {
        return Err(Error::Conflict(
            "idempotency key was used with a different request or operation".into(),
        ));
    }
    let mut response = response.clone();
    response.idempotent_replay = true;
    Ok(Some(response))
}

pub(super) fn validate_envelope(record: &IntegrationRecord) -> Result<()> {
    super::resources::validate_integration_identity(&record.tenant_id, &record.idempotency_key)?;
    let (id, object_tenant, object_commit, expected_action, expected_event) =
        match &record.operation {
            IntegrationOperation::RegisterProvenance { reference } => (
                reference.id.as_str(),
                reference.tenant_id.as_str(),
                reference.commit_seq,
                "provenance.register",
                "provenance.registered",
            ),
            IntegrationOperation::RecordExecution { receipt } => (
                receipt.id.as_str(),
                receipt.tenant_id.as_str(),
                receipt.commit_seq,
                "execution.record",
                "execution.recorded",
            ),
            _ => {
                return Err(Error::InvalidInput(
                    "encrypted provenance transaction has the wrong operation".into(),
                ));
            }
        };
    let Some(request_digest) = record.request_digest.as_deref() else {
        return Err(Error::InvalidInput(
            "encrypted provenance transaction requires a request digest".into(),
        ));
    };
    let Some(outbox) = record.outbox.as_ref() else {
        return Err(Error::InvalidInput(
            "encrypted provenance transaction requires its business outbox".into(),
        ));
    };
    let hook_format_valid = matches!(
        (record.format_version, outbox.hook.as_ref()),
        (1, None) | (12, Some(_))
    );
    if !hook_format_valid
        || !canonical_digest(request_digest)
        || record.hook_stamp.is_some()
        || id.is_empty()
        || object_tenant != record.tenant_id
        || object_commit != record.commit_seq
        || record.audit.id.is_empty()
        || record.audit.tenant_id != record.tenant_id
        || record.audit.action != expected_action
        || record.audit.subject != record.tenant_id
        || record.audit.object_ids.len() != 1
        || record.audit.object_ids[0] != id
        || record.audit.outcome != "committed"
        || record.audit.timestamp != record.committed_at
        || record.audit.commit_seq != record.commit_seq
        || record.audit.hook.is_some()
        || outbox.id.is_empty()
        || outbox.tenant_id != record.tenant_id
        || outbox.event_type != expected_event
        || outbox.aggregate_id != id
        || outbox.commit_seq != record.commit_seq
        || outbox.created_at != record.committed_at
    {
        return Err(Error::InvalidInput(
            "encrypted provenance transaction envelope is inconsistent".into(),
        ));
    }
    Ok(())
}

pub(super) fn validate_transition(state: &State, record: &IntegrationRecord) -> Result<()> {
    match &record.operation {
        IntegrationOperation::RegisterProvenance { reference } => {
            validate_reference_fields(reference)?;
            if reference.tenant_id != record.tenant_id
                || reference.commit_seq != record.commit_seq
                || state.resource.provenance.contains_key(&reference.id)
                || state.resource.provenance.values().any(|item| {
                    item.tenant_id == reference.tenant_id
                        && item.kind == reference.kind
                        && item.external_id == reference.external_id
                        && item.version == reference.version
                })
            {
                return Err(Error::Conflict(
                    "provenance transition conflicts with durable identity".into(),
                ));
            }
        }
        IntegrationOperation::RecordExecution { receipt } => {
            validate_receipt_fields(receipt)?;
            if receipt.tenant_id != record.tenant_id
                || receipt.commit_seq != record.commit_seq
                || receipt
                    .knowledge_snapshot
                    .is_some_and(|snapshot| snapshot > state.commit_seq)
                || state.resource.receipts.contains_key(&receipt.id)
                || state.resource.receipts.values().any(|item| {
                    item.tenant_id == receipt.tenant_id
                        && item.invocation_id == receipt.invocation_id
                })
                || receipt.external_provenance_ids.iter().any(|id| {
                    state
                        .resource
                        .provenance
                        .get(id)
                        .is_none_or(|item| item.tenant_id != record.tenant_id)
                })
            {
                return Err(Error::Conflict(
                    "execution receipt transition conflicts with durable authority".into(),
                ));
            }
        }
        _ => {
            return Err(Error::InvalidInput(
                "provenance transition has the wrong operation".into(),
            ));
        }
    }
    Ok(())
}

pub(super) fn governed_provenance_ref(
    state: &State,
    tenant: &str,
    id: &str,
    memory: &SharedMemoryBudget,
) -> Result<EncryptedExternalProvenanceRef> {
    validate_point_identity(tenant, id)?;
    let reference = state
        .resource
        .provenance
        .get(id)
        .filter(|reference| reference.tenant_id == tenant)
        .ok_or(Error::NotFound)?;
    let owner = reserve_response(
        memory,
        resource_catalog_memory::provenance_clone_bytes(reference)?,
    )?;
    Ok(EncryptedExternalProvenanceRef::new(
        reference.clone(),
        owner,
    ))
}

pub(super) fn governed_execution_receipt(
    state: &State,
    tenant: &str,
    id: &str,
    memory: &SharedMemoryBudget,
) -> Result<EncryptedExecutionReceipt> {
    validate_point_identity(tenant, id)?;
    let receipt = state
        .resource
        .receipts
        .get(id)
        .filter(|receipt| receipt.tenant_id == tenant)
        .ok_or(Error::NotFound)?;
    let owner = reserve_response(
        memory,
        resource_catalog_memory::receipt_clone_bytes(receipt)?,
    )?;
    Ok(EncryptedExecutionReceipt::new(receipt.clone(), owner))
}

fn validate_execution_references(
    state: &State,
    tenant: &str,
    request: &ExecutionReceiptWriteRequest,
    commit_seq: u64,
) -> Result<()> {
    if request.external_provenance_ids.iter().any(|id| {
        state
            .resource
            .provenance
            .get(id)
            .is_none_or(|item| item.tenant_id != tenant)
    }) {
        return Err(Error::InvalidInput(
            "execution provenance reference does not exist in tenant".into(),
        ));
    }
    if request
        .knowledge_snapshot
        .is_some_and(|snapshot| snapshot >= commit_seq)
    {
        return Err(Error::InvalidInput(
            "execution knowledge snapshot is newer than durable head".into(),
        ));
    }
    Ok(())
}

fn validate_reference_fields(reference: &ExternalProvenanceRef) -> Result<()> {
    reference.validate().map_err(resource_error)
}

fn validate_receipt_fields(receipt: &ExecutionReceipt) -> Result<()> {
    receipt.validate().map_err(resource_error)
}

fn request_digest<T: serde::Serialize>(domain: &str, tenant: &str, request: &T) -> Result<String> {
    let mut writer = DigestWriter::default();
    serde_json::to_writer(&mut writer, &(domain, tenant, request))?;
    Ok(Digest::from_blake3_bytes(writer.finish().0).value)
}

fn provenance_plan_upper_bytes(tenant: &str, request: &ProvenanceWriteRequest) -> Result<usize> {
    let uri = request.uri.as_ref().map_or(0, String::len);
    checked_sum(&[
        OPERATION_PLAN_FIXED_BYTES,
        checked_mul(tenant.len(), 8)?,
        checked_mul(MAX_IDENTIFIER_BYTES, 8)?,
        checked_mul(request.kind.len(), 4)?,
        checked_mul(request.external_id.len(), 4)?,
        checked_mul(request.version.len(), 4)?,
        checked_mul(request.digest.len(), 4)?,
        checked_mul(uri, 4)?,
        checked_mul(request.producer_system.len(), 4)?,
    ])
}

fn execution_plan_upper_bytes(
    tenant: &str,
    request: &ExecutionReceiptWriteRequest,
) -> Result<usize> {
    let mut bytes = checked_sum(&[
        OPERATION_PLAN_FIXED_BYTES,
        checked_mul(tenant.len(), 8)?,
        checked_mul(MAX_IDENTIFIER_BYTES, 8)?,
        checked_mul(request.invocation_id.len(), 4)?,
        checked_mul(request.producer_system.len(), 4)?,
        checked_mul(request.input_digest.len(), 4)?,
        checked_mul(request.output_digest.len(), 4)?,
        checked_mul(request.status.len(), 4)?,
        checked_mul(request.signature.as_ref().map_or(0, String::len), 4)?,
        checked_mul(
            request.external_provenance_ids.len(),
            size_of::<String>() * 4,
        )?,
    ])?;
    for id in &request.external_provenance_ids {
        bytes = checked_add(bytes, checked_mul(id.len(), 4)?)?;
    }
    Ok(bytes)
}

fn reserve_response(memory: &SharedMemoryBudget, bytes: usize) -> Result<MemoryReservation> {
    if bytes > MAX_RESPONSE_BYTES {
        return Err(response_memory_limit_error());
    }
    memory
        .child(MAX_RESPONSE_BYTES)
        .reserve(bytes)
        .map_err(|error| Error::Backpressure {
            code: "PROVENANCE_RESPONSE_MEMORY".into(),
            message: format!("provenance response memory is exhausted: {}", error.message),
        })
}

fn validate_point_identity(tenant: &str, id: &str) -> Result<()> {
    super::resources::validate_integration_identity(tenant, "point-read")?;
    if id.trim().is_empty() || id.len() > MAX_IDENTIFIER_BYTES {
        return Err(Error::InvalidInput(
            "provenance point ID is empty or too large".into(),
        ));
    }
    Ok(())
}

fn canonical_digest(digest: &str) -> bool {
    digest.len() == 64
        && digest
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn checked_sum(values: &[usize]) -> Result<usize> {
    values
        .iter()
        .try_fold(0_usize, |total, value| checked_add(total, *value))
}

fn checked_add(left: usize, right: usize) -> Result<usize> {
    left.checked_add(right).ok_or_else(operation_size_error)
}

fn checked_mul(left: usize, right: usize) -> Result<usize> {
    left.checked_mul(right).ok_or_else(operation_size_error)
}

fn operation_size_error() -> Error {
    Error::InvalidInput("provenance operation size exceeds address space".into())
}

fn operation_memory_error(error: cognivium_common::StableError) -> Error {
    Error::Backpressure {
        code: "PROVENANCE_OPERATION_MEMORY".into(),
        message: format!(
            "provenance operation memory is exhausted: {}",
            error.message
        ),
    }
}

fn response_memory_limit_error() -> Error {
    Error::Backpressure {
        code: "PROVENANCE_RESPONSE_MEMORY".into(),
        message: "provenance response exceeds its governed memory limit".into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn provenance_request() -> ProvenanceWriteRequest {
        ProvenanceWriteRequest {
            id: Some("provenance-a".into()),
            kind: "tool".into(),
            external_id: "runner".into(),
            version: "1".into(),
            digest: "sha256:12345678".into(),
            uri: Some("urn:tool:runner".into()),
            producer_system: "runtime-a".into(),
        }
    }

    fn reference() -> ExternalProvenanceRef {
        ExternalProvenanceRef {
            id: "provenance-a".into(),
            tenant_id: "tenant-a".into(),
            kind: "tool".into(),
            external_id: "runner".into(),
            version: "1".into(),
            digest: "sha256:12345678".into(),
            uri: Some("urn:tool:runner".into()),
            producer_system: "runtime-a".into(),
            commit_seq: 1,
        }
    }

    #[test]
    fn operation_planning_has_exact_boundaries_and_releases_owner() {
        let request = provenance_request();
        let required = provenance_plan_upper_bytes("tenant-a", &request).unwrap();
        let short = SharedMemoryBudget::new(required - 1);
        assert!(matches!(
            prepare_provenance_request("tenant-a", "provenance-key", &request, Some(&short)),
            Err(Error::Backpressure { ref code, .. }) if code == "PROVENANCE_OPERATION_MEMORY"
        ));
        assert_eq!(short.usage().used, 0);

        let exact = SharedMemoryBudget::new(required);
        let prepared =
            prepare_provenance_request("tenant-a", "provenance-key", &request, Some(&exact))
                .unwrap();
        assert_eq!(exact.usage().used, required);
        let state = State::default();
        let plan = plan_provenance(&state, "tenant-a", &request, prepared, 1).unwrap();
        assert_eq!(exact.usage().used, required);
        drop(plan);
        assert_eq!(exact.usage().used, 0);

        let mut receipt_state = State::default();
        receipt_state
            .resource
            .provenance
            .insert("provenance-a".into(), reference());
        receipt_state.commit_seq = 1;
        let receipt = ExecutionReceiptWriteRequest {
            id: Some("receipt-a".into()),
            invocation_id: "invocation-a".into(),
            producer_system: "runtime-a".into(),
            started_at: 10,
            finished_at: 20,
            input_digest: "sha256:11111111".into(),
            output_digest: "sha256:22222222".into(),
            external_provenance_ids: vec!["provenance-a".into()],
            knowledge_snapshot: Some(1),
            status: "succeeded".into(),
            signature: Some("signed".into()),
        };
        let receipt_required = execution_plan_upper_bytes("tenant-a", &receipt).unwrap();
        let receipt_exact = SharedMemoryBudget::new(receipt_required);
        let prepared =
            prepare_execution_request("tenant-a", "receipt-key", &receipt, Some(&receipt_exact))
                .unwrap();
        let plan = plan_execution(&receipt_state, "tenant-a", &receipt, prepared, 2).unwrap();
        assert_eq!(receipt_exact.usage().used, receipt_required);
        drop(plan);
        assert_eq!(receipt_exact.usage().used, 0);
    }

    #[test]
    fn point_reads_reserve_before_clone_and_release_exact_owner() {
        let reference = reference();
        let required = resource_catalog_memory::provenance_clone_bytes(&reference).unwrap();
        let mut state = State::default();
        state
            .resource
            .provenance
            .insert(reference.id.clone(), reference.clone());
        let short = SharedMemoryBudget::new(required - 1);
        assert!(matches!(
            governed_provenance_ref(&state, "tenant-a", &reference.id, &short),
            Err(Error::Backpressure { ref code, .. }) if code == "PROVENANCE_RESPONSE_MEMORY"
        ));
        assert_eq!(short.usage().used, 0);

        let exact = SharedMemoryBudget::new(required);
        let governed = governed_provenance_ref(&state, "tenant-a", &reference.id, &exact).unwrap();
        assert_eq!(governed.reference(), &reference);
        assert_eq!(exact.usage().used, required);
        drop(governed);
        assert_eq!(exact.usage().used, 0);
        assert!(matches!(
            governed_provenance_ref(&state, "tenant-b", &reference.id, &exact),
            Err(Error::NotFound)
        ));
    }
}
