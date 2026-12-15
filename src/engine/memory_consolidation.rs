use cognivium_common::stream_io::DigestWriter;
use cognivium_common::{SharedMemoryBudget, StableError};
use serde::Serialize;
use std::mem::size_of;

use super::*;

pub(super) const LEGACY_CONSOLIDATION_POLICY_VERSION: u32 = 1;
pub(super) const CONSOLIDATION_POLICY_VERSION: u32 = 2;
const CONSOLIDATION_RESPONSE_ALLOCATION_OVERHEAD_BYTES: usize = 64;
const MAX_CONSOLIDATION_RESPONSE_BYTES: usize = 64 * 1024 * 1024;

pub(super) struct PlannedMemoryConsolidation<'a> {
    consolidation: MemoryConsolidationRecord,
    memory: MemoryRecord,
    audit_subject: String,
    planning_memory: Option<memory_consolidation_memory::MemoryConsolidationAdmission<'a>>,
}

impl<'a> PlannedMemoryConsolidation<'a> {
    fn into_plain_parts(
        self,
    ) -> (
        MemoryConsolidationRecord,
        MemoryRecord,
        Option<memory_consolidation_memory::MemoryConsolidationAdmission<'a>>,
    ) {
        (self.consolidation, self.memory, self.planning_memory)
    }

    pub(super) fn into_integration_record(
        self,
        tenant: &str,
        idempotency_key: &str,
        committed_at: TimestampMillis,
        event: Option<OutboxHookRoute>,
    ) -> (
        IntegrationRecord,
        Option<memory_consolidation_memory::MemoryConsolidationAdmission<'a>>,
    ) {
        let record = consolidation_integration_record(
            tenant,
            idempotency_key,
            self.consolidation,
            self.memory,
            self.audit_subject,
            committed_at,
            event,
        );
        (record, self.planning_memory)
    }
}

#[derive(Serialize)]
struct ConsolidationProofV1<'a> {
    domain: &'static str,
    tenant_id: &'a str,
    consolidation_id: &'a str,
    mode: MemoryConsolidationMode,
    source_memories: &'a [MemoryVersionRef],
    feedback_ids: &'a [String],
    execution_receipt_ids: &'a [String],
    evidence_ids: &'a [String],
    target_memory_id: &'a str,
    target_memory_version: u64,
    target_kind: MemoryKind,
    agent_id: &'a str,
    target_content_digest: Digest,
    target_text_digest: Digest,
    event_time: Option<TimestampMillis>,
    authority_snapshot: u64,
    evaluated_at: TimestampMillis,
    policy_id: &'a str,
    policy_version: u32,
}

#[derive(Serialize)]
struct ConsolidationProofV2<'a> {
    domain: &'static str,
    tenant_id: &'a str,
    consolidation_id: &'a str,
    mode: MemoryConsolidationMode,
    source_memories: &'a [MemoryVersionRef],
    feedback_ids: &'a [String],
    feedback_adjudication_ids: &'a [String],
    execution_receipt_ids: &'a [String],
    evidence_ids: &'a [String],
    target_memory_id: &'a str,
    target_memory_version: u64,
    target_kind: MemoryKind,
    agent_id: &'a str,
    target_content_digest: Digest,
    target_text_digest: Digest,
    event_time: Option<TimestampMillis>,
    authority_snapshot: u64,
    evaluated_at: TimestampMillis,
    policy_id: &'a str,
    policy_version: u32,
}

impl Database {
    pub fn consolidate_memory(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &MemoryConsolidationRequest,
        principal: &MemoryFeedbackPrincipal,
    ) -> Result<ManagedWriteResponse> {
        validate_integration_identity(tenant, idempotency_key)?;
        let planning_memory = validate_memory_consolidation_request(
            request,
            principal,
            &self.memory_consolidation_memory,
        )?;
        let started = Instant::now();
        let deadline = bounded_consolidation_deadline(request.deadline_ms);
        let absolute_deadline = Deadline::at(started + deadline);

        let _commit_guard = self.lock_commit()?;
        let state = self.state.read().map_err(lock_error)?;
        if let Some(response) = consolidation_replay(&state, tenant, idempotency_key, request)? {
            return Ok(response);
        }
        if started.elapsed() >= deadline {
            return Err(Error::DeadlineExceeded);
        }
        let evaluated_at = now_millis();
        let seq = next_sequence(&state)?;
        let plan = plan_memory_consolidation(
            &state,
            tenant,
            request,
            principal,
            evaluated_at,
            seq,
            Some((started, deadline)),
            planning_memory,
        )?;
        let (consolidation, memory, _memory_admission) = plan.into_plain_parts();
        let consolidation_id = consolidation.id.clone();
        drop(state);

        self.commit_integration_as_with_request_digest(
            tenant,
            idempotency_key,
            IntegrationOperation::ConsolidateMemory {
                consolidation: Box::new(consolidation),
                memory: Box::new(memory),
            },
            "memory.consolidate",
            "memory.consolidated",
            &consolidation_id,
            1,
            principal.actor_subject(),
            None,
            Some(absolute_deadline),
        )
        .map(|(response, _)| response)
    }

    pub fn memory_consolidation(
        &self,
        tenant: &str,
        id: &str,
    ) -> Result<MemoryConsolidationRecord> {
        self.state
            .read()
            .map_err(lock_error)?
            .resource
            .memory_consolidations
            .get(id)
            .filter(|record| record.tenant_id == tenant)
            .cloned()
            .ok_or(Error::NotFound)
    }
}

pub(super) fn consolidation_replay(
    state: &State,
    tenant: &str,
    idempotency_key: &str,
    request: &MemoryConsolidationRequest,
) -> Result<Option<ManagedWriteResponse>> {
    let key = (tenant.to_owned(), idempotency_key.to_owned());
    let Some(response) = state.resource.integration_idempotency.get(&key) else {
        return Ok(None);
    };
    let Some(consolidation) = state
        .resource
        .memory_consolidations
        .get(&response.id)
        .filter(|record| record.tenant_id == tenant && record.commit_seq == response.commit_seq)
    else {
        return Err(Error::Conflict(
            "idempotency key belongs to another Integration operation".into(),
        ));
    };
    let is_derived_target = |memory: &MemoryRecord| {
        memory.tenant_id == tenant
            && memory.id == consolidation.target_memory_id
            && memory.version == consolidation.target_memory_version
            && memory
                .derivation
                .as_ref()
                .is_some_and(|derivation| derivation.consolidation_id == consolidation.id)
    };
    let memory = state
        .resource
        .memories
        .get(&consolidation.target_memory_id)
        .filter(|memory| is_derived_target(memory))
        .or_else(|| {
            state
                .resource
                .memory_versions
                .iter()
                .rev()
                .find(|memory| is_derived_target(memory))
        })
        .ok_or_else(|| Error::Corruption {
            offset: 0,
            reason: "memory consolidation replay is missing its derived Memory".into(),
        })?;
    let sources_match = consolidation.source_memories.len() == request.source_memories.len()
        && consolidation
            .source_memories
            .iter()
            .all(|source| request.source_memories.contains(source));
    if consolidation.mode != request.mode
        || !sources_match
        || request
            .id
            .as_ref()
            .is_some_and(|id| id != &consolidation.target_memory_id)
        || memory.agent_id != request.agent_id
        || memory.content != request.content
        || memory.text != request.text
        || memory.event_time != request.event_time
    {
        return Err(Error::Conflict(
            "idempotency key was used with a different consolidation request".into(),
        ));
    }
    let mut response = response.clone();
    response.idempotent_replay = true;
    Ok(Some(response))
}

fn consolidation_integration_record(
    tenant: &str,
    idempotency_key: &str,
    consolidation: MemoryConsolidationRecord,
    memory: MemoryRecord,
    audit_subject: String,
    committed_at: TimestampMillis,
    event: Option<OutboxHookRoute>,
) -> IntegrationRecord {
    let commit_seq = consolidation.commit_seq;
    let consolidation_id = consolidation.id.clone();
    IntegrationRecord {
        decoded_memory: None,
        format_version: if event.is_some() { 9 } else { 1 },
        commit_seq,
        committed_at,
        tenant_id: tenant.to_owned(),
        idempotency_key: idempotency_key.to_owned(),
        request_digest: None,
        hook_stamp: None,
        operation: IntegrationOperation::ConsolidateMemory {
            consolidation: Box::new(consolidation),
            memory: Box::new(memory),
        },
        audit: AuditEvent {
            id: resource_id(tenant, "audit"),
            tenant_id: tenant.to_owned(),
            action: "memory.consolidate".into(),
            subject: audit_subject,
            object_ids: vec![consolidation_id.clone()],
            outcome: "committed".into(),
            timestamp: committed_at,
            commit_seq,
            hook: None,
        },
        outbox: Some(OutboxEvent {
            id: resource_id(tenant, "outbox"),
            tenant_id: tenant.to_owned(),
            event_type: "memory.consolidated".into(),
            aggregate_id: consolidation_id,
            commit_seq,
            created_at: committed_at,
            hook: event,
        }),
    }
}

pub(super) fn validate_consolidation_envelope(
    record: &IntegrationRecord,
    expected_audit_subject: &str,
) -> Result<()> {
    super::resources::validate_integration_identity(&record.tenant_id, &record.idempotency_key)?;
    let IntegrationOperation::ConsolidateMemory {
        consolidation,
        memory,
    } = &record.operation
    else {
        return Err(Error::InvalidInput(
            "encrypted Memory consolidation requires a consolidation record".into(),
        ));
    };
    let Some(outbox) = record.outbox.as_ref() else {
        return Err(Error::InvalidInput(
            "encrypted Memory consolidation requires its business outbox".into(),
        ));
    };
    let derivation_matches = memory.derivation.as_ref().is_some_and(|derivation| {
        derivation.consolidation_id == consolidation.id
            && derivation.proof_digest == consolidation.proof_digest
            && derivation.source_memories == consolidation.source_memories
            && derivation.policy_id == consolidation.policy_id
            && derivation.policy_version == consolidation.policy_version
    });
    let hook_format_valid = record.hook_stamp.is_none()
        && record.audit.hook.is_none()
        && matches!(
            (record.format_version, outbox.hook.as_ref()),
            (1, None) | (9, Some(_))
        );
    if expected_audit_subject.trim().is_empty()
        || !hook_format_valid
        || record.request_digest.is_some()
        || consolidation.tenant_id != record.tenant_id
        || consolidation.commit_seq != record.commit_seq
        || consolidation.target_memory_id != memory.id
        || consolidation.target_memory_version != memory.version
        || memory.tenant_id != record.tenant_id
        || memory.system_from != record.commit_seq
        || memory.system_to.is_some()
        || memory.deleted
        || !derivation_matches
        || record.audit.id.is_empty()
        || record.audit.tenant_id != record.tenant_id
        || record.audit.action != "memory.consolidate"
        || record.audit.subject != expected_audit_subject
        || record.audit.object_ids.as_slice() != std::slice::from_ref(&consolidation.id)
        || record.audit.outcome != "committed"
        || record.audit.timestamp != record.committed_at
        || record.audit.commit_seq != record.commit_seq
        || outbox.id.is_empty()
        || outbox.tenant_id != record.tenant_id
        || outbox.event_type != "memory.consolidated"
        || outbox.aggregate_id != consolidation.id
        || outbox.commit_seq != record.commit_seq
        || outbox.created_at != record.committed_at
    {
        return Err(Error::InvalidInput(
            "encrypted Memory consolidation envelope is inconsistent".into(),
        ));
    }
    Ok(())
}

pub(super) fn governed_memory_consolidation(
    state: &State,
    tenant: &str,
    id: &str,
    memory: &SharedMemoryBudget,
) -> Result<EncryptedMemoryConsolidationRecord> {
    let record = state
        .resource
        .memory_consolidations
        .get(id)
        .filter(|record| record.tenant_id == tenant)
        .ok_or(Error::NotFound)?;
    let bytes = consolidation_record_upper_bytes(record)?;
    if bytes > MAX_CONSOLIDATION_RESPONSE_BYTES {
        return Err(consolidation_response_memory_limit());
    }
    let owner = memory
        .child(MAX_CONSOLIDATION_RESPONSE_BYTES)
        .reserve(bytes)
        .map_err(consolidation_response_memory_error)?;
    Ok(EncryptedMemoryConsolidationRecord::new(
        record.clone(),
        owner,
    ))
}

pub(super) fn validate_consolidation_transition(
    state: &State,
    tenant: &str,
    seq: u64,
    consolidation: &MemoryConsolidationRecord,
    memory: &MemoryRecord,
) -> Result<()> {
    memory_consolidation_replay::validate(state, tenant, seq, consolidation, memory)
}

pub(super) fn validate_consolidation_transition_with_replay_memory(
    state: &State,
    tenant: &str,
    seq: u64,
    consolidation: &MemoryConsolidationRecord,
    memory: &MemoryRecord,
    replay_memory: &memory_consolidation_memory::MemoryConsolidationMemory,
) -> Result<()> {
    memory_consolidation_replay::validate_with_memory(
        state,
        tenant,
        seq,
        consolidation,
        memory,
        Some(replay_memory),
    )
}

pub(super) fn apply_consolidation_transition(
    state: &mut State,
    consolidation: &MemoryConsolidationRecord,
    memory: &MemoryRecord,
    seq: u64,
    admission: state::MemoryStateAdmission,
) -> Result<()> {
    if state
        .resource
        .memory_consolidations
        .contains_key(&consolidation.id)
        || state.resource.memories.contains_key(&memory.id)
    {
        return Err(corrupt_message(
            "memory consolidation projection contains a duplicate",
        ));
    }
    memory_ttl::validate_expiration_transition(state, memory)?;
    close_memory_version(state, memory, seq)?;
    memory_ttl::apply_expiration_transition(state, memory);
    state
        .resource
        .install_memory_state(memory, admission, seq)?;
    state
        .resource
        .memory_consolidations
        .insert(consolidation.id.clone(), consolidation.clone());
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) fn plan_memory_consolidation<'a>(
    state: &State,
    tenant: &str,
    request: &MemoryConsolidationRequest,
    principal: &MemoryFeedbackPrincipal,
    evaluated_at: TimestampMillis,
    seq: u64,
    deadline: Option<(Instant, Duration)>,
    planning_memory: memory_consolidation_memory::MemoryConsolidationAdmission<'a>,
) -> Result<PlannedMemoryConsolidation<'a>> {
    check_deadline(deadline)?;
    let target_memory_id = request
        .id
        .clone()
        .unwrap_or_else(|| resource_id(tenant, "memory"));
    let consolidation_id = resource_id(tenant, "memory-consolidation");
    let (consolidation, memory, planning_memory) = build_artifacts(
        state,
        tenant,
        request,
        &target_memory_id,
        &consolidation_id,
        evaluated_at,
        seq,
        CONSOLIDATION_POLICY_VERSION,
        deadline,
        Some(memory_consolidation_plan::ConsolidationMemory::Admission(
            planning_memory,
            memory_consolidation_plan::ConsolidationMemoryProfile::Online,
        )),
    )?;
    Ok(PlannedMemoryConsolidation {
        consolidation,
        memory,
        audit_subject: principal.actor_subject().to_owned(),
        planning_memory,
    })
}

pub(super) fn validate_memory_consolidation_request<'a>(
    request: &MemoryConsolidationRequest,
    principal: &MemoryFeedbackPrincipal,
    memory: &'a memory_consolidation_memory::MemoryConsolidationMemory,
) -> Result<memory_consolidation_memory::MemoryConsolidationAdmission<'a>> {
    let admission = memory.begin(memory_consolidation_plan::ONLINE_PREPLAN_BYTES)?;
    request.validate().map_err(resource_error)?;
    if principal.authority() != MemoryFeedbackAuthority::Reviewed {
        return Err(Error::Forbidden);
    }
    Ok(admission)
}

pub(super) fn bounded_consolidation_deadline(deadline_ms: u64) -> Duration {
    Duration::from_millis(deadline_ms.clamp(1, 60_000))
}

#[allow(clippy::too_many_arguments)]
fn build_artifacts<'a>(
    state: &State,
    tenant: &str,
    request: &MemoryConsolidationRequest,
    target_memory_id: &str,
    consolidation_id: &str,
    evaluated_at: TimestampMillis,
    seq: u64,
    policy_version: u32,
    deadline: Option<(Instant, Duration)>,
    planning_memory: Option<memory_consolidation_plan::ConsolidationMemory<'a>>,
) -> Result<(
    MemoryConsolidationRecord,
    MemoryRecord,
    Option<memory_consolidation_memory::MemoryConsolidationAdmission<'a>>,
)> {
    check_deadline(deadline)?;
    if state.resource.memories.contains_key(target_memory_id)
        || state
            .resource
            .memory_versions
            .iter()
            .any(|memory| memory.id == target_memory_id)
    {
        return Err(Error::Conflict(
            "consolidated memory ID already exists".into(),
        ));
    }
    if state
        .resource
        .memory_consolidations
        .contains_key(consolidation_id)
    {
        return Err(Error::Conflict(
            "memory consolidation ID already exists".into(),
        ));
    }
    if evaluated_at <= 0 {
        return Err(Error::InvalidInput(
            "memory consolidation evaluation timestamp must be positive".into(),
        ));
    }
    let input = memory_consolidation_plan::ConsolidationInput::from(request);
    let evaluation = memory_consolidation_plan::evaluate_version(
        state,
        tenant,
        input,
        evaluated_at,
        deadline,
        planning_memory,
        policy_version,
    )?;
    let authority_snapshot = state.commit_seq;
    let proof_digest = consolidation_proof_digest(
        tenant,
        consolidation_id,
        target_memory_id,
        authority_snapshot,
        evaluated_at,
        input,
        &evaluation,
        memory_consolidation_plan::ConsolidationMemoryProfile::Online,
    )?;
    let consolidation = MemoryConsolidationRecord {
        id: consolidation_id.to_owned(),
        tenant_id: tenant.to_owned(),
        mode: request.mode,
        source_memories: evaluation.sources.clone(),
        feedback_ids: evaluation.feedback_ids,
        feedback_adjudication_ids: evaluation.feedback_adjudication_ids,
        execution_receipt_ids: evaluation.execution_receipt_ids,
        evidence_ids: evaluation.evidence_ids,
        target_memory_id: target_memory_id.to_owned(),
        target_memory_version: 1,
        authority_snapshot,
        evaluated_at,
        policy_id: evaluation.policy_id.into(),
        policy_version: evaluation.policy_version,
        proof_digest: proof_digest.clone(),
        commit_seq: seq,
    };
    let memory = MemoryRecord {
        id: target_memory_id.to_owned(),
        tenant_id: tenant.to_owned(),
        kind: evaluation.target_kind,
        agent_id: request.agent_id.clone(),
        content: request.content.clone(),
        text: request.text.clone(),
        source_digest: Some(format!("blake3:{}", proof_digest.value)),
        provenance_ids: Vec::new(),
        event_time: request.event_time,
        expires_at: None,
        version: 1,
        system_from: seq,
        system_to: None,
        deleted: false,
        derivation: Some(MemoryDerivation {
            consolidation_id: consolidation_id.to_owned(),
            policy_id: evaluation.policy_id.into(),
            policy_version: evaluation.policy_version,
            source_memories: evaluation.sources,
            proof_digest,
        }),
    };
    Ok((consolidation, memory, evaluation.admission))
}

#[cfg(test)]
pub(super) fn build_test_artifacts(
    state: &State,
    tenant: &str,
    request: &MemoryConsolidationRequest,
    target_memory_id: &str,
    consolidation_id: &str,
    evaluated_at: TimestampMillis,
    seq: u64,
) -> Result<(MemoryConsolidationRecord, MemoryRecord)> {
    build_artifacts(
        state,
        tenant,
        request,
        target_memory_id,
        consolidation_id,
        evaluated_at,
        seq,
        CONSOLIDATION_POLICY_VERSION,
        None,
        None,
    )
    .map(|(consolidation, memory, _)| (consolidation, memory))
}

#[cfg(test)]
pub(super) fn build_test_legacy_v1_artifacts(
    state: &State,
    tenant: &str,
    request: &MemoryConsolidationRequest,
    target_memory_id: &str,
    consolidation_id: &str,
    evaluated_at: TimestampMillis,
    seq: u64,
) -> Result<(MemoryConsolidationRecord, MemoryRecord)> {
    build_artifacts(
        state,
        tenant,
        request,
        target_memory_id,
        consolidation_id,
        evaluated_at,
        seq,
        LEGACY_CONSOLIDATION_POLICY_VERSION,
        None,
        None,
    )
    .map(|(consolidation, memory, _)| (consolidation, memory))
}

#[allow(clippy::too_many_arguments)]
pub(super) fn consolidation_proof_digest(
    tenant: &str,
    consolidation_id: &str,
    target_memory_id: &str,
    authority_snapshot: u64,
    evaluated_at: TimestampMillis,
    input: memory_consolidation_plan::ConsolidationInput<'_>,
    evaluation: &memory_consolidation_plan::PlannedPolicyEvaluation<'_>,
    memory_profile: memory_consolidation_plan::ConsolidationMemoryProfile,
) -> Result<Digest> {
    let mut proof_writer = DigestWriter::default();
    let target_content_digest = canonical_json_digest(input.content, SemanticLimits::default())
        .map_err(|error| consolidation_semantic_error(error, memory_profile))?;
    let target_text_digest = Digest::blake3(input.text.as_bytes());
    match evaluation.policy_version {
        LEGACY_CONSOLIDATION_POLICY_VERSION => serde_json::to_writer(
            &mut proof_writer,
            &ConsolidationProofV1 {
                domain: "cognivium.memory-consolidation-proof.v1",
                tenant_id: tenant,
                consolidation_id,
                mode: input.mode,
                source_memories: &evaluation.sources,
                feedback_ids: &evaluation.feedback_ids,
                execution_receipt_ids: &evaluation.execution_receipt_ids,
                evidence_ids: &evaluation.evidence_ids,
                target_memory_id,
                target_memory_version: 1,
                target_kind: evaluation.target_kind,
                agent_id: input.agent_id,
                target_content_digest,
                target_text_digest,
                event_time: input.event_time,
                authority_snapshot,
                evaluated_at,
                policy_id: evaluation.policy_id,
                policy_version: evaluation.policy_version,
            },
        )?,
        CONSOLIDATION_POLICY_VERSION => serde_json::to_writer(
            &mut proof_writer,
            &ConsolidationProofV2 {
                domain: "cognivium.memory-consolidation-proof.v2",
                tenant_id: tenant,
                consolidation_id,
                mode: input.mode,
                source_memories: &evaluation.sources,
                feedback_ids: &evaluation.feedback_ids,
                feedback_adjudication_ids: &evaluation.feedback_adjudication_ids,
                execution_receipt_ids: &evaluation.execution_receipt_ids,
                evidence_ids: &evaluation.evidence_ids,
                target_memory_id,
                target_memory_version: 1,
                target_kind: evaluation.target_kind,
                agent_id: input.agent_id,
                target_content_digest,
                target_text_digest,
                event_time: input.event_time,
                authority_snapshot,
                evaluated_at,
                policy_id: evaluation.policy_id,
                policy_version: evaluation.policy_version,
            },
        )?,
        _ => {
            return Err(Error::InvalidInput(
                "memory consolidation policy version is unsupported".into(),
            ));
        }
    }
    let (proof_digest, _) = proof_writer.finish();
    Ok(Digest::from_blake3_bytes(proof_digest))
}

fn consolidation_semantic_error(
    error: cognivium_common::StableError,
    profile: memory_consolidation_plan::ConsolidationMemoryProfile,
) -> Error {
    if error.code == "MEMORY_ALLOCATION_FAILED" {
        let code = match profile {
            memory_consolidation_plan::ConsolidationMemoryProfile::Online => {
                "MEMORY_CONSOLIDATION_MEMORY"
            }
            memory_consolidation_plan::ConsolidationMemoryProfile::Replay => {
                "MEMORY_CONSOLIDATION_REPLAY_MEMORY"
            }
        };
        Error::Backpressure {
            code: code.into(),
            message: error.message,
        }
    } else {
        semantic_error(error)
    }
}

fn check_deadline(deadline: Option<(Instant, Duration)>) -> Result<()> {
    if deadline.is_some_and(|(started, limit)| started.elapsed() >= limit) {
        Err(Error::DeadlineExceeded)
    } else {
        Ok(())
    }
}

fn consolidation_record_upper_bytes(record: &MemoryConsolidationRecord) -> Result<usize> {
    let mut bytes = consolidation_allocation_bytes(size_of::<MemoryConsolidationRecord>())?;
    for value in [
        record.id.as_str(),
        record.tenant_id.as_str(),
        record.target_memory_id.as_str(),
        record.policy_id.as_str(),
        record.proof_digest.algorithm.as_str(),
        record.proof_digest.value.as_str(),
    ] {
        bytes = consolidation_checked_add(bytes, consolidation_allocation_bytes(value.len())?)?;
    }
    bytes = consolidation_checked_add(
        bytes,
        consolidation_allocation_bytes(
            record
                .source_memories
                .len()
                .checked_mul(size_of::<MemoryVersionRef>())
                .ok_or_else(consolidation_response_size_error)?,
        )?,
    )?;
    for source in &record.source_memories {
        bytes = consolidation_checked_add(
            bytes,
            consolidation_allocation_bytes(source.memory_id.len())?,
        )?;
    }
    for values in [
        record.feedback_ids.as_slice(),
        record.feedback_adjudication_ids.as_slice(),
        record.execution_receipt_ids.as_slice(),
        record.evidence_ids.as_slice(),
    ] {
        bytes = consolidation_checked_add(
            bytes,
            consolidation_allocation_bytes(
                values
                    .len()
                    .checked_mul(size_of::<String>())
                    .ok_or_else(consolidation_response_size_error)?,
            )?,
        )?;
        for value in values {
            bytes = consolidation_checked_add(bytes, consolidation_allocation_bytes(value.len())?)?;
        }
    }
    Ok(bytes)
}

fn consolidation_allocation_bytes(bytes: usize) -> Result<usize> {
    if bytes == 0 {
        Ok(0)
    } else {
        bytes
            .checked_add(CONSOLIDATION_RESPONSE_ALLOCATION_OVERHEAD_BYTES)
            .ok_or_else(consolidation_response_size_error)
    }
}

fn consolidation_checked_add(left: usize, right: usize) -> Result<usize> {
    left.checked_add(right)
        .ok_or_else(consolidation_response_size_error)
}

fn consolidation_response_size_error() -> Error {
    Error::Backpressure {
        code: "MEMORY_CONSOLIDATION_RESPONSE_MEMORY".into(),
        message: "Memory consolidation response memory plan exceeds the address space".into(),
    }
}

fn consolidation_response_memory_limit() -> Error {
    Error::Backpressure {
        code: "MEMORY_CONSOLIDATION_RESPONSE_MEMORY".into(),
        message: "Memory consolidation response exceeds the 64 MiB memory limit".into(),
    }
}

fn consolidation_response_memory_error(error: StableError) -> Error {
    Error::Backpressure {
        code: "MEMORY_CONSOLIDATION_RESPONSE_MEMORY".into(),
        message: format!(
            "Memory consolidation response memory is exhausted: {}",
            error.message
        ),
    }
}
