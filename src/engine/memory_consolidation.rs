use cognivium_common::stream_io::DigestWriter;
use serde::Serialize;

use super::*;

pub(super) const CONSOLIDATION_POLICY_VERSION: u32 = 1;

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

impl Database {
    pub fn consolidate_memory(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &MemoryConsolidationRequest,
        principal: &MemoryFeedbackPrincipal,
    ) -> Result<ManagedWriteResponse> {
        validate_integration_identity(tenant, idempotency_key)?;
        request.validate().map_err(resource_error)?;
        if principal.authority() != MemoryFeedbackAuthority::Reviewed {
            return Err(Error::Forbidden);
        }
        let started = Instant::now();
        let deadline = Duration::from_millis(request.deadline_ms);

        let _commit_guard = self.lock_commit()?;
        if let Some(response) = self.integration_replay(tenant, idempotency_key)? {
            return Ok(response);
        }
        if started.elapsed() >= deadline {
            return Err(Error::DeadlineExceeded);
        }
        let evaluated_at = now_millis();
        let target_memory_id = request
            .id
            .clone()
            .unwrap_or_else(|| resource_id(tenant, "memory"));
        let consolidation_id = resource_id(tenant, "memory-consolidation");
        let state = self.state.read().map_err(lock_error)?;
        let seq = next_sequence(&state)?;
        let (consolidation, memory, _memory_admission) = build_artifacts(
            &state,
            tenant,
            request,
            &target_memory_id,
            &consolidation_id,
            evaluated_at,
            seq,
            Some((started, deadline)),
            Some(&self.memory_consolidation_memory),
        )?;
        drop(state);

        self.commit_integration_as(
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
        )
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
    state.resource.memory_versions.push(memory.clone());
    state
        .resource
        .memories
        .insert(memory.id.clone(), memory.clone());
    state
        .resource
        .memory_consolidations
        .insert(consolidation.id.clone(), consolidation.clone());
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn build_artifacts<'a>(
    state: &'a State,
    tenant: &str,
    request: &MemoryConsolidationRequest,
    target_memory_id: &str,
    consolidation_id: &str,
    evaluated_at: TimestampMillis,
    seq: u64,
    deadline: Option<(Instant, Duration)>,
    memory_budget: Option<&'a memory_consolidation_memory::MemoryConsolidationMemory>,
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
    let evaluation = memory_consolidation_plan::evaluate(
        state,
        tenant,
        input,
        evaluated_at,
        deadline,
        memory_budget.map(|memory| {
            (
                memory,
                memory_consolidation_plan::ConsolidationMemoryProfile::Online,
            )
        }),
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
        execution_receipt_ids: evaluation.execution_receipt_ids,
        evidence_ids: evaluation.evidence_ids,
        target_memory_id: target_memory_id.to_owned(),
        target_memory_version: 1,
        authority_snapshot,
        evaluated_at,
        policy_id: evaluation.policy_id.into(),
        policy_version: CONSOLIDATION_POLICY_VERSION,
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
            policy_version: CONSOLIDATION_POLICY_VERSION,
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
    let proof = ConsolidationProofV1 {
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
        target_content_digest: canonical_json_digest(input.content, SemanticLimits::default())
            .map_err(|error| consolidation_semantic_error(error, memory_profile))?,
        target_text_digest: Digest::blake3(input.text.as_bytes()),
        event_time: input.event_time,
        authority_snapshot,
        evaluated_at,
        policy_id: evaluation.policy_id,
        policy_version: CONSOLIDATION_POLICY_VERSION,
    };
    let mut proof_writer = DigestWriter::default();
    serde_json::to_writer(&mut proof_writer, &proof)?;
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
