use std::io::{self, Write};

use super::*;

const MAX_CONSOLIDATED_CONTENT_BYTES: usize = 1024 * 1024;
const MAX_CONSOLIDATED_TEXT_BYTES: usize = 1024 * 1024;

pub(super) fn validate(
    state: &State,
    tenant: &str,
    seq: u64,
    consolidation: &MemoryConsolidationRecord,
    memory: &MemoryRecord,
) -> Result<()> {
    validate_with_memory(state, tenant, seq, consolidation, memory, None)
}

pub(super) fn validate_with_memory(
    state: &State,
    tenant: &str,
    seq: u64,
    consolidation: &MemoryConsolidationRecord,
    memory: &MemoryRecord,
    replay_memory: Option<&memory_consolidation_memory::MemoryConsolidationMemory>,
) -> Result<()> {
    validate_identity(state, tenant, seq, consolidation, memory)?;
    let input = memory_consolidation_plan::ConsolidationInput {
        mode: consolidation.mode,
        source_memories: &consolidation.source_memories,
        agent_id: &memory.agent_id,
        content: &memory.content,
        text: &memory.text,
        event_time: memory.event_time,
    };
    validate_input(input, &memory.id)?;
    let evaluation = memory_consolidation_plan::evaluate_version(
        state,
        tenant,
        input,
        consolidation.evaluated_at,
        None,
        replay_memory.map(|memory| {
            memory_consolidation_plan::ConsolidationMemory::Budget(
                memory,
                memory_consolidation_plan::ConsolidationMemoryProfile::Replay,
            )
        }),
        consolidation.policy_version,
    )
    .map_err(replay_validation_error)?;
    let proof_digest = memory_consolidation::consolidation_proof_digest(
        tenant,
        &consolidation.id,
        &memory.id,
        state.commit_seq,
        consolidation.evaluated_at,
        input,
        &evaluation,
        memory_consolidation_plan::ConsolidationMemoryProfile::Replay,
    )
    .map_err(replay_validation_error)?;
    let derivation = memory
        .derivation
        .as_ref()
        .ok_or_else(|| corrupt_message("consolidated memory derivation is missing"))?;
    let expected_source_digest = format!("blake3:{}", proof_digest.value);

    if consolidation.source_memories != evaluation.sources
        || consolidation.feedback_ids != evaluation.feedback_ids
        || consolidation.feedback_adjudication_ids != evaluation.feedback_adjudication_ids
        || consolidation.execution_receipt_ids != evaluation.execution_receipt_ids
        || consolidation.evidence_ids != evaluation.evidence_ids
        || consolidation.target_memory_id != memory.id
        || consolidation.target_memory_version != 1
        || consolidation.authority_snapshot != state.commit_seq
        || consolidation.policy_id != evaluation.policy_id
        || consolidation.policy_version != evaluation.policy_version
        || consolidation.proof_digest != proof_digest
        || memory.kind != evaluation.target_kind
        || memory.source_digest.as_deref() != Some(expected_source_digest.as_str())
        || !memory.provenance_ids.is_empty()
        || memory.expires_at.is_some()
        || memory.version != 1
        || memory.system_from != seq
        || memory.system_to.is_some()
        || memory.deleted
        || derivation.consolidation_id != consolidation.id
        || derivation.policy_id != evaluation.policy_id
        || derivation.policy_version != evaluation.policy_version
        || derivation.source_memories != evaluation.sources
        || derivation.proof_digest != proof_digest
    {
        return Err(corrupt_message(
            "memory consolidation payload or proof is inconsistent",
        ));
    }
    Ok(())
}

fn replay_validation_error(error: Error) -> Error {
    match error {
        Error::Backpressure { .. } => error,
        _ => as_corruption(error),
    }
}

fn validate_identity(
    state: &State,
    tenant: &str,
    seq: u64,
    consolidation: &MemoryConsolidationRecord,
    memory: &MemoryRecord,
) -> Result<()> {
    validate_owned(tenant, &consolidation.tenant_id, &consolidation.id)?;
    validate_owned(tenant, &memory.tenant_id, &memory.id)?;
    if consolidation.commit_seq != seq
        || consolidation.evaluated_at <= 0
        || !valid_identifier(&consolidation.id)
        || !valid_identifier(&memory.id)
    {
        return Err(corrupt_message(
            "memory consolidation identity, timestamp or sequence is invalid",
        ));
    }
    if state
        .resource
        .memory_consolidations
        .contains_key(&consolidation.id)
        || state.resource.memories.contains_key(&memory.id)
        || state
            .resource
            .memory_versions
            .iter()
            .any(|candidate| candidate.id == memory.id)
    {
        return Err(corrupt_message(
            "memory consolidation target already exists before replay",
        ));
    }
    Ok(())
}

fn validate_input(
    input: memory_consolidation_plan::ConsolidationInput<'_>,
    target_memory_id: &str,
) -> Result<()> {
    if input.source_memories.is_empty()
        || input.source_memories.len() > MAX_MEMORY_CONSOLIDATION_SOURCES
        || !valid_identifier(target_memory_id)
        || !valid_identifier(input.agent_id)
        || input.content.is_null()
        || input.text.len() > MAX_CONSOLIDATED_TEXT_BYTES
    {
        return Err(corrupt_message(
            "memory consolidation replay input shape is invalid",
        ));
    }
    for (ordinal, source) in input.source_memories.iter().enumerate() {
        source.validate().map_err(integration_corruption)?;
        if ordinal > 0 && input.source_memories[ordinal - 1] >= *source {
            return Err(corrupt_message(
                "memory consolidation sources are not strictly ordered",
            ));
        }
    }
    let mut counter = ByteCounter::default();
    serde_json::to_writer(&mut counter, input.content).map_err(|error| {
        corrupt_message(format!(
            "memory consolidation content cannot be counted: {error}"
        ))
    })?;
    if counter.bytes > MAX_CONSOLIDATED_CONTENT_BYTES {
        return Err(corrupt_message(
            "memory consolidation content exceeds the replay limit",
        ));
    }
    Ok(())
}

fn valid_identifier(value: &str) -> bool {
    !value.trim().is_empty() && value.len() <= MAX_IDENTIFIER_BYTES
}

#[derive(Debug, Default)]
struct ByteCounter {
    bytes: usize,
}

impl Write for ByteCounter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.bytes = self
            .bytes
            .checked_add(bytes.len())
            .ok_or_else(|| io::Error::other("memory consolidation byte count overflow"))?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
