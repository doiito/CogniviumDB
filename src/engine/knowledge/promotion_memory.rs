//! Bounded authoritative input and the original promotion clock across planning.
use super::*;
use cognivium_common::{Deadline, ResourceBudget, SharedMemoryBudget};

#[derive(Clone, Copy)]
pub(in crate::engine) struct KnowledgePromotionInput<'a> {
    pub tenant: &'a str,
    pub observation_id: &'a str,
    pub idempotency_key: &'a str,
    pub request: &'a PromotionRequest,
    pub committed_at: TimestampMillis,
    pub deadline: Deadline,
}

pub(in crate::engine) fn prepare_owned_knowledge_promotion(
    storage: &LocalStorage,
    state: &State,
    memory: &SharedMemoryBudget,
    input: KnowledgePromotionInput<'_>,
) -> Result<OwnedKnowledgeRecord<Deadline>> {
    validate_promotion_request(input.tenant, input.idempotency_key, input.request)?;
    if state
        .knowledge
        .idempotency
        .contains_key(&(input.tenant.to_owned(), input.idempotency_key.to_owned()))
    {
        return Err(Error::Conflict(
            "committed knowledge request must use the replay path".into(),
        ));
    }
    let source = read_source(storage, state.commit_seq, memory, &input)?;
    let admission = select_admission(state, &source, &input)?;
    let owned = finish(source, memory, input, admission)?;
    owned.validate_promotion(state)?;
    Ok(owned)
}

pub(super) struct PromotionSource {
    authority: Box<dyn authority::AuthorityReadSnapshot>,
    predecessor: Observation,
    decoder: cognivium_common::MemoryReservation,
    head: u64,
    deadline: Deadline,
}

pub(super) fn read_source(
    storage: &LocalStorage,
    head: u64,
    memory: &SharedMemoryBudget,
    input: &KnowledgePromotionInput<'_>,
) -> Result<PromotionSource> {
    let authority = authority::AuthorityRepository::capture_authority(storage, head, head)?;
    // One point cannot exceed its original durable frame. This is one local
    // read ledger bound to the original endpoint, never renewed after KMS work.
    let cap = cognivium_wal::MAX_FRAME_PAYLOAD_BYTES;
    let mut work = ResourceBudget::new(1, cap as u64, input.deadline);
    let parts = authority.observation_bounded(
        input.tenant,
        input.observation_id,
        cap,
        &mut work,
        memory,
    )?;
    let input_owner = parts.1;
    let predecessor = parts.0;
    Ok(PromotionSource {
        authority,
        predecessor,
        decoder: input_owner,
        head,
        deadline: input.deadline,
    })
}

pub(super) fn select_admission(
    state: &State,
    source: &PromotionSource,
    input: &KnowledgePromotionInput<'_>,
) -> Result<KnowledgePromotionAdmission> {
    if state.commit_seq != source.head
        || source.deadline != input.deadline
        || source.predecessor.id != input.observation_id
        || source.predecessor.tenant_id != input.tenant
    {
        return Err(Error::Conflict(
            "knowledge promotion original source no longer matches its request".into(),
        ));
    }
    let gate = hook_rules::select_knowledge_promotion(
        state,
        input.tenant,
        &source.predecessor,
        input.deadline,
        input.committed_at,
    )?;
    let event = hook_rules::route_knowledge_outbox(
        state,
        input.tenant,
        input.deadline,
        input.committed_at,
    )?;
    Ok(KnowledgePromotionAdmission {
        committed_at: input.committed_at,
        gate,
        event,
    })
}

pub(super) fn finish(
    source: PromotionSource,
    memory: &SharedMemoryBudget,
    input: KnowledgePromotionInput<'_>,
    admission: KnowledgePromotionAdmission,
) -> Result<OwnedKnowledgeRecord<Deadline>> {
    let input_owner = source.decoder;
    let predecessor = source.predecessor;
    let authority = source.authority;
    let bytes = ingest_memory::promotion_planning_bytes(
        input.tenant,
        input.idempotency_key,
        &predecessor,
        input.request,
        &admission,
    )?;
    let planning = memory.reserve(bytes).map_err(|_| Error::Backpressure {
        code: "KNOWLEDGE_PLANNING_MEMORY".into(),
        message: "knowledge promotion planning memory is unavailable".into(),
    })?;
    let admitted_predecessor = predecessor;
    let (record, predecessor) = prepare_knowledge_promotion_with_predecessor(
        authority.as_ref(),
        source.head,
        input.tenant,
        input.idempotency_key,
        input.request,
        admission,
        admitted_predecessor,
    )?;
    input
        .deadline
        .check()
        .map_err(|_| Error::DeadlineExceeded)?;
    Ok(ingest_memory::own_promotion(
        record,
        input.deadline,
        planning,
        predecessor,
        input_owner,
    ))
}

#[cfg(test)]
mod tests;
