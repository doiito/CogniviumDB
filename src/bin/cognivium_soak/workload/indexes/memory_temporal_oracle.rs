use cognivium_soak_certification::WorkloadPlan;
use cogniviumdb::Database;
use cogniviumdb::model::{MemoryKind, MemorySearchResponse};

use super::super::memory_witness::MemoryWitness;
use super::memory_query::{MemoryIndexExpectation, MemoryQueryPath, request, validate_response};
use crate::error::{AppError, Result};

pub(super) fn validate(
    database: &Database,
    workload: &WorkloadPlan,
    head: u64,
    witness: &MemoryWitness,
    expectation: MemoryIndexExpectation,
) -> Result<Vec<MemorySearchResponse>> {
    expectation.validate_binding(head, witness)?;
    let before = database.metrics()?;
    let query = request(workload, witness)?;
    let path = MemoryQueryPath::Temporal(expectation);
    let mut responses = Vec::with_capacity(7);
    let mut with_agent = query.clone();
    with_agent.agent_id = Some(witness.agent_id.clone());
    for positive in [&query, &with_agent] {
        let response = database.search_memories(&witness.tenant, positive)?;
        validate_response(&response, positive, head, witness, path, true)?;
        responses.push(response);
    }

    let mut wrong_agent = query.clone();
    wrong_agent.agent_id = Some(format!("{}-missing", witness.agent_id));
    let mut wrong_kind = query.clone();
    wrong_kind.kinds = vec![match witness.kind {
        MemoryKind::Episodic => MemoryKind::Procedural,
        MemoryKind::Procedural | MemoryKind::Reflective => MemoryKind::Episodic,
        MemoryKind::Working => return Err(AppError::corrupt("temporal witness must be durable")),
    }];
    let mut excluded = query.clone();
    excluded.event_from = Some(witness.event_previous()?);
    excluded.event_to = Some(witness.event_time);
    for (tenant, negative) in [
        ("soak-tenant-isolation-negative", query.clone()),
        (witness.tenant.as_str(), wrong_agent),
        (witness.tenant.as_str(), wrong_kind),
        (witness.tenant.as_str(), excluded),
    ] {
        let response = database.search_memories(tenant, &negative)?;
        validate_response(&response, &negative, head, witness, path, false)?;
        responses.push(response);
    }

    let mut historical = with_agent;
    historical.snapshot_seq = Some(witness.commit_seq);
    let response = database.search_memories(&witness.tenant, &historical)?;
    validate_response(
        &response,
        &historical,
        witness.commit_seq,
        witness,
        MemoryQueryPath::Historical,
        true,
    )?;
    responses.push(response);
    let after = database.metrics()?;
    if after.memory_temporal_index_generation != expectation.generation
        || after.paged_fulltext_io != before.paged_fulltext_io
        || after.paged_fulltext_query_memory.used != 0
        || after.paged_fulltext_query_memory_rejections
            != before.paged_fulltext_query_memory_rejections
    {
        return Err(AppError::corrupt(
            "Memory temporal matrix accessed full-text pages or an unexpected generation",
        ));
    }
    Ok(responses)
}
