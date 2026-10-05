use cognivium_soak_certification::WorkloadPlan;
use cogniviumdb::Database;
use cogniviumdb::model::{MemoryKind, MemorySearchRequest, MemorySearchResponse, MemoryTextMode};

use super::super::memory_witness::MemoryWitness;
use crate::error::{AppError, Result};

use super::memory_query::{self, MemoryIndexExpectation, MemoryQueryPath, validate_response};

pub(super) fn validate(
    database: &Database,
    workload: &WorkloadPlan,
    head: u64,
    witness: &MemoryWitness,
    expectation: MemoryIndexExpectation,
) -> Result<Vec<MemorySearchResponse>> {
    expectation.validate_binding(head, witness)?;
    let initial_metrics = database.metrics()?;
    let before = initial_metrics.paged_fulltext_io;
    let query = request(workload, witness)?;
    let mut responses = Vec::with_capacity(7);
    let positive = database.search_memories(&witness.tenant, &query)?;
    validate_response(
        &positive,
        &query,
        head,
        witness,
        MemoryQueryPath::FullText(expectation),
        true,
    )?;
    responses.push(positive);

    let missing = format!("{}missing", witness.token);
    let mut any = query.clone();
    any.text = Some(format!("{} {missing}", witness.token));
    any.text_mode = MemoryTextMode::Any;
    let positive = database.search_memories(&witness.tenant, &any)?;
    validate_response(
        &positive,
        &any,
        head,
        witness,
        MemoryQueryPath::FullText(expectation),
        true,
    )?;
    responses.push(positive);

    let mut missing_all = any;
    missing_all.text_mode = MemoryTextMode::All;
    let mut wrong_kind = query.clone();
    wrong_kind.kinds = vec![MemoryKind::Working];
    let mut excluded_time = query.clone();
    excluded_time.event_from = Some(witness.event_end()?);
    excluded_time.event_to = None;
    for (tenant, negative) in [
        (witness.tenant.as_str(), missing_all),
        ("soak-tenant-isolation-negative", query.clone()),
        (witness.tenant.as_str(), wrong_kind),
        (witness.tenant.as_str(), excluded_time),
    ] {
        let response = database.search_memories(tenant, &negative)?;
        validate_response(
            &response,
            &negative,
            head,
            witness,
            MemoryQueryPath::FullText(expectation),
            false,
        )?;
        responses.push(response);
    }

    // Read a genuine historical authority version, not the current index at an old label.
    let mut historical = query;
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
    if after.memory_fulltext_index_generation != expectation.generation
        || after.paged_fulltext_io.checksum_failures != before.checksum_failures
        || after.paged_fulltext_io.budget_failures != before.budget_failures
        || after.paged_fulltext_query_memory.used != 0
        || after.paged_fulltext_query_memory_rejections
            != initial_metrics.paged_fulltext_query_memory_rejections
        || (witness.commit_seq <= expectation.base_snapshot
            && (after.paged_fulltext_io.data_reads <= before.data_reads
                || after.paged_fulltext_io.pages_verified <= before.pages_verified))
    {
        return Err(AppError::corrupt(
            "Memory full-text query lacks healthy activated backend evidence",
        ));
    }
    Ok(responses)
}

pub(super) fn request(
    workload: &WorkloadPlan,
    witness: &MemoryWitness,
) -> Result<MemorySearchRequest> {
    let mut request = memory_query::request(workload, witness)?;
    request.agent_id = Some(witness.agent_id.clone());
    request.text = Some(format!("{} durable", witness.token));
    request.validate()?;
    Ok(request)
}
