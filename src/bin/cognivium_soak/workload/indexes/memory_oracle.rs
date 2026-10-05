use cognivium_soak_certification::WorkloadPlan;
use cogniviumdb::Database;
use cogniviumdb::model::{MemoryKind, MemorySearchRequest, MemorySearchResponse, MemoryTextMode};

use super::super::memory_witness::MemoryWitness;
use crate::error::{AppError, Result};

#[derive(Debug, Clone, Copy)]
pub(super) struct MemoryFullTextExpectation {
    pub generation: u64,
    pub base_snapshot: u64,
    pub watermark: u64,
}

pub(super) fn validate(
    database: &Database,
    workload: &WorkloadPlan,
    head: u64,
    witness: &MemoryWitness,
    expectation: MemoryFullTextExpectation,
) -> Result<Vec<MemorySearchResponse>> {
    if witness.commit_seq == 0
        || witness.commit_seq >= head
        || expectation.watermark != head
        || expectation.generation == 0
        || expectation.base_snapshot > head
    {
        return Err(AppError::corrupt(
            "Memory query evidence is not bound to its durable head",
        ));
    }
    let initial_metrics = database.metrics()?;
    let before = initial_metrics.paged_fulltext_io;
    let query = request(workload, witness)?;
    let mut responses = Vec::with_capacity(7);
    let positive = database.search_memories(&witness.tenant, &query)?;
    validate_response(&positive, &query, head, witness, expectation, true, false)?;
    responses.push(positive);

    let missing = format!("{}missing", witness.token);
    let mut any = query.clone();
    any.text = Some(format!("{} {missing}", witness.token));
    any.text_mode = MemoryTextMode::Any;
    let positive = database.search_memories(&witness.tenant, &any)?;
    validate_response(&positive, &any, head, witness, expectation, true, false)?;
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
            expectation,
            false,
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
        expectation,
        true,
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

fn request(workload: &WorkloadPlan, witness: &MemoryWitness) -> Result<MemorySearchRequest> {
    let limit = usize::try_from(workload.max_results_per_operation)
        .map_err(|_| AppError::limit("Memory oracle result budget exceeds this platform"))?
        .min(1_000);
    let max_candidates = usize::try_from(workload.max_query_scan_rows.min(100_000))
        .map_err(|_| AppError::limit("Memory oracle candidate budget exceeds this platform"))?;
    let request = MemorySearchRequest {
        agent_id: Some(witness.agent_id.clone()),
        kinds: vec![witness.kind],
        text: Some(format!("{} durable", witness.token)),
        text_mode: MemoryTextMode::All,
        event_from: Some(witness.event_time),
        event_to: Some(witness.event_end()?),
        snapshot_seq: None,
        effective_at: Some(0),
        limit,
        max_candidates,
        deadline_ms: workload.window_deadline_ms.min(30_000),
        trace: true,
    };
    request.validate()?;
    Ok(request)
}

#[allow(clippy::too_many_arguments)]
fn validate_response(
    response: &MemorySearchResponse,
    request: &MemorySearchRequest,
    snapshot: u64,
    witness: &MemoryWitness,
    expectation: MemoryFullTextExpectation,
    present: bool,
    historical: bool,
) -> Result<()> {
    let trace = response
        .trace
        .as_ref()
        .ok_or_else(|| AppError::corrupt("Memory query has no typed trace"))?;
    let expected_count = usize::from(present);
    if response.snapshot_seq != snapshot
        || response.effective_at != 0
        || response.records.len() != expected_count
        || trace.authority_matched != expected_count
        || trace.authority_examined > request.max_candidates
        || trace.expired_filtered != 0
    {
        return Err(AppError::corrupt(
            "Memory query snapshot, bounds or authority results differ from plan",
        ));
    }
    if historical {
        if trace.access_operator != "authority_version_scan"
            || trace.fallback_reason.as_deref() != Some("HISTORICAL_SNAPSHOT")
            || trace.fulltext_generation.is_some()
            || trace.fulltext_watermark.is_some()
            || trace.temporal_generation.is_some()
            || trace.temporal_watermark.is_some()
            || trace.fulltext_candidates.is_some()
            || trace.attribute_candidates.is_some()
            || trace.temporal_candidates.is_some()
            || trace.intersection_candidates.is_some()
        {
            return Err(AppError::corrupt(
                "Historical Memory query claims a current index path",
            ));
        }
    } else if trace.access_operator != "memory_index_intersection"
        || trace.fallback_reason.is_some()
        || trace.fulltext_generation != Some(expectation.generation)
        || trace.fulltext_watermark != Some(expectation.watermark)
        || trace
            .temporal_generation
            .is_none_or(|generation| generation == 0)
        || trace.temporal_watermark != Some(expectation.watermark)
        || trace
            .fulltext_candidates
            .is_none_or(|count| count > request.max_candidates)
        || trace
            .attribute_candidates
            .is_none_or(|count| count > request.max_candidates)
        || trace
            .temporal_candidates
            .is_none_or(|count| count > request.max_candidates)
        || trace.intersection_candidates != Some(expected_count)
        || trace.authority_examined != expected_count
    {
        return Err(AppError::corrupt(
            "Memory query did not use its bounded activated index intersection",
        ));
    }
    if let Some(record) = response.records.first() {
        witness.validate_record(record)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::window_program::{ProgramKind, WindowProgram};
    use cognivium_soak_certification::WindowRequest;
    use cogniviumdb::DatabaseConfig;

    #[test]
    fn memory_oracle_rejects_forged_trace_and_identity() {
        let (plan, workload) = super::super::super::rotation_test_support::plan_and_workload();
        let window = WindowRequest::new(
            &plan,
            &workload,
            0,
            1,
            [0; 32],
            None,
            None,
            super::super::super::rotation_test_support::issued_unix_ms(),
        )
        .unwrap();
        let program = WindowProgram::build(
            ProgramKind::ProductionComplete,
            &plan,
            &workload,
            &window,
            0,
        )
        .unwrap();
        let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let database = Database::open(DatabaseConfig::new(directory.path())).unwrap();
        super::super::super::rotation_test_support::execute_business(
            &database, &plan, &workload, &window, &program,
        );
        super::super::super::rotation_test_support::execute_memory(
            &database, &workload, &window, &program,
        );
        let witness = MemoryWitness::from_window(&workload, &program, 0).unwrap();
        let query = request(&workload, &witness).unwrap();
        let healthy = database.search_memories(&witness.tenant, &query).unwrap();
        let expected = MemoryFullTextExpectation {
            generation: 1,
            base_snapshot: 0,
            watermark: 20,
        };
        validate_response(&healthy, &query, 20, &witness, expected, true, false).unwrap();
        let mut cases = Vec::new();
        let mut bad = healthy.clone();
        bad.trace = None;
        cases.push(bad);
        let mut bad = healthy.clone();
        bad.trace.as_mut().unwrap().fulltext_generation = Some(2);
        cases.push(bad);
        let mut bad = healthy.clone();
        bad.trace.as_mut().unwrap().fulltext_watermark = Some(19);
        cases.push(bad);
        let mut bad = healthy.clone();
        bad.trace.as_mut().unwrap().fallback_reason = Some("CORRUPT".into());
        cases.push(bad);
        let mut bad = healthy.clone();
        bad.trace.as_mut().unwrap().authority_examined = query.max_candidates + 1;
        cases.push(bad);
        let mut bad = healthy.clone();
        bad.records[0].tenant_id = "wrong-tenant".into();
        cases.push(bad);
        let mut bad = healthy.clone();
        bad.records[0].content = serde_json::json!({});
        cases.push(bad);
        let mut bad = healthy.clone();
        bad.records[0].system_from += 1;
        cases.push(bad);
        for bad in cases {
            assert!(validate_response(&bad, &query, 20, &witness, expected, true, false).is_err());
        }
        let record_mutations: [fn(&mut cogniviumdb::model::MemoryRecord); 10] = [
            |record| record.id.push('x'),
            |record| record.agent_id.push('x'),
            |record| record.kind = MemoryKind::Working,
            |record| record.text.push('x'),
            |record| record.source_digest = None,
            |record| record.provenance_ids.push("unexpected".into()),
            |record| record.event_time = Some(2),
            |record| record.expires_at = Some(1),
            |record| record.version += 1,
            |record| record.deleted = true,
        ];
        for mutate in record_mutations {
            let mut bad = healthy.clone();
            mutate(&mut bad.records[0]);
            assert!(validate_response(&bad, &query, 20, &witness, expected, true, false).is_err());
        }
        assert!(validate_response(&healthy, &query, 20, &witness, expected, true, true).is_err());
    }
}
