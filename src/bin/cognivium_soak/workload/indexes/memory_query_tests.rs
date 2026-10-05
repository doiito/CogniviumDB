use super::super::memory_witness::MemoryWitness;
use super::memory_oracle::request;
use super::memory_query::{MemoryIndexExpectation, MemoryQueryPath, validate_response};
use crate::window_program::{ProgramKind, WindowProgram};
use cognivium_soak_certification::WindowRequest;
use cogniviumdb::Database;
use cogniviumdb::DatabaseConfig;
use cogniviumdb::model::MemoryKind;

#[test]
fn memory_oracle_rejects_forged_trace_and_identity() {
    let (_directory, database, workload, witness) = memory_fixture();
    let query = request(&workload, &witness).unwrap();
    let healthy = database.search_memories(&witness.tenant, &query).unwrap();
    let expected = MemoryIndexExpectation {
        generation: 1,
        base_snapshot: 0,
        watermark: 20,
    };
    validate_response(
        &healthy,
        &query,
        20,
        &witness,
        MemoryQueryPath::FullText(expected),
        true,
    )
    .unwrap();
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
        assert!(
            validate_response(
                &bad,
                &query,
                20,
                &witness,
                MemoryQueryPath::FullText(expected),
                true
            )
            .is_err()
        );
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
        assert!(
            validate_response(
                &bad,
                &query,
                20,
                &witness,
                MemoryQueryPath::FullText(expected),
                true
            )
            .is_err()
        );
    }
    assert!(
        validate_response(
            &healthy,
            &query,
            20,
            &witness,
            MemoryQueryPath::Historical,
            true
        )
        .is_err()
    );
}

#[test]
fn temporal_matrix_is_text_free_and_rejects_forged_path_and_history() {
    let (_directory, database, workload, witness) = memory_fixture();
    let expectation = MemoryIndexExpectation {
        generation: 1,
        base_snapshot: 0,
        watermark: 20,
    };
    let responses =
        super::memory_temporal_oracle::validate(&database, &workload, 20, &witness, expectation)
            .unwrap();
    assert_eq!(responses.len(), 7);
    assert_eq!(
        responses
            .iter()
            .map(|response| response.records.len())
            .collect::<Vec<_>>(),
        [1, 1, 0, 0, 0, 0, 1]
    );
    let query = super::memory_query::request(&workload, &witness).unwrap();
    assert!(query.text.is_none());
    assert!(query.agent_id.is_none());
    let healthy = &responses[0];
    let path = MemoryQueryPath::Temporal(expectation);
    let mutations: [fn(&mut cogniviumdb::model::MemorySearchResponse); 14] = [
        |response| response.trace.as_mut().unwrap().temporal_generation = Some(2),
        |response| response.trace.as_mut().unwrap().temporal_watermark = Some(19),
        |response| response.trace.as_mut().unwrap().fulltext_generation = None,
        |response| response.trace.as_mut().unwrap().fulltext_watermark = Some(19),
        |response| response.trace.as_mut().unwrap().fulltext_candidates = Some(0),
        |response| response.trace.as_mut().unwrap().attribute_candidates = None,
        |response| response.trace.as_mut().unwrap().temporal_candidates = None,
        |response| response.trace.as_mut().unwrap().intersection_candidates = Some(0),
        |response| response.trace.as_mut().unwrap().authority_examined = 0,
        |response| response.trace.as_mut().unwrap().expired_filtered = 1,
        |response| response.trace.as_mut().unwrap().fallback_reason = Some("CORRUPT".into()),
        |response| response.snapshot_seq -= 1,
        |response| response.effective_at = 1,
        |response| response.records.clear(),
    ];
    for mutation in mutations {
        let mut bad = healthy.clone();
        mutation(&mut bad);
        assert!(validate_response(&bad, &query, 20, &witness, path, true).is_err());
    }
    assert!(
        validate_response(
            healthy,
            &query,
            20,
            &witness,
            MemoryQueryPath::FullText(expectation),
            true
        )
        .is_err()
    );
    let mut with_text = query.clone();
    with_text.text = Some(witness.token.clone());
    assert!(validate_response(healthy, &with_text, 20, &witness, path, true).is_err());
    let mut historical = query;
    historical.snapshot_seq = Some(witness.commit_seq);
    let mut bad = responses[6].clone();
    bad.trace.as_mut().unwrap().temporal_generation = Some(1);
    assert!(
        validate_response(
            &bad,
            &historical,
            witness.commit_seq,
            &witness,
            MemoryQueryPath::Historical,
            true
        )
        .is_err()
    );
    historical.snapshot_seq = Some(witness.commit_seq + 1);
    assert!(
        validate_response(
            &responses[6],
            &historical,
            witness.commit_seq,
            &witness,
            MemoryQueryPath::Historical,
            true
        )
        .is_err()
    );
}

#[test]
fn memory_binding_rejects_missing_or_regressing_generation_evidence() {
    let (_directory, _database, _workload, witness) = memory_fixture();
    for expectation in [
        MemoryIndexExpectation {
            generation: 0,
            base_snapshot: 0,
            watermark: 20,
        },
        MemoryIndexExpectation {
            generation: 1,
            base_snapshot: 21,
            watermark: 20,
        },
        MemoryIndexExpectation {
            generation: 1,
            base_snapshot: 0,
            watermark: 19,
        },
    ] {
        assert!(expectation.validate_binding(20, &witness).is_err());
    }
    let expectation = MemoryIndexExpectation {
        generation: 1,
        base_snapshot: 0,
        watermark: 20,
    };
    for commit_seq in [0, 20, 21] {
        let mut invalid = witness.clone();
        invalid.commit_seq = commit_seq;
        assert!(expectation.validate_binding(20, &invalid).is_err());
    }
}

fn memory_fixture() -> (
    tempfile::TempDir,
    Database,
    cognivium_soak_certification::WorkloadPlan,
    MemoryWitness,
) {
    let (plan, workload) = super::super::rotation_test_support::plan_and_workload();
    let window = WindowRequest::new(
        &plan,
        &workload,
        0,
        1,
        [0; 32],
        None,
        None,
        super::super::rotation_test_support::issued_unix_ms(),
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
    super::super::rotation_test_support::execute_business(
        &database, &plan, &workload, &window, &program,
    );
    super::super::rotation_test_support::execute_memory(&database, &workload, &window, &program);
    let witness = MemoryWitness::from_window(&workload, &program, 0).unwrap();
    (directory, database, workload, witness)
}
