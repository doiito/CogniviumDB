use super::rotation_expectations::{default_generation_after, default_head_after};

use cognivium_index_api::IndexIntegrityDepth;
use cognivium_index_catalog::LifecycleState;
use cognivium_soak_certification::WindowRequest;
use cogniviumdb::{Database, DatabaseConfig};

use super::indexes::collect_active_expectations;
use super::rotation_test_support::{
    active_generation, execute_business, execute_graph, execute_index, execute_memory,
    execute_retrieval, issued_unix_ms, plan_and_workload_for_windows,
};
use crate::window_program::{ProgramKind, WindowProgram};

const INDEX_IDS: [&str; 7] = [
    "claim-fulltext",
    "claim-vector",
    "claim-graph",
    "claim-graph-analytics",
    "resource-current",
    "memory-fulltext",
    "memory-temporal",
];

#[test]
fn production_memory_temporal_rotates_base_overlay_reopens_and_restores() {
    let (plan, workload) = plan_and_workload_for_windows(32);
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup_parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup = backup_parent
        .path()
        .join("production-memory-temporal-window-28");
    let database = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let mut head = 0;
    let mut latest = Vec::new();
    let mut base_program = None;
    let mut fulltext_base_program = None;
    let mut final_program = None;
    let mut final_expectation = None;
    for sequence in 0..29 {
        let request = WindowRequest::new(
            &plan,
            &workload,
            sequence,
            1,
            if sequence == 0 { [0; 32] } else { [91; 32] },
            (sequence != 0).then_some(head),
            (sequence != 0).then_some([103; 32]),
            issued_unix_ms(),
        )
        .unwrap();
        let program = WindowProgram::build(
            ProgramKind::ProductionComplete,
            &plan,
            &workload,
            &request,
            head,
        )
        .unwrap();
        latest = execute_business(&database, &plan, &workload, &request, &program);
        execute_memory(&database, &workload, &request, &program);
        let expectation = execute_index(&database, &plan, &workload, &request, &program);
        head = program.database_head_after();
        assert_eq!(head, default_head_after(sequence + 1));
        assert_eq!(database.metrics().unwrap().commit_seq, head);
        if let Some(expectation) = expectation {
            execute_retrieval(&database, &workload, head, &latest, &expectation);
            execute_graph(&database, &workload, head, &latest, &expectation);
            if sequence == 27 {
                assert_temporal(&database, 658);
                assert_eq!(
                    expectation
                        .validate_memory_temporal(&database, &workload, head)
                        .unwrap()
                        .len(),
                    7
                );
                // Immediate full-window replay must not change the generation or authority head.
                execute_business(&database, &plan, &workload, &request, &program);
                execute_memory(&database, &workload, &request, &program);
                let replay =
                    execute_index(&database, &plan, &workload, &request, &program).unwrap();
                assert_eq!(replay, expectation);
                assert_eq!(database.metrics().unwrap().commit_seq, 658);
                base_program = Some(program.clone());
            }
            final_expectation = Some(expectation);
        }
        if sequence == 23 {
            fulltext_base_program = Some(program.clone());
        }
        final_program = Some(program);
    }
    let base_program = base_program.unwrap();
    let final_program = final_program.unwrap();
    let expectation = final_expectation.unwrap();
    assert_eq!(head, 678);
    assert_temporal(&database, head);
    let base = expectation
        .clone()
        .bind_memory_window(&workload, &base_program)
        .unwrap();
    assert_eq!(
        base.validate_memory_temporal(&database, &workload, head)
            .unwrap()
            .len(),
        7
    );
    assert_eq!(
        expectation
            .validate_memory_temporal(&database, &workload, head)
            .unwrap()
            .len(),
        7
    );
    let fulltext_base = expectation
        .clone()
        .bind_memory_window(&workload, &fulltext_base_program.unwrap())
        .unwrap();
    fulltext_base
        .validate_memory_fulltext(&database, &workload, head)
        .unwrap();
    let manifest = database.backup(&backup).unwrap();
    assert_eq!(manifest.commit_seq, head);
    let restored = Database::open(DatabaseConfig::new(&backup)).unwrap();
    assert_temporal(&restored, head);
    execute_retrieval(&restored, &workload, head, &latest, &expectation);
    execute_graph(&restored, &workload, head, &latest, &expectation);
    base.validate_memory_temporal(&restored, &workload, head)
        .unwrap();
    fulltext_base
        .validate_memory_fulltext(&restored, &workload, head)
        .unwrap();
    drop(restored);
    drop(database);

    let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    assert_temporal(&reopened, head);
    execute_retrieval(&reopened, &workload, head, &latest, &expectation);
    execute_graph(&reopened, &workload, head, &latest, &expectation);
    base.validate_memory_temporal(&reopened, &workload, head)
        .unwrap();
    fulltext_base
        .validate_memory_fulltext(&reopened, &workload, head)
        .unwrap();
    // Public catalog collection alone must not infer the witness from resident data.
    let unbound = collect_active_expectations(&reopened).unwrap().unwrap();
    assert!(
        unbound
            .validate_memory_temporal(&reopened, &workload, head)
            .is_err()
    );
    let bound = unbound
        .bind_query_plan(&plan, &workload)
        .unwrap()
        .bind_memory_window(&workload, &final_program)
        .unwrap();
    assert_eq!(bound, expectation);
    bound
        .validate_memory_temporal(&reopened, &workload, head)
        .unwrap();
}

fn assert_temporal(database: &Database, head: u64) {
    assert_eq!(database.metrics().unwrap().commit_seq, head);
    for index_id in INDEX_IDS {
        assert_eq!(
            active_generation(database, index_id),
            default_generation_after(index_id, 28)
        );
    }
    let active = database
        .index_generations("system", "memory-temporal")
        .unwrap()
        .into_iter()
        .find(|record| record.state == LifecycleState::Active)
        .unwrap();
    assert_eq!(active.descriptor.provider.as_str(), "builtin.scalar");
    // Window 28 ends at 658: this rotation and the separate analytics refresh
    // contribute three commits each after the independent business frontier.
    assert_eq!(active.watermark.base_seq.0, 652);
    assert_eq!(active.watermark.delta_seq.0, head);
    assert!(active.artifact.is_none());
    assert_eq!(active.descriptor.domain, cognivium_types::Domain::Memory);
    assert_eq!(active.descriptor.format.major, 1);
    assert_eq!(active.descriptor.format.minor, 0);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&active.provider_config).unwrap(),
        serde_json::json!({})
    );
    let health = database.index_health("system").unwrap();
    let runtime = health
        .iter()
        .find(|record| record.index_id == "memory-temporal")
        .unwrap();
    assert_eq!(runtime.runtime_generation, 2);
    assert_eq!(runtime.catalog_generation, Some(2));
    assert_eq!(runtime.runtime_watermark, head);
    assert_eq!(runtime.catalog_watermark, Some(head));
    assert_eq!(
        runtime.status,
        cogniviumdb::model::IndexHealthStatus::Healthy
    );
    let verification = database.verify().unwrap();
    assert!(verification.valid);
    let scrub = verification
        .index_scrubs
        .iter()
        .find(|scrub| scrub.index_id.as_str() == "memory-temporal")
        .unwrap();
    assert_eq!(scrub.generation.0, 2);
    assert_eq!(scrub.integrity.depth, IndexIntegrityDepth::Structural);
    assert_eq!(scrub.integrity.checked_files, 0);
    assert_eq!(scrub.integrity.checked_pages, 0);
    assert_eq!(scrub.integrity.checked_bytes, 0);
    assert!(scrub.integrity.checked_entries > 0);
}
