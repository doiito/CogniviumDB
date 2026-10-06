use super::rotation_expectations::{default_generation_after, default_head_after};

use cognivium_index_api::IndexIntegrityDepth;
use cognivium_soak_certification::WindowRequest;
use cogniviumdb::model::{IndexHealthStatus, PhysicalOperator};
use cogniviumdb::{Database, DatabaseConfig};

use super::rotation_test_support::{
    active_generation, execute_business, execute_graph, execute_index, execute_memory,
    execute_retrieval, plan_and_workload_for_windows,
};
use crate::window_program::{ProgramKind, WindowProgram};

#[test]
fn production_twentieth_window_rotates_resource_scalar_reopens_and_restores() {
    let (plan, workload) = plan_and_workload_for_windows(32);
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup_parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup = backup_parent
        .path()
        .join("production-resource-scalar-window-19");
    let database = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let issued = u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap();
    let mut head = 0;
    let mut latest = Vec::new();
    let mut final_expectation = None;
    for sequence in 0..20 {
        let previous_event_digest = if sequence == 0 {
            [0; 32]
        } else {
            [u8::try_from(sequence + 91).unwrap(); 32]
        };
        let request = WindowRequest::new(
            &plan,
            &workload,
            sequence,
            1,
            previous_event_digest,
            (sequence != 0).then_some(head),
            (sequence != 0).then_some([103; 32]),
            issued + sequence,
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
            final_expectation = Some(expectation);
        }
    }

    let expectation = final_expectation.unwrap();
    for index_id in [
        "claim-fulltext",
        "claim-vector",
        "claim-graph",
        "claim-graph-analytics",
        "resource-current",
    ] {
        assert_eq!(
            expectation.generation_for(index_id),
            Some(default_generation_after(index_id, 20))
        );
        assert_eq!(
            active_generation(&database, index_id),
            default_generation_after(index_id, 20)
        );
    }
    assert_eq!(head, 470);
    let resource = database
        .index_generations("system", "resource-current")
        .unwrap()
        .into_iter()
        .find(|record| record.state == cognivium_index_catalog::LifecycleState::Active)
        .unwrap();
    assert_eq!(resource.descriptor.provider.as_str(), "builtin.scalar");
    assert_eq!(resource.descriptor.format.major, 1);
    assert_eq!(resource.descriptor.format.minor, 0);
    assert_eq!(resource.watermark.base_seq.0, 464);
    assert_eq!(resource.watermark.delta_seq.0, 470);
    assert!(resource.artifact.is_none());
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&resource.provider_config).unwrap(),
        serde_json::json!({})
    );
    let health = database.index_health("system").unwrap();
    let runtime = health
        .iter()
        .find(|record| record.index_id == "resource-current")
        .unwrap();
    assert_eq!(runtime.status, IndexHealthStatus::Healthy);
    assert_eq!(runtime.runtime_generation, 2);
    assert_eq!(runtime.catalog_generation, Some(2));
    assert_eq!(runtime.runtime_watermark, head);
    assert_eq!(runtime.catalog_watermark, Some(head));

    assert_resource_paths(&database, &workload, head, &latest, &expectation);
    let verification = database.verify().unwrap();
    assert!(verification.valid);
    let scrub = verification
        .index_scrubs
        .iter()
        .find(|scrub| scrub.index_id.as_str() == "resource-current")
        .unwrap();
    assert_eq!(scrub.generation.0, 2);
    assert_eq!(scrub.integrity.depth, IndexIntegrityDepth::Structural);
    assert_eq!(scrub.integrity.checked_files, 0);
    assert_eq!(scrub.integrity.checked_pages, 0);
    assert_eq!(scrub.integrity.checked_bytes, 0);
    assert!(scrub.integrity.checked_entries > 0);

    let backup_manifest = database.backup(&backup).unwrap();
    assert_eq!(backup_manifest.commit_seq, head);
    let restored = Database::open(DatabaseConfig::new(&backup)).unwrap();
    assert_eq!(restored.metrics().unwrap().commit_seq, head);
    for index_id in [
        "claim-fulltext",
        "claim-vector",
        "claim-graph",
        "claim-graph-analytics",
        "resource-current",
    ] {
        assert_eq!(
            active_generation(&restored, index_id),
            default_generation_after(index_id, 20)
        );
    }
    execute_retrieval(&restored, &workload, head, &latest, &expectation);
    execute_graph(&restored, &workload, head, &latest, &expectation);
    assert_resource_paths(&restored, &workload, head, &latest, &expectation);
    assert!(restored.verify().unwrap().valid);
    drop(restored);
    drop(database);

    let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    assert_eq!(reopened.metrics().unwrap().commit_seq, head);
    for index_id in [
        "claim-fulltext",
        "claim-vector",
        "claim-graph",
        "claim-graph-analytics",
        "resource-current",
    ] {
        assert_eq!(
            active_generation(&reopened, index_id),
            default_generation_after(index_id, 20)
        );
    }
    execute_retrieval(&reopened, &workload, head, &latest, &expectation);
    execute_graph(&reopened, &workload, head, &latest, &expectation);
    assert_resource_paths(&reopened, &workload, head, &latest, &expectation);
    assert!(reopened.verify().unwrap().valid);
}

fn assert_resource_paths(
    database: &Database,
    workload: &cognivium_soak_certification::WorkloadPlan,
    head: u64,
    witnesses: &[super::BusinessWitness],
    expectation: &super::indexes::ActiveIndexExpectations,
) {
    let responses = expectation
        .validate_resource_scalar(database, workload, head, witnesses)
        .unwrap();
    assert_eq!(responses.len(), 4);
    assert_eq!(
        responses
            .iter()
            .map(|response| response.plan.actual_access_operator.unwrap())
            .collect::<Vec<_>>(),
        vec![
            PhysicalOperator::ExactIndexLookup,
            PhysicalOperator::RangeIndexLookup,
            PhysicalOperator::PrefixIndexLookup,
            PhysicalOperator::TemporalIndexLookup,
        ]
    );
    assert!(responses.iter().all(|response| {
        response.plan.resource_index_generation == 2
            && response.plan.index_watermarks.get("resource-current") == Some(&head)
            && !response.plan.degraded
    }));
}
