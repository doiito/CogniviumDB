use super::rotation_expectations::{default_generation_after, default_head_after};

use cognivium_index_api::IndexIntegrityDepth;
use cognivium_soak_certification::WindowRequest;
use cogniviumdb::{Database, DatabaseConfig};

use super::rotation_test_support::{
    active_generation, execute_business, execute_graph, execute_index, execute_memory,
    execute_retrieval, plan_and_workload,
};
use crate::window_program::{ProgramKind, WindowProgram};

#[test]
fn production_twelfth_window_rotates_claim_graph_reopens_and_restores() {
    let (plan, workload) = plan_and_workload();
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup_parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup = backup_parent
        .path()
        .join("production-claim-graph-window-11");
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
    for sequence in 0..12 {
        let previous_event_digest = if sequence == 0 {
            [0; 32]
        } else {
            [u8::try_from(sequence + 51).unwrap(); 32]
        };
        let request = WindowRequest::new(
            &plan,
            &workload,
            sequence,
            1,
            previous_event_digest,
            (sequence != 0).then_some(head),
            (sequence != 0).then_some([63; 32]),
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
    for index_id in ["claim-fulltext", "claim-vector", "claim-graph"] {
        assert_eq!(
            expectation.generation_for(index_id),
            Some(default_generation_after(index_id, 12))
        );
        assert_eq!(
            active_generation(&database, index_id),
            default_generation_after(index_id, 12)
        );
    }
    assert_eq!(head, 285);
    let graph = database
        .index_generations("system", "claim-graph")
        .unwrap()
        .into_iter()
        .find(|record| record.state == cognivium_index_catalog::LifecycleState::Active)
        .unwrap();
    assert_eq!(graph.descriptor.provider.as_str(), "builtin.graph.csr-csc");
    assert_eq!(graph.descriptor.format.major, 1);
    assert_eq!(graph.descriptor.format.minor, 0);
    assert!(graph.artifact.is_some());
    let config: serde_json::Value = serde_json::from_slice(&graph.provider_config).unwrap();
    assert_eq!(config["max_edges"], 64);
    assert_eq!(config["max_vertices"], 128);
    assert_eq!(config["max_adjacency_entries"], 128);
    assert_eq!(config["max_overlay_edges"], 128);
    assert_eq!(config["max_query_seeds"], 100);
    assert_eq!(config["max_query_hops"], 2);
    assert_eq!(config["max_relationship_type_bytes"], 64);
    let metrics = database.metrics().unwrap();
    assert_eq!(metrics.claim_graph_index_generation, 3);
    let verification = database.verify().unwrap();
    assert!(verification.valid);
    let graph_scrub = verification
        .index_scrubs
        .iter()
        .find(|scrub| scrub.index_id.as_str() == "claim-graph")
        .unwrap();
    assert_eq!(graph_scrub.generation.0, 3);
    assert_eq!(
        graph_scrub.integrity.depth,
        IndexIntegrityDepth::FullArtifact
    );
    assert_eq!(graph_scrub.integrity.checked_files, 3);

    let backup_manifest = database.backup(&backup).unwrap();
    assert_eq!(backup_manifest.commit_seq, head);
    let restored = Database::open(DatabaseConfig::new(&backup)).unwrap();
    assert_eq!(restored.metrics().unwrap().commit_seq, head);
    for index_id in ["claim-fulltext", "claim-vector", "claim-graph"] {
        assert_eq!(
            active_generation(&restored, index_id),
            default_generation_after(index_id, 12)
        );
    }
    execute_retrieval(&restored, &workload, head, &latest, &expectation);
    execute_graph(&restored, &workload, head, &latest, &expectation);
    assert!(restored.verify().unwrap().valid);
    drop(restored);
    drop(database);

    let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    assert_eq!(reopened.metrics().unwrap().commit_seq, head);
    for index_id in ["claim-fulltext", "claim-vector", "claim-graph"] {
        assert_eq!(
            active_generation(&reopened, index_id),
            default_generation_after(index_id, 12)
        );
    }
    execute_retrieval(&reopened, &workload, head, &latest, &expectation);
    execute_graph(&reopened, &workload, head, &latest, &expectation);
    assert!(reopened.verify().unwrap().valid);
}
