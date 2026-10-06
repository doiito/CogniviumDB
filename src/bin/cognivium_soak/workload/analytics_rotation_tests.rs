use super::rotation_expectations::{default_generation_after, default_head_after};

use cognivium_graph_analytics_api::AnalyticsResultRow;
use cognivium_index_api::IndexIntegrityDepth;
use cognivium_soak_certification::WindowRequest;
use cogniviumdb::model::{
    ClaimStatus, ClaimTransitionRequest, GraphAnalyticsReadRequest, IndexHealthStatus,
};
use cogniviumdb::{Database, DatabaseConfig};

use super::rotation_test_support::{
    active_generation, execute_business, execute_graph, execute_index, execute_memory,
    execute_retrieval, plan_and_workload,
};
use crate::window_program::{ProgramKind, WindowProgram};

#[test]
fn production_sixteenth_window_rotates_graph_analytics_reopens_and_restores() {
    let (plan, workload) = plan_and_workload();
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup_parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup = backup_parent
        .path()
        .join("production-graph-analytics-window-15");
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
    for sequence in 0..16 {
        let previous_event_digest = if sequence == 0 {
            [0; 32]
        } else {
            [u8::try_from(sequence + 71).unwrap(); 32]
        };
        let request = WindowRequest::new(
            &plan,
            &workload,
            sequence,
            1,
            previous_event_digest,
            (sequence != 0).then_some(head),
            (sequence != 0).then_some([83; 32]),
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
    ] {
        assert_eq!(
            expectation.generation_for(index_id),
            Some(default_generation_after(index_id, 16))
        );
        assert_eq!(
            active_generation(&database, index_id),
            default_generation_after(index_id, 16)
        );
    }
    assert_eq!(head, 376);
    let analytics = database
        .index_generations("system", "claim-graph-analytics")
        .unwrap()
        .into_iter()
        .find(|record| record.state == cognivium_index_catalog::LifecycleState::Active)
        .unwrap();
    assert_eq!(
        analytics.descriptor.provider.as_str(),
        "builtin.graph.analytics.paged"
    );
    assert_eq!(analytics.descriptor.format.major, 2);
    assert_eq!(analytics.descriptor.format.minor, 0);
    assert_eq!(analytics.watermark.base_seq.0, 373);
    assert_eq!(analytics.watermark.delta_seq.0, 376);
    assert!(analytics.artifact.is_some());
    let config: serde_json::Value = serde_json::from_slice(&analytics.provider_config).unwrap();
    assert_eq!(config["analytics"]["source_generation"], 3);
    assert_eq!(config["analytics"]["max_edges"], 64);
    assert_eq!(config["analytics"]["max_vertices"], 128);
    assert_eq!(config["analytics"]["max_result_rows"], 256);
    assert_eq!(config["analytics"]["max_jobs"], 2);
    assert_eq!(config["analytics"]["max_query_rows"], 100);
    assert_eq!(config["analytics"]["valid_at"], 1);
    assert_eq!(config["analytics"]["relationship_types"][0], "records");

    assert_analytics(&database, &latest[0].tenant, 373);
    let verification = database.verify().unwrap();
    assert!(verification.valid);
    let scrub = verification
        .index_scrubs
        .iter()
        .find(|scrub| scrub.index_id.as_str() == "claim-graph-analytics")
        .unwrap();
    assert_eq!(scrub.generation.0, 5);
    assert_eq!(scrub.integrity.depth, IndexIntegrityDepth::FullArtifact);
    assert_eq!(scrub.integrity.checked_files, 6);
    assert!(scrub.integrity.checked_pages > 4);

    let backup_manifest = database.backup(&backup).unwrap();
    assert_eq!(backup_manifest.commit_seq, head);
    let restored = Database::open(DatabaseConfig::new(&backup)).unwrap();
    assert_eq!(restored.metrics().unwrap().commit_seq, head);
    for index_id in [
        "claim-fulltext",
        "claim-vector",
        "claim-graph",
        "claim-graph-analytics",
    ] {
        assert_eq!(
            active_generation(&restored, index_id),
            default_generation_after(index_id, 16)
        );
    }
    execute_retrieval(&restored, &workload, head, &latest, &expectation);
    execute_graph(&restored, &workload, head, &latest, &expectation);
    assert_analytics(&restored, &latest[0].tenant, 373);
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
    ] {
        assert_eq!(
            active_generation(&reopened, index_id),
            default_generation_after(index_id, 16)
        );
    }
    execute_retrieval(&reopened, &workload, head, &latest, &expectation);
    execute_graph(&reopened, &workload, head, &latest, &expectation);
    assert_analytics(&reopened, &latest[0].tenant, 373);
    assert!(reopened.verify().unwrap().valid);

    let stale_head = reopened
        .transition_claim(
            &latest[0].tenant,
            &latest[0].claim_id,
            "graph-analytics-stale-proof",
            &ClaimTransitionRequest {
                expected_system_from: latest[0].commit_seq,
                new_status: ClaimStatus::Contested,
                superseded_by: None,
                actor: "soak-stale-oracle".into(),
                reason: "prove graph analytics fixed-snapshot invalidation".into(),
            },
        )
        .unwrap()
        .commit_seq;
    assert_eq!(stale_head, 377);
    let stale_expectation = super::indexes::collect_active_expectations(&reopened)
        .unwrap()
        .unwrap()
        .bind_query_plan(&plan, &workload)
        .unwrap();
    execute_graph(
        &reopened,
        &workload,
        stale_head,
        &latest,
        &stale_expectation,
    );
    let health = reopened.index_health("system").unwrap();
    let stale = health
        .iter()
        .find(|record| record.index_id == "claim-graph-analytics")
        .unwrap();
    assert_eq!(stale.status, IndexHealthStatus::RebuildPending);
    assert_eq!(stale.runtime_generation, 5);
    assert_eq!(stale.catalog_generation, Some(5));
    assert_eq!(stale.runtime_watermark, stale_head);
    assert_eq!(stale.catalog_watermark, Some(376));
    assert_eq!(stale.trigger_seq, Some(stale_head));
    assert_eq!(
        stale.reason_code.as_deref(),
        Some("GRAPH_ANALYTICS_STALE_AT_377")
    );
    assert!(reopened.verify().unwrap().valid);
}

fn assert_analytics(database: &Database, tenant: &str, source_snapshot: u64) {
    for (job_id, membership) in [("pagerank", false), ("wcc", true)] {
        let response = database
            .graph_analytics(
                tenant,
                &GraphAnalyticsReadRequest {
                    job_id: job_id.into(),
                    offset: 0,
                    limit: 100,
                    maximum_io_bytes: 2 * 1024 * 1024 * 1024,
                    expected_source_snapshot: Some(source_snapshot),
                },
            )
            .unwrap();
        assert_eq!(response.result_generation.0, 5);
        assert_eq!(response.metadata.source_generation.0, 3);
        assert_eq!(response.metadata.source_snapshot.0, source_snapshot);
        assert!(response.metadata.converged);
        assert!(!response.metadata.approximate);
        assert!(!response.stale);
        assert!(response.rows.len() > 1);
        assert!(response.rows.iter().all(|row| {
            matches!(
                (membership, row),
                (false, AnalyticsResultRow::Score { .. })
                    | (true, AnalyticsResultRow::Membership { .. })
            )
        }));
    }
}
