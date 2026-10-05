use super::*;

fn input(source: &str, destination: &str) -> ObservationInput {
    ObservationInput {
        subject: source.into(),
        predicate: "related".into(),
        object: TypedValue::Resource(destination.into()),
        valid_from: 0,
        valid_to: None,
        confidence: 0.99,
        evidence: EvidenceInput {
            artifact_id: None,
            artifact_uri: "urn:analytics:test".into(),
            content_hash: "sha256:analytics-test".into(),
            locator: "row:1".into(),
            trust: 0.99,
        },
        text: format!("{source} related {destination}"),
        embedding: Vec::new(),
        context_hash: None,
        attributes: BTreeMap::new(),
    }
}

fn read(job_id: &str, expected_source_snapshot: Option<u64>) -> GraphAnalyticsReadRequest {
    GraphAnalyticsReadRequest {
        job_id: job_id.into(),
        offset: 0,
        limit: 100,
        maximum_io_bytes: 64 * 1024 * 1024,
        expected_source_snapshot,
    }
}

fn paged_config() -> serde_json::Value {
    serde_json::json!({
        "analytics": {
            "max_vertices": 100,
            "max_edges": 100,
            "max_result_rows": 100
        },
        "external": {
            "run_memory_bytes": 4 * 1024 * 1024,
            "fan_in": 2,
            "maximum_runs": 128,
            "maximum_scratch_bytes": 256 * 1024 * 1024,
            "maximum_final_bytes": 128 * 1024 * 1024
        }
    })
}

#[test]
fn analytics_stale_trigger_remains_the_first_invalidating_commit() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let db = Database::open(test_config::bounded_database_fixture(directory.path())).unwrap();
    db.ingest(
        "tenant-a",
        "stable-trigger-a",
        input("entity:a", "entity:b"),
    )
    .unwrap();
    let built = db
        .build_index_generation(
            "system",
            "stable-trigger-build",
            &IndexBuildRequest {
                index_id: "claim-graph-analytics".into(),
                provider: "builtin.graph.analytics".into(),
                config: serde_json::json!({}),
            },
        )
        .unwrap();
    db.activate_index_generation(
        "system",
        "claim-graph-analytics",
        "stable-trigger-activate",
        &IndexActivationRequest {
            generation: built.version,
            expected_active_generation: None,
        },
    )
    .unwrap();
    let stale_at = db
        .ingest(
            "tenant-a",
            "stable-trigger-b",
            input("entity:b", "entity:c"),
        )
        .unwrap()
        .commit_seq;
    assert_eq!(stale_at, 4);
    let resource_write = db
        .upsert_resource(
            "tenant-a",
            "stable-trigger-resource",
            &ResourceWriteRequest {
                id: Some("stable-trigger-resource".into()),
                payload: ResourcePayload::Resource {
                    iri: "urn:analytics:stable-trigger".into(),
                    types: vec!["test".into()],
                    scope: "test".into(),
                },
                attributes: BTreeMap::new(),
                expected_version: None,
            },
        )
        .unwrap()
        .commit_seq;
    assert_eq!(resource_write, 5);
    let resource_generation = db
        .build_index_generation(
            "system",
            "stable-trigger-resource-build",
            &IndexBuildRequest {
                index_id: "resource-current".into(),
                provider: "builtin.scalar".into(),
                config: serde_json::json!({}),
            },
        )
        .unwrap();
    assert_eq!(resource_generation.commit_seq, 6);
    let resource_activation = db
        .activate_index_generation(
            "system",
            "resource-current",
            "stable-trigger-resource-activate",
            &IndexActivationRequest {
                generation: resource_generation.version,
                expected_active_generation: Some(1),
            },
        )
        .unwrap();
    assert_eq!(resource_activation.commit_seq, 7);
    let later_head = db
        .reclaim_index_generations(
            "system",
            "resource-current",
            "stable-trigger-resource-reclaim",
            &IndexReclaimRequest {
                retain_retired_generations: 0,
                minimum_retired_commits: 0,
                max_reclaims: 16,
                quarantine_grace_seconds: 3_600,
            },
        )
        .unwrap()
        .transaction
        .commit_seq;
    assert_eq!(later_head, 8);
    let health = db.index_health("system").unwrap();
    let analytics = health
        .iter()
        .find(|record| record.index_id == "claim-graph-analytics")
        .unwrap();
    assert_eq!(analytics.status, IndexHealthStatus::RebuildPending);
    assert_eq!(analytics.runtime_watermark, later_head);
    assert_eq!(analytics.catalog_watermark, Some(3));
    assert_eq!(analytics.trigger_seq, Some(stale_at));
    assert_eq!(
        analytics.reason_code.as_deref(),
        Some("GRAPH_ANALYTICS_STALE_AT_4")
    );
}

#[test]
fn analytics_generation_invalidates_rebuilds_recovers_and_never_creates_claims() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup_parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup = backup_parent.path().join("analytics-backup");
    let db = Database::open(test_config::bounded_database_fixture(directory.path())).unwrap();
    for (key, source, destination) in [
        ("analytics-a-b", "entity:a", "entity:b"),
        ("analytics-b-c", "entity:b", "entity:c"),
        ("analytics-c-a", "entity:c", "entity:a"),
    ] {
        db.ingest("tenant-a", key, input(source, destination))
            .unwrap();
    }
    let claims_before = db.metrics().unwrap().claims;
    let built = db
        .build_index_generation(
            "system",
            "build-analytics-2",
            &IndexBuildRequest {
                index_id: "claim-graph-analytics".into(),
                provider: "builtin.graph.analytics".into(),
                config: serde_json::json!({}),
            },
        )
        .unwrap();
    assert_eq!(built.version, 2);
    db.activate_index_generation(
        "system",
        "claim-graph-analytics",
        "activate-analytics-2",
        &IndexActivationRequest {
            generation: 2,
            expected_active_generation: None,
        },
    )
    .unwrap();
    let initial = db
        .graph_analytics("tenant-a", &read("pagerank", Some(3)))
        .unwrap();
    assert_eq!(initial.rows.len(), 3);
    assert_eq!(initial.result_generation, Generation(2));
    assert_eq!(initial.metadata.source_generation, Generation(1));
    assert_eq!(db.metrics().unwrap().claims, claims_before);

    db.ingest("tenant-a", "analytics-c-d", input("entity:c", "entity:d"))
        .unwrap();
    let stale = db
        .graph_analytics("tenant-a", &read("pagerank", None))
        .unwrap_err();
    assert!(stale.to_string().contains("GRAPH_ANALYTICS_STALE"));
    let health = db.index_health("system").unwrap();
    assert!(health.iter().any(|item| {
        item.index_id == "claim-graph-analytics" && item.status == IndexHealthStatus::RebuildPending
    }));
    let maintenance = db.run_index_maintenance("system").unwrap();
    assert!(maintenance.success);
    assert_eq!(
        maintenance.index_id.as_deref(),
        Some("claim-graph-analytics")
    );
    let rebuilt = db
        .graph_analytics("tenant-a", &read("pagerank", Some(6)))
        .unwrap();
    assert_eq!(rebuilt.rows.len(), 4);
    assert_eq!(rebuilt.result_generation, Generation(3));
    assert_eq!(db.metrics().unwrap().claims, claims_before + 1);

    let active = db
        .index_generations("system", "claim-graph-analytics")
        .unwrap()
        .into_iter()
        .find(|record| record.state == LifecycleState::Active)
        .unwrap();
    let binding = active.artifact.unwrap();
    let key = ArtifactKey {
        index_id: active.descriptor.id,
        generation: active.descriptor.generation,
    };
    let artifact_file = db
        .artifact_store
        .export_view(&key, &binding.manifest_digest)
        .unwrap()
        .files
        .values()
        .next()
        .unwrap()
        .0
        .clone();

    db.backup(&backup).unwrap();
    drop(db);
    let mut replica_config = test_config::bounded_database_fixture(directory.path());
    replica_config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    let replica = Database::open(replica_config).unwrap();
    assert_eq!(
        replica
            .graph_analytics("tenant-a", &read("pagerank", Some(6)))
            .unwrap()
            .result_generation,
        Generation(3)
    );
    drop(replica);
    let reopened = Database::open(test_config::bounded_database_fixture(directory.path())).unwrap();
    assert_eq!(
        reopened
            .graph_analytics("tenant-a", &read("pagerank", Some(6)))
            .unwrap()
            .rows
            .len(),
        4
    );
    drop(reopened);
    let restored = Database::open(test_config::bounded_database_fixture(&backup)).unwrap();
    assert_eq!(
        restored
            .graph_analytics("tenant-a", &read("wcc", Some(6)))
            .unwrap()
            .rows
            .len(),
        4
    );
    drop(restored);
    std::fs::write(&artifact_file, b"tampered").unwrap();
    let mut damaged_replica_config = test_config::bounded_database_fixture(directory.path());
    damaged_replica_config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    assert!(Database::open(damaged_replica_config).is_err());
    assert_eq!(std::fs::read(artifact_file).unwrap(), b"tampered");
}

#[test]
fn paged_analytics_external_generation_activates_rebuilds_and_restores() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup_parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup = backup_parent.path().join("paged-analytics-backup");
    let db = Database::open(test_config::bounded_database_fixture(directory.path())).unwrap();
    for (key, source, destination) in [
        ("paged-analytics-a-b", "entity:a", "entity:b"),
        ("paged-analytics-b-c", "entity:b", "entity:c"),
        ("paged-analytics-c-a", "entity:c", "entity:a"),
    ] {
        db.ingest("tenant-a", key, input(source, destination))
            .unwrap();
    }

    let built = db
        .build_index_generation(
            "system",
            "build-paged-analytics-2",
            &IndexBuildRequest {
                index_id: "claim-graph-analytics".into(),
                provider: "builtin.graph.analytics.paged".into(),
                config: paged_config(),
            },
        )
        .unwrap();
    assert_eq!(built.version, 2);
    let build_metrics = db.metrics().unwrap();
    assert_eq!(
        build_metrics.index_provider_external_profile_admissions_total,
        1
    );
    assert_eq!(
        build_metrics.index_provider_external_build_admissions_total,
        1
    );
    assert_eq!(build_metrics.index_external_build.successful_builds, 1);
    assert_eq!(build_metrics.index_external_build.source_records_total, 3);
    assert_eq!(build_metrics.index_external_build.output_records_total, 3);
    assert_eq!(build_metrics.index_external_build.final_files_total, 6);

    db.activate_index_generation(
        "system",
        "claim-graph-analytics",
        "activate-paged-analytics-2",
        &IndexActivationRequest {
            generation: 2,
            expected_active_generation: None,
        },
    )
    .unwrap();
    let mut insufficient_io = read("pagerank", Some(3));
    insufficient_io.maximum_io_bytes = 1;
    assert!(
        db.graph_analytics("tenant-a", &insufficient_io)
            .unwrap_err()
            .to_string()
            .contains("BUDGET_EXCEEDED")
    );
    let mut invalid_io = read("pagerank", Some(3));
    invalid_io.maximum_io_bytes = 0;
    assert!(matches!(
        db.graph_analytics("tenant-a", &invalid_io),
        Err(Error::InvalidInput(_))
    ));
    let initial = db
        .graph_analytics("tenant-a", &read("pagerank", Some(3)))
        .unwrap();
    assert_eq!(initial.rows.len(), 3);
    assert_eq!(initial.result_generation, Generation(2));
    let verification = db.verify().unwrap();
    let scrub = verification
        .index_scrubs
        .iter()
        .find(|scrub| scrub.provider.as_str() == "builtin.graph.analytics.paged")
        .unwrap();
    assert_eq!(scrub.integrity.checked_files, 6);
    assert_eq!(
        scrub.integrity.depth,
        cognivium_index_api::IndexIntegrityDepth::FullArtifact
    );
    assert!(scrub.integrity.checked_pages > 4);

    db.ingest(
        "tenant-a",
        "paged-analytics-c-d",
        input("entity:c", "entity:d"),
    )
    .unwrap();
    assert!(
        db.graph_analytics("tenant-a", &read("pagerank", None))
            .unwrap_err()
            .to_string()
            .contains("GRAPH_ANALYTICS_STALE")
    );
    let maintenance = db.run_index_maintenance("system").unwrap();
    assert!(maintenance.success);
    assert_eq!(
        maintenance.index_id.as_deref(),
        Some("claim-graph-analytics")
    );
    let rebuilt = db
        .graph_analytics("tenant-a", &read("pagerank", Some(6)))
        .unwrap();
    assert_eq!(rebuilt.rows.len(), 4);
    assert_eq!(rebuilt.result_generation, Generation(3));

    db.backup(&backup).unwrap();
    drop(db);
    let reopened = Database::open(test_config::bounded_database_fixture(directory.path())).unwrap();
    assert_eq!(
        reopened
            .graph_analytics("tenant-a", &read("pagerank", Some(6)))
            .unwrap()
            .rows
            .len(),
        4
    );
    drop(reopened);
    let restored = Database::open(test_config::bounded_database_fixture(&backup)).unwrap();
    assert_eq!(
        restored
            .graph_analytics("tenant-a", &read("wcc", Some(6)))
            .unwrap()
            .rows
            .len(),
        4
    );
}
