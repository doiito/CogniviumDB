use super::*;

#[test]
fn index_generation_build_activate_rollback_and_recovery_are_durable() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    assert!(
        db.build_index_generation(
            "tenant-a",
            "forbidden-build",
            &IndexBuildRequest {
                index_id: "resource-current".into(),
                provider: "builtin.scalar".into(),
                config: serde_json::json!({}),
            },
        )
        .is_err()
    );
    db.ingest("tenant-a", "generation-claim", input()).unwrap();
    db.upsert_resource(
        "tenant-a",
        "generation-resource",
        &ResourceWriteRequest {
            id: None,
            payload: ResourcePayload::Resource {
                iri: "urn:generation:test".into(),
                types: vec!["Test".into()],
                scope: "shared".into(),
            },
            attributes: BTreeMap::new(),
            expected_version: None,
        },
    )
    .unwrap();
    let generation_two = db
        .build_index_generation(
            "system",
            "build-generation-2",
            &IndexBuildRequest {
                index_id: "resource-current".into(),
                provider: "builtin.scalar".into(),
                config: serde_json::json!({"mode": "scalar"}),
            },
        )
        .unwrap();
    assert_eq!(generation_two.version, 2);
    assert!(
        db.build_index_generation(
            "system",
            "build-generation-2",
            &IndexBuildRequest {
                index_id: "resource-current".into(),
                provider: "builtin.scalar".into(),
                config: serde_json::json!({"mode": "scalar"}),
            },
        )
        .unwrap()
        .idempotent_replay
    );
    db.activate_index_generation(
        "system",
        "resource-current",
        "activate-generation-2",
        &IndexActivationRequest {
            generation: 2,
            expected_active_generation: Some(1),
        },
    )
    .unwrap();
    let generation_three = db
        .build_index_generation(
            "system",
            "build-generation-3",
            &IndexBuildRequest {
                index_id: "resource-current".into(),
                provider: "builtin.scalar".into(),
                config: serde_json::json!({"mode": "scalar-v2"}),
            },
        )
        .unwrap();
    assert_eq!(generation_three.version, 3);
    assert!(
        db.activate_index_generation(
            "system",
            "resource-current",
            "stale-activation",
            &IndexActivationRequest {
                generation: 3,
                expected_active_generation: Some(1),
            },
        )
        .is_err()
    );
    db.activate_index_generation(
        "system",
        "resource-current",
        "activate-generation-3",
        &IndexActivationRequest {
            generation: 3,
            expected_active_generation: Some(2),
        },
    )
    .unwrap();
    db.rollback_index_generation(
        "system",
        "resource-current",
        "rollback-generation-2",
        &IndexRollbackRequest {
            target_generation: 2,
            expected_active_generation: 3,
        },
    )
    .unwrap();
    let generations = db.index_generations("system", "resource-current").unwrap();
    assert_eq!(generations.len(), 2);
    assert_eq!(
        generations
            .iter()
            .find(|record| record.state == LifecycleState::Active)
            .unwrap()
            .descriptor
            .generation,
        Generation(2)
    );
    let result = db
        .search_resources(
            "tenant-a",
            &ResourceSearchRequest {
                filter: ResourceFilter::Exact {
                    field: "iri".into(),
                    value: "urn:generation:test".into(),
                },
                snapshot_seq: None,
                limit: 10,
            },
        )
        .unwrap();
    assert_eq!(result.len(), 1);
    db.build_index_generation(
        "system",
        "build-claim-generation-2",
        &IndexBuildRequest {
            index_id: "claim-current".into(),
            provider: "builtin.memory.hybrid".into(),
            config: serde_json::json!({}),
        },
    )
    .unwrap();
    db.activate_index_generation(
        "system",
        "claim-current",
        "activate-claim-generation-2",
        &IndexActivationRequest {
            generation: 2,
            expected_active_generation: Some(1),
        },
    )
    .unwrap();
    assert_eq!(
        db.retrieve(
            "tenant-a",
            &RetrievalRequest {
                max_index_work: RetrievalRequest::DEFAULT_MAX_INDEX_WORK,
                query: "knowledge graph".into(),
                query_vector: vec![1.0, 0.0],
                max_hops: 1,
                max_candidates: 10,
                max_evidence: 10,
                valid_time: Some(1),
                snapshot_seq: None,
                mode: RetrievalMode::Strict,
                ..RetrievalRequest::default()
            },
        )
        .unwrap()
        .facts
        .len(),
        1
    );
    drop(db);

    let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let generations = reopened
        .index_generations("system", "resource-current")
        .unwrap();
    assert_eq!(
        generations
            .iter()
            .find(|record| record.state == LifecycleState::Active)
            .unwrap()
            .descriptor
            .generation,
        Generation(2)
    );
    assert_eq!(
        reopened
            .search_resources(
                "tenant-a",
                &ResourceSearchRequest {
                    filter: ResourceFilter::Prefix {
                        field: "iri".into(),
                        prefix: "urn:generation".into(),
                    },
                    snapshot_seq: None,
                    limit: 10,
                },
            )
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        reopened
            .index_generations("system", "claim-current")
            .unwrap()
            .iter()
            .find(|record| record.state == LifecycleState::Active)
            .unwrap()
            .descriptor
            .generation,
        Generation(2)
    );
}

#[test]
fn persistent_bm25_and_ann_activate_catch_up_restart_and_backup_restore() {
    let directory = tempfile::tempdir().unwrap();
    let backup_parent = tempfile::tempdir().unwrap();
    let backup = backup_parent.path().join("backup");
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    db.ingest("tenant-a", "persistent-base", input()).unwrap();

    db.build_index_generation(
        "system",
        "build-bm25-2",
        &IndexBuildRequest {
            index_id: "claim-fulltext".into(),
            provider: "builtin.bm25".into(),
            config: serde_json::json!({}),
        },
    )
    .unwrap();
    db.activate_index_generation(
        "system",
        "claim-fulltext",
        "activate-bm25-2",
        &IndexActivationRequest {
            generation: 2,
            expected_active_generation: None,
        },
    )
    .unwrap();
    db.build_index_generation(
        "system",
        "build-ann-2",
        &IndexBuildRequest {
            index_id: "claim-vector".into(),
            provider: "builtin.ann".into(),
            config: serde_json::json!({"dimension": 2}),
        },
    )
    .unwrap();
    db.activate_index_generation(
        "system",
        "claim-vector",
        "activate-ann-2",
        &IndexActivationRequest {
            generation: 2,
            expected_active_generation: None,
        },
    )
    .unwrap();

    let mut delta = input();
    delta.subject = "entity:delta".into();
    delta.object = TypedValue::Resource("entity:target".into());
    delta.text = "增量索引 delta retrieval".into();
    delta.embedding = vec![0.0, 1.0];
    let delta_claim = db
        .ingest("tenant-a", "persistent-delta", delta)
        .unwrap()
        .claim_ids[0]
        .clone();
    let request = RetrievalRequest {
        max_index_work: RetrievalRequest::DEFAULT_MAX_INDEX_WORK,
        query: "delta retrieval".into(),
        query_vector: vec![0.0, 1.0],
        max_hops: 1,
        max_candidates: 10,
        max_evidence: 10,
        valid_time: Some(1),
        snapshot_seq: None,
        mode: RetrievalMode::Strict,
        ..RetrievalRequest::default()
    };
    let result = db.retrieve("tenant-a", &request).unwrap();
    assert!(result.facts.iter().any(|fact| fact.claim.id == delta_claim));
    assert_eq!(result.trace.text_index_generation, 2);
    assert_eq!(result.trace.vector_index_generation, 2);
    assert!(
        db.index_generations("system", "claim-fulltext")
            .unwrap()
            .iter()
            .any(|record| record.state == LifecycleState::Active && record.artifact.is_some())
    );
    assert!(
        db.index_generations("system", "claim-vector")
            .unwrap()
            .iter()
            .any(|record| record.state == LifecycleState::Active && record.artifact.is_some())
    );

    let backup_manifest = db.backup(&backup).unwrap();
    assert!(
        backup_manifest
            .files
            .keys()
            .any(|path| path.starts_with("index-artifacts/generations/"))
    );
    drop(db);

    let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let metrics = reopened.metrics().unwrap();
    assert_eq!(metrics.index_artifact_opens_total, 2);
    assert_eq!(metrics.index_artifact_fallbacks_total, 0);
    assert_eq!(metrics.claim_index_generation, 2);
    assert_eq!(metrics.claim_vector_index_generation, 2);
    assert!(
        reopened
            .retrieve("tenant-a", &request)
            .unwrap()
            .facts
            .iter()
            .any(|fact| fact.claim.id == delta_claim)
    );
    drop(reopened);

    let restored = Database::open(DatabaseConfig::new(&backup)).unwrap();
    let metrics = restored.metrics().unwrap();
    assert_eq!(metrics.index_artifact_opens_total, 2);
    assert_eq!(metrics.claim_index_generation, 2);
    assert_eq!(metrics.claim_vector_index_generation, 2);
    assert!(
        restored
            .retrieve("tenant-a", &request)
            .unwrap()
            .facts
            .iter()
            .any(|fact| fact.claim.id == delta_claim)
    );
}

#[test]
fn corrupt_active_artifact_is_quarantined_and_exact_fallback_remains_correct() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    db.ingest("tenant-a", "corrupt-artifact-claim", input())
        .unwrap();
    db.build_index_generation(
        "system",
        "corrupt-build-bm25-2",
        &IndexBuildRequest {
            index_id: "claim-fulltext".into(),
            provider: "builtin.bm25".into(),
            config: serde_json::json!({}),
        },
    )
    .unwrap();
    db.activate_index_generation(
        "system",
        "claim-fulltext",
        "corrupt-activate-bm25-2",
        &IndexActivationRequest {
            generation: 2,
            expected_active_generation: None,
        },
    )
    .unwrap();
    drop(db);

    let mut healthy_replica_config = DatabaseConfig::new(directory.path());
    healthy_replica_config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    let healthy_replica = Database::open(healthy_replica_config).unwrap();
    assert_eq!(healthy_replica.verify().unwrap().commit_seq, 3);
    drop(healthy_replica);

    let artifact_root = directory.path().join("index-artifacts");
    let document_file = regular_files_below(&artifact_root.join("generations"))
        .unwrap()
        .into_iter()
        .find(|path| {
            path.file_name()
                .is_some_and(|name| name == "bm25.documents.bin")
        })
        .unwrap();
    let missing_hold = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let held_document = missing_hold.path().join("bm25.documents.bin");
    fs::rename(&document_file, &held_document).unwrap();
    let mut replica_config = DatabaseConfig::new(directory.path());
    replica_config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    assert!(Database::open(replica_config).is_err());
    assert!(!document_file.exists());
    fs::rename(held_document, &document_file).unwrap();
    fs::write(&document_file, b"tampered").unwrap();

    let mut replica_config = DatabaseConfig::new(directory.path());
    replica_config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    assert!(Database::open(replica_config).is_err());
    assert_eq!(fs::read(&document_file).unwrap(), b"tampered");
    assert_eq!(
        fs::read_dir(artifact_root.join("quarantine"))
            .unwrap()
            .count(),
        0
    );

    let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let metrics = reopened.metrics().unwrap();
    assert_eq!(metrics.index_artifact_fallbacks_total, 1);
    assert_eq!(metrics.index_artifact_quarantines_total, 1);
    assert_eq!(metrics.claim_index_generation, 1);
    let result = reopened
        .retrieve(
            "tenant-a",
            &RetrievalRequest {
                max_index_work: RetrievalRequest::DEFAULT_MAX_INDEX_WORK,
                query: "knowledge graph".into(),
                query_vector: Vec::new(),
                max_hops: 1,
                max_candidates: 10,
                max_evidence: 10,
                valid_time: Some(1),
                snapshot_seq: None,
                mode: RetrievalMode::Strict,
                ..RetrievalRequest::default()
            },
        )
        .unwrap();
    assert_eq!(result.facts.len(), 1);
    assert!(
        regular_files_below(&artifact_root.join("quarantine"))
            .unwrap()
            .iter()
            .any(|path| path.file_name().is_some_and(|name| name == "MANIFEST.json"))
    );
}

#[test]
fn persistent_index_reader_pins_survive_switch_and_rollback() {
    use std::sync::Barrier;

    let directory = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(DatabaseConfig::new(directory.path())).unwrap());
    db.ingest("tenant-a", "concurrent-index-claim", input())
        .unwrap();
    db.build_index_generation(
        "system",
        "concurrent-build-bm25-2",
        &IndexBuildRequest {
            index_id: "claim-fulltext".into(),
            provider: "builtin.bm25".into(),
            config: serde_json::json!({}),
        },
    )
    .unwrap();

    let barrier = Arc::new(Barrier::new(9));
    let seen_generations = Arc::new(Mutex::new(Vec::new()));
    let mut readers = Vec::new();
    for _ in 0..8 {
        let db = db.clone();
        let barrier = barrier.clone();
        let seen_generations = seen_generations.clone();
        readers.push(std::thread::spawn(move || {
            barrier.wait();
            for _ in 0..50 {
                let result = db
                    .retrieve(
                        "tenant-a",
                        &RetrievalRequest {
                            max_index_work: RetrievalRequest::DEFAULT_MAX_INDEX_WORK,
                            query: "knowledge graph".into(),
                            query_vector: Vec::new(),
                            max_hops: 1,
                            max_candidates: 10,
                            max_evidence: 10,
                            valid_time: Some(1),
                            snapshot_seq: None,
                            mode: RetrievalMode::Strict,
                            ..RetrievalRequest::default()
                        },
                    )
                    .unwrap();
                assert_eq!(result.facts.len(), 1);
                seen_generations
                    .lock()
                    .unwrap()
                    .push(result.trace.text_index_generation);
            }
        }));
    }
    barrier.wait();
    db.activate_index_generation(
        "system",
        "claim-fulltext",
        "concurrent-activate-bm25-2",
        &IndexActivationRequest {
            generation: 2,
            expected_active_generation: None,
        },
    )
    .unwrap();
    for reader in readers {
        reader.join().unwrap();
    }
    assert!(
        seen_generations
            .lock()
            .unwrap()
            .iter()
            .all(|generation| matches!(generation, 1 | 2))
    );
    assert_eq!(db.metrics().unwrap().claim_index_generation, 2);

    db.build_index_generation(
        "system",
        "concurrent-build-bm25-3",
        &IndexBuildRequest {
            index_id: "claim-fulltext".into(),
            provider: "builtin.bm25".into(),
            config: serde_json::json!({"k1": 1.5}),
        },
    )
    .unwrap();
    db.activate_index_generation(
        "system",
        "claim-fulltext",
        "concurrent-activate-bm25-3",
        &IndexActivationRequest {
            generation: 3,
            expected_active_generation: Some(2),
        },
    )
    .unwrap();
    db.rollback_index_generation(
        "system",
        "claim-fulltext",
        "concurrent-rollback-bm25-2",
        &IndexRollbackRequest {
            target_generation: 2,
            expected_active_generation: 3,
        },
    )
    .unwrap();
    assert_eq!(db.metrics().unwrap().claim_index_generation, 2);
    drop(db);

    let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    assert_eq!(reopened.metrics().unwrap().claim_index_generation, 2);
    assert_eq!(
        reopened
            .index_generations("system", "claim-fulltext")
            .unwrap()
            .iter()
            .find(|record| record.state == LifecycleState::Active)
            .unwrap()
            .descriptor
            .generation,
        Generation(2)
    );
}

#[test]
fn artifact_reclamation_respects_reader_lease_and_is_durable() {
    let directory = tempfile::tempdir().unwrap();
    let backup_parent = tempfile::tempdir().unwrap();
    let backup = backup_parent.path().join("backup");
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    db.ingest("tenant-a", "reclaim-index-claim", input())
        .unwrap();
    for generation in 2..=3 {
        db.build_index_generation(
            "system",
            &format!("reclaim-build-bm25-{generation}"),
            &IndexBuildRequest {
                index_id: "claim-fulltext".into(),
                provider: "builtin.bm25".into(),
                config: serde_json::json!({"k1": 1.0 + generation as f32 / 10.0}),
            },
        )
        .unwrap();
        db.activate_index_generation(
            "system",
            "claim-fulltext",
            &format!("reclaim-activate-bm25-{generation}"),
            &IndexActivationRequest {
                generation,
                expected_active_generation: (generation > 2).then_some(generation - 1),
            },
        )
        .unwrap();
    }
    let id = IndexId::parse("claim-fulltext").unwrap();
    let lease = db
        .retained_indexes
        .lock()
        .unwrap()
        .get(&(id.clone(), Generation(2)))
        .unwrap()
        .clone();
    let policy = IndexReclaimRequest {
        retain_retired_generations: 0,
        minimum_retired_commits: 0,
        max_reclaims: 16,
        quarantine_grace_seconds: 3_600,
    };
    let leased = db
        .reclaim_index_generations(
            "system",
            "claim-fulltext",
            "reclaim-leased-generation",
            &policy,
        )
        .unwrap();
    assert!(leased.reclaimed_generations.is_empty());
    assert_eq!(leased.leased_generations, vec![2]);
    assert_eq!(
        db.index_generations("system", "claim-fulltext")
            .unwrap()
            .into_iter()
            .find(|record| record.descriptor.generation == Generation(2))
            .unwrap()
            .state,
        LifecycleState::Retired
    );

    drop(lease);
    let reclaimed = db
        .reclaim_index_generations(
            "system",
            "claim-fulltext",
            "reclaim-released-generation",
            &policy,
        )
        .unwrap();
    assert_eq!(reclaimed.reclaimed_generations, vec![2]);
    assert!(reclaimed.leased_generations.is_empty());
    assert_eq!(reclaimed.physical_pending, 0);
    assert!(reclaimed.quarantined_bytes > 0);
    assert!(
        db.reclaim_index_generations(
            "system",
            "claim-fulltext",
            "reclaim-released-generation",
            &policy,
        )
        .unwrap()
        .transaction
        .idempotent_replay
    );
    assert!(
        db.rollback_index_generation(
            "system",
            "claim-fulltext",
            "rollback-reclaimed-generation",
            &IndexRollbackRequest {
                target_generation: 2,
                expected_active_generation: 3,
            },
        )
        .is_err()
    );
    let metrics = db.metrics().unwrap();
    assert_eq!(metrics.index_generations_reclaimed_total, 1);
    assert_eq!(metrics.index_reclaim_lease_skips_total, 1);
    assert_eq!(metrics.index_artifact_physical_pending_total, 0);
    assert!(
        regular_files_below(&directory.path().join("index-artifacts/quarantine"))
            .unwrap()
            .iter()
            .any(|path| path.file_name().is_some_and(|name| name == "MANIFEST.json"))
    );
    db.backup(&backup).unwrap();
    let artifact_root = directory.path().join("index-artifacts");
    let quarantined_generation = fs::read_dir(artifact_root.join("quarantine"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let recovered_orphan = artifact_root.join("generations").join(format!(
        "i-{}-g-{:020}",
        Digest::blake3(b"claim-fulltext").value,
        2
    ));
    fs::rename(quarantined_generation, &recovered_orphan).unwrap();
    drop(db);

    let mut replica_config = DatabaseConfig::new(directory.path());
    replica_config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    assert!(Database::open(replica_config).is_err());
    assert!(recovered_orphan.exists());

    let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    assert!(!recovered_orphan.exists());
    assert_eq!(
        reopened.metrics().unwrap().index_artifact_quarantines_total,
        1
    );
    let records = reopened
        .index_generations("system", "claim-fulltext")
        .unwrap();
    assert_eq!(
        records
            .iter()
            .find(|record| record.descriptor.generation == Generation(2))
            .unwrap()
            .state,
        LifecycleState::Reclaimed
    );
    assert_eq!(reopened.metrics().unwrap().claim_index_generation, 3);
    drop(reopened);

    let restored = Database::open(DatabaseConfig::new(&backup)).unwrap();
    assert_eq!(restored.metrics().unwrap().claim_index_generation, 3);
    assert_eq!(
        restored
            .index_generations("system", "claim-fulltext")
            .unwrap()
            .iter()
            .find(|record| record.descriptor.generation == Generation(2))
            .unwrap()
            .state,
        LifecycleState::Reclaimed
    );
}

#[test]
fn delta_limit_degrades_to_exact_and_maintenance_rebuilds() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    db.ingest("tenant-a", "self-heal-base", input()).unwrap();
    db.build_index_generation(
        "system",
        "self-heal-build-bm25-2",
        &IndexBuildRequest {
            index_id: "claim-fulltext".into(),
            provider: "builtin.bm25".into(),
            config: serde_json::json!({"max_overlay_documents": 1}),
        },
    )
    .unwrap();
    db.activate_index_generation(
        "system",
        "claim-fulltext",
        "self-heal-activate-bm25-2",
        &IndexActivationRequest {
            generation: 2,
            expected_active_generation: None,
        },
    )
    .unwrap();
    for number in 1..=2 {
        let mut delta = input();
        delta.subject = format!("entity:self-heal-{number}");
        delta.object = TypedValue::Resource(format!("entity:target-{number}"));
        delta.text = format!("self healing delta {number}");
        db.ingest("tenant-a", &format!("self-heal-delta-{number}"), delta)
            .unwrap();
    }
    assert!(db.is_ready());
    let degraded = db
        .retrieve(
            "tenant-a",
            &RetrievalRequest {
                max_index_work: RetrievalRequest::DEFAULT_MAX_INDEX_WORK,
                query: "self healing delta 2".into(),
                query_vector: Vec::new(),
                max_hops: 1,
                max_candidates: 10,
                max_evidence: 10,
                valid_time: Some(1),
                snapshot_seq: None,
                mode: RetrievalMode::Strict,
                ..RetrievalRequest::default()
            },
        )
        .unwrap();
    assert!(
        degraded
            .facts
            .iter()
            .any(|fact| fact.claim.subject == "entity:self-heal-2")
    );
    assert_eq!(degraded.trace.text_index_generation, 1);
    assert_eq!(
        degraded.trace.index_degradation_reason.as_deref(),
        Some("INDEX_DELTA_LIMIT")
    );
    let health = db.index_health("system").unwrap();
    let text_health = health
        .iter()
        .find(|record| record.index_id == "claim-fulltext")
        .unwrap();
    assert_eq!(text_health.status, IndexHealthStatus::RebuildPending);
    assert_eq!(text_health.runtime_generation, 1);
    assert_eq!(text_health.catalog_generation, Some(2));
    let vector_health = health
        .iter()
        .find(|record| record.index_id == "claim-vector")
        .unwrap();
    assert_eq!(vector_health.status, IndexHealthStatus::Healthy);
    assert_eq!(
        vector_health.runtime_watermark,
        db.metrics().unwrap().commit_seq
    );

    let maintenance = db.run_index_maintenance("system").unwrap();
    assert!(maintenance.attempted);
    assert!(maintenance.success);
    assert_eq!(maintenance.previous_generation, Some(2));
    assert_eq!(maintenance.current_generation, Some(3));
    let healed = db
        .retrieve(
            "tenant-a",
            &RetrievalRequest {
                max_index_work: RetrievalRequest::DEFAULT_MAX_INDEX_WORK,
                query: "self healing delta 2".into(),
                query_vector: Vec::new(),
                max_hops: 1,
                max_candidates: 10,
                max_evidence: 10,
                valid_time: Some(1),
                snapshot_seq: None,
                mode: RetrievalMode::Strict,
                ..RetrievalRequest::default()
            },
        )
        .unwrap();
    assert_eq!(healed.trace.text_index_generation, 3);
    assert_eq!(healed.trace.index_degradation_reason, None);
    let metrics = db.metrics().unwrap();
    assert_eq!(metrics.index_sync_failures_total, 1);
    assert_eq!(metrics.index_exact_fallbacks_total, 1);
    assert_eq!(metrics.index_rebuild_attempts_total, 1);
    assert_eq!(metrics.index_rebuild_successes_total, 1);
    assert_eq!(metrics.index_rebuild_pending, 0);
    drop(db);

    let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    assert_eq!(reopened.metrics().unwrap().claim_index_generation, 3);
    assert!(
        reopened
            .index_health("system")
            .unwrap()
            .iter()
            .all(|record| {
                record.index_id != "claim-fulltext" || record.status == IndexHealthStatus::Healthy
            })
    );
}

#[test]
fn restart_catch_up_limit_preserves_catalog_bound_artifact_and_backup() {
    let directory = tempfile::tempdir().unwrap();
    let backup_parent = tempfile::tempdir().unwrap();
    let backup = backup_parent.path().join("backup");
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    db.ingest("tenant-a", "restart-limit-base", input())
        .unwrap();
    db.build_index_generation(
        "system",
        "restart-limit-build-2",
        &IndexBuildRequest {
            index_id: "claim-fulltext".into(),
            provider: "builtin.bm25".into(),
            config: serde_json::json!({"max_overlay_documents": 1}),
        },
    )
    .unwrap();
    db.activate_index_generation(
        "system",
        "claim-fulltext",
        "restart-limit-activate-2",
        &IndexActivationRequest {
            generation: 2,
            expected_active_generation: None,
        },
    )
    .unwrap();

    for number in 1..=2 {
        let mut delta = input();
        delta.subject = format!("entity:restart-before-{number}");
        delta.object = TypedValue::Resource(format!("entity:target-before-{number}"));
        delta.text = format!("restart catch up before rebuild {number}");
        db.ingest("tenant-a", &format!("restart-limit-before-{number}"), delta)
            .unwrap();
    }
    let maintenance = db.run_index_maintenance("system").unwrap();
    assert!(maintenance.success);
    assert_eq!(maintenance.current_generation, Some(3));

    for number in 1..=2 {
        let mut delta = input();
        delta.subject = format!("entity:restart-after-{number}");
        delta.object = TypedValue::Resource(format!("entity:target-after-{number}"));
        delta.text = format!("restart catch up after rebuild {number}");
        db.ingest("tenant-a", &format!("restart-limit-after-{number}"), delta)
            .unwrap();
    }
    assert_eq!(
        db.index_health("system")
            .unwrap()
            .into_iter()
            .find(|record| record.index_id == "claim-fulltext")
            .unwrap()
            .reason_code
            .as_deref(),
        Some("INDEX_DELTA_LIMIT")
    );
    drop(db);

    let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let health = reopened
        .index_health("system")
        .unwrap()
        .into_iter()
        .find(|record| record.index_id == "claim-fulltext")
        .unwrap();
    assert_eq!(health.status, IndexHealthStatus::RebuildPending);
    assert_eq!(health.catalog_generation, Some(3));
    assert_eq!(health.runtime_generation, 1);
    assert_eq!(health.reason_code.as_deref(), Some("INDEX_DELTA_LIMIT"));
    assert_eq!(
        reopened.metrics().unwrap().index_artifact_quarantines_total,
        0
    );
    let manifest = reopened.backup(&backup).unwrap();
    assert!(manifest.files.keys().any(|path| {
        path.starts_with("index-artifacts/generations/")
            && path.contains("-g-00000000000000000003/")
    }));
    drop(reopened);

    let restored = Database::open(DatabaseConfig::new(&backup)).unwrap();
    let restored_health = restored
        .index_health("system")
        .unwrap()
        .into_iter()
        .find(|record| record.index_id == "claim-fulltext")
        .unwrap();
    assert_eq!(restored_health.catalog_generation, Some(3));
    assert_eq!(
        restored_health.reason_code.as_deref(),
        Some("INDEX_DELTA_LIMIT")
    );
    assert!(
        restored
            .retrieve(
                "tenant-a",
                &RetrievalRequest {
                    max_index_work: RetrievalRequest::DEFAULT_MAX_INDEX_WORK,
                    query: "restart catch up after rebuild 2".into(),
                    query_vector: Vec::new(),
                    max_hops: 1,
                    max_candidates: 10,
                    max_evidence: 10,
                    valid_time: Some(1),
                    snapshot_seq: None,
                    mode: RetrievalMode::Strict,
                    ..RetrievalRequest::default()
                },
            )
            .unwrap()
            .facts
            .iter()
            .any(|fact| fact.claim.subject == "entity:restart-after-2")
    );
}
