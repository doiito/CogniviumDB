use super::*;

fn memory(
    id: &str,
    kind: MemoryKind,
    agent: &str,
    text: &str,
    event_time: Option<i64>,
    expected_version: Option<u64>,
) -> MemoryWriteRequest {
    MemoryWriteRequest {
        id: Some(id.into()),
        kind,
        agent_id: agent.into(),
        content: serde_json::json!({"text": text}),
        text: text.into(),
        source_digest: (kind != MemoryKind::Working).then(|| "sha256:12345678".into()),
        provenance_ids: Vec::new(),
        event_time,
        expires_at: (kind == MemoryKind::Working).then(|| now_millis() + 60_000),
        expected_version,
    }
}

#[test]
fn memory_search_is_historical_tenant_ttl_text_time_and_order_exact() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let first = db
        .upsert_memory(
            "tenant-a",
            "memory-first",
            &memory(
                "memory-a",
                MemoryKind::Episodic,
                "agent-a",
                "服务器 inspection started",
                Some(100),
                None,
            ),
        )
        .unwrap();
    let second = db
        .upsert_memory(
            "tenant-a",
            "memory-second",
            &memory(
                "memory-a",
                MemoryKind::Episodic,
                "agent-a",
                "服务器 inspection completed",
                Some(200),
                Some(1),
            ),
        )
        .unwrap();
    db.upsert_memory(
        "tenant-a",
        "memory-reflection",
        &memory(
            "memory-b",
            MemoryKind::Reflective,
            "agent-b",
            "inspection lesson",
            Some(150),
            None,
        ),
    )
    .unwrap();
    db.upsert_memory(
        "tenant-b",
        "memory-other-tenant",
        &memory(
            "memory-c",
            MemoryKind::Episodic,
            "agent-a",
            "服务器 inspection completed",
            Some(250),
            None,
        ),
    )
    .unwrap();

    let historical = db
        .search_memories(
            "tenant-a",
            &MemorySearchRequest {
                snapshot_seq: Some(first.commit_seq),
                effective_at: Some(now_millis()),
                trace: true,
                ..MemorySearchRequest::default()
            },
        )
        .unwrap();
    assert_eq!(historical.records.len(), 1);
    assert_eq!(historical.records[0].version, 1);
    assert_eq!(historical.records[0].event_time, Some(100));
    assert_eq!(
        historical.trace.unwrap().access_operator,
        "authority_version_scan"
    );

    let current = db
        .search_memories(
            "tenant-a",
            &MemorySearchRequest {
                agent_id: Some("agent-a".into()),
                kinds: vec![MemoryKind::Episodic],
                text: Some("服务器 completed".into()),
                event_from: Some(200),
                event_to: Some(201),
                snapshot_seq: Some(second.commit_seq + 1),
                effective_at: Some(now_millis()),
                ..MemorySearchRequest::default()
            },
        )
        .unwrap();
    assert_eq!(current.records.len(), 1);
    assert_eq!(current.records[0].id, "memory-a");
    assert_eq!(current.records[0].version, 2);

    let any = db
        .search_memories(
            "tenant-a",
            &MemorySearchRequest {
                text: Some("missing lesson".into()),
                text_mode: MemoryTextMode::Any,
                effective_at: Some(now_millis()),
                ..MemorySearchRequest::default()
            },
        )
        .unwrap();
    assert_eq!(any.records.len(), 1);
    assert_eq!(any.records[0].id, "memory-b");

    db.delete_memory(
        "tenant-a",
        "memory-a",
        "memory-delete",
        &DeleteRequest {
            expected_version: 2,
            reason: "test deletion".into(),
        },
    )
    .unwrap();
    assert!(
        db.search_memories("tenant-a", &MemorySearchRequest::default())
            .unwrap()
            .records
            .iter()
            .all(|record| record.id != "memory-a")
    );
    assert_eq!(
        db.search_memories(
            "tenant-a",
            &MemorySearchRequest {
                snapshot_seq: Some(second.commit_seq),
                effective_at: Some(now_millis()),
                ..MemorySearchRequest::default()
            },
        )
        .unwrap()
        .records
        .iter()
        .filter(|record| record.id == "memory-a")
        .count(),
        1
    );

    drop(db);
    let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let recovered_history = reopened
        .search_memories(
            "tenant-a",
            &MemorySearchRequest {
                snapshot_seq: Some(second.commit_seq),
                effective_at: Some(now_millis()),
                ..MemorySearchRequest::default()
            },
        )
        .unwrap();
    assert_eq!(recovered_history.records.len(), 1);
    assert_eq!(recovered_history.records[0].id, "memory-a");
    assert_eq!(recovered_history.records[0].event_time, Some(200));
    assert!(
        reopened
            .search_memories("tenant-a", &MemorySearchRequest::default())
            .unwrap()
            .records
            .iter()
            .all(|record| record.id != "memory-a")
    );
}

#[test]
fn memory_search_validation_and_candidate_budget_fail_closed() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    db.upsert_memory(
        "tenant-a",
        "memory-one",
        &memory(
            "memory-a",
            MemoryKind::Procedural,
            "agent-a",
            "step one",
            Some(1),
            None,
        ),
    )
    .unwrap();
    db.upsert_memory(
        "tenant-a",
        "memory-two",
        &memory(
            "memory-b",
            MemoryKind::Procedural,
            "agent-a",
            "step two",
            Some(2),
            None,
        ),
    )
    .unwrap();

    assert!(matches!(
        db.search_memories(
            "tenant-a",
            &MemorySearchRequest {
                max_candidates: 1,
                ..MemorySearchRequest::default()
            }
        ),
        Err(Error::Backpressure { code, .. }) if code == "MEMORY_CANDIDATE_BUDGET"
    ));
    for request in [
        MemorySearchRequest {
            event_from: Some(2),
            event_to: Some(2),
            ..MemorySearchRequest::default()
        },
        MemorySearchRequest {
            text: Some("   ".into()),
            ..MemorySearchRequest::default()
        },
        MemorySearchRequest {
            snapshot_seq: Some(u64::MAX),
            ..MemorySearchRequest::default()
        },
    ] {
        assert!(db.search_memories("tenant-a", &request).is_err());
    }
}

#[test]
fn memory_indexes_track_commits_and_persistent_fulltext_generation_reopens() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup_parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup = backup_parent.path().join("memory-index-backup");
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    db.upsert_memory(
        "tenant-a",
        "indexed-memory-a",
        &memory(
            "memory-a",
            MemoryKind::Episodic,
            "agent-a",
            "database inspection completed",
            Some(200),
            None,
        ),
    )
    .unwrap();
    db.upsert_memory(
        "tenant-a",
        "indexed-memory-b",
        &memory(
            "memory-b",
            MemoryKind::Reflective,
            "agent-b",
            "inspection lesson retained",
            Some(100),
            None,
        ),
    )
    .unwrap();

    let indexed = db
        .search_memories(
            "tenant-a",
            &MemorySearchRequest {
                agent_id: Some("agent-a".into()),
                kinds: vec![MemoryKind::Episodic],
                text: Some("DATABASE completed".into()),
                event_from: Some(200),
                event_to: Some(201),
                trace: true,
                ..MemorySearchRequest::default()
            },
        )
        .unwrap();
    assert_eq!(indexed.records.len(), 1);
    let trace = indexed.trace.unwrap();
    assert_eq!(trace.access_operator, "memory_index_intersection");
    assert_eq!(trace.fulltext_candidates, Some(1));
    assert_eq!(trace.attribute_candidates, Some(1));
    assert_eq!(trace.temporal_candidates, Some(1));
    assert_eq!(trace.intersection_candidates, Some(1));
    assert_eq!(trace.authority_examined, 1);

    let generation_two = db
        .build_index_generation(
            "system",
            "memory-fulltext-build-2",
            &IndexBuildRequest {
                index_id: "memory-fulltext".into(),
                provider: "builtin.bm25".into(),
                config: serde_json::json!({}),
            },
        )
        .unwrap();
    assert_eq!(generation_two.version, 2);
    db.activate_index_generation(
        "system",
        "memory-fulltext",
        "memory-fulltext-activate-2",
        &IndexActivationRequest {
            generation: 2,
            expected_active_generation: None,
        },
    )
    .unwrap();

    let generation_three = db
        .build_index_generation(
            "system",
            "memory-fulltext-build-3",
            &IndexBuildRequest {
                index_id: "memory-fulltext".into(),
                provider: "builtin.bm25".into(),
                config: serde_json::json!({}),
            },
        )
        .unwrap();
    assert_eq!(generation_three.version, 3);
    db.activate_index_generation(
        "system",
        "memory-fulltext",
        "memory-fulltext-activate-3",
        &IndexActivationRequest {
            generation: 3,
            expected_active_generation: Some(2),
        },
    )
    .unwrap();
    db.rollback_index_generation(
        "system",
        "memory-fulltext",
        "memory-fulltext-rollback-2",
        &IndexRollbackRequest {
            target_generation: 2,
            expected_active_generation: 3,
        },
    )
    .unwrap();
    let temporal_generation = db
        .build_index_generation(
            "system",
            "memory-temporal-build-2",
            &IndexBuildRequest {
                index_id: "memory-temporal".into(),
                provider: "builtin.scalar".into(),
                config: serde_json::json!({}),
            },
        )
        .unwrap();
    assert_eq!(temporal_generation.version, 2);
    db.activate_index_generation(
        "system",
        "memory-temporal",
        "memory-temporal-activate-2",
        &IndexActivationRequest {
            generation: 2,
            expected_active_generation: None,
        },
    )
    .unwrap();

    let head = db.state.read().unwrap().commit_seq;
    assert_eq!(
        db.memory_fulltext_index
            .read()
            .unwrap()
            .watermark()
            .delta_seq,
        CommitSeq(head)
    );
    assert_eq!(
        db.memory_temporal_index
            .read()
            .unwrap()
            .watermark()
            .delta_seq,
        CommitSeq(head)
    );
    db.backup(&backup).unwrap();
    drop(db);

    let mut replica_config = DatabaseConfig::new(directory.path());
    replica_config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    let replica = Database::open(replica_config).unwrap();
    assert_eq!(replica.verify().unwrap().commit_seq, head);
    assert_eq!(
        replica.metrics().unwrap().memory_fulltext_index_generation,
        2
    );
    drop(replica);

    let restored = Database::open(DatabaseConfig::new(&backup)).unwrap();
    let restored_metrics = restored.metrics().unwrap();
    assert_eq!(restored_metrics.memory_fulltext_index_generation, 2);
    assert_eq!(restored_metrics.memory_temporal_index_generation, 2);
    assert_eq!(restored_metrics.index_artifact_opens_total, 1);
    drop(restored);

    let managed_parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let mut managed_config = DatabaseConfig::new(managed_parent.path().join("managed-memory"));
    managed_config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    Database::initialize_managed_replica(
        managed_config.clone(),
        ManagedReplicaSeedRequest {
            backup_directory: backup,
            lineage_id: cognivium_replication_api::LineageId::parse("memory-backup-lineage")
                .unwrap(),
            source_id: cognivium_replication_api::SourceId::parse("memory-backup-source").unwrap(),
            term: 1,
        },
    )
    .unwrap();
    let managed = Database::open_managed_replica(managed_config).unwrap();
    assert_eq!(
        managed.metrics().unwrap().memory_fulltext_index_generation,
        2
    );
    assert_eq!(managed.metrics().unwrap().index_artifact_opens_total, 1);
    drop(managed);

    let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let result = reopened
        .search_memories(
            "tenant-a",
            &MemorySearchRequest {
                text: Some("inspection completed".into()),
                trace: true,
                ..MemorySearchRequest::default()
            },
        )
        .unwrap();
    assert_eq!(result.records.len(), 1);
    assert_eq!(result.records[0].id, "memory-a");
    let trace = result.trace.unwrap();
    assert_eq!(trace.access_operator, "memory_index_intersection");
    assert_eq!(trace.fulltext_generation, Some(2));
    assert_eq!(trace.fulltext_watermark, Some(head));
    assert_eq!(trace.temporal_generation, Some(2));
    assert_eq!(trace.temporal_watermark, Some(head));
    assert_eq!(trace.authority_examined, 1);
    let health = reopened.index_health("system").unwrap();
    assert!(health.iter().any(|record| {
        record.index_id == "memory-fulltext"
            && record.status == IndexHealthStatus::Healthy
            && record.runtime_generation == 2
    }));
    assert!(health.iter().any(|record| {
        record.index_id == "memory-temporal"
            && record.status == IndexHealthStatus::Healthy
            && record.runtime_generation == 2
    }));
    let active = reopened
        .index_generations("system", "memory-fulltext")
        .unwrap()
        .into_iter()
        .find(|record| record.state == LifecycleState::Active)
        .unwrap();
    let binding = active.artifact.unwrap();
    let key = ArtifactKey {
        index_id: active.descriptor.id,
        generation: active.descriptor.generation,
    };
    let artifact_file = reopened
        .artifact_store
        .export_view(&key, &binding.manifest_digest)
        .unwrap()
        .files
        .values()
        .next()
        .unwrap()
        .0
        .clone();
    drop(reopened);
    std::fs::write(&artifact_file, b"tampered").unwrap();
    let mut damaged_replica_config = DatabaseConfig::new(directory.path());
    damaged_replica_config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    assert!(Database::open(damaged_replica_config).is_err());
    assert_eq!(std::fs::read(artifact_file).unwrap(), b"tampered");
}

#[test]
fn memory_index_contract_or_truncation_falls_back_from_authority_start() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    db.upsert_memory(
        "tenant-a",
        "fallback-memory",
        &memory(
            "memory-a",
            MemoryKind::Procedural,
            "agent-a",
            "safe fallback token",
            Some(10),
            None,
        ),
    )
    .unwrap();

    let truncated = db
        .search_memories(
            "tenant-a",
            &MemorySearchRequest {
                text: Some("fallback".into()),
                max_candidates: 1,
                trace: true,
                ..MemorySearchRequest::default()
            },
        )
        .unwrap();
    assert_eq!(truncated.records.len(), 1);
    let trace = truncated.trace.unwrap();
    assert_eq!(trace.access_operator, "authority_version_scan");
    assert_eq!(
        trace.fallback_reason.as_deref(),
        Some("MEMORY_INDEX_POSSIBLY_TRUNCATED")
    );
    assert_eq!(trace.authority_examined, 1);

    let wrong_domain = db.resource_index.read().unwrap().clone();
    *db.memory_fulltext_index.write().unwrap() = wrong_domain;
    let contracted = db
        .search_memories(
            "tenant-a",
            &MemorySearchRequest {
                text: Some("fallback".into()),
                trace: true,
                ..MemorySearchRequest::default()
            },
        )
        .unwrap();
    assert_eq!(contracted.records.len(), 1);
    let trace = contracted.trace.unwrap();
    assert_eq!(trace.access_operator, "authority_version_scan");
    assert_eq!(
        trace.fallback_reason.as_deref(),
        Some("MEMORY_INDEX_CONTRACT_MISMATCH")
    );
}
