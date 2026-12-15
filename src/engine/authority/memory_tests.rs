use super::*;

fn memory(id: &str, expected_version: Option<u64>, text: &str) -> MemoryWriteRequest {
    MemoryWriteRequest {
        id: Some(id.into()),
        kind: MemoryKind::Episodic,
        agent_id: "agent-authority".into(),
        content: serde_json::json!({"text": text}),
        text: text.into(),
        source_digest: Some("sha256:authority-memory".into()),
        provenance_ids: Vec::new(),
        event_time: Some(100),
        expires_at: None,
        expected_version,
    }
}

fn expiring_memory(id: &str, expires_at: TimestampMillis) -> MemoryWriteRequest {
    MemoryWriteRequest {
        kind: MemoryKind::Working,
        event_time: Some(expires_at - 1),
        expires_at: Some(expires_at),
        ..memory(id, None, "expiring authority value")
    }
}

fn epoch2_only_fixture(path: &Path, records: &[DurableRecord]) {
    drop(Database::open(test_config::bounded_database_fixture(path)).unwrap());
    let (mut wal, existing) = Wal::open(path).unwrap();
    assert!(existing.is_empty());
    let storage = LocalStorage::open(path).unwrap();
    let projection_memory = cognivium_common::SharedMemoryBudget::new(64 * 1024 * 1024);
    let mut source = ProjectionSourceDigest::empty();
    for record in records {
        let seq = record.commit_seq();
        wal.append(record).unwrap();
        source.append_record(record).unwrap();
        let authority = AuthorityRepository::capture_authority(&storage, seq - 1, seq - 1).unwrap();
        let mut mutations = vec![put(
            ResourceId::parse(format!("system:wal-record:{seq}")).unwrap(),
            "cognivium.durable_record",
            serde_json::to_vec(record).unwrap(),
        )];
        let review = append_projection(
            record,
            authority.as_ref(),
            &mut mutations,
            Some(source.digest()),
            None,
            Some(&projection_memory),
            None,
        )
        .unwrap();
        let _review_owner = review.map(|review| review.finish(&mut mutations).unwrap());
        mutations.retain(|mutation| mutation.resource_id != coverage_v3_key(seq));
        let prepared = storage.prepare(&MutationBatch { mutations }).unwrap();
        storage
            .publish(
                prepared,
                CommitReceipt {
                    commit_seq: CommitSeq(seq),
                    durable_lsn: seq,
                },
            )
            .unwrap();
    }
    storage.checkpoint(CommitSeq(records.len() as u64)).unwrap();
    assert_eq!(projection_memory.usage().used, 0);
}

#[test]
fn online_memory_projection_closes_versions_and_streams_owned_current_winners() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    db.upsert_memory(
        "tenant-memory",
        "memory-create",
        &memory("memory-a", None, "first searchable value"),
    )
    .unwrap();
    db.upsert_memory(
        "tenant-memory",
        "memory-update",
        &memory("memory-a", Some(1), "second searchable value"),
    )
    .unwrap();

    let historical = AuthorityRepository::capture_authority(&db.storage, 2, 1).unwrap();
    let first = historical
        .memory_version("tenant-memory", "memory-a")
        .unwrap();
    assert_eq!(
        (first.version, first.system_from, first.system_to),
        (1, 1, Some(2))
    );

    let current = AuthorityRepository::capture_authority(&db.storage, 2, 2).unwrap();
    let second = current.memory_version("tenant-memory", "memory-a").unwrap();
    assert_eq!(
        (second.version, second.system_from, second.system_to),
        (2, 2, None)
    );
    assert_eq!(second.text, "second searchable value");

    let bounded_memory = cognivium_common::SharedMemoryBudget::new(16 * 1024 * 1024);
    let mut bounded_work = ResourceBudget::new(2, 1024 * 1024, Deadline::unbounded());
    let (bounded_first, bounded_owner) = historical
        .memory_bounded(
            "tenant-memory",
            "memory-a",
            1024 * 1024,
            &mut bounded_work,
            &bounded_memory,
        )
        .unwrap();
    assert_eq!(
        (
            bounded_first.version,
            bounded_first.system_from,
            bounded_first.system_to
        ),
        (1, 1, Some(2))
    );
    assert!(bounded_owner.bytes() > 0);
    drop((bounded_first, bounded_owner));
    assert_eq!(bounded_memory.usage().used, 0);

    let short_memory = cognivium_common::SharedMemoryBudget::new(1);
    let mut short_work = ResourceBudget::new(1, 1024 * 1024, Deadline::unbounded());
    let error = current
        .memory_bounded(
            "tenant-memory",
            "memory-a",
            1024 * 1024,
            &mut short_work,
            &short_memory,
        )
        .unwrap_err();
    assert!(matches!(
        error,
        Error::Backpressure { ref code, .. } if code == "AUTHORITY_DECODE_MEMORY"
    ));
    assert_eq!(short_memory.usage().used, 0);

    let memory = cognivium_common::SharedMemoryBudget::new(16 * 1024 * 1024);
    let options = cognivium_storage_api::TypeScanOptions {
        deadline: Deadline::after(Duration::from_secs(5)),
        work: cognivium_common::SharedResourceBudget::new(
            ResourceBudget::new(1_000, 64 * 1024 * 1024, Deadline::unbounded()),
            &memory,
        )
        .unwrap(),
    };
    let mut visited = Vec::new();
    current
        .visit_index_memories(Some(&options), &memory, &mut |record, owner| {
            assert!(owner.bytes() > 0);
            visited.push((record.id, record.version, record.deleted));
            Ok(true)
        })
        .unwrap();
    assert_eq!(visited, vec![("memory-a".into(), 2, false)]);
    drop((current, historical, options));
    assert_eq!(memory.usage().used, 0);

    db.delete_memory(
        "tenant-memory",
        "memory-a",
        "memory-delete",
        &DeleteRequest {
            expected_version: 2,
            reason: "authority projection test".into(),
        },
    )
    .unwrap();
    let tombstone = AuthorityRepository::capture_authority(&db.storage, 3, 3)
        .unwrap()
        .memory_version("tenant-memory", "memory-a")
        .unwrap();
    assert_eq!(
        (tombstone.version, tombstone.system_from, tombstone.deleted),
        (3, 3, true)
    );
    let tombstone_authority = AuthorityRepository::capture_authority(&db.storage, 3, 3).unwrap();
    let tombstone_memory = cognivium_common::SharedMemoryBudget::new(16 * 1024 * 1024);
    let mut tombstone_work = ResourceBudget::new(1, 1024 * 1024, Deadline::unbounded());
    let (bounded_tombstone, tombstone_owner) = tombstone_authority
        .memory_bounded(
            "tenant-memory",
            "memory-a",
            1024 * 1024,
            &mut tombstone_work,
            &tombstone_memory,
        )
        .unwrap();
    assert!(bounded_tombstone.deleted);
    drop((bounded_tombstone, tombstone_owner));
    assert_eq!(tombstone_memory.usage().used, 0);
    let coverage = db
        .storage
        .snapshot(CommitSeq(3))
        .unwrap()
        .get_row(&coverage_v3_key(3))
        .unwrap()
        .unwrap();
    assert_eq!(validate_coverage_v3_row(&coverage, 3).unwrap().head, 3);
}

#[test]
fn epoch2_only_memory_history_migrates_ttl_consolidation_and_delete_to_epoch3() {
    let source = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let db = Database::open(test_config::bounded_database_fixture(source.path())).unwrap();
    let expires_at = now_millis() + 50;
    db.upsert_memory(
        "tenant-memory",
        "expiring-create",
        &expiring_memory("memory-expired", expires_at),
    )
    .unwrap();
    while now_millis() <= expires_at {
        std::thread::yield_now();
    }
    db.reap_expired_memories(
        "tenant-memory",
        "expire-batch",
        &MemoryTtlReapRequest {
            cutoff: Some(expires_at),
            after: None,
            max_items: 10,
            deadline_ms: 5_000,
        },
    )
    .unwrap();
    for (key, id) in [("episode-one", "episode-1"), ("episode-two", "episode-2")] {
        db.upsert_memory(
            "tenant-memory",
            key,
            &memory(id, None, &format!("source {id}")),
        )
        .unwrap();
    }
    let user = MemoryFeedbackPrincipal::authenticated("user-a", 1, [1; 32]).unwrap();
    db.record_memory_feedback(
        "tenant-memory",
        "lesson-feedback",
        &MemoryFeedbackWriteRequest {
            target: MemoryFeedbackTarget::Memory {
                memory_id: "episode-1".into(),
                version: 1,
            },
            actor_kind: MemoryFeedbackActorKind::User,
            signal: MemoryFeedbackSignal::Helpful,
            reason: "migration proof".into(),
            evidence_ids: Vec::new(),
            execution_receipt_id: None,
        },
        &user,
    )
    .unwrap();
    let manager = MemoryFeedbackPrincipal::reviewed("manager-a", 2, [2; 32]).unwrap();
    db.consolidate_memory(
        "tenant-memory",
        "lesson-consolidation",
        &MemoryConsolidationRequest {
            id: Some("lesson-1".into()),
            mode: MemoryConsolidationMode::DeriveLesson,
            source_memories: vec![
                MemoryVersionRef {
                    memory_id: "episode-1".into(),
                    version: 1,
                },
                MemoryVersionRef {
                    memory_id: "episode-2".into(),
                    version: 1,
                },
            ],
            agent_id: "agent-authority".into(),
            content: serde_json::json!({"lesson": true}),
            text: "derived migration lesson".into(),
            event_time: Some(200),
            deadline_ms: 5_000,
        },
        &manager,
    )
    .unwrap();
    db.upsert_memory(
        "tenant-memory",
        "deleted-create",
        &memory("memory-deleted", None, "deleted migration value"),
    )
    .unwrap();
    db.delete_memory(
        "tenant-memory",
        "memory-deleted",
        "deleted-remove",
        &DeleteRequest {
            expected_version: 1,
            reason: "migration tombstone".into(),
        },
    )
    .unwrap();
    let head = db.state.read().unwrap().commit_seq;
    drop(db);
    let (_, records) = Wal::open(source.path()).unwrap();
    assert_eq!(records.len(), head as usize);

    let target = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    epoch2_only_fixture(target.path(), &records);
    let storage = LocalStorage::open(target.path()).unwrap();
    assert!(needs_migration(&storage, head).unwrap());
    assert!(
        storage
            .snapshot(CommitSeq(head))
            .unwrap()
            .get_row(&coverage_v3_key(head))
            .unwrap()
            .is_none()
    );
    drop(storage);

    let config = test_config::bounded_database_fixture(target.path());
    let migrated = Database::open(config.clone()).unwrap();
    assert!(!needs_migration(&migrated.storage, head).unwrap());
    let authority = AuthorityRepository::capture_authority(&migrated.storage, head, head).unwrap();
    let expired = authority
        .memory_version("tenant-memory", "memory-expired")
        .unwrap();
    assert_eq!((expired.version, expired.deleted), (2, true));
    let lesson = authority
        .memory_version("tenant-memory", "lesson-1")
        .unwrap();
    assert_eq!((lesson.version, lesson.deleted), (1, false));
    assert!(lesson.derivation.is_some());
    let deleted = authority
        .memory_version("tenant-memory", "memory-deleted")
        .unwrap();
    assert_eq!((deleted.version, deleted.deleted), (2, true));
    let historical = AuthorityRepository::capture_authority(&migrated.storage, head, 1).unwrap();
    assert_eq!(
        historical
            .memory_version("tenant-memory", "memory-expired")
            .unwrap()
            .system_to,
        Some(2)
    );
    assert!(
        migrated
            .metrics()
            .unwrap()
            .projection_migration_execution
            .completed
    );

    let backup_parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup = backup_parent.path().join("migrated-backup");
    assert_eq!(migrated.backup(&backup).unwrap().commit_seq, head);
    let restored = Database::open(test_config::bounded_database_fixture(&backup)).unwrap();
    assert_eq!(restored.state.read().unwrap().commit_seq, head);
    assert!(!needs_migration(&restored.storage, head).unwrap());
    let restored_authority =
        AuthorityRepository::capture_authority(&restored.storage, head, head).unwrap();
    let restored_lesson = restored_authority
        .memory_version("tenant-memory", "lesson-1")
        .unwrap();
    assert_eq!(restored_lesson.text, "derived migration lesson");
    assert!(restored_lesson.derivation.is_some());
    drop((restored_authority, restored));

    drop((authority, historical, migrated));

    let reopened = Database::open(config).unwrap();
    assert_eq!(reopened.state.read().unwrap().commit_seq, head);
    assert!(!needs_migration(&reopened.storage, head).unwrap());
    assert_eq!(
        reopened.metrics().unwrap().projection_migration_execution,
        ProjectionMigrationStats::default()
    );
}
