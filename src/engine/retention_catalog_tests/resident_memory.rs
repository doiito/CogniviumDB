use super::*;

fn attempt(
    db: &Database,
    key: &str,
    generation: RetentionGenerationRecord,
) -> Result<ManagedWriteResponse> {
    let _guard = db.lock_commit()?;
    db.commit_integration(
        "system",
        key,
        IntegrationOperation::RegisterRetentionGeneration { generation },
        "retention.resident.test",
        "",
        "retention-catalog",
        1,
    )
}

fn large_building() -> RetentionGenerationRecord {
    let mut generation = building(1, 1);
    generation.provider_config = vec![b' '; 64 * 1024];
    generation.descriptor.config_digest = Digest::blake3(&generation.provider_config);
    generation
}

#[test]
fn actual_register_retains_config_fee_on_original_parent() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let db = Database::open(test_config::bounded_database_fixture(directory.path())).unwrap();
    db.ingest("tenant-a", "base", super::super::tests::input())
        .unwrap();
    let catalog = db.state.read().unwrap().catalog.retention_catalog.clone();
    let before = catalog.memory_usage().used;
    let mut generation = building(1, 1);
    generation.provider_config = vec![b' '; 64 * 1024];
    generation.descriptor.config_digest = Digest::blake3(&generation.provider_config);
    let owned_bytes = generation.provider_config.capacity();
    commit(
        &db,
        "register-resident",
        IntegrationOperation::RegisterRetentionGeneration { generation },
    );
    assert_eq!(db.state.read().unwrap().commit_seq, 2);
    assert_eq!(db.wal.lock().unwrap().snapshot().head, 2);
    assert!(
        catalog.memory_usage().used >= before + owned_bytes,
        "a real durable register must retain its config fee, not just metadata"
    );
    let parent = db.resource_governor.retained_memory().clone();
    drop(db);
    assert!(parent.usage().used >= catalog.memory_usage().used);
    drop(catalog);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn real_parent_denial_is_before_wal_storage_audit_and_receipt() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let db = Database::open(test_config::bounded_database_fixture(directory.path())).unwrap();
    db.ingest("tenant-a", "base", super::super::tests::input())
        .unwrap();
    let catalog = db.state.read().unwrap().catalog.retention_catalog.clone();
    let before = catalog.memory_usage().used;
    let disk = super::reclamation::disk_files(directory.path());
    let parent = db.resource_governor.retained_memory();
    let held = parent
        .reserve(parent.usage().limit - parent.usage().used - 16 * 1024)
        .unwrap();
    let error = attempt(&db, "denied-resident", large_building()).unwrap_err();
    assert!(
        matches!(error, Error::Backpressure { ref code, .. } if code == "MEMORY_BUDGET_EXCEEDED"),
        "{error:?}"
    );
    assert!(db.is_ready());
    assert_eq!(db.state.read().unwrap().commit_seq, 1);
    assert_eq!(db.wal.lock().unwrap().snapshot().head, 1);
    assert_eq!(db.storage.head().unwrap(), CommitSeq(1));
    assert_eq!(catalog.summary().unwrap().revision, 0);
    assert_eq!(catalog.memory_usage().used, before);
    assert_eq!(super::reclamation::disk_files(directory.path()), disk);
    drop(held);
    assert_eq!(
        attempt(&db, "denied-resident", large_building())
            .unwrap()
            .commit_seq,
        2
    );
}

#[test]
fn storage_preparation_failure_refunds_admission_without_wal() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let mut config = test_config::bounded_database_fixture(directory.path());
    config.storage.memtable_retained_hard_bytes = 20_000;
    let db = Database::open(config).unwrap();
    let seed: ResourceWriteRequest = serde_json::from_value(serde_json::json!({
        "id":"resident-seed", "payload":{"kind":"resource", "iri":"urn:resident:seed", "scope":"test"}
    })).unwrap();
    db.upsert_resource("tenant-a", "seed", &seed).unwrap();
    let catalog = db.state.read().unwrap().catalog.retention_catalog.clone();
    let before = catalog.memory_usage().used;
    let wal = super::reclamation::disk_files(&directory.path().join("wal"));
    assert!(attempt(&db, "storage-denied", large_building()).is_err());
    assert!(
        catalog.memory_usage().peak > before,
        "Catalog prepared before native Storage rejection"
    );
    assert_eq!(catalog.memory_usage().used, before);
    assert_eq!(catalog.summary().unwrap().revision, 0);
    assert_eq!(db.state.read().unwrap().commit_seq, 1);
    assert_eq!(db.wal.lock().unwrap().snapshot().head, 1);
    assert_eq!(db.storage.head().unwrap(), CommitSeq(1));
    assert_eq!(
        super::reclamation::disk_files(&directory.path().join("wal")),
        wal
    );
}

#[cfg(feature = "fault-injection")]
#[test]
fn native_wal_failure_refunds_prepared_record_and_fences() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let db = Database::open(test_config::bounded_database_fixture(directory.path())).unwrap();
    db.ingest("tenant-a", "base", super::super::tests::input())
        .unwrap();
    let catalog = db.state.read().unwrap().catalog.retention_catalog.clone();
    let before = catalog.memory_usage().used;
    db.wal_faults()
        .unwrap()
        .arm(
            cognivium_wal::FaultPoint::HeaderPartial,
            1,
            cognivium_wal::FaultAction::Error,
        )
        .unwrap();
    assert!(attempt(&db, "wal-failed", large_building()).is_err());
    assert!(db.wal_faults().unwrap().was_triggered());
    assert!(!db.is_ready());
    assert!(catalog.memory_usage().peak > before);
    assert_eq!(catalog.memory_usage().used, before);
    assert_eq!(catalog.summary().unwrap().revision, 0);
    assert_eq!(db.state.read().unwrap().commit_seq, 1);
}

#[test]
fn native_post_wal_apply_succeeds_after_parent_is_exhausted() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let config = test_config::bounded_database_fixture(directory.path());
    let db = Database::open(config.clone()).unwrap();
    db.ingest("tenant-a", "base", super::super::tests::input())
        .unwrap();
    // Schedule the competitor exactly after the real Storage/WAL boundary.
    // This is the native commit pipeline, not a fake provider or durable record.
    {
        let _guard = db.lock_commit().unwrap();
        let operation = IntegrationOperation::RegisterRetentionGeneration {
            generation: large_building(),
        };
        let catalog = db.state.read().unwrap().catalog.retention_catalog.clone();
        let admission = retention_catalog_admission::prepare(&catalog, &operation, 2).unwrap();
        let record = IntegrationRecord {
            decoded_memory: None,
            format_version: 1,
            commit_seq: 2,
            committed_at: 1,
            tenant_id: "system".into(),
            idempotency_key: "exhausted-after-wal".into(),
            request_digest: None,
            hook_stamp: None,
            operation,
            audit: AuditEvent {
                id: "resident-budget-audit".into(),
                tenant_id: "system".into(),
                action: "retention.resident.test".into(),
                subject: "system".into(),
                object_ids: vec!["retention-catalog".into()],
                outcome: "committed".into(),
                timestamp: 1,
                commit_seq: 2,
                hook: None,
            },
            outbox: None,
        };
        let durable = DurableRecord::Integration(Box::new(record.clone()));
        let prepared_storage = db.prepare_storage_record(&durable).unwrap();
        db.append_wal_record(&durable).unwrap();
        db.publish_prepared_record(prepared_storage, 2).unwrap();
        let parent = db.resource_governor.retained_memory();
        let held = parent
            .reserve(parent.usage().limit - parent.usage().used)
            .unwrap();
        apply_integration_record_with_retention_admission(
            &mut db.state.write().unwrap(),
            record,
            admission,
        )
        .unwrap();
        assert_eq!(catalog.summary().unwrap().revision, 1);
        assert_eq!(parent.usage().used, parent.usage().limit);
        drop(held);
    }
    drop(db);
    let reopened = Database::open(config).unwrap();
    assert_eq!(reopened.state.read().unwrap().commit_seq, 2);
    assert!(
        reopened
            .state
            .read()
            .unwrap()
            .catalog
            .retention_catalog
            .get(Generation(1))
            .unwrap()
            .is_some()
    );
    reopened.verify().unwrap();
}

#[test]
fn admission_rejects_operation_payload_and_sequence_drift_before_apply() {
    let catalog = cognivium_retention_catalog::RetentionCatalog::default();
    let original = IntegrationOperation::RegisterRetentionGeneration {
        generation: building(1, 1),
    };
    let admission = retention_catalog_admission::prepare(&catalog, &original, 2)
        .unwrap()
        .unwrap();
    assert!(admission.validate(&original, 3).is_err());
    let changed = IntegrationOperation::RegisterRetentionGeneration {
        generation: building(2, 1),
    };
    assert!(admission.validate(&changed, 2).is_err());
    assert!(
        admission
            .validate(
                &IntegrationOperation::FailRetentionGeneration {
                    generation: 1,
                    failure_code: "BUILD_IO".into()
                },
                2
            )
            .is_err()
    );
    assert_eq!(catalog.summary().unwrap().revision, 0);
    admission.apply(&catalog, &original, 2).unwrap();
    assert_eq!(catalog.summary().unwrap().revision, 1);
}

#[test]
fn native_restore_catalog_denial_is_backpressure_and_preserves_durable_prefix() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let config = test_config::bounded_database_fixture(directory.path());
    let db = Database::open(config.clone()).unwrap();
    db.ingest("tenant-a", "base", super::super::tests::input())
        .unwrap();
    let base = db
        .state
        .read()
        .unwrap()
        .catalog
        .retention_catalog
        .memory_usage()
        .used;
    attempt(&db, "restore-resident", large_building()).unwrap();
    assert_eq!(db.storage.head().unwrap(), CommitSeq(2));
    drop(db);
    let storage = LocalStorage::open(directory.path()).unwrap();
    let mut proof = recovery::RecoveryProof::new(&config.recovery).unwrap();
    let wal = Wal::open_with_visitor(
        directory.path(),
        config.wal.clone(),
        cognivium_wal::OpenMode::Existing,
        |record| proof.append(record),
    )
    .unwrap();
    let before = super::reclamation::disk_files(directory.path());
    let parent = cognivium_common::SharedMemoryBudget::new(base + 64 * 1024 - 1);
    let replay = memory_consolidation_memory::MemoryConsolidationMemory::new_replay(parent.clone());
    let error = proof
        .restore(&config, &wal, &storage, None, &replay, &parent)
        .unwrap_err();
    assert!(
        matches!(error, Error::Backpressure { ref code, .. } if code == "MEMORY_BUDGET_EXCEEDED"),
        "{error:?}"
    );
    assert_eq!(parent.usage().used, 0);
    assert_eq!(wal.snapshot().head, 2);
    // The first committed record is a valid prefix; the denied second record
    // must not enter Storage. A normal reopen below can complete the WAL tail.
    assert_eq!(storage.head().unwrap(), CommitSeq(1));
    assert_eq!(super::reclamation::disk_files(directory.path()), before);
    drop(wal);
    drop(storage);
    let reopened = Database::open(config).unwrap();
    assert_eq!(reopened.state.read().unwrap().commit_seq, 2);
    let catalog = reopened
        .state
        .read()
        .unwrap()
        .catalog
        .retention_catalog
        .clone();
    assert!(catalog.memory_usage().used >= base + 64 * 1024);
    reopened.checkpoint().unwrap();
    reopened.verify().unwrap();
}

#[test]
fn online_verify_cannot_escape_exhausted_original_parent() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let db = Database::open(test_config::bounded_database_fixture(directory.path())).unwrap();
    db.ingest("tenant-a", "base", super::super::tests::input())
        .unwrap();
    attempt(&db, "verify-resident", large_building()).unwrap();
    let catalog = db.state.read().unwrap().catalog.retention_catalog.clone();
    let original = catalog.memory_usage().used;
    let parent = db.resource_governor.retained_memory();
    let held = parent
        .reserve(parent.usage().limit - parent.usage().used)
        .unwrap();
    let error = db.verify().unwrap_err();
    assert!(matches!(error, Error::Backpressure { .. }), "{error:?}");
    assert_eq!(catalog.memory_usage().used, original);
    assert_eq!(db.wal.lock().unwrap().snapshot().head, 2);
    assert_eq!(db.storage.head().unwrap(), CommitSeq(2));
    drop(held);
    db.verify().unwrap();
}
