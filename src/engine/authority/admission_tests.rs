use super::*;

fn request() -> ResourceWriteRequest {
    serde_json::from_value(serde_json::json!({
        "id":"admission", "payload":{"kind":"resource", "iri":"urn:admission", "scope":"test"}
    }))
    .unwrap()
}

fn wal_bytes(directory: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut output = BTreeMap::new();
    let mut pending = vec![directory.join("wal")];
    while let Some(path) = pending.pop() {
        for entry in fs::read_dir(path).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_dir() {
                pending.push(entry.path());
            } else {
                output.insert(entry.path(), fs::read(entry.path()).unwrap());
            }
        }
    }
    output
}

#[test]
fn range_source_pressure_rejects_before_wal_and_same_key_recovers_after_checkpoint() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = DatabaseConfig::new(directory.path());
    config.storage.range_source_soft_limit = 1;
    config.storage.range_source_hard_limit = 2;
    config.storage.freeze_rows = 1;
    config.storage.max_batch_rows = 16;
    config.storage.memtable_hard_rows = 32;
    config.storage.max_compaction_bytes = 1;
    let db = Database::open(config).unwrap();
    let mut rejected = None;
    for seq in 1..=64 {
        let mut value = request();
        value.expected_version = (seq > 1).then_some(seq - 1);
        value
            .attributes
            .insert("ordinal".into(), serde_json::json!(seq));
        let key = format!("range-pressure-{seq}");
        let before = wal_bytes(directory.path());
        match db.upsert_resource("tenant", &key, &value) {
            Ok(result) => assert_eq!(result.commit_seq, seq),
            Err(error) => {
                assert!(
                    matches!(error, Error::Backpressure { ref code, .. } if code == "STORAGE_BACKPRESSURE")
                );
                assert_eq!(wal_bytes(directory.path()), before);
                assert_eq!(db.state.read().unwrap().commit_seq, seq - 1);
                assert_eq!(db.storage.head().unwrap(), CommitSeq(seq - 1));
                assert!(db.is_ready());
                assert!(
                    !db.storage
                        .maintenance_snapshot()
                        .unwrap()
                        .prepared_write_pending
                );
                assert!(
                    db.storage
                        .maintenance_snapshot()
                        .unwrap()
                        .range_sources
                        .freeze_rejections
                        > 0
                );
                assert_eq!(
                    db.storage
                        .maintenance_snapshot()
                        .unwrap()
                        .range_sources
                        .peak,
                    2
                );
                rejected = Some((seq, key, value));
                break;
            }
        }
    }
    let (seq, key, value) =
        rejected.expect("bounded memtable must eventually reject unflushable source debt");
    assert!(seq > 2);
    db.checkpoint().unwrap();
    let success = db.upsert_resource("tenant", &key, &value).unwrap();
    assert_eq!(success.commit_seq, seq);
    assert!(!success.idempotent_replay);
    assert!(
        db.upsert_resource("tenant", &key, &value)
            .unwrap()
            .idempotent_replay
    );
    assert_eq!(
        db.resource("tenant", "admission", None).unwrap().attributes["ordinal"],
        serde_json::json!(seq)
    );
}

#[test]
fn retained_admission_rejects_before_any_durable_or_logical_commit() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = DatabaseConfig::new(directory.path());
    config.storage.memtable_retained_hard_bytes = 128;
    let db = Database::open(config.clone()).unwrap();
    let before = wal_bytes(directory.path());
    let result = db.upsert_resource("tenant", "same-key", &request());
    assert!(
        result.is_err(),
        "capacity exhaustion must fail before WAL append"
    );
    assert!(
        matches!(result, Err(Error::Backpressure { ref code, .. }) if code == "STORAGE_BACKPRESSURE")
    );
    assert_eq!(db.state.read().unwrap().commit_seq, 0);
    assert_eq!(db.storage.head().unwrap(), CommitSeq(0));
    assert!(db.is_ready());
    assert_eq!(wal_bytes(directory.path()), before);
    assert_eq!(
        db.storage
            .maintenance_snapshot()
            .unwrap()
            .memtable_retained_bytes,
        0
    );
    assert!(
        crate::wal::verify_database(directory.path())
            .unwrap()
            .is_empty()
    );
    drop(db);
    config.storage.memtable_retained_hard_bytes =
        LocalStorageConfig::default().memtable_retained_hard_bytes;
    let db = Database::open(config).unwrap();
    let result = db
        .upsert_resource("tenant", "same-key", &request())
        .unwrap();
    assert_eq!(result.commit_seq, 1);
    assert!(!result.idempotent_replay);
}

#[test]
fn pinned_reader_pressure_is_retryable_without_restart_or_idempotency_loss() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = DatabaseConfig::new(directory.path());
    config.storage.memtable_retained_hard_bytes = 20_000;
    let db = Database::open(config).unwrap();
    let mut first = request();
    first
        .attributes
        .insert("body".into(), serde_json::json!("x".repeat(4096)));
    db.upsert_resource("tenant", "first", &first).unwrap();
    let pin = db.storage.snapshot(CommitSeq(1)).unwrap();
    db.checkpoint().unwrap();
    let mut second = first.clone();
    second.expected_version = Some(1);
    second
        .attributes
        .insert("body".into(), serde_json::json!("y".repeat(4096)));
    let error = db
        .upsert_resource("tenant", "retry-key", &second)
        .unwrap_err();
    assert!(matches!(error, Error::Backpressure { .. }));
    assert_eq!(db.state.read().unwrap().commit_seq, 1);
    assert!(
        crate::wal::verify_database(directory.path())
            .unwrap()
            .is_empty()
    );
    let wal = db.wal.lock().unwrap().snapshot();
    assert_eq!(wal.head, 1);
    assert_eq!(wal.retention_anchor.unwrap().commit_seq, 1);
    assert!(db.is_ready());
    assert!(
        !db.storage
            .maintenance_snapshot()
            .unwrap()
            .prepared_write_pending
    );
    assert_eq!(
        db.resource("tenant", "admission", None).unwrap().attributes["body"],
        serde_json::json!("x".repeat(4096))
    );
    drop(pin);
    let succeeded = db.upsert_resource("tenant", "retry-key", &second).unwrap();
    assert_eq!(succeeded.commit_seq, 2);
    assert!(!succeeded.idempotent_replay);
    assert!(
        db.upsert_resource("tenant", "retry-key", &second)
            .unwrap()
            .idempotent_replay
    );
    assert_eq!(
        db.resource("tenant", "admission", None).unwrap().attributes["body"],
        serde_json::json!("y".repeat(4096))
    );
}

#[test]
fn wal_lock_failure_drops_prepared_candidate_and_owned_permit() {
    let directory = tempfile::tempdir().unwrap();
    let config = DatabaseConfig::new(directory.path());
    let db = Database::open(config.clone()).unwrap();
    std::thread::scope(|scope| {
        assert!(
            scope
                .spawn(|| {
                    let _guard = db.wal.lock().unwrap();
                    panic!("injected WAL mutex failure");
                })
                .join()
                .is_err()
        );
    });
    assert!(
        db.upsert_resource("tenant", "cancelled", &request())
            .is_err()
    );
    let metrics = db.storage.maintenance_snapshot().unwrap();
    assert!(metrics.memtable_retained_peak_bytes > 0);
    assert_eq!(metrics.memtable_retained_bytes, 0);
    assert!(!metrics.prepared_write_pending);
    assert_eq!(db.state.read().unwrap().commit_seq, 0);
    drop(db);
    let db = Database::open(config).unwrap();
    let succeeded = db
        .upsert_resource("tenant", "cancelled", &request())
        .unwrap();
    assert_eq!(succeeded.commit_seq, 1);
    assert!(!succeeded.idempotent_replay);
}

#[test]
fn all_six_commit_paths_reject_admission_without_mutating_wal_or_idempotency() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = DatabaseConfig::new(directory.path());
    let db = Database::open(config.clone()).unwrap();
    let observation = |confidence| {
        serde_json::from_value::<ObservationInput>(serde_json::json!({
        "subject":"entity:admission", "predicate":"state", "object":{"type":"string","value":"ok"},
        "valid_from":0,"confidence":confidence,
        "evidence":{"artifact_uri":"urn:admission", "content_hash":"sha256:admission", "locator":"line:1", "trust":0.95}
    })).unwrap()
    };
    let staged = db.ingest("t", "stage", observation(0.7)).unwrap();
    let verified = db.ingest("t", "verified", observation(0.99)).unwrap();
    db.checkpoint().unwrap();
    drop(db);
    config.storage.memtable_retained_hard_bytes = 128;
    let db = Database::open(config).unwrap();
    let before = wal_bytes(directory.path());
    let promotion = PromotionRequest {
        expected_commit_seq: staged.commit_seq,
        reviewer: "reviewer".into(),
        reason: "verified".into(),
    };
    let transition = ClaimTransitionRequest {
        expected_system_from: verified.commit_seq,
        new_status: ClaimStatus::Expired,
        superseded_by: None,
        actor: "test".into(),
        reason: "test".into(),
    };
    let context = ContextRegistrationRequest {
        context_id: "urn:context:admission:v1".into(),
        document: serde_json::json!({"@context":{"name":"urn:field:name"}}),
        actor: "test".into(),
        deadline_ms: 1_000,
    };
    let shape: ShapeSetRegistrationRequest = serde_json::from_value(serde_json::json!({
        "shape_set_id":"admission-shapes", "actor":"test", "document":{"shapes":[{"shape_id":"admission", "target":"entity", "properties":[{"path":"state", "min_count":1, "max_count":1, "datatype":"string"}]}]}
    })).unwrap();
    let errors = [
        db.ingest("t", "blocked-ingest", observation(0.99))
            .unwrap_err(),
        db.promote(
            "t",
            &staged.external_observation_id,
            "blocked-promote",
            &promotion,
        )
        .unwrap_err(),
        db.transition_claim(
            "t",
            &verified.claim_ids[0],
            "blocked-transition",
            &transition,
        )
        .unwrap_err(),
        db.upsert_resource("t", "blocked-resource", &request())
            .unwrap_err(),
        db.register_context("t", "blocked-context", &context)
            .unwrap_err(),
        db.register_shape_set("t", "blocked-schema", &shape)
            .unwrap_err(),
    ];
    for error in errors {
        assert!(matches!(error, Error::Backpressure { .. }), "{error:?}");
    }
    assert_eq!(wal_bytes(directory.path()), before);
    let state = db.state.read().unwrap();
    assert_eq!(state.commit_seq, 2);
    assert_eq!(state.knowledge.observations.len(), 2);
    assert_eq!(
        state.knowledge.claims[&verified.claim_ids[0]].status,
        ClaimStatus::Verified
    );
    assert!(state.resource.resources.is_empty());
    assert!(state.knowledge.management_idempotency.is_empty());
    assert_eq!(state.knowledge.idempotency.len(), 2);
    assert!(db.is_ready());
    let metrics = db.storage.maintenance_snapshot().unwrap();
    assert_eq!(metrics.memtable_retained_bytes, 0);
    assert!(!metrics.prepared_write_pending);
}
