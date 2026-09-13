use super::*;
use cognivium_wal::{FaultAction, FaultPoint};

fn resource() -> ResourceWriteRequest {
    serde_json::from_value(serde_json::json!({"id":"acknowledged", "payload": {
        "kind":"resource", "iri":"urn:wal:acknowledged", "scope":"test"
    }}))
    .unwrap()
}

fn mutate(db: &Database, operation: usize, target: &str) -> Result<(u64, bool)> {
    match operation {
        0 => db.ingest("t", "candidate", tests::input()).map(|r| (r.commit_seq, r.idempotent_replay)),
        1 => db.promote("t", target, "candidate", &PromotionRequest {
            expected_commit_seq: 2, reviewer: "reviewer".into(), reason: "review".into(),
        }).map(|r| (r.commit_seq, r.idempotent_replay)),
        2 => db.transition_claim("t", target, "candidate", &ClaimTransitionRequest {
            expected_system_from: 2, new_status: ClaimStatus::Expired, superseded_by: None,
            actor: "actor".into(), reason: "expiration".into(),
        }).map(|r| (r.commit_seq, r.idempotent_replay)),
        3 => db.register_context("t", "candidate", &ContextRegistrationRequest {
            context_id: "urn:wal:context".into(), actor: "admin".into(),
            document: serde_json::json!({"@context":{"name":"https://schema.example/name"}}),
        }).map(|r| (r.commit_seq, r.idempotent_replay)),
        4 => db.register_shape_set("t", "candidate", &ShapeSetRegistrationRequest {
            shape_set_id: "wal-shapes".into(), actor: "admin".into(),
            document: serde_json::json!({"shapes":[{"shape_id":"service", "target":"entity",
                "properties":[{"path":"state", "min_count":1, "datatype":"string"}]}]}),
        }).map(|r| (r.commit_seq, r.idempotent_replay)),
        5 => {
            let mut value = resource();
            value.id = Some("candidate".into());
            db.upsert_resource("t", "candidate", &value).map(|r| (r.commit_seq, r.idempotent_replay))
        }
        _ => unreachable!(),
    }
}

fn recovery<T: std::fmt::Debug>(result: Result<T>) {
    assert!(
        matches!(result.unwrap_err(), Error::RecoveryRequired { code, .. } if code == "WAL_RECOVERY_REQUIRED")
    );
}

fn wal_bytes(path: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    fs::read_dir(path.join("wal"))
        .unwrap()
        .map(|entry| {
            let path = entry.unwrap().path();
            (path.clone(), fs::read(path).unwrap())
        })
        .collect()
}

#[test]
fn wal_all_six_commit_routes_fence_and_recover_original_idempotency_key() {
    for operation in 0..6 {
        for point in [
            FaultPoint::HeaderPartial,
            FaultPoint::PayloadWritten,
            FaultPoint::BeforeDataSync,
            FaultPoint::Installed,
        ] {
            let directory = tempfile::tempdir().unwrap();
            let config = DatabaseConfig::new(directory.path());
            let db = Database::open(config.clone()).unwrap();
            db.upsert_resource("t", "acknowledged", &resource())
                .unwrap();
            let target = match operation {
                1 => {
                    let mut value = tests::input();
                    value.confidence = 0.7;
                    db.ingest("t", "setup", value)
                        .unwrap()
                        .external_observation_id
                }
                2 => db.ingest("t", "setup", tests::input()).unwrap().claim_ids[0].clone(),
                _ => String::new(),
            };
            let old_head = db.metrics().unwrap().commit_seq;
            let controller = db.wal_faults().unwrap();
            controller.arm(point, 1, FaultAction::Error).unwrap();
            recovery(mutate(&db, operation, &target));
            assert!(
                controller.was_triggered(),
                "operation {operation} {point:?}"
            );
            assert!(!db.is_ready());
            let metrics = db.metrics().unwrap();
            assert!(!metrics.ready);
            assert!(metrics.wal.publication.recovery_required);
            assert_eq!(metrics.commit_seq, old_head);
            assert_eq!(db.storage.head().unwrap(), CommitSeq(old_head));
            assert_eq!(db.resource("t", "acknowledged", None).unwrap().version, 1);
            let before = wal_bytes(directory.path());
            recovery(mutate(&db, operation, &target));
            recovery(db.checkpoint());
            recovery(db.checkpoint_range(
                &cognivium_storage_api::CheckpointRange {
                    start: None,
                    end: None,
                },
                None,
            ));
            recovery(db.backup(&directory.path().join("backup")));
            recovery(db.verify());
            recovery(db.run_index_maintenance("system"));
            assert!(!directory.path().join("backup").exists());
            assert_eq!(wal_bytes(directory.path()), before);
            drop(db);
            let reopened = Database::open(config).unwrap();
            let complete = matches!(point, FaultPoint::BeforeDataSync | FaultPoint::Installed);
            assert_eq!(
                reopened.metrics().unwrap().commit_seq,
                old_head + u64::from(complete)
            );
            let (seq, replay) = mutate(&reopened, operation, &target).unwrap();
            assert_eq!(seq, old_head + 1);
            assert_eq!(replay, complete, "operation {operation} {point:?}");
            assert_eq!(mutate(&reopened, operation, &target).unwrap(), (seq, true));
            assert!(reopened.is_ready());
            assert_eq!(reopened.verify().unwrap().commit_seq, seq);
        }
    }
}

#[test]
fn wal_rotation_failure_keeps_prior_engine_success_and_unconsumed_next_key() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = DatabaseConfig::new(directory.path());
    config.wal.segment_bytes = 1024;
    let db = Database::open(config.clone()).unwrap();
    let mut value = resource();
    value
        .attributes
        .insert("large".into(), serde_json::json!("a".repeat(2048)));
    db.upsert_resource("t", "acknowledged", &value).unwrap();
    db.wal_faults()
        .unwrap()
        .arm(FaultPoint::ManifestReplaced, 1, FaultAction::Error)
        .unwrap();
    recovery(mutate(&db, 5, ""));
    assert_eq!(db.metrics().unwrap().commit_seq, 1);
    assert_eq!(db.resource("t", "acknowledged", None).unwrap().version, 1);
    drop(db);
    let db = Database::open(config).unwrap();
    assert!(
        db.upsert_resource("t", "acknowledged", &value)
            .unwrap()
            .idempotent_replay
    );
    assert_eq!(mutate(&db, 5, "").unwrap(), (2, false));
    assert_eq!(mutate(&db, 5, "").unwrap(), (2, true));
}

#[test]
fn wal_unwind_health_is_observable_without_acquiring_poisoned_commit_or_wal_locks() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    db.wal_faults()
        .unwrap()
        .arm(FaultPoint::BeforeInstall, 1, FaultAction::Panic)
        .unwrap();
    assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| mutate(&db, 5, ""))).is_err());
    assert!(!db.is_ready());
    recovery(db.checkpoint());
    recovery(mutate(&db, 5, ""));
    drop(db);
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    assert_eq!(mutate(&db, 5, "").unwrap(), (1, true));
}

#[test]
fn wal_capacity_rejects_all_commit_routes_without_consuming_state_or_key() {
    for operation in 0..6 {
        let directory = tempfile::tempdir().unwrap();
        let config = DatabaseConfig::new(directory.path());
        let emergency = config.wal.capacity_emergency_reserve_bytes;
        let db = Database::open(config).unwrap();
        db.upsert_resource("t", "acknowledged", &resource())
            .unwrap();
        let target = match operation {
            1 => {
                let mut value = tests::input();
                value.confidence = 0.7;
                db.ingest("t", "setup", value)
                    .unwrap()
                    .external_observation_id
            }
            2 => db.ingest("t", "setup", tests::input()).unwrap().claim_ids[0].clone(),
            _ => String::new(),
        };
        let old = db.metrics().unwrap();
        assert!(old.wal.namespace.inventory_scan_passes >= 2);
        assert!(old.wal.namespace.inventory_entries >= 2);
        assert!(old.wal.namespace.inventory_quanta >= 2);
        assert!(old.wal.namespace.verified_opens >= 2);
        assert_eq!(old.wal.namespace.reconcile_validation_passes, 1);
        assert_eq!(old.wal.namespace.reconcile_mutation_passes, 1);
        assert_eq!(old.wal.namespace.admission_failures, 0);
        let old_audits = db.audit("t", 0, 10_000).unwrap();
        let old_outbox = db.outbox("t", 0, 10_000).unwrap();
        let before = wal_bytes(directory.path());
        // Use a synthetic governor observation so concurrent tests cannot make
        // this boundary nondeterministic by freeing bytes on the shared /tmp
        // filesystem between this reservation and WAL's real observation.
        let available = u64::MAX;
        let held_bytes = available
            .checked_sub(emergency)
            .expect("the nonzero emergency reserve fits the logical device");
        let held = db
            .resource_governor
            .device_io()
            .reserve_capacity(available, held_bytes, 0)
            .unwrap();

        assert!(matches!(
            mutate(&db, operation, &target),
            Err(Error::Backpressure { code, .. }) if code == "DEVICE_CAPACITY"
        ));
        assert!(
            db.is_ready(),
            "capacity rejection must not fence operation {operation}"
        );
        let rejected = db.metrics().unwrap();
        assert_eq!(rejected.commit_seq, old.commit_seq);
        assert_eq!(db.storage.head(), Ok(CommitSeq(old.commit_seq)));
        assert_eq!(
            serde_json::to_value(db.audit("t", 0, 10_000).unwrap()).unwrap(),
            serde_json::to_value(old_audits).unwrap()
        );
        assert_eq!(
            serde_json::to_value(db.outbox("t", 0, 10_000).unwrap()).unwrap(),
            serde_json::to_value(old_outbox).unwrap()
        );
        assert_eq!(wal_bytes(directory.path()), before);
        assert_eq!(rejected.wal.capacity.rejections_total, 1);
        assert_eq!(
            rejected.resource_governor.device_io.capacity.reserved_bytes,
            held_bytes
        );

        drop(held);
        let (seq, replay) = mutate(&db, operation, &target).unwrap();
        assert_eq!(seq, old.commit_seq + 1);
        assert!(!replay);
        assert_eq!(mutate(&db, operation, &target).unwrap(), (seq, true));
        let committed = db.metrics().unwrap();
        assert_eq!(committed.wal.capacity.admissions_total, old.commit_seq + 1);
        assert_eq!(committed.wal.capacity.rejections_total, 1);
        assert_eq!(
            committed
                .resource_governor
                .device_io
                .capacity
                .reserved_bytes,
            0
        );
    }
}

#[test]
fn wal_recovery_memory_rejects_before_replay_and_retry_preserves_bytes() {
    let directory = tempfile::tempdir().unwrap();
    let config = DatabaseConfig::new(directory.path());
    let db = Database::open(config.clone()).unwrap();
    db.upsert_resource("t", "memory-owned", &resource())
        .unwrap();
    let healthy = db.metrics().unwrap();
    assert_eq!(healthy.wal.recovery_memory.memory.used, 0);
    assert!(healthy.wal.recovery_memory.memory.peak > 0);
    assert!(healthy.wal.recovery_memory.reader_admissions_total > 0);
    assert_eq!(healthy.wal.recovery_memory.frame_admissions_total, 0);
    assert_eq!(healthy.wal.recovery_memory.rejections_total, 0);
    assert!(
        healthy.resource_governor.retained_memory.peak >= healthy.wal.recovery_memory.memory.peak
    );
    drop(db);

    let before = wal_bytes(directory.path());
    let mut constrained = config.clone();
    constrained.wal.recovery_memory_hard_bytes = 64 * 1024;
    let error = Database::open(constrained).unwrap_err();
    assert!(matches!(
        error,
        Error::Backpressure { code, .. } if code == "MEMORY_BUDGET_EXCEEDED"
    ));
    assert_eq!(wal_bytes(directory.path()), before);

    let reopened = Database::open(config).unwrap();
    assert_eq!(
        reopened.resource("t", "acknowledged", None).unwrap().id,
        "acknowledged"
    );
    let recovered = reopened.metrics().unwrap();
    assert_eq!(recovered.wal.recovery_memory.memory.used, 0);
    assert!(recovered.wal.recovery_memory.frames_delivered_total >= 2);
    assert!(
        recovered.resource_governor.retained_memory.peak
            >= recovered.wal.recovery_memory.memory.peak
    );
}
