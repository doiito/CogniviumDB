use super::*;
use cognivium_retention_control_api::{
    RetentionFailRequest, RetentionLifecycleState, RetentionRegisterRequest,
};
use cognivium_types::{CommitSeq, Generation};

mod recovery;

fn manage() -> RetentionManageScope {
    RetentionManageScope::new("actual-admin", 7, [3; 32]).unwrap()
}
fn register_request() -> RetentionRegisterRequest {
    serde_json::from_str(r#"{"provider":"retention.paged","options":{"version":1}}"#).unwrap()
}
fn fail_request() -> RetentionFailRequest {
    RetentionFailRequest {
        failure_code: "BUILD_FAILED".into(),
        deadline_ms: 1000,
    }
}
fn register(db: &Database, key: &str) -> Result<RetentionWriteReceipt> {
    db.register_retention_generation(
        "system",
        key,
        &register_request(),
        &manage(),
        Deadline::unbounded(),
    )
}
fn mark_failed(db: &Database, key: &str, generation: u64) -> Result<RetentionWriteReceipt> {
    db.fail_retention_generation(
        "system",
        generation,
        key,
        &fail_request(),
        &manage(),
        Deadline::unbounded(),
    )
}
fn durable(db: &Database) -> serde_json::Value {
    let state = db.state.read().unwrap();
    let receipts: Vec<_> = state.resource.integration_idempotency.iter().collect();
    serde_json::json!({
        "head": state.commit_seq,
        "audits": state.delivery.audits,
        "outbox": state.delivery.outbox,
        "receipts": receipts,
    })
}
fn disk(
    root: &std::path::Path,
) -> std::collections::BTreeMap<std::path::PathBuf, cognivium_common::Digest> {
    retention_catalog_tests::reclamation::disk_files(root)
}

#[test]
fn register_uses_server_identity_head_real_factory_and_actual_audit_subject() {
    let (root, db) = fixture(0);
    let artifacts = disk(&root.path().join("index-artifacts"));
    let receipt = register(&db, "register-public").unwrap();
    assert_eq!(receipt.view().generation, 1);
    assert_eq!(receipt.view().commit_seq, 2);
    assert_eq!(receipt.view().state, RetentionLifecycleState::Building);
    assert!(!receipt.view().idempotent_replay);
    let state = db.state.read().unwrap();
    let record = state
        .catalog
        .retention_catalog
        .get(Generation(1))
        .unwrap()
        .unwrap();
    assert_eq!(record.descriptor.provider.as_str(), "retention.paged");
    assert_eq!(record.target_seq, CommitSeq(1));
    assert_eq!(record.watermark.base_seq, CommitSeq(0));
    assert!(record.artifact.is_none());
    assert!(state.catalog.retention_catalog.active().unwrap().is_none());
    let audit = state
        .delivery
        .audits
        .iter()
        .find(|event| event.commit_seq == 2)
        .unwrap();
    assert_eq!(audit.subject, "actual-admin");
    assert_eq!(audit.action, "retention.generation.register");
    assert_eq!(audit.object_ids, ["retention-generation:1"]);
    let event = state
        .delivery
        .outbox
        .iter()
        .find(|event| event.commit_seq == 2)
        .unwrap();
    assert_eq!(event.event_type, "retention.generation.registered");
    drop(state);
    assert_eq!(disk(&root.path().join("index-artifacts")), artifacts);
    drop(receipt);
    unrelated(&db);
    let next = register(&db, "register-next").unwrap();
    assert_eq!(next.view().generation, 2);
    assert_eq!(
        db.retention_generation("system", 2, Deadline::unbounded())
            .unwrap()
            .target_seq,
        3
    );
}

#[test]
fn equivalent_defaults_replay_original_receipt_after_failed_and_reclaimed() {
    let (_root, db) = fixture(0);
    let original = register(&db, "original").unwrap().view().clone();
    let failed = mark_failed(&db, "explicit-fail", 1).unwrap().view().clone();
    assert_eq!(failed.state, RetentionLifecycleState::Failed);
    let discard = db
        .state
        .read()
        .unwrap()
        .catalog
        .retention_catalog
        .prepare_failed_discard(&[Generation(1)], CommitSeq(4))
        .unwrap();
    retention_catalog_tests::commit(
        &db,
        "discard",
        IntegrationOperation::DiscardFailedRetentionGenerations { discard },
    );
    assert_eq!(
        db.retention_generation("system", 1, Deadline::unbounded())
            .unwrap()
            .state,
        RetentionLifecycleState::Reclaimed
    );
    let before = durable(&db);
    let equivalent: RetentionRegisterRequest = serde_json::from_str(r#"{"options":{"tree":{},"data":{},"version":1},"provider":"retention.paged","deadline_ms":1000}"#).unwrap();
    let replay = db
        .register_retention_generation(
            "system",
            "original",
            &equivalent,
            &manage(),
            Deadline::unbounded(),
        )
        .unwrap();
    let mut expected = original;
    expected.idempotent_replay = true;
    assert_eq!(replay.view(), &expected);
    let mut expected_failed = failed;
    expected_failed.idempotent_replay = true;
    assert_eq!(
        mark_failed(&db, "explicit-fail", 1).unwrap().view(),
        &expected_failed
    );
    assert_eq!(durable(&db), before);
    drop(replay);
    assert_eq!(memory(&db).usage().used, 0);
}

#[test]
fn request_operation_subject_policy_and_context_drift_do_not_write() {
    let (root, db) = fixture(0);
    drop(register(&db, "shared-key").unwrap());
    let before = durable(&db);
    let files = disk(root.path());
    for scope in [
        RetentionManageScope::new("other", 7, [3; 32]).unwrap(),
        RetentionManageScope::new("actual-admin", 8, [3; 32]).unwrap(),
        RetentionManageScope::new("actual-admin", 7, [4; 32]).unwrap(),
    ] {
        assert!(matches!(
            db.register_retention_generation(
                "system",
                "shared-key",
                &register_request(),
                &scope,
                Deadline::unbounded()
            ),
            Err(Error::Conflict(_))
        ));
    }
    let mut changed = register_request();
    changed.deadline_ms = 999;
    assert!(matches!(
        db.register_retention_generation(
            "system",
            "shared-key",
            &changed,
            &manage(),
            Deadline::unbounded()
        ),
        Err(Error::Conflict(_))
    ));
    changed = serde_json::from_str(
        r#"{"provider":"retention.paged","options":{"version":1,"data":{"maximum_records":1024}}}"#,
    )
    .unwrap();
    assert!(matches!(
        db.register_retention_generation(
            "system",
            "shared-key",
            &changed,
            &manage(),
            Deadline::unbounded()
        ),
        Err(Error::Conflict(_))
    ));
    assert!(matches!(
        mark_failed(&db, "shared-key", 1),
        Err(Error::Conflict(_))
    ));
    assert_eq!(durable(&db), before);
    assert_eq!(disk(root.path()), files);
    assert_eq!(memory(&db).usage().used, 0);
}

#[test]
fn empty_head_rejection_leaves_key_available_and_allocates_no_generation() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
    let before = disk(root.path());
    assert!(
        matches!(register(&db, "empty"), Err(Error::CodedConflict { ref code, .. }) if code == "RETENTION_SOURCE_NOT_READY")
    );
    assert_eq!(db.wal.lock().unwrap().snapshot().head, 0);
    assert_eq!(disk(root.path()), before);
    db.ingest("tenant-a", "seed", crate::engine::tests::input())
        .unwrap();
    assert_eq!(register(&db, "empty").unwrap().view().generation, 1);
}

#[test]
fn busy_expired_invalid_and_memory_pressure_are_zero_durable_side_effects() {
    let (root, db) = fixture(0);
    let before = durable(&db);
    let files = disk(root.path());
    let held = db.lock_commit().unwrap();
    assert!(
        matches!(register(&db, "retry"), Err(Error::Backpressure { ref code, .. }) if code == "RETENTION_WRITE_BUSY")
    );
    drop(held);
    assert!(matches!(
        db.register_retention_generation(
            "system",
            "retry",
            &register_request(),
            &manage(),
            Deadline::after(Duration::ZERO)
        ),
        Err(Error::DeadlineExceeded)
    ));
    for key in ["", " space", "control\n", &"x".repeat(513)] {
        assert!(register(&db, key).is_err());
    }
    let busy = memory(&db).reserve(memory(&db).usage().limit).unwrap();
    assert!(matches!(
        register(&db, "retry"),
        Err(Error::Backpressure { .. })
    ));
    drop(busy);
    for options in [
        r#"{"version":2}"#,
        r#"{"version":1,"generation":1}"#,
        r#"{"version":1,"locator":{"maximum_file_bytes":256}}"#,
    ] {
        let request = RetentionRegisterRequest {
            options: serde_json::value::RawValue::from_string(options.into()).unwrap(),
            ..register_request()
        };
        assert!(
            db.register_retention_generation(
                "system",
                "retry",
                &request,
                &manage(),
                Deadline::unbounded()
            )
            .is_err()
        );
    }
    assert_eq!(durable(&db), before);
    assert_eq!(disk(root.path()), files);
    assert_eq!(memory(&db).usage().used, 0);
    assert_eq!(register(&db, "retry").unwrap().view().generation, 1);
}

#[test]
fn system_scope_is_required_before_bad_key_body_and_generation() {
    let (_root, db) = fixture(0);
    let mut request = register_request();
    request.deadline_ms = 0;
    assert!(matches!(
        db.register_retention_generation(
            "tenant-a",
            "",
            &request,
            &manage(),
            Deadline::unbounded()
        ),
        Err(Error::Forbidden)
    ));
    assert!(matches!(
        db.fail_retention_generation(
            "tenant-a",
            0,
            "",
            &fail_request(),
            &manage(),
            Deadline::unbounded()
        ),
        Err(Error::Forbidden)
    ));
    for subject in ["", " leading", "line\n", &"s".repeat(129)] {
        assert!(RetentionManageScope::new(subject, 1, [0; 32]).is_err());
    }
    assert!(RetentionManageScope::new("valid", 0, [0; 32]).is_err());
    assert!(!format!("{:?}", manage()).contains("actual-admin"));
}

#[test]
fn native_receipt_keeps_its_fee_even_after_database_owner_drops() {
    let (_root, db) = fixture(0);
    let memory = memory(&db);
    let receipt = register(&db, "owned").unwrap();
    assert!(memory.usage().used >= 1024);
    let wire = serde_json::to_value(&receipt).unwrap();
    assert_eq!(wire["generation"], 1);
    drop(db);
    assert!(memory.usage().used >= 1024);
    drop(receipt);
    assert_eq!(memory.usage().used, 0);
}
