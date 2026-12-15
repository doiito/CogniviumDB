use super::*;
use crate::Error;
use crate::engine::{retention_runtime::RetentionRuntimePhase, test_config};
use crate::model::{ResourcePayload, ResourceWriteRequest};
use cognivium_retention_control_api::{
    RetentionBuildRequest, RetentionLifecycleState, RetentionRegisterRequest,
};
use cognivium_types::TenantId;
use std::{collections::BTreeMap, sync::atomic::Ordering, time::Duration};

mod deadline;
#[cfg(feature = "fault-injection")]
mod faults;
mod prefix;
#[cfg(all(unix, feature = "fault-injection"))]
pub(in crate::engine::retention_control) mod process;

fn scope() -> RetentionManageScope {
    RetentionManageScope::new("switch-admin", 7, [6; 32]).unwrap()
}
fn request(generation: u64, active: Option<u64>) -> RetentionSwitchRequest {
    RetentionSwitchRequest {
        generation,
        expected_active: active,
        limits: Default::default(),
    }
}
fn resource(id: &str) -> ResourceWriteRequest {
    ResourceWriteRequest {
        id: Some(id.into()),
        payload: ResourcePayload::Artifact {
            uri: format!("urn:{id}"),
            content_digest: format!("sha256:{id}00000000"),
            mime_type: "text/plain".into(),
            license: None,
            retention_class: Some("standard".into()),
            retention_until: Some(5000),
            legal_hold: false,
        },
        attributes: BTreeMap::new(),
        expected_version: None,
    }
}
fn fixture() -> (tempfile::TempDir, Database) {
    fixture_with_build_deadline(30_000)
}
fn fixture_with_build_deadline(build_deadline_ms: u64) -> (tempfile::TempDir, Database) {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
    db.upsert_resource("tenant", "seed", &resource("original"))
        .unwrap();
    ready_with_build_deadline(&db, 1, build_deadline_ms);
    (root, db)
}
fn ready(db: &Database, generation: u64) {
    ready_with_build_deadline(db, generation, 30_000);
}
fn ready_with_build_deadline(db: &Database, generation: u64, build_deadline_ms: u64) {
    let register: RetentionRegisterRequest = serde_json::from_str(
        r#"{"provider":"retention.paged","options":{"version":1},"deadline_ms":30000}"#,
    )
    .unwrap();
    assert_eq!(
        db.register_retention_generation(
            "system",
            &format!("register-{generation}"),
            &register,
            &scope(),
            Deadline::unbounded()
        )
        .unwrap()
        .view()
        .generation,
        generation
    );
    db.build_retention_generation(
        "system",
        generation,
        &format!("build-{generation}"),
        &RetentionBuildRequest {
            deadline_ms: build_deadline_ms,
            ..Default::default()
        },
        &scope(),
        Deadline::unbounded(),
    )
    .unwrap();
}
fn activate(
    db: &Database,
    key: &str,
    generation: u64,
    active: Option<u64>,
) -> RetentionWriteReceipt {
    db.activate_retention_generation(
        "system",
        key,
        &request(generation, active),
        &scope(),
        Deadline::unbounded(),
    )
    .unwrap()
}
fn pending<'a>(
    db: &'a Database,
    scope: &'a RetentionManageScope,
    key: &'a str,
    request: RetentionSwitchRequest,
) -> Box<SwitchSession<'a>> {
    match db
        .begin_retention_switch("system", key, request, scope, Deadline::unbounded(), false)
        .unwrap()
    {
        SwitchStart::Pending(session) => session,
        SwitchStart::Replay(_) => panic!("unexpected replay"),
    }
}
fn due(db: &Database) -> Vec<String> {
    let head = CommitSeq(db.metrics().unwrap().commit_seq);
    let provider = db.retention_runtime.active_provider_at(head).unwrap();
    provider
        .due_artifacts(
            &TenantId::parse("tenant").unwrap(),
            6000,
            None,
            100,
            &mut ResourceBudget::new(1000, 1024 * 1024, Deadline::after(Duration::from_secs(5))),
        )
        .unwrap()
        .iter()
        .map(|row| row.artifact_id.as_str().to_owned())
        .collect()
}

#[test]
fn native_ready_activation_installs_exact_control_commit_and_actual_subject() {
    let (_root, db) = fixture();
    let receipt = activate(&db, "activate", 1, None);
    assert_eq!(receipt.view().commit_seq, 4);
    assert_eq!(receipt.view().state, RetentionLifecycleState::Active);
    assert!(db.is_ready());
    let snapshot = db.retention_runtime.snapshot().unwrap();
    assert_eq!(snapshot.phase, RetentionRuntimePhase::Active);
    assert_eq!(snapshot.durable_head, Some(4));
    assert_eq!(snapshot.catch_up_applied_commits, 3);
    assert_eq!(due(&db), ["original"]);
    let state = db.state.read().unwrap();
    let active = state.catalog.retention_catalog.active().unwrap().unwrap();
    assert_eq!(active.watermark.delta_seq, CommitSeq(4));
    assert_eq!(active.activated_at, Some(CommitSeq(4)));
    let audit = state
        .delivery
        .audits
        .iter()
        .find(|a| a.commit_seq == 4)
        .unwrap();
    assert_eq!(audit.subject, "switch-admin");
    assert_eq!(audit.action, "retention.generation.activate");
    drop(state);
    drop(receipt);
    assert_eq!(db.retention_read_memory.usage().used, 0);
}

#[test]
fn native_two_generations_business_delta_and_retired_rollback_remain_current() {
    let (_root, db) = fixture();
    activate(&db, "first", 1, None);
    ready(&db, 2);
    let old = db
        .retention_runtime
        .active_provider_at(CommitSeq(6))
        .unwrap();
    activate(&db, "second", 2, Some(1));
    assert_eq!(old.watermark().delta_seq, CommitSeq(6));
    db.upsert_resource("tenant", "later", &resource("later"))
        .unwrap();
    let receipt = db
        .rollback_retention_generation(
            "system",
            "rollback",
            &request(1, Some(2)),
            &scope(),
            Deadline::unbounded(),
        )
        .unwrap();
    assert_eq!(receipt.view().commit_seq, 9);
    assert_eq!(db.retention_runtime.snapshot().unwrap().generation, Some(1));
    assert_eq!(due(&db), ["later", "original"]);
    assert_eq!(old.watermark().delta_seq, CommitSeq(6));
    assert!(db.is_ready());
    db.verify().unwrap();
}

#[test]
fn original_switch_receipt_replays_after_retirement_restart_and_backup() {
    let (root, db) = fixture();
    let original = activate(&db, "first", 1, None).view().clone();
    ready(&db, 2);
    activate(&db, "second", 2, Some(1));
    let permit = db.retention_runtime.try_admit_operation().unwrap();
    let mut expected = original;
    expected.idempotent_replay = true;
    assert_eq!(activate(&db, "first", 1, None).view(), &expected);
    drop(permit);
    let backup_root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup = backup_root.path().join("switched");
    db.backup(&backup).unwrap();
    db.checkpoint().unwrap();
    drop(db);
    for path in [root.path(), backup.as_path()] {
        let db = Database::open(test_config::bounded_database_fixture(path)).unwrap();
        assert_eq!(activate(&db, "first", 1, None).view(), &expected);
        assert_eq!(db.metrics().unwrap().commit_seq, 7);
        assert_eq!(db.retention_runtime.snapshot().unwrap().generation, Some(2));
        assert_eq!(due(&db), ["original"]);
        db.verify().unwrap();
    }
}

#[test]
fn completed_switch_replay_bypasses_commit_contention_but_new_write_does_not() {
    let (_root, db) = fixture();
    let original = activate(&db, "first", 1, None).view().clone();
    let head = db.metrics().unwrap().commit_seq;
    let guard = db.lock_commit().unwrap();
    let replay = db
        .activate_retention_generation(
            "system",
            "first",
            &request(1, None),
            &scope(),
            Deadline::unbounded(),
        )
        .unwrap();
    let mut expected = original;
    expected.idempotent_replay = true;
    assert_eq!(replay.view(), &expected);
    assert!(matches!(
        db.activate_retention_generation(
            "system",
            "second",
            &request(1, None),
            &scope(),
            Deadline::unbounded()
        ),
        Err(Error::Backpressure { ref code, .. }) if code == "RETENTION_WRITE_BUSY"
    ));
    assert_eq!(db.metrics().unwrap().commit_seq, head);
    drop(guard);
    assert!(db.is_ready());
}

#[test]
fn runtime_watermark_without_participant_completion_does_not_bypass_contention() {
    let (_root, db) = fixture();
    activate(&db, "first", 1, None);
    let head = db.metrics().unwrap().commit_seq;
    assert_eq!(
        db.retention_runtime.snapshot().unwrap().durable_head,
        Some(head)
    );
    db.retention_participant_completed_seq
        .store(head - 1, Ordering::Release);
    let guard = db.lock_commit().unwrap();
    assert!(matches!(
        db.activate_retention_generation(
            "system",
            "first",
            &request(1, None),
            &scope(),
            Deadline::unbounded()
        ),
        Err(Error::Backpressure { ref code, .. }) if code == "RETENTION_WRITE_BUSY"
    ));
    assert_eq!(db.metrics().unwrap().commit_seq, head);
    drop(guard);
}

#[test]
fn original_switch_key_rejects_semantic_limits_and_subject_drift() {
    let (_root, db) = fixture();
    activate(&db, "first", 1, None);
    let mut changed = request(1, None);
    changed.limits.maximum_tail_commits -= 1;
    assert!(
        db.activate_retention_generation(
            "system",
            "first",
            &changed,
            &scope(),
            Deadline::unbounded()
        )
        .is_err()
    );
    let foreign = RetentionManageScope::new("another-admin", 7, [6; 32]).unwrap();
    assert!(
        db.activate_retention_generation(
            "system",
            "first",
            &request(1, None),
            &foreign,
            Deadline::unbounded()
        )
        .is_err()
    );
    assert_eq!(db.metrics().unwrap().commit_seq, 4);
    assert!(db.is_ready());
}

#[test]
fn cas_and_lifecycle_refusals_do_not_open_artifacts_or_commit() {
    let (_root, db) = fixture();
    let manage = scope();
    for (req, rollback) in [(request(1, Some(2)), false), (request(1, Some(2)), true)] {
        let before = db.resource_governor.device_io().snapshot().unwrap();
        let result = db.begin_retention_switch(
            "system",
            "invalid",
            req,
            &manage,
            Deadline::unbounded(),
            rollback,
        );
        assert!(result.is_err());
        assert_eq!(db.resource_governor.device_io().snapshot().unwrap(), before);
        assert_eq!(db.metrics().unwrap().commit_seq, 3);
        assert_eq!(db.retention_read_memory.usage().used, 0);
    }
    activate(&db, "first", 1, None);
    assert!(
        db.activate_retention_generation(
            "system",
            "active-again",
            &request(1, None),
            &scope(),
            Deadline::unbounded()
        )
        .is_err()
    );
}

#[test]
fn shared_permit_and_commit_contention_refuse_before_preparation() {
    let (_root, db) = fixture();
    let permit = db.retention_runtime.try_admit_operation().unwrap();
    let error = db
        .activate_retention_generation(
            "system",
            "busy",
            &request(1, None),
            &scope(),
            Deadline::unbounded(),
        )
        .unwrap_err();
    assert!(matches!(error, Error::Backpressure { .. }));
    drop(permit);
    let guard = db.lock_commit().unwrap();
    assert!(matches!(
        db.activate_retention_generation(
            "system",
            "busy",
            &request(1, None),
            &scope(),
            Deadline::unbounded()
        ),
        Err(Error::Backpressure { .. })
    ));
    drop(guard);
    assert_eq!(db.metrics().unwrap().commit_seq, 3);
    activate(&db, "busy", 1, None);
}

#[test]
fn preparation_is_invisible_and_one_business_suffix_is_applied_before_control() {
    let (_root, db) = fixture();
    let manage = scope();
    let mut session = pending(&db, &manage, "interleaved", request(1, None));
    session.prepare().unwrap();
    assert_eq!(db.metrics().unwrap().commit_seq, 3);
    assert_eq!(
        db.retention_runtime.snapshot().unwrap().phase,
        RetentionRuntimePhase::Unavailable
    );
    db.upsert_resource("tenant", "later", &resource("later"))
        .unwrap();
    assert_eq!(session.commit().unwrap().view().commit_seq, 5);
    assert_eq!(due(&db), ["later", "original"]);
    assert!(db.is_ready());
}

#[test]
fn excessive_tail_refuses_without_durable_switch_and_same_key_can_retry() {
    let (_root, db) = fixture();
    let manage = scope();
    let mut req = request(1, None);
    req.limits.maximum_tail_commits = 1;
    let mut session = pending(&db, &manage, "limited", req);
    session.prepare().unwrap();
    for id in ["later-a", "later-b"] {
        db.upsert_resource("tenant", id, &resource(id)).unwrap();
    }
    assert!(
        matches!(session.commit(), Err(Error::Backpressure { code, .. }) if code == "RETENTION_CATCH_UP_LIMIT")
    );
    assert_eq!(db.metrics().unwrap().commit_seq, 5);
    assert!(
        db.state
            .read()
            .unwrap()
            .catalog
            .retention_catalog
            .active()
            .unwrap()
            .is_none()
    );
    assert!(db.is_ready());
    drop(session);
    assert_eq!(db.retention_read_memory.usage().used, 0);
    assert_eq!(
        db.activate_retention_generation(
            "system",
            "limited",
            &req,
            &scope(),
            Deadline::unbounded()
        )
        .unwrap()
        .view()
        .commit_seq,
        6
    );
}

#[test]
fn zero_work_candidate_failure_does_not_install_or_leak_permit() {
    let (_root, db) = fixture();
    let mut req = request(1, None);
    req.limits.maximum_candidates = 1;
    assert!(
        db.activate_retention_generation("system", "small", &req, &scope(), Deadline::unbounded())
            .is_err()
    );
    assert_eq!(db.metrics().unwrap().commit_seq, 3);
    assert_eq!(db.retention_read_memory.usage().used, 0);
    assert!(db.is_ready());
    activate(&db, "normal", 1, None);
}

#[test]
fn catalog_failure_after_preparation_refuses_before_any_suffix_or_switch_commit() {
    let (_root, db) = fixture();
    let manage = scope();
    let mut session = pending(&db, &manage, "catalog-drift", request(1, None));
    session.prepare().unwrap();
    db.fail_retention_generation(
        "system",
        1,
        "failed-ready",
        &cognivium_retention_control_api::RetentionFailRequest {
            failure_code: "ADMIN_CANCELLED".into(),
            deadline_ms: 30_000,
        },
        &manage,
        Deadline::unbounded(),
    )
    .unwrap();
    let before = session.io.receipt().unwrap();
    assert!(
        matches!(session.commit(), Err(Error::CodedConflict { code, .. }) if code == "RETENTION_SWITCH_CAS")
    );
    assert_eq!(session.io.receipt().unwrap(), before);
    assert_eq!(db.metrics().unwrap().commit_seq, 4);
    assert!(db.is_ready());
    drop(session);
    assert_eq!(db.retention_read_memory.usage().used, 0);
}

#[test]
fn retired_provider_destruction_is_owned_outside_database_commit_guard() {
    let (_root, db) = fixture();
    activate(&db, "first", 1, None);
    ready(&db, 2);
    let old = db
        .retention_runtime
        .active_provider_at(CommitSeq(6))
        .unwrap();
    let weak = std::sync::Arc::downgrade(&old);
    drop(old);
    let manage = scope();
    let mut session = pending(&db, &manage, "second", request(2, Some(1)));
    session.prepare().unwrap();
    session.commit().unwrap();
    assert!(session.retired.is_some());
    assert!(weak.upgrade().is_some());
    let released_commit_guard = db.try_lock_commit().unwrap();
    assert!(weak.upgrade().is_some());
    drop(released_commit_guard);
    drop(session);
    assert!(weak.upgrade().is_none());
    assert_eq!(db.retention_read_memory.usage().used, 0);
}
