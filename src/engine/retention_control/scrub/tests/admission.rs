use super::*;
use cognivium_retention_control_api::RetentionInspectionLimits;
use std::time::Duration;

fn io_counts(db: &Database) -> (u64, u64, u64) {
    let state = db.resource_governor.device_io().snapshot().unwrap();
    state.classes.values().fold((0, 0, 0), |sum, value| {
        (
            sum.0 + value.data_admitted_total,
            sum.1 + value.admitted_bytes_total,
            sum.2 + value.metadata_admitted_total,
        )
    })
}

#[test]
fn invalid_scope_generation_deadline_and_server_limits_precede_all_io() {
    let (_root, db) = ready(1, true);
    let before = io_counts(&db);
    assert!(matches!(
        db.scrub_retention_generation(
            "tenant-a",
            0,
            &Default::default(),
            &manage(),
            Deadline::unbounded()
        ),
        Err(Error::Forbidden)
    ));
    assert!(scrub(&db, 0).is_err());
    assert!(matches!(scrub(&db, 999), Err(Error::NotFound)));
    assert!(matches!(
        db.scrub_retention_generation(
            "system",
            1,
            &Default::default(),
            &manage(),
            Deadline::after(Duration::ZERO)
        ),
        Err(Error::DeadlineExceeded)
    ));
    for limits in [
        RetentionInspectionLimits {
            maximum_candidates: 0,
            ..Default::default()
        },
        RetentionInspectionLimits {
            maximum_candidates: u64::MAX,
            ..Default::default()
        },
        RetentionInspectionLimits {
            maximum_logical_io_bytes: u64::MAX,
            ..Default::default()
        },
        RetentionInspectionLimits {
            maximum_device_io_bytes: u64::MAX,
            ..Default::default()
        },
        RetentionInspectionLimits {
            maximum_metadata_operations: u64::MAX,
            ..Default::default()
        },
        RetentionInspectionLimits {
            deadline_ms: u64::MAX,
            ..Default::default()
        },
    ] {
        assert!(
            db.scrub_retention_generation(
                "system",
                1,
                &RetentionScrubRequest { limits },
                &manage(),
                Deadline::unbounded()
            )
            .is_err()
        );
    }
    assert_eq!(io_counts(&db), before);
    assert_eq!(db.retention_read_memory.usage().used, 0);
}

#[test]
fn building_and_failed_targets_are_not_opened_or_repaired() {
    let (_root, db) = ready(0, true);
    register(&db, 1);
    let before = io_counts(&db);
    assert!(scrub(&db, 1).is_err());
    assert_eq!(io_counts(&db), before);
    db.fail_retention_generation(
        "system",
        1,
        "inspection-fail-building",
        &RetentionFailRequest {
            failure_code: "BUILD_FAILED".into(),
            deadline_ms: 30_000,
        },
        &manage(),
        Deadline::unbounded(),
    )
    .unwrap();
    let before = io_counts(&db);
    assert!(scrub(&db, 1).is_err());
    assert_eq!(io_counts(&db), before);
}

#[test]
fn reclaimed_target_is_rejected_before_opening_remaining_bytes() {
    let (_root, db) = ready(2, true);
    activate(&db, 1, None);
    activate(&db, 2, Some(1));
    crate::engine::retention_catalog_tests::commit(
        &db,
        "inspection-reclaim-1",
        crate::engine::IntegrationOperation::ReclaimRetentionGenerations {
            reclamation: cognivium_retention_catalog::RetentionReclamation {
                generations: vec![Generation(1)],
                commit_seq: cognivium_types::CommitSeq(db.metrics().unwrap().commit_seq + 1),
            },
        },
    );
    let before = io_counts(&db);
    assert!(matches!(
        scrub(&db, 1),
        Err(Error::CodedConflict { ref code, .. }) if code == "RETENTION_SCRUB_LIFECYCLE"
    ));
    assert_eq!(io_counts(&db), before);
    assert_eq!(db.retention_read_memory.usage().used, 0);
    assert!(scrub(&db, 2).unwrap().view().full_artifact);
}

#[test]
fn budgets_below_declared_artifact_size_refuse_without_metadata_io() {
    let (_root, db) = ready(1, true);
    let bytes = binding(&db, 1).total_bytes;
    assert!(bytes > 1);
    let before = io_counts(&db);
    for limits in [
        RetentionInspectionLimits {
            maximum_logical_io_bytes: bytes - 1,
            ..Default::default()
        },
        RetentionInspectionLimits {
            maximum_device_io_bytes: bytes - 1,
            ..Default::default()
        },
    ] {
        assert!(
            db.scrub_retention_generation(
                "system",
                1,
                &RetentionScrubRequest { limits },
                &manage(),
                Deadline::unbounded()
            )
            .is_err()
        );
    }
    assert_eq!(io_counts(&db), before);
    assert_eq!(db.retention_read_memory.usage().used, 0);
    drop(db.retention_runtime.try_admit_operation().unwrap());
}

#[test]
fn busy_shared_permit_state_and_response_parent_refuse_before_io() {
    let (_root, db) = ready(1, true);
    let before = io_counts(&db);
    let permit = db.retention_runtime.try_admit_operation().unwrap();
    assert!(
        matches!(scrub(&db, 1), Err(Error::Backpressure { ref code, .. }) if code == "RETENTION_OPERATION_BUSY")
    );
    drop(permit);
    let state = db.state.write().unwrap();
    assert!(
        matches!(scrub(&db, 1), Err(Error::Backpressure { ref code, .. }) if code == "RETENTION_INSPECTION_BUSY")
    );
    drop(state);
    let reservation = db
        .retention_read_memory
        .reserve(db.retention_read_memory.usage().limit)
        .unwrap();
    assert!(
        matches!(scrub(&db, 1), Err(Error::Backpressure { ref code, .. }) if code == "RETENTION_READ_MEMORY")
    );
    drop(reservation);
    assert_eq!(db.retention_read_memory.usage().used, 0);
    assert_eq!(io_counts(&db), before);
}

#[test]
fn registry_parent_exhaustion_and_expiration_release_preparation_without_io() {
    let (_root, db) = ready(1, true);
    let before = io_counts(&db);
    let mut session = session(&db, 1);
    let parent = db.resource_governor.retained_memory();
    let exhausted = parent
        .reserve(parent.usage().limit - parent.usage().used)
        .unwrap();
    let io = session.io.clone();
    assert!(run_engine(&io, || session.open()).is_err());
    drop(exhausted);
    session
        .work
        .tighten_deadline(Deadline::after(Duration::ZERO));
    assert!(matches!(session.revalidate(), Err(Error::DeadlineExceeded)));
    assert!(matches!(session.open(), Err(Error::DeadlineExceeded)));
    drop(io);
    drop(session);
    assert_eq!(io_counts(&db), before);
    assert_eq!(db.retention_read_memory.usage().used, 0);
    drop(db.retention_runtime.try_admit_operation().unwrap());
}

#[test]
fn failed_metadata_budget_does_not_leave_shared_pin_or_permit() {
    let (_root, db) = ready(1, true);
    let request = RetentionScrubRequest {
        limits: RetentionInspectionLimits {
            maximum_metadata_operations: 1,
            ..Default::default()
        },
    };
    assert!(
        db.scrub_retention_generation("system", 1, &request, &manage(), Deadline::unbounded())
            .is_err()
    );
    assert_eq!(db.retention_read_memory.usage().used, 0);
    drop(db.retention_runtime.try_admit_operation().unwrap());
    drop(claim(&db, 1).unwrap());
    assert!(scrub(&db, 1).unwrap().view().full_artifact);
}
