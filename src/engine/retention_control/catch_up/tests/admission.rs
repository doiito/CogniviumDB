use super::*;

#[test]
fn invalid_admission_has_zero_scoped_io_and_no_retained_ownership() {
    let (_root, db) = ready(1, true);
    let io = super::super::super::inspection::observe_io(
        &db,
        Default::default(),
        Deadline::after(Duration::from_secs(5)),
        true,
    )
    .unwrap();
    run_engine(&io, || {
        assert!(matches!(
            db.catch_up_retention_generation(
                "tenant-a",
                &request(1),
                &manage(),
                Deadline::unbounded()
            ),
            Err(Error::Forbidden)
        ));
        for generation in [0, 2] {
            assert!(
                db.catch_up_retention_generation(
                    "system",
                    &request(generation),
                    &manage(),
                    Deadline::unbounded()
                )
                .is_err()
            );
        }
        for limits in [
            RetentionSwitchLimits {
                maximum_candidates: 0,
                ..Default::default()
            },
            RetentionSwitchLimits {
                maximum_tail_commits: 65,
                ..Default::default()
            },
            RetentionSwitchLimits {
                deadline_ms: db.config.retention_runtime.open_timeout_millis + 1,
                ..Default::default()
            },
        ] {
            assert!(
                db.catch_up_retention_generation(
                    "system",
                    &RetentionCatchUpRequest {
                        generation: 1,
                        limits
                    },
                    &manage(),
                    Deadline::unbounded()
                )
                .is_err()
            );
        }
        assert!(
            db.catch_up_retention_generation(
                "system",
                &request(1),
                &manage(),
                Deadline::after(Duration::ZERO)
            )
            .is_err()
        );
        Ok(())
    })
    .unwrap();
    let receipt = io.seal().unwrap();
    assert_eq!(receipt.metadata_operations, 0);
    assert_eq!(receipt.admitted_data_bytes, 0);
    assert_eq!(db.retention_read_memory.usage().used, 0);
}

#[test]
fn building_failed_and_lock_or_shared_permit_busy_refuse_without_releasing_other_owner() {
    let (_root, db) = ready(1, true);
    register(&db, 2);
    assert!(
        db.catch_up_retention_generation("system", &request(2), &manage(), Deadline::unbounded())
            .is_err()
    );
    db.fail_retention_generation(
        "system",
        2,
        "failed-admission",
        &crate::RetentionFailRequest {
            failure_code: "CANCELLED".into(),
            deadline_ms: 30000,
        },
        &manage(),
        Deadline::unbounded(),
    )
    .unwrap();
    assert!(matches!(
        db.catch_up_retention_generation("system", &request(2), &manage(), Deadline::unbounded()),
        Err(Error::CodedConflict { code, .. }) if code == "RETENTION_CATCH_UP_LIFECYCLE"
    ));
    let permit = db.retention_runtime.try_admit_operation().unwrap();
    assert!(
        db.catch_up_retention_generation("system", &request(1), &manage(), Deadline::unbounded())
            .is_err()
    );
    assert!(db.retention_runtime.try_admit_operation().is_err());
    drop(permit);
    let state = db.state.write().unwrap();
    assert!(matches!(
        db.catch_up_retention_generation("system", &request(1), &manage(), Deadline::unbounded()),
        Err(Error::Backpressure { .. })
    ));
    drop(state);
    drop(prepare(&db, 1));
}

#[test]
fn readonly_replica_can_observe_and_advance_but_cannot_switch() {
    let (root, db) = ready(1, true);
    let head = db.metrics().unwrap().commit_seq;
    drop(db);
    let db = reopen_readonly(root.path());
    let scope = manage();
    let caught = prepare(&db, 1).advance().unwrap();
    assert_eq!(caught.response().unwrap().observed_head, head);
    assert!(
        caught
            .activate("readonly-activation", None, &scope)
            .is_err()
    );
    assert_eq!(db.metrics().unwrap().commit_seq, head);
    drop(db.retention_runtime.try_admit_operation().unwrap());
}
