use super::*;

#[test]
fn prepared_activation_reuses_provider_and_original_switch_idempotency_contract() {
    let (root, db) = ready(1, true);
    let scope = manage();
    let caught = prepare(&db, 1);
    let provider = std::sync::Arc::downgrade(&caught.candidate.provider);
    commit(&db, 1);
    let caught = caught.advance().unwrap();
    let head = caught.response().unwrap().observed_head;
    let receipt = caught.activate("prepared-first", None, &scope).unwrap();
    assert_eq!(receipt.view().commit_seq, head + 1);
    let active = db
        .retention_runtime
        .active_provider_at(CommitSeq(head + 1))
        .unwrap();
    assert!(std::sync::Weak::ptr_eq(
        &provider,
        &std::sync::Arc::downgrade(&active)
    ));
    let mut expected = receipt.view().clone();
    expected.idempotent_replay = true;
    drop(receipt);
    drop(active);
    let request = RetentionSwitchRequest {
        generation: 1,
        expected_active: None,
        limits: Default::default(),
    };
    assert_eq!(
        db.activate_retention_generation(
            "system",
            "prepared-first",
            &request,
            &scope,
            Deadline::unbounded()
        )
        .unwrap()
        .view(),
        &expected
    );
    drop(db);
    let db = reopen(root.path());
    assert_eq!(
        db.activate_retention_generation(
            "system",
            "prepared-first",
            &request,
            &scope,
            Deadline::unbounded()
        )
        .unwrap()
        .view(),
        &expected
    );
    db.verify().unwrap();
}

#[test]
fn prepared_retired_rollback_reuses_candidate_and_keeps_old_reader_lease_valid() {
    let (_root, db) = ready(2, true);
    let scope = manage();
    activate(&db, 1, None);
    activate(&db, 2, Some(1));
    let old = db
        .retention_runtime
        .active_provider_at(CommitSeq(db.metrics().unwrap().commit_seq))
        .unwrap();
    let caught = prepare(&db, 1);
    let identity = std::sync::Arc::downgrade(&caught.candidate.provider);
    let receipt = caught.rollback("prepared-back", 2, &scope).unwrap();
    let active = db
        .retention_runtime
        .active_provider_at(CommitSeq(receipt.view().commit_seq))
        .unwrap();
    assert!(std::sync::Weak::ptr_eq(
        &identity,
        &std::sync::Arc::downgrade(&active)
    ));
    assert_eq!(old.descriptor().generation, Generation(2));
    assert_eq!(due(old.as_ref()), ["inspection-artifact"]);
    assert_eq!(due(active.as_ref()), ["inspection-artifact"]);
    db.verify().unwrap();
}

#[test]
fn role_scope_cas_and_tail_failures_do_not_commit_or_install() {
    let (_root, db) = ready(1, true);
    let scope = manage();
    let head = db.metrics().unwrap().commit_seq;
    let foreign = RetentionManageScope::new("other", 7, [8; 32]).unwrap();
    assert!(prepare(&db, 1).activate("foreign", None, &foreign).is_err());
    assert!(prepare(&db, 1).rollback("wrong-role", 2, &scope).is_err());
    assert!(
        prepare(&db, 1)
            .activate("wrong-cas", Some(999), &scope)
            .is_err()
    );
    let caught = db
        .catch_up_retention_generation(
            "system",
            &RetentionCatchUpRequest {
                generation: 1,
                limits: RetentionSwitchLimits {
                    maximum_tail_commits: 1,
                    ..Default::default()
                },
            },
            &scope,
            Deadline::unbounded(),
        )
        .unwrap();
    commit(&db, 1);
    commit(&db, 2);
    assert!(caught.activate("tail", None, &scope).is_err());
    assert_eq!(db.metrics().unwrap().commit_seq, head + 2);
    assert!(db.retention_runtime.active_provider().unwrap().is_none());
    drop(db.retention_runtime.try_admit_operation().unwrap());
    assert_eq!(db.retention_read_memory.usage().used, 0);
}

#[test]
fn active_refresh_replaces_only_volatile_instance_and_preserves_catalog_audit_head() {
    let (root, db) = ready(1, true);
    activate(&db, 1, None);
    let head = db.metrics().unwrap().commit_seq;
    let files = namespace_bytes(root.path());
    let catalog = db
        .state
        .read()
        .unwrap()
        .catalog
        .retention_catalog
        .active()
        .unwrap();
    let old = db
        .retention_runtime
        .active_provider_at(CommitSeq(head))
        .unwrap();
    let caught = prepare(&db, 1);
    let new = std::sync::Arc::downgrade(&caught.candidate.provider);
    let receipt = caught.refresh_active().unwrap();
    assert_eq!(receipt.view().observed_head, head);
    assert_eq!(receipt.view().device_write_bytes, 0);
    assert_eq!(db.retention_read_memory.usage().used, 4096);
    let installed = db
        .retention_runtime
        .active_provider_at(CommitSeq(head))
        .unwrap();
    assert!(std::sync::Weak::ptr_eq(
        &new,
        &std::sync::Arc::downgrade(&installed)
    ));
    assert!(!std::sync::Arc::ptr_eq(&old, &installed));
    assert_eq!(due(old.as_ref()), due(installed.as_ref()));
    assert_eq!(
        db.state
            .read()
            .unwrap()
            .catalog
            .retention_catalog
            .active()
            .unwrap(),
        catalog
    );
    assert_eq!(db.metrics().unwrap().commit_seq, head);
    assert_eq!(namespace_bytes(root.path()), files);
    drop(receipt);
    assert_eq!(db.retention_read_memory.usage().used, 0);
    db.verify().unwrap();
}

#[test]
fn refresh_tail_role_readonly_and_fence_do_not_override_runtime() {
    let (root, db) = ready(1, true);
    assert!(prepare(&db, 1).refresh_active().is_err());
    activate(&db, 1, None);
    let caught = db
        .catch_up_retention_generation(
            "system",
            &RetentionCatchUpRequest {
                generation: 1,
                limits: RetentionSwitchLimits {
                    maximum_tail_commits: 1,
                    ..Default::default()
                },
            },
            &manage(),
            Deadline::unbounded(),
        )
        .unwrap();
    commit(&db, 1);
    commit(&db, 2);
    let old = db
        .retention_runtime
        .active_provider_at(CommitSeq(db.metrics().unwrap().commit_seq))
        .unwrap();
    assert!(caught.refresh_active().is_err());
    assert!(std::sync::Arc::ptr_eq(
        &old,
        &db.retention_runtime
            .active_provider_at(CommitSeq(db.metrics().unwrap().commit_seq))
            .unwrap()
    ));
    drop(old);
    drop(db);
    let db = reopen_readonly(root.path());
    assert!(prepare(&db, 1).refresh_active().is_err());
    drop(db);
    let db = reopen(root.path());
    let caught = prepare(&db, 1);
    db.retention_runtime
        .fence(&Error::Conflict("test fence".into()))
        .unwrap();
    assert!(caught.refresh_active().is_err());
    assert_eq!(
        db.retention_runtime.snapshot().unwrap().phase,
        crate::RetentionRuntimePhase::Fenced
    );
    drop(db.retention_runtime.try_admit_operation().unwrap());
}

#[test]
fn refreshed_old_instance_destruction_belongs_outside_commit_and_runtime_locks() {
    let (_root, db) = ready(1, true);
    activate(&db, 1, None);
    let weak = std::sync::Arc::downgrade(
        &db.retention_runtime
            .active_provider_at(CommitSeq(db.metrics().unwrap().commit_seq))
            .unwrap(),
    );
    let caught = prepare(&db, 1);
    let certified = caught
        .candidate
        .certify_refresh(
            &db.storage,
            db.retention_runtime.factory_registry().memory(),
            &caught.session.work,
        )
        .unwrap();
    let guard = db.try_lock_commit().unwrap();
    let retired = db
        .retention_runtime
        .install_refreshed(&mut Some(certified))
        .unwrap();
    drop(guard);
    assert!(weak.upgrade().is_some());
    drop(db.try_lock_commit().unwrap());
    assert!(db.retention_runtime.read_status().is_ok());
    drop(retired);
    assert!(weak.upgrade().is_none());
}

#[test]
fn active_refresh_catches_actual_suffix_but_does_not_add_a_control_commit() {
    let (root, db) = ready(1, true);
    activate(&db, 1, None);
    let caught = prepare(&db, 1);
    let initial = caught.response().unwrap();
    commit(&db, 1);
    let head = db.metrics().unwrap().commit_seq;
    let files = namespace_bytes(root.path());
    let receipt = caught.refresh_active().unwrap();
    assert_eq!(receipt.view().observed_head, head);
    assert_eq!(receipt.view().applied_commits, initial.applied_commits + 1);
    assert_eq!(
        receipt.view().examined_commits,
        initial.examined_commits + 1
    );
    assert_eq!(db.metrics().unwrap().commit_seq, head);
    assert_eq!(namespace_bytes(root.path()), files);
    assert_eq!(
        due(db
            .retention_runtime
            .active_provider_at(CommitSeq(head))
            .unwrap()
            .as_ref()),
        ["inspection-artifact"],
    );
    db.verify().unwrap();
}

#[test]
fn refresh_certificate_rejects_foreign_identity_or_replenished_parent_ledger() {
    for foreign_identity in [false, true] {
        let (_root, db) = ready(1, true);
        activate(&db, 1, None);
        let mut caught = prepare(&db, 1);
        let old = db
            .retention_runtime
            .active_provider_at(CommitSeq(caught.session.head.0))
            .unwrap();
        if foreign_identity {
            caught.candidate.catalog_record.provider_config.push(0);
        } else {
            caught.session.work = ResourceBudget::new(
                caught.session.work.remaining_candidates() + 1,
                caught.session.work.remaining_io_bytes(),
                caught.session.work.deadline(),
            );
        }
        assert!(
            caught
                .candidate
                .certify_refresh(
                    &db.storage,
                    db.retention_runtime.factory_registry().memory(),
                    &caught.session.work,
                )
                .is_err()
        );
        drop(caught.session);
        let current = db
            .retention_runtime
            .active_provider_at(CommitSeq(db.metrics().unwrap().commit_seq))
            .unwrap();
        assert!(std::sync::Arc::ptr_eq(&old, &current));
        assert_eq!(db.retention_read_memory.usage().used, 0);
        drop(db.retention_runtime.try_admit_operation().unwrap());
    }
}
