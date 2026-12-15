use super::*;
use crate::engine::object_policy::readiness::set_check_hook;

fn check(db: &Database, source: &DirectorySecurityAnchors) -> Result<()> {
    db.check_current_object_security_anchor(
        "tenant-a",
        &authority(),
        source,
        Deadline::after(Duration::from_secs(30)),
    )
}

#[test]
fn actual_health_is_current_staged_and_active_without_io_or_retained_memory_growth() {
    let (_root, db, source) = fixture();
    let io = db.resource_governor.device_io().snapshot().unwrap();
    let memory = db.resource_governor.retained_memory().usage();
    for _ in 0..64 {
        check(&db, &source).unwrap();
    }
    assert_eq!(db.resource_governor.device_io().snapshot().unwrap(), io);
    assert_eq!(db.resource_governor.retained_memory().usage(), memory);
    let request = serde_json::from_value(serde_json::json!({"id":"business",
        "payload":{"kind":"resource","iri":"urn:business","scope":"test"}}))
    .unwrap();
    db.upsert_resource("tenant-b", "business", &request)
        .unwrap();
    check(&db, &source).unwrap();
    publish(&db, 2);
    assert!(
        matches!(check(&db,&source),Err(Error::CodedConflict{code,..}) if code=="OBJECT_SECURITY_ANCHOR_STAGED")
    );
    db.activate_object_security_anchor(
        &principal(),
        &authority(),
        source.clone(),
        &mut work(),
        30_000,
    )
    .unwrap();
    check(&db, &source).unwrap();
    let stranger =
        ObjectPolicyPrincipal::authenticated("tenant-a", "stranger", 7, [0x51; 32], scope())
            .unwrap();
    assert!(matches!(
        db.current_active_object_security(&stranger, source, 30_000),
        Err(Error::Forbidden)
    ));
}

#[test]
fn health_rejects_foreign_parent_authority_tenant_and_cold_cache_without_bootstrap() {
    let (root, db, source) = fixture();
    let other = Database::open(test_config::bounded_database_fixture(
        &root.path().join("other"),
    ))
    .unwrap();
    assert!(check(&other, &source).is_err());
    assert!(
        db.check_current_object_security_anchor(
            "tenant-a",
            &ObjectSecurityAnchorAuthority::trusted_host("other").unwrap(),
            &source,
            work().deadline()
        )
        .is_err()
    );
    for tenant in ["tenant-b", "", "bad\ntenant"] {
        assert!(
            db.check_current_object_security_anchor(
                tenant,
                &authority(),
                &source,
                work().deadline()
            )
            .is_err()
        );
    }
    let cold = db
        .open_object_security_anchor_source(
            &root.path().join("source"),
            &authority(),
            Duration::from_secs(30),
            &mut work(),
        )
        .unwrap();
    assert!(check(&db, &cold).is_err());
    cold.refresh_tenant("tenant-a", &mut work()).unwrap();
    check(&db, &cold).unwrap();
    // The same concrete source reopened for another actual parent cannot invent
    // that database's missing native authority registration.
    publish(&other, 1);
    let unbound = other
        .open_object_security_anchor_source(
            &root.path().join("source"),
            &authority(),
            Duration::from_secs(30),
            &mut work(),
        )
        .unwrap();
    unbound.refresh_tenant("tenant-a", &mut work()).unwrap();
    assert!(check(&other, &unbound).is_err());
}

#[test]
fn native_progress_during_health_observation_is_rejected_by_the_final_full_head_fence() {
    let (_root, db, source) = fixture();
    set_check_hook(Box::new(|db| publish(db, 2)));
    assert!(
        matches!(check(&db,&source),Err(Error::CodedConflict{code,..}) if code=="OBJECT_SECURITY_ANCHOR_STAGED")
    );
    assert!(check(&db, &source).is_err());
}

#[test]
fn source_failure_and_same_value_recovery_require_fresh_health_and_do_not_revive_old_lease() {
    let (root, db, source) = fixture();
    let old = db
        .current_active_object_security(&principal(), source.clone(), 30_000)
        .unwrap();
    let head = fs::read_dir(root.path().join("source"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.is_dir())
        .unwrap()
        .join("HEAD");
    let saved = root.path().join("saved-head");
    fs::rename(&head, &saved).unwrap();
    assert!(source.refresh_tenant("tenant-a", &mut work()).is_err());
    assert!(check(&db, &source).is_err());
    fs::rename(&saved, &head).unwrap();
    source.refresh_tenant("tenant-a", &mut work()).unwrap();
    check(&db, &source).unwrap();
    assert!(old.verify_current(&db).is_err());
}

#[test]
fn health_keeps_original_scoped_observer_deadline_and_uses_no_io() {
    let (_root, db, source) = fixture();
    assert!(matches!(
        db.check_current_object_security_anchor(
            "tenant-a",
            &authority(),
            &source,
            Deadline::after(Duration::ZERO)
        ),
        Err(Error::DeadlineExceeded)
    ));
    let scope = db
        .resource_governor
        .device_io()
        .observe_scoped_read_operation(
            db.resource_governor.retained_memory(),
            cognivium_resource_governor::DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 1,
                maximum_metadata_operations: 1,
            },
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
    scope
        .run(|| {
            check(&db, &source).unwrap();
            Ok(())
        })
        .unwrap();
    assert_eq!(scope.receipt().unwrap().metadata_operations, 0);
    assert_eq!(scope.receipt().unwrap().completed_read_bytes, 0);
    let original = Deadline::after(Duration::from_millis(20));
    let scope = db
        .resource_governor
        .device_io()
        .observe_scoped_read_operation(
            db.resource_governor.retained_memory(),
            cognivium_resource_governor::DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 1,
                maximum_metadata_operations: 1,
            },
            original,
        )
        .unwrap();
    let error = scope
        .run(|| {
            set_check_hook(Box::new(|_| std::thread::sleep(Duration::from_millis(40))));
            assert!(matches!(check(&db, &source), Err(Error::DeadlineExceeded)));
            Ok(())
        })
        .unwrap_err();
    assert_eq!(error.code, "IO_OPERATION_DEADLINE");
    assert_eq!(scope.receipt().unwrap().metadata_operations, 0);
}

#[test]
fn native_busy_and_recovery_required_fail_closed_without_waiting_for_state_writer() {
    let (_root, db, source) = fixture();
    let writer = db.state.write().unwrap();
    assert!(
        matches!(check(&db,&source),Err(Error::Backpressure{code,..}) if code=="OBJECT_POLICY_READ_BUSY")
    );
    drop(writer);
    db.metrics.ready.store(false, Ordering::Release);
    assert!(matches!(
        check(&db, &source),
        Err(Error::RecoveryRequired { .. })
    ));
    db.metrics.ready.store(true, Ordering::Release);
    check(&db, &source).unwrap();
}

#[test]
fn restored_readonly_database_observes_existing_independent_authority_without_publishing() {
    let (root, db, source) = fixture();
    db.checkpoint().unwrap();
    drop(db);
    drop(source);
    let mut config = test_config::bounded_database_fixture(&root.path().join("db"));
    config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    let db = Database::open(config).unwrap();
    let source = db
        .open_object_security_anchor_source(
            &root.path().join("source"),
            &authority(),
            Duration::from_secs(30),
            &mut work(),
        )
        .unwrap();
    assert!(check(&db, &source).is_err());
    source.refresh_tenant("tenant-a", &mut work()).unwrap();
    let before = fs::read_dir(root.path().join("source"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.is_dir())
        .unwrap()
        .join("HEAD");
    let bytes = fs::read(&before).unwrap();
    check(&db, &source).unwrap();
    assert!(!db.is_writable());
    assert_eq!(fs::read(before).unwrap(), bytes);
}

#[test]
fn same_value_source_epoch_change_during_health_observation_cannot_publish_old_success() {
    let (root, db, source) = fixture();
    let head = fs::read_dir(root.path().join("source"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.is_dir())
        .unwrap()
        .join("HEAD");
    let saved = root.path().join("saved-head");
    let for_hook = source.clone();
    set_check_hook(Box::new(move |_| {
        fs::rename(&head, &saved).unwrap();
        assert!(for_hook.refresh_tenant("tenant-a", &mut work()).is_err());
        fs::rename(&saved, &head).unwrap();
        for_hook.refresh_tenant("tenant-a", &mut work()).unwrap();
    }));
    assert!(
        matches!(check(&db,&source),Err(Error::CodedConflict{code,..}) if code=="OBJECT_POLICY_FLOOR_CHANGED")
    );
    check(&db, &source).unwrap();
}

#[test]
fn health_never_renews_source_freshness_without_actual_host_refresh() {
    let (root, db, _) = fixture();
    let source = db
        .open_object_security_anchor_source(
            &root.path().join("source"),
            &authority(),
            Duration::from_secs(1),
            &mut work(),
        )
        .unwrap();
    source.refresh_tenant("tenant-a", &mut work()).unwrap();
    check(&db, &source).unwrap();
    std::thread::sleep(Duration::from_millis(1100));
    assert!(check(&db, &source).is_err());
    assert!(check(&db, &source).is_err());
    source.refresh_tenant("tenant-a", &mut work()).unwrap();
    check(&db, &source).unwrap();
}
