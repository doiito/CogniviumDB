use super::*;

#[test]
fn real_controller_consumes_513_native_steps_and_confirms_original_guard_after_parent_change() {
    let (root, db, control) = setup();
    db.checkpoint().unwrap();
    drop(db);
    let db = Database::open(test_config::bounded_database_fixture(
        &root.path().join("db"),
    ))
    .unwrap();
    for generation in 2..=514 {
        publish(root.path(), &db, &control, generation, "admin");
        if generation % 24 == 0 {
            db.checkpoint().unwrap();
        }
    }
    assert!(check(&control, &db).is_err());
    let report = control.refresh(&db, &AtomicBool::new(false)).unwrap();
    assert_eq!(
        (report.current, report.failed, report.activation_attempts),
        (1, 0, 1)
    );
    check(&control, &db).unwrap();
    let binding = control.current_binding().unwrap();
    assert!(binding.separate());
    let current = binding
        .source
        .current_floor("tenant-a", Instant::now() + Duration::from_secs(30))
        .unwrap();
    let guard = binding
        .guard
        .current_floor("tenant-a", Instant::now() + Duration::from_secs(30))
        .unwrap();
    assert_eq!(current.catalog_generation, 4);
    assert_eq!(current.catalog_digest, guard.catalog_digest);
    assert_eq!(current.policy_generation, 514);
    let state = db.state.read().unwrap();
    let security = state
        .object_policies
        .security_state("tenant-a")
        .unwrap()
        .unwrap();
    assert_eq!(
        state.object_policies.decision_epoch("tenant-a").unwrap(),
        Some(security)
    );
    drop(state);
    assert!(
        fs::read_dir(db.config.data_dir.join("projection-scratch"))
            .unwrap()
            .next()
            .is_none()
    );
    db.checkpoint().unwrap();
    drop(db);
    let reopened = Database::open(test_config::bounded_database_fixture(
        &root.path().join("db"),
    ))
    .unwrap();
    let state = reopened.state.read().unwrap();
    assert_eq!(
        state.object_policies.decision_epoch("tenant-a").unwrap(),
        Some(security)
    );
}

#[test]
fn control_rejects_source_inside_full_lifecycle_root_before_any_source_initialization() {
    let root = tempfile::tempdir().unwrap();
    let lifecycle = root.path().join("managed");
    let native = lifecycle.join("generation");
    let source = lifecycle.join("staging").join("anchors");
    fs::create_dir_all(&source).unwrap();
    fs::set_permissions(&source, fs::Permissions::from_mode(0o700)).unwrap();
    let db = Database::open(test_config::bounded_database_fixture(&native)).unwrap();
    let mut doc = document(root.path(), "observe");
    doc["source"] = serde_json::json!(source);
    private(&root.path().join("control.json"), doc.to_string());
    let control = db
        .prepare_object_security_anchor_control(
            &root.path().join("control.json"),
            &mut ObjectSecurityAnchorControl::startup_budget(),
        )
        .unwrap();
    assert!(
        control
            .validate_lifecycle_root(&db, &lifecycle, &mut control.operation_budget())
            .is_err()
    );
    assert!(fs::read_dir(&source).unwrap().next().is_none());
}
