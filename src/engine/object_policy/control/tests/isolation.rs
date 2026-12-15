use super::*;

pub(super) fn two_tenants() -> (
    tempfile::TempDir,
    Database,
    Arc<ObjectSecurityAnchorControl>,
) {
    let (root, db, first) = setup();
    let mut doc = document(root.path(), "observe");
    doc["tenants"]
        .as_array_mut()
        .unwrap()
        .push(serde_json::json!({"tenant":"tenant-b","subject":"admin","identity_generation":7}));
    private(&root.path().join("two.json"), doc.to_string());
    let control = db
        .prepare_object_security_anchor_control(
            &root.path().join("two.json"),
            &mut ObjectSecurityAnchorControl::startup_budget(),
        )
        .unwrap();
    drop(first);
    let mut body: serde_json::Value = serde_json::from_str(&policy(1, "admin")).unwrap();
    body["tenant"] = serde_json::json!("tenant-b");
    private(&root.path().join("policy-b.json"), body.to_string());
    control
        .publish_policy_file(
            &db,
            "tenant-b",
            &root.path().join("policy-b.json"),
            ObjectPolicyFilePublishOptions {
                expected_generation: None,
                idempotency_key: "first-b",
                bootstrap: true,
            },
            &mut control.operation_budget(),
        )
        .unwrap();
    control.bind_tenant(&db, "tenant-b", "bind-b").unwrap();
    control
        .bootstrap_tenant(&db, "tenant-b", &mut control.operation_budget())
        .unwrap();
    assert_eq!(
        control
            .refresh(&db, &AtomicBool::new(false))
            .unwrap()
            .current,
        2
    );
    (root, db, control)
}
pub(super) fn tenant_head(
    root: &Path,
    control: &ObjectSecurityAnchorControl,
    tenant: &str,
) -> PathBuf {
    let digest = control
        .current_source()
        .unwrap()
        .current_floor(tenant, Instant::now() + Duration::from_secs(30))
        .unwrap()
        .catalog_digest;
    fs::read_dir(root.join("source"))
        .unwrap()
        .map(|e| e.unwrap().path().join("HEAD"))
        .find(|p| fs::read(p).is_ok_and(|bytes| bytes.get(208..240) == Some(digest.as_slice())))
        .unwrap()
}
#[test]
fn one_missing_tenant_head_during_database_parent_rebind_does_not_block_other_tenants() {
    let (root, db, control) = two_tenants();
    let head = tenant_head(root.path(), &control, "tenant-b");
    db.checkpoint().unwrap();
    drop(db);
    fs::rename(&head, root.path().join("saved-head")).unwrap();
    let mut config = test_config::bounded_database_fixture(&root.path().join("db"));
    config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    let db = Database::open(config).unwrap();
    let report = control.refresh(&db, &AtomicBool::new(false)).unwrap();
    assert_eq!((report.current, report.failed), (1, 1));
    control
        .check_tenant(&db, "tenant-a", Deadline::after(Duration::from_secs(30)))
        .unwrap();
    assert!(
        control
            .check_tenant(&db, "tenant-b", Deadline::after(Duration::from_secs(30)))
            .is_err()
    );
    assert!(check(&control, &db).is_err());
}

#[test]
fn fixed_guard_rejects_actual_old_source_head_even_if_cold_new_parent_matches_old_native_backup() {
    let (root, db, control) = two_tenants();
    let head = tenant_head(root.path(), &control, "tenant-b");
    let original = fs::read(&head).unwrap();
    let backup = root.path().join("old-backup");
    db.checkpoint().unwrap();
    db.backup(&backup).unwrap();
    let mut body: serde_json::Value = serde_json::from_str(&policy(2, "admin")).unwrap();
    body["tenant"] = serde_json::json!("tenant-b");
    private(&root.path().join("policy-b.json"), body.to_string());
    control
        .publish_policy_file(
            &db,
            "tenant-b",
            &root.path().join("policy-b.json"),
            ObjectPolicyFilePublishOptions {
                expected_generation: Some(1),
                idempotency_key: "second-b",
                bootstrap: false,
            },
            &mut control.operation_budget(),
        )
        .unwrap();
    let principal = control
        .config
        .entry("tenant-b")
        .unwrap()
        .principal(control.digest, false)
        .unwrap();
    control
        .current_source()
        .unwrap()
        .refresh_tenant("tenant-b", &mut control.operation_budget())
        .unwrap();
    db.activate_object_security_anchor(
        &principal,
        &control.authority,
        control.current_source().unwrap(),
        &mut control.operation_budget(),
        30_000,
    )
    .unwrap();
    control.refresh(&db, &AtomicBool::new(false)).unwrap();
    let mut config = test_config::bounded_database_fixture(&backup);
    config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    let old = Database::open(config).unwrap();
    // Genuine baseline bytes/hash from before the actual authorized publication.
    // Same private namespace, owner and inode: the known monotonic guard must reject.
    fs::write(&head, &original).unwrap();
    let report = control.refresh(&old, &AtomicBool::new(false)).unwrap();
    assert_eq!((report.current, report.failed), (1, 1));
    let cold = control.current_source().unwrap();
    cold.refresh_tenant("tenant-b", &mut control.operation_budget())
        .unwrap();
    old.check_current_object_security_anchor(
        "tenant-b",
        &control.authority,
        &cold,
        Deadline::after(Duration::from_secs(30)),
    )
    .unwrap();
    assert!(
        control
            .check_tenant(&old, "tenant-b", Deadline::after(Duration::from_secs(30)))
            .is_err()
    );
    control
        .check_tenant(&old, "tenant-a", Deadline::after(Duration::from_secs(30)))
        .unwrap();
}
