use super::*;
use cognivium_policy_floor::PolicyFloorProvider;
use std::{fs, os::unix::fs::PermissionsExt};
mod data_query;
mod history;
mod http;
mod isolation;
mod managed;

fn private(path: &Path, bytes: impl AsRef<[u8]>) {
    fs::write(path, bytes).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
}
fn document(root: &Path, mode: &str) -> serde_json::Value {
    serde_json::json!({"format":"cognivium.security-anchor-control.v1","source":root.join("source"),"authority":"control-a","mode":mode,"refresh_interval_ms":250,
        "tenants":[{"tenant":"tenant-a","subject":"admin","identity_generation":7}]})
}
fn policy(generation: u64, manager: &str) -> String {
    serde_json::json!({"format":"cognivium.object-policy.v1","tenant":"tenant-a","generation":generation,
        "rules":[{"id":"manage","effect":"allow","actions":["security.policy.manage","security.labels.manage","security.labels.read"],"selector":{"subjects":[manager]},"fields":{"all":true,"names":[]}}]}).to_string()
}
fn setup_with_pre_policy(
    prepare: impl FnOnce(&Database),
) -> (
    tempfile::TempDir,
    Database,
    Arc<ObjectSecurityAnchorControl>,
) {
    let root = tempfile::tempdir().unwrap();
    fs::create_dir(root.path().join("source")).unwrap();
    fs::set_permissions(
        root.path().join("source"),
        fs::Permissions::from_mode(0o700),
    )
    .unwrap();
    let db = Database::open(test_config::bounded_database_fixture(
        &root.path().join("db"),
    ))
    .unwrap();
    prepare(&db);
    private(
        &root.path().join("control.json"),
        document(root.path(), "publish").to_string(),
    );
    let control = db
        .prepare_object_security_anchor_control(
            &root.path().join("control.json"),
            &mut ObjectSecurityAnchorControl::startup_budget(),
        )
        .unwrap();
    private(&root.path().join("policy.json"), policy(1, "admin"));
    control
        .publish_policy_file(
            &db,
            "tenant-a",
            &root.path().join("policy.json"),
            ObjectPolicyFilePublishOptions {
                expected_generation: None,
                idempotency_key: "first",
                bootstrap: true,
            },
            &mut control.operation_budget(),
        )
        .unwrap();
    control.bind_tenant(&db, "tenant-a", "bind").unwrap();
    control
        .initialize_source(&db, &mut control.operation_budget())
        .unwrap();
    control
        .bootstrap_tenant(&db, "tenant-a", &mut control.operation_budget())
        .unwrap();
    (root, db, control)
}
fn setup() -> (
    tempfile::TempDir,
    Database,
    Arc<ObjectSecurityAnchorControl>,
) {
    setup_with_pre_policy(|_| {})
}
fn check(control: &ObjectSecurityAnchorControl, db: &Database) -> Result<()> {
    control.check_all(db, Deadline::after(Duration::from_secs(30)))
}
fn publish(
    root: &Path,
    db: &Database,
    control: &ObjectSecurityAnchorControl,
    generation: u64,
    manager: &str,
) {
    private(&root.join("policy.json"), policy(generation, manager));
    control
        .publish_policy_file(
            db,
            "tenant-a",
            &root.join("policy.json"),
            ObjectPolicyFilePublishOptions {
                expected_generation: Some(generation - 1),
                idempotency_key: &format!("policy-{generation}"),
                bootstrap: false,
            },
            &mut control.operation_budget(),
        )
        .unwrap();
}

#[test]
fn real_host_controller_activates_staged_native_policy_and_never_grants_health_as_data_authority() {
    let (root, db, control) = setup();
    check(&control, &db).unwrap();
    publish(root.path(), &db, &control, 2, "admin");
    assert!(check(&control, &db).is_err());
    let report = control.refresh(&db, &AtomicBool::new(false)).unwrap();
    assert_eq!(
        (report.current, report.failed, report.activation_attempts),
        (1, 0, 1)
    );
    check(&control, &db).unwrap();
    let before = db.resource_governor.device_io().snapshot().unwrap();
    let memory = db.resource_governor.retained_memory().usage();
    for _ in 0..64 {
        control
            .check_tenant(&db, "tenant-a", Deadline::after(Duration::from_secs(30)))
            .unwrap();
    }
    assert_eq!(before, db.resource_governor.device_io().snapshot().unwrap());
    assert_eq!(memory, db.resource_governor.retained_memory().usage());
    assert!(
        control
            .check_tenant(&db, "tenant-b", Deadline::after(Duration::from_secs(30)))
            .is_err()
    );
    control.invalidate();
    assert!(check(&control, &db).is_err());
    control.refresh(&db, &AtomicBool::new(false)).unwrap();
    check(&control, &db).unwrap();
}
#[test]
fn immutable_host_selection_does_not_override_current_native_management_revocation() {
    let (root, db, control) = setup();
    publish(root.path(), &db, &control, 2, "other-admin");
    let report = control.refresh(&db, &AtomicBool::new(false)).unwrap();
    assert_eq!((report.current, report.failed), (0, 1));
    assert!(check(&control, &db).is_err());
    assert_eq!(
        control
            .current_source()
            .unwrap()
            .current_floor("tenant-a", Instant::now() + Duration::from_secs(30))
            .unwrap()
            .policy_generation,
        1
    );
}
#[test]
fn existing_only_host_control_and_missing_ready_head_never_bootstrap_on_refresh() {
    let (root, db, control) = setup();
    let tenant = fs::read_dir(root.path().join("source"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.is_dir())
        .unwrap();
    fs::remove_file(tenant.join("HEAD")).unwrap();
    assert_eq!(
        control
            .refresh(&db, &AtomicBool::new(false))
            .unwrap()
            .failed,
        1
    );
    assert!(check(&control, &db).is_err());
    assert!(!tenant.join("HEAD").exists());
    assert!(tenant.join("READY").exists());
}
#[test]
fn configuration_is_closed_private_bounded_and_parent_owned_before_read() {
    let (root, db, _) = setup();
    let path = root.path().join("bad.json");
    for mutation in 0..8 {
        let mut doc = document(root.path(), "publish");
        match mutation {
            0 => doc["work_timeout_ms"] = serde_json::json!(30001),
            1 => doc["work_candidates"] = serde_json::json!(65537),
            2 => doc["work_io_bytes"] = serde_json::json!(268435457_u64),
            3 => doc["tenants"] = serde_json::json!([]),
            4 => doc["tenants"][0]["identity_generation"] = serde_json::json!(0),
            5 => doc["tenants"][0]["workspace"] = serde_json::json!("private"),
            6 => {
                let e = doc["tenants"][0].clone();
                doc["tenants"].as_array_mut().unwrap().push(e);
            }
            _ => doc["body_authority"] = serde_json::json!("forged"),
        }
        private(&path, doc.to_string());
        assert!(
            db.prepare_object_security_anchor_control(
                &path,
                &mut ObjectSecurityAnchorControl::startup_budget()
            )
            .is_err()
        );
    }
    private(&path, b"{\"format\":\"a\",\"format\":\"b\"}");
    assert!(
        db.prepare_object_security_anchor_control(
            &path,
            &mut ObjectSecurityAnchorControl::startup_budget()
        )
        .is_err()
    );
    private(&path, document(root.path(), "publish").to_string());
    fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
    assert!(
        db.prepare_object_security_anchor_control(
            &path,
            &mut ObjectSecurityAnchorControl::startup_budget()
        )
        .is_err()
    );
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
    let memory = db.resource_governor.retained_memory();
    let held = memory
        .reserve(memory.usage().limit - memory.usage().used)
        .unwrap();
    assert!(
        db.prepare_object_security_anchor_control(
            &path,
            &mut ObjectSecurityAnchorControl::startup_budget()
        )
        .is_err()
    );
    drop(held);
}

#[test]
fn synchronous_neutral_extension_reserves_parent_memory_before_cache_visibility() {
    let (_root, db, control) = setup();
    let binding = control.current_binding().unwrap();
    let receipt = binding
        .source
        .cached_anchor_state("tenant-a", Instant::now() + Duration::from_secs(30))
        .unwrap();
    let previous = db
        .object_policy_state()
        .unwrap()
        .object_policies
        .security_state("tenant-a")
        .unwrap()
        .unwrap();
    let next = ObjectSecurityState::advance(
        Some(previous),
        "tenant-a",
        previous.commit_seq() + 1,
        receipt.state.policy_digest,
        previous.labels_root(),
        [0x71; 32],
    )
    .unwrap();
    let memory = db.resource_governor.retained_memory();
    let held = memory
        .reserve(memory.usage().limit - memory.usage().used)
        .unwrap();
    assert!(
        control
            .prepare_neutral_extension(
                &db,
                "tenant-a",
                &binding,
                receipt,
                None,
                control.lifecycle_epoch().unwrap(),
                previous,
                next,
                Deadline::after(Duration::from_secs(30)),
            )
            .is_err()
    );
    assert_eq!(control.test_neutral_proof_counts("tenant-a"), (0, 0));
    drop(held);
}
#[test]
fn cancelled_and_original_expired_work_cannot_open_or_initialize_a_source() {
    let (root, db, control) = setup();
    let before = db.resource_governor.device_io().snapshot().unwrap();
    assert!(control.refresh(&db, &AtomicBool::new(true)).is_err());
    assert_eq!(before, db.resource_governor.device_io().snapshot().unwrap());
    let mut expired =
        ResourceBudget::new(65_536, 256 * 1024 * 1024, Deadline::after(Duration::ZERO));
    assert!(
        db.prepare_object_security_anchor_control(&root.path().join("control.json"), &mut expired)
            .is_err()
    );
}
#[test]
fn read_only_reopen_requires_observe_and_rebinds_provider_to_actual_new_database_parent() {
    let (root, db, control) = setup();
    db.checkpoint().unwrap();
    drop(db);
    let mut cfg = test_config::bounded_database_fixture(&root.path().join("db"));
    cfg.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    let db = Database::open(cfg).unwrap();
    assert!(control.refresh(&db, &AtomicBool::new(false)).is_err());
    private(
        &root.path().join("observe.json"),
        document(root.path(), "observe").to_string(),
    );
    let observe = db
        .prepare_object_security_anchor_control(
            &root.path().join("observe.json"),
            &mut ObjectSecurityAnchorControl::startup_budget(),
        )
        .unwrap();
    assert!(check(&observe, &db).is_err());
    assert_eq!(
        observe
            .refresh(&db, &AtomicBool::new(false))
            .unwrap()
            .current,
        1
    );
    check(&observe, &db).unwrap();
    assert!(
        observe
            .initialize_source(&db, &mut observe.operation_budget())
            .is_err()
    );
    assert!(
        observe
            .bootstrap_tenant(&db, "tenant-a", &mut observe.operation_budget())
            .is_err()
    );
}
