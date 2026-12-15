use super::*;
use crate::engine::test_tempdir as tempfile;
use cognivium_policy_floor::PolicyFloorProvider;
use std::{collections::BTreeSet, fs, os::unix::fs::PermissionsExt};

#[path = "control/boundaries.rs"]
mod boundaries;
#[path = "control/native_faults.rs"]
mod native_faults;
#[path = "control/native_recovery.rs"]
mod native_recovery;
#[path = "control/native_write.rs"]
mod native_write;
#[path = "control/neutral.rs"]
mod neutral;
#[path = "control/recovery.rs"]
mod recovery;

struct Fixture {
    root: tempfile::TempDir,
    db: Arc<EncryptedDatabase>,
    control: Arc<EncryptedObjectSecurityAnchorControl>,
}
fn private(path: &Path, bytes: impl AsRef<[u8]>) {
    fs::write(path, bytes).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
}
fn document(root: &Path, mode: &str) -> serde_json::Value {
    json!({"format":"cognivium.security-anchor-control.v1","source":root.join("source"),"authority":AUTHORITY,
        "mode":mode,"refresh_interval_ms":250,"tenants":[{"tenant":"tenant-a","subject":"admin-a",
            "identity_generation":7,"agent":"host-adapter","purpose":"administration"}]})
}
fn policy(generation: u64, manager: &str) -> String {
    json!({"format":"cognivium.object-policy.v1","tenant":"tenant-a","generation":generation,
        "rules":[
            {"id":"manage","effect":"allow","actions":["security.policy.manage"],
                "selector":{"subjects":[manager],"kinds":["security_policy"],"purposes":["administration"]},
                "fields":{"all":true,"names":[]}},
            {"id":"writer","effect":"allow","actions":["resource.write"],
                "selector":{"subjects":["admin-a"],"kinds":["resource"],"purposes":["administration"],"workspaces":["space-a"]},
                "fields":{"all":true,"names":[]}}],
        "create_defaults":{"classification":"internal","source":"tenant-config","labels":{"review":"pending"}}}).to_string()
}
fn fixture() -> Fixture {
    fixture_with(|_| {})
}
fn fixture_with(adjust: impl FnOnce(&mut serde_json::Value)) -> Fixture {
    fixture_before_bind(adjust, |_| {})
}
fn fixture_before_bind(
    adjust: impl FnOnce(&mut serde_json::Value),
    before_bind: impl FnOnce(&EncryptedDatabase),
) -> Fixture {
    fixture_before_bind_using(adjust, before_bind, |_| {})
}
fn fixture_before_bind_using(
    adjust: impl FnOnce(&mut serde_json::Value),
    before_bind: impl FnOnce(&EncryptedDatabase),
    database_config: impl FnOnce(&mut DatabaseConfig),
) -> Fixture {
    crate::engine::encrypted_resource_write::control::set_pre_wal(Box::new(|| {}));
    crate::engine::encrypted_resource_write::control::set_pending(Box::new(|| {}));
    crate::engine::encrypted_resource_write::control::set_post_commit(Box::new(|| {}));
    super::super::security_anchor::set_publish_hook(Box::new(|_| {}));
    super::super::security_anchor::set_health_hook(Box::new(|_| {}));
    let root = tempfile::tempdir().unwrap();
    fs::create_dir(root.path().join("source")).unwrap();
    fs::set_permissions(
        root.path().join("source"),
        fs::Permissions::from_mode(0o700),
    )
    .unwrap();
    let mut config = config(&root.path().join("db"));
    database_config(&mut config);
    let db = Arc::new(EncryptedDatabase::open(config, runtime()).unwrap());
    let mut value = document(root.path(), "publish");
    adjust(&mut value);
    private(&root.path().join("control.json"), value.to_string());
    let control = db
        .prepare_object_security_anchor_control(
            &root.path().join("control.json"),
            &mut EncryptedObjectSecurityAnchorControl::startup_budget(),
        )
        .unwrap();
    private(&root.path().join("policy.json"), policy(1, "admin-a"));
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
    before_bind(&db);
    control.bind_tenant(&db, "tenant-a", "bind").unwrap();
    control
        .initialize_source(&db, &mut control.operation_budget())
        .unwrap();
    control
        .bootstrap_tenant(&db, "tenant-a", &mut control.operation_budget())
        .unwrap();
    Fixture { root, db, control }
}
fn check(f: &Fixture) -> Result<()> {
    f.control
        .check_all(&f.db, Deadline::after(Duration::from_secs(30)))
}
fn data(f: &Fixture) -> Result<()> {
    f.control
        .check_data_tenant(&f.db, "tenant-a", Deadline::after(Duration::from_secs(30)))
}
fn source(f: &Fixture) -> Arc<cognivium_policy_floor::directory::DirectorySecurityAnchors> {
    f.control.inner_for_test().current_source().unwrap()
}
fn head(f: &Fixture) -> PathBuf {
    fs::read_dir(f.root.path().join("source"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.is_dir())
        .unwrap()
        .join("HEAD")
}
fn publish(f: &Fixture, generation: u64, manager: &str) {
    private(
        &f.root.path().join("policy.json"),
        policy(generation, manager),
    );
    f.control
        .publish_policy_file(
            &f.db,
            "tenant-a",
            &f.root.path().join("policy.json"),
            ObjectPolicyFilePublishOptions {
                expected_generation: Some(generation - 1),
                idempotency_key: &format!("policy-{generation}"),
                bootstrap: false,
            },
            &mut f.control.operation_budget(),
        )
        .unwrap();
}
fn writer_principal(expires_at: Deadline) -> SecurityQueryPrincipal {
    QueryIdentityAuthority::trusted_host()
        .issue(
            "tenant-a",
            "admin-a",
            7,
            [0x61; 32],
            QueryIdentityGrant {
                capabilities: BTreeSet::from(["resource.write".to_owned()]),
                agent: Some("host-adapter".into()),
                purpose: Some("administration".into()),
                workspace: Some("space-a".into()),
                sources: Some(BTreeSet::from(["tenant-config".to_owned()])),
                classifications: Some(BTreeSet::from(["internal".to_owned()])),
                targets: None,
                expires_at,
            },
        )
        .unwrap()
}
fn writer(
    db: &EncryptedDatabase,
    control: &Arc<EncryptedObjectSecurityAnchorControl>,
) -> EncryptedResourceWriteCapability {
    db.resource_write_capability_with_control(
        writer_principal(Deadline::after(Duration::from_secs(30))),
        control.clone(),
    )
    .unwrap()
}
fn create(db: &EncryptedDatabase, control: &Arc<EncryptedObjectSecurityAnchorControl>, id: &str) {
    writer(db, control)
        .upsert(
            db,
            &format!("create-{id}"),
            &ResourceWriteRequest {
                id: Some(id.into()),
                payload: ResourcePayload::Resource {
                    iri: format!("urn:control:{id}"),
                    types: vec!["note".into()],
                    scope: "test".into(),
                },
                attributes: Default::default(),
                expected_version: None,
            },
        )
        .unwrap();
}

#[test]
fn encrypted_control_actual_private_setup_activation_revocation_and_zero_io_health() {
    let f = fixture();
    check(&f).unwrap();
    assert_eq!(f.control.refresh_interval(), Duration::from_millis(250));
    publish(&f, 2, "admin-a");
    assert!(check(&f).is_err());
    let report = f.control.refresh(&f.db, &AtomicBool::new(false)).unwrap();
    assert_eq!(
        (report.current, report.failed, report.activation_attempts),
        (1, 0, 1)
    );
    let resources = &f.db.resources.resource_governor;
    let before = resources.retained_memory().usage().used;
    let scope = resources
        .device_io()
        .observe_scoped_read_operation(
            resources.retained_memory(),
            cognivium_resource_governor::DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 1,
                maximum_metadata_operations: 1,
            },
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
    scope
        .run(|| {
            for _ in 0..64 {
                check(&f).unwrap();
                data(&f).unwrap();
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(scope.receipt().unwrap().completed_read_bytes, 0);
    assert_eq!(scope.receipt().unwrap().metadata_operations, 0);
    drop(scope);
    assert_eq!(resources.retained_memory().usage().used, before);
    let old = fs::read(head(&f)).unwrap();
    publish(&f, 3, "admin-b");
    let report = f.control.refresh(&f.db, &AtomicBool::new(false)).unwrap();
    assert_eq!((report.current, report.failed), (0, 1));
    assert!(check(&f).is_err() && data(&f).is_err());
    assert_eq!(fs::read(head(&f)).unwrap(), old);
}

#[test]
fn encrypted_control_cancelled_refresh_is_io_free_and_missing_tenant_does_not_block_healthy_one() {
    let f = fixture_with(|value| {
        value["tenants"]
            .as_array_mut()
            .unwrap()
            .push(json!({"tenant":"tenant-b","subject":"admin-b","identity_generation":7}))
    });
    let scope =
        f.db.resources
            .resource_governor
            .device_io()
            .observe_scoped_read_operation(
                f.db.resources.resource_governor.retained_memory(),
                cognivium_resource_governor::DeviceIoOperationLimits {
                    maximum_admitted_data_bytes: 1,
                    maximum_metadata_operations: 1,
                },
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap();
    scope
        .run(|| {
            assert!(f.control.refresh(&f.db, &AtomicBool::new(true)).is_err());
            Ok(())
        })
        .unwrap();
    assert_eq!(scope.receipt().unwrap().completed_read_bytes, 0);
    assert_eq!(scope.receipt().unwrap().metadata_operations, 0);
    drop(scope);
    let report = f.control.refresh(&f.db, &AtomicBool::new(false)).unwrap();
    assert_eq!((report.tenants, report.current, report.failed), (2, 1, 1));
    f.control
        .check_tenant(&f.db, "tenant-a", Deadline::after(Duration::from_secs(30)))
        .unwrap();
    assert!(
        f.control
            .check_tenant(&f.db, "tenant-b", Deadline::after(Duration::from_secs(30)))
            .is_err()
    );
}
