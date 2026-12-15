use super::*;
use crate::engine::test_tempdir as tempfile;
use cognivium_policy_floor::{
    FloorError, PolicyFloor, PolicyFloorProvider, directory::DirectorySecurityAnchors,
};
use std::{fs, os::unix::fs::PermissionsExt};

#[path = "activation/boundaries.rs"]
mod boundaries;
#[path = "activation/history.rs"]
mod history;
#[path = "activation/recovery.rs"]
mod recovery;

struct Fixture {
    root: tempfile::TempDir,
    db: Arc<EncryptedDatabase>,
    source: Arc<DirectorySecurityAnchors>,
    path: PathBuf,
}
fn work() -> ResourceBudget {
    ResourceBudget::new(
        65_536,
        256 * 1024 * 1024,
        Deadline::after(Duration::from_secs(120)),
    )
}
fn fixture(active: bool) -> Fixture {
    super::super::security_anchor::set_publish_hook(Box::new(|_| {}));
    super::super::security_anchor::set_health_hook(Box::new(|_| {}));
    let root = tempfile::tempdir().unwrap();
    let db = Arc::new(EncryptedDatabase::open(config(&root.path().join("db")), runtime()).unwrap());
    seed(&db);
    bind(&db);
    let path = root.path().join("source");
    fs::create_dir(&path).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
    let source = db
        .initialize_object_security_anchor_source(
            &db.trusted_host_security_anchor_bootstrap(),
            &path,
            &authority(),
            Duration::from_secs(30),
            &mut work(),
        )
        .unwrap();
    let f = Fixture {
        root,
        db,
        source,
        path,
    };
    if active {
        bootstrap(&f).unwrap();
    }
    f
}
fn bootstrap(f: &Fixture) -> Result<EncryptedActiveObjectSecurityLease> {
    f.db.bootstrap_object_security_anchor(
        &f.db.trusted_host_security_anchor_bootstrap(),
        &admin(),
        &authority(),
        f.source.clone(),
        &mut work(),
        30_000,
    )
}
fn publish(db: &EncryptedDatabase, generation: u64) {
    db.publish_object_policy(
        &admin(),
        &format!("policy-{generation}"),
        &request(generation, "admin-a"),
    )
    .unwrap();
}
fn check(f: &Fixture) -> Result<()> {
    f.db.check_current_object_security_anchor(
        "tenant-a",
        &authority(),
        &f.source,
        Deadline::after(Duration::from_secs(30)),
    )
}
fn head_path(f: &Fixture) -> PathBuf {
    fs::read_dir(&f.path)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.is_dir())
        .unwrap()
        .join("HEAD")
}

#[test]
fn encrypted_source_bootstrap_then_short_activation_binds_current_native_policy_and_budget() {
    let f = fixture(false);
    assert!(check(&f).is_err());
    let original = bootstrap(&f).unwrap();
    assert_eq!(original.policy_generation(), 1);
    assert_eq!(
        original.security_state(&f.db).unwrap(),
        state(&f.db, "admin-a")
    );
    check(&f).unwrap();
    publish(&f.db, 2);
    assert!(original.verify_current(&f.db).is_err());
    assert!(check(&f).is_err());
    let mut budget = work();
    let candidates = budget.remaining_candidates();
    let bytes = budget.remaining_io_bytes();
    let active =
        f.db.activate_object_security_anchor(
            &admin(),
            &authority(),
            f.source.clone(),
            &mut budget,
            30_000,
        )
        .unwrap();
    assert!(budget.remaining_candidates() < candidates && budget.remaining_io_bytes() < bytes);
    assert_eq!(active.policy_generation(), 2);
    assert_eq!(
        active.security_state(&f.db).unwrap(),
        state(&f.db, "admin-a")
    );
    check(&f).unwrap();
    assert!(original.document(&f.db).is_err());
}

#[test]
fn encrypted_provider_callback_can_commit_without_host_lock_and_fences_captured_old_proof() {
    struct Callback {
        source: Arc<DirectorySecurityAnchors>,
        action: std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>,
    }
    impl std::fmt::Debug for Callback {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("Callback([REDACTED])")
        }
    }
    impl PolicyFloorProvider for Callback {
        fn current_floor(
            &self,
            tenant: &str,
            deadline: Instant,
        ) -> std::result::Result<PolicyFloor, FloorError> {
            let action = self.action.lock().unwrap().take();
            if let Some(action) = action {
                action();
            }
            self.source.current_floor(tenant, deadline)
        }
    }
    let f = fixture(true);
    let db = f.db.clone();
    let source = f.source.clone();
    let provider = Arc::new(Callback {
        source: source.clone(),
        action: std::sync::Mutex::new(Some(Box::new(move || {
            // The try-lock health check fails immediately if a host guard leaked.
            db.check_current_object_security_anchor(
                "tenant-a",
                &authority(),
                &source,
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap();
            publish(&db, 2);
        }))),
    });
    assert!(
        f.db.prepare_object_security_succession(
            &admin(),
            &authority(),
            provider,
            &mut work(),
            30_000
        )
        .is_err()
    );
    assert_eq!(f.db.commit_seq().unwrap(), 3);
    assert_eq!(
        f.source
            .current_floor("tenant-a", Instant::now() + Duration::from_secs(30))
            .unwrap()
            .policy_generation,
        1
    );
    f.db.activate_object_security_anchor(
        &admin(),
        &authority(),
        f.source.clone(),
        &mut work(),
        30_000,
    )
    .unwrap();
    check(&f).unwrap();
}

#[test]
fn encrypted_publication_native_advance_returns_staged_then_exact_successor_can_activate() {
    let f = fixture(false);
    super::super::security_anchor::set_publish_hook(Box::new(|db| publish(db, 2)));
    assert!(
        matches!(bootstrap(&f), Err(Error::CodedConflict { code, .. }) if code == "OBJECT_SECURITY_ANCHOR_STAGED")
    );
    assert!(check(&f).is_err());
    assert_eq!(
        f.source
            .current_floor("tenant-a", Instant::now() + Duration::from_secs(30))
            .unwrap()
            .policy_generation,
        1
    );
    let active =
        f.db.activate_object_security_anchor(
            &admin(),
            &authority(),
            f.source.clone(),
            &mut work(),
            30_000,
        )
        .unwrap();
    assert_eq!(active.policy_generation(), 2);
    check(&f).unwrap();
}

#[test]
fn encrypted_business_only_advance_preserves_security_lease_and_original_captured_proof() {
    let f = fixture(true);
    let active =
        f.db.current_active_object_security(&admin(), f.source.clone(), 30_000)
            .unwrap();
    let original = active.security_state(&f.db).unwrap();
    let proof =
        f.db.prepare_object_security_succession(
            &admin(),
            &authority(),
            f.source.clone(),
            &mut work(),
            30_000,
        )
        .unwrap();
    let before = f.db.commit_seq().unwrap();
    f.db.ingest(
        "tenant-b",
        "unrelated-business",
        crate::engine::tests::input(),
    )
    .unwrap();
    assert!(f.db.commit_seq().unwrap() > before);
    assert_eq!(proof.proof(&f.db).unwrap().target(), original.chain_state());
    assert_eq!(active.security_state(&f.db).unwrap(), original);
    check(&f).unwrap();
}

#[test]
fn encrypted_health_is_io_free_and_rechecks_native_head_after_cached_source_observation() {
    let f = fixture(true);
    let resources = &f.db.resources.resource_governor;
    let before = resources.retained_memory().usage().used;
    let reads = f.db.metrics().unwrap().storage.point_gets_total;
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
        .run(|| check(&f).map_err(|_| cognivium_common::StableError::new("TEST", "health failed")))
        .unwrap();
    assert_eq!(scope.receipt().unwrap().completed_read_bytes, 0);
    assert_eq!(scope.receipt().unwrap().metadata_operations, 0);
    drop(scope);
    assert_eq!(resources.retained_memory().usage().used, before);
    assert_eq!(f.db.metrics().unwrap().storage.point_gets_total, reads);
    super::super::security_anchor::set_health_hook(Box::new(|db| publish(db, 2)));
    assert!(
        matches!(check(&f), Err(Error::CodedConflict { code, .. }) if code == "OBJECT_SECURITY_ANCHOR_STAGED")
    );
}
