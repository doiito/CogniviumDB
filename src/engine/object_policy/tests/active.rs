use super::*;
use cognivium_policy_floor::{PolicyFloorProvider, PrivateFilePolicyFloors};

fn write_floor(path: &Path, catalog: u64, generation: u64, digest: [u8; 32]) {
    let doc = json!({"schema_version":1,"authority":"control-a","catalog_generation":catalog,
        "floors":[{"tenant":"tenant-a","policy_generation":generation,
            "policy_digest":blake3::Hash::from_bytes(digest).to_hex().to_string()}]});
    std::fs::write(path, doc.to_string()).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
}
fn until() -> Instant {
    Instant::now() + Duration::from_secs(30)
}
fn provider(db: &Database, source: &Path) -> Arc<PrivateFilePolicyFloors> {
    db.private_file_object_policy_floors(source, "control-a", Duration::from_secs(30), 30_000)
        .unwrap()
}
fn policy_digest(generation: u64, admin: &str) -> [u8; 32] {
    cognivium_policy::PolicySnapshot::from_json(document("tenant-a", generation, admin).as_bytes())
        .unwrap()
        .digest()
}

#[test]
fn active_lease_checks_both_current_sources_and_does_not_own_repair_path() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(test_config::bounded_database_fixture(
        &root.path().join("db"),
    ))
    .unwrap();
    let admin = principal("tenant-a", "admin-a", true);
    db.publish_object_policy(&admin, "first", &request("tenant-a", 1, None, "admin-a"))
        .unwrap();
    let source = root.path().join("floor.json");
    write_floor(&source, 1, 1, policy_digest(1, "admin-a"));
    // Opening an unrelated database is fixture preparation, outside this lease.
    let second = Database::open(test_config::bounded_database_fixture(
        &root.path().join("second"),
    ))
    .unwrap();
    let control = provider(&db, &source);
    let lease = db
        .current_active_object_policy(&admin, control.clone(), 30_000)
        .unwrap();
    assert_eq!(lease.generation(), 1);
    assert_eq!(
        lease.document(&db).unwrap(),
        document("tenant-a", 1, "admin-a")
    );
    let mismatch = lease.verify_current(&second);
    assert!(
        matches!(&mismatch,Err(Error::CodedConflict{code,..}) if code=="OBJECT_POLICY_DATABASE_MISMATCH"),
        "unexpected cross-database outcome: {mismatch:?}"
    );
    // Local publication stages the next generation, leaving the independent
    // source untouched. Management can repair; active use fails closed.
    db.publish_object_policy(&admin, "next", &request("tenant-a", 2, Some(1), "admin-a"))
        .unwrap();
    assert!(lease.document(&db).is_err());
    assert!(
        matches!(db.current_active_object_policy(&admin,control.clone(),30_000),Err(Error::Backpressure{code,..}) if code=="OBJECT_POLICY_FLOOR_MISMATCH")
    );
    assert_eq!(
        control
            .current_floor("tenant-a", until())
            .unwrap()
            .policy_generation,
        1
    );
    assert_eq!(
        db.current_object_policy(&admin, 30_000)
            .unwrap()
            .generation(),
        2
    );
    write_floor(&source, 2, 2, policy_digest(2, "admin-a"));
    control.refresh(until()).unwrap();
    let current = db
        .current_active_object_policy(&admin, control.clone(), 30_000)
        .unwrap();
    assert_eq!(current.generation(), 2);
    assert!(lease.verify_current(&db).is_err());
    std::fs::write(&source, "{bad").unwrap();
    assert!(control.refresh(until()).is_err());
    assert!(current.document(&db).is_err());
    assert!(
        db.current_active_object_policy(&admin, control.clone(), 30_000)
            .is_err()
    );
    write_floor(&source, 2, 2, policy_digest(2, "admin-a"));
    control.refresh(until()).unwrap();
    assert!(current.document(&db).is_err());
    db.current_active_object_policy(&admin, control, 30_000)
        .unwrap();
}

#[test]
fn independent_floor_ahead_digest_mismatch_and_revoked_subject_fail() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(test_config::bounded_database_fixture(
        &root.path().join("db"),
    ))
    .unwrap();
    let admin = principal("tenant-a", "admin-a", true);
    db.publish_object_policy(&admin, "first", &request("tenant-a", 1, None, "admin-a"))
        .unwrap();
    let source = root.path().join("floor.json");
    for (generation, digest) in [(2, policy_digest(2, "admin-a")), (1, [0x99; 32])] {
        write_floor(&source, 1, generation, digest);
        let control = provider(&db, &source);
        assert!(
            matches!(db.current_active_object_policy(&admin,control,30_000),Err(Error::Backpressure{code,..}) if code=="OBJECT_POLICY_FLOOR_MISMATCH")
        );
    }
    db.publish_object_policy(
        &admin,
        "revoke",
        &request("tenant-a", 2, Some(1), "admin-b"),
    )
    .unwrap();
    write_floor(&source, 2, 2, policy_digest(2, "admin-b"));
    let control = provider(&db, &source);
    assert!(matches!(
        db.current_active_object_policy(&admin, control.clone(), 30_000),
        Err(Error::Forbidden)
    ));
    db.current_active_object_policy(&principal("tenant-a", "admin-b", false), control, 30_000)
        .unwrap();
}

#[test]
fn genuine_old_backup_cannot_activate_against_independent_source_after_restart() {
    const CHILD_ROOT: &str = "COGNIVIUM_POLICY_FLOOR_RESTORE_ROOT";
    if let Some(root) = std::env::var_os(CHILD_ROOT) {
        assert_restored_policies(Path::new(&root));
        std::process::exit(87);
    }
    for checkpoint in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let db_path = root.path().join("db");
        let config = test_config::bounded_database_fixture(&db_path);
        let db = Database::open(config.clone()).unwrap();
        let admin = principal("tenant-a", "admin-a", true);
        db.publish_object_policy(&admin, "first", &request("tenant-a", 1, None, "admin-a"))
            .unwrap();
        if checkpoint {
            db.checkpoint().unwrap();
        }
        let source = root.path().join("control-floor.json");
        write_floor(&source, 1, 1, policy_digest(1, "admin-a"));
        let control = provider(&db, &source);
        db.current_active_object_policy(&admin, control.clone(), 30_000)
            .unwrap();
        let old = root.path().join("old-backup");
        db.backup(&old).unwrap();
        assert!(!old.join("control-floor.json").exists());
        db.publish_object_policy(
            &admin,
            "revoke",
            &request("tenant-a", 2, Some(1), "admin-b"),
        )
        .unwrap();
        write_floor(&source, 2, 2, policy_digest(2, "admin-b"));
        control.refresh(until()).unwrap();
        let latest = root.path().join("latest-backup");
        db.backup(&latest).unwrap();
        drop(control);
        drop(db);
        let status = cognivium_testkit::process::run(
            std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "engine::object_policy::tests::active::genuine_old_backup_cannot_activate_against_independent_source_after_restart", "--nocapture"])
                .env(CHILD_ROOT, root.path()),
        ).unwrap();
        assert_eq!(status.code(), Some(87), "checkpoint={checkpoint}");
    }
}

#[test]
fn provider_factory_is_budgeted_and_rejects_inside_db_source() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("db");
    let db = Database::open(test_config::bounded_database_fixture(&path)).unwrap();
    let inside = path.join("floor.json");
    write_floor(&inside, 1, 1, [1; 32]);
    assert!(matches!(
        db.private_file_object_policy_floors(&inside, "control-a", Duration::from_secs(30), 30_000),
        Err(Error::InvalidInput(_))
    ));
    let source = root.path().join("floor.json");
    write_floor(&source, 1, 1, [1; 32]);
    let before = db.resource_governor.retained_memory().usage().used;
    let control = provider(&db, &source);
    assert_eq!(
        db.resource_governor.retained_memory().usage().used - before,
        6 * 1024 * 1024 + 64 * 1024
    );
    drop(control);
    assert_eq!(db.resource_governor.retained_memory().usage().used, before);
}

fn assert_restored_policies(root: &Path) {
    let admin = principal("tenant-a", "admin-a", true);
    let source = root.join("control-floor.json");
    let restored = Database::open(test_config::bounded_database_fixture(
        &root.join("old-backup"),
    ))
    .unwrap();
    assert_eq!(restored.verify().unwrap().commit_seq, 1);
    assert_eq!(
        restored
            .current_object_policy(&admin, 30_000)
            .unwrap()
            .generation(),
        1
    );
    let control = provider(&restored, &source);
    assert!(
        matches!(restored.current_active_object_policy(&admin,control,30_000),Err(Error::Backpressure{code,..}) if code=="OBJECT_POLICY_FLOOR_MISMATCH")
    );
    let restored_latest = Database::open(test_config::bounded_database_fixture(
        &root.join("latest-backup"),
    ))
    .unwrap();
    let control = provider(&restored_latest, &source);
    assert!(matches!(
        restored_latest.current_active_object_policy(&admin, control.clone(), 30_000),
        Err(Error::Forbidden)
    ));
    restored_latest
        .current_active_object_policy(&principal("tenant-a", "admin-b", false), control, 30_000)
        .unwrap();
    let live = Database::open(test_config::bounded_database_fixture(&root.join("db"))).unwrap();
    let control = provider(&live, &source);
    live.current_active_object_policy(&principal("tenant-a", "admin-b", false), control, 30_000)
        .unwrap();
}
