use super::*;
use cognivium_policy_floor::PrivateFilePolicyFloors;

fn operator() -> ObjectPolicyPrincipal {
    ObjectPolicyPrincipal::bootstrap("tenant-a", "operator", 7, [0x51; 32], scope(None)).unwrap()
}
fn provider(db: &Database, source: &Path) -> Arc<PrivateFilePolicyFloors> {
    db.private_file_object_policy_floors(source, "control-a", Duration::from_secs(30), 30_000)
        .unwrap()
}
fn assert_restored(root: &Path) {
    let source = root.join("floor.json");
    let mut policy_digest = None;
    let mut current_security = None;
    for (name, expected) in [
        ("latest", true),
        ("db", true),
        ("old", false),
        ("fork", false),
    ] {
        let db = Database::open(test_config::bounded_database_fixture(&root.join(name))).unwrap();
        let policy = db.current_object_policy(&operator(), 30_000).unwrap();
        assert_eq!(policy.generation(), 1);
        if let Some(digest) = policy_digest {
            assert_eq!(policy.digest(), digest);
        } else {
            policy_digest = Some(policy.digest());
        }
        let target = request(1, 2, None, false).target;
        let labels = db.current_object_labels(&admin(), &target, 30_000).unwrap();
        let security = labels.security_state(&db).unwrap();
        assert_eq!(security.generation(), if name == "old" { 2 } else { 3 });
        if expected {
            assert!(labels.labels(&db).unwrap().metadata.denied);
            db.current_active_object_security(&operator(), provider(&db, &source), 30_000)
                .unwrap();
            if let Some(current) = current_security {
                assert_eq!(security, current);
            } else {
                current_security = Some(security);
            }
        } else {
            assert!(!labels.labels(&db).unwrap().metadata.denied);
            assert_ne!(Some(security), current_security);
            // Policy-only management succeeds with this same floor. Complete
            // security management must reject the older/forked label history.
            db.current_active_object_policy(&operator(), provider(&db, &source), 30_000)
                .unwrap();
            assert!(
                matches!(db.current_active_object_security(&operator(),provider(&db,&source),30_000),Err(Error::Backpressure{code,..}) if code=="OBJECT_SECURITY_FLOOR_MISMATCH")
            );
        }
        assert_eq!(db.verify().unwrap().security_labels_checked, 1);
    }
}
#[test]
fn independent_restore_process_rejects_revoked_label_backup_and_equal_policy_label_fork() {
    const ROOT: &str = "COGNIVIUM_LABEL_SECURITY_RESTORE_ROOT";
    if let Some(root) = std::env::var_os(ROOT) {
        assert_restored(Path::new(&root));
        std::process::exit(89);
    }
    for checkpoint in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let db = Database::open(test_config::bounded_database_fixture(
            &root.path().join("db"),
        ))
        .unwrap();
        policy(&db, 1, None, true);
        resource(&db, None);
        db.update_object_labels(&admin(), "first", &request(1, 2, None, false))
            .unwrap();
        if checkpoint {
            db.checkpoint().unwrap();
        }
        db.backup(&root.path().join("old")).unwrap();
        cognivium_testkit::process::copy_tree(&root.path().join("old"), &root.path().join("fork"))
            .unwrap();
        db.update_object_labels(&admin(), "revoke", &request(1, 2, Some(1), true))
            .unwrap();
        let policy = db.current_object_policy(&operator(), 30_000).unwrap();
        let security = policy.security_state(&db).unwrap();
        let source = root.path().join("floor.json");
        let floor = json!({"schema_version":2,"authority":"control-a","catalog_generation":1,"floors":[{"tenant":"tenant-a","policy_generation":1,"policy_digest":blake3::Hash::from_bytes(policy.digest()).to_hex().to_string(),"security_generation":security.generation(),"security_digest":blake3::Hash::from_bytes(security.digest()).to_hex().to_string()}]});
        fs::write(&source, floor.to_string()).unwrap();
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&source, fs::Permissions::from_mode(0o600)).unwrap();
        }
        db.current_active_object_security(&operator(), provider(&db, &source), 30_000)
            .unwrap();
        db.backup(&root.path().join("latest")).unwrap();
        drop(db);
        let fork = Database::open(test_config::bounded_database_fixture(
            &root.path().join("fork"),
        ))
        .unwrap();
        let mut changed = request(1, 2, Some(1), false);
        changed.metadata.owner = Some("forked-owner".into());
        fork.update_object_labels(&admin(), "fork", &changed)
            .unwrap();
        drop(fork);
        let status=cognivium_testkit::process::run(std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact","engine::object_labels::tests::security::independent_restore_process_rejects_revoked_label_backup_and_equal_policy_label_fork","--nocapture"])
            .env(ROOT,root.path())).unwrap();
        assert_eq!(status.code(), Some(89), "checkpoint={checkpoint}");
    }
}
