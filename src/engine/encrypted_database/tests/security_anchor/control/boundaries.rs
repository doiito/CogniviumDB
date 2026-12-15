use super::*;
use crate::engine::test_tempdir as tempfile;

#[test]
fn encrypted_control_private_config_paths_original_work_deadline_and_parent_memory_fail_closed() {
    let f = fixture();
    let cfg = f.root.path().join("reject.json");
    for edit in ["unknown", "duplicate", "interval", "inside"] {
        let mut value = document(f.root.path(), "publish");
        match edit {
            "unknown" => value["unexpected"] = json!(true),
            "duplicate" => {
                let entry = value["tenants"][0].clone();
                value["tenants"].as_array_mut().unwrap().push(entry);
            }
            "interval" => value["refresh_interval_ms"] = json!(249),
            "inside" => value["source"] = json!(f.db.config.data_dir.join("source")),
            _ => unreachable!(),
        }
        private(&cfg, value.to_string());
        assert!(
            f.db.prepare_object_security_anchor_control(
                &cfg,
                &mut EncryptedObjectSecurityAnchorControl::startup_budget()
            )
            .is_err(),
            "{edit}"
        );
    }
    private(&cfg, document(f.root.path(), "publish").to_string());
    fs::set_permissions(&cfg, fs::Permissions::from_mode(0o644)).unwrap();
    assert!(
        f.db.prepare_object_security_anchor_control(
            &cfg,
            &mut EncryptedObjectSecurityAnchorControl::startup_budget()
        )
        .is_err()
    );
    fs::set_permissions(&cfg, fs::Permissions::from_mode(0o600)).unwrap();
    let alias = f.root.path().join("config-link.json");
    std::os::unix::fs::symlink(&cfg, &alias).unwrap();
    assert!(
        f.db.prepare_object_security_anchor_control(
            &alias,
            &mut EncryptedObjectSecurityAnchorControl::startup_budget()
        )
        .is_err()
    );
    let expired =
        &mut ResourceBudget::new(65_536, 256 * 1024 * 1024, Deadline::after(Duration::ZERO));
    assert!(
        f.db.prepare_object_security_anchor_control(&cfg, expired)
            .is_err()
    );
    let zero = &mut ResourceBudget::new(
        0,
        256 * 1024 * 1024,
        Deadline::after(Duration::from_secs(30)),
    );
    assert!(
        f.db.prepare_object_security_anchor_control(&cfg, zero)
            .is_err()
    );
    let memory = f.db.resources.resource_governor.retained_memory();
    let before = memory.usage().used;
    let held = memory.reserve(memory.usage().limit - before).unwrap();
    assert!(
        f.db.prepare_object_security_anchor_control(
            &cfg,
            &mut EncryptedObjectSecurityAnchorControl::startup_budget()
        )
        .is_err()
    );
    drop(held);
    assert_eq!(memory.usage().used, before);
    assert!(
        f.control
            .validate_lifecycle_root(&f.db, f.root.path(), &mut f.control.operation_budget())
            .is_err()
    );
    check(&f).unwrap();
}

#[test]
fn encrypted_control_busy_and_poisoned_native_host_refuse_without_changing_source() {
    let f = fixture();
    let before = fs::read(head(&f)).unwrap();
    f.db.runtime
        .hold_transaction_lock_with_hook_for_test(|| {
            assert!(matches!(check(&f), Err(Error::Backpressure { .. })));
            assert!(matches!(data(&f), Err(Error::Backpressure { .. })));
        })
        .unwrap();
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = f.db.runtime.hold_transaction_lock_with_hook_for_test(|| {
                panic!("poison encrypted control host")
            });
        }))
        .is_err()
    );
    assert!(matches!(check(&f), Err(Error::RecoveryRequired { .. })));
    assert!(matches!(data(&f), Err(Error::RecoveryRequired { .. })));
    assert_eq!(fs::read(head(&f)).unwrap(), before);
}

#[test]
fn encrypted_control_query_binding_keeps_original_query_pool_and_rejects_foreign_owner() {
    let f = fixture();
    let other = fixture();
    let binding = f
        .control
        .inner_for_test()
        .query_binding(&f.db, "tenant-a", Deadline::after(Duration::from_secs(30)))
        .unwrap();
    binding
        .verify(&f.db, Deadline::after(Duration::from_secs(30)))
        .unwrap();
    assert!(
        binding
            .verify(&other.db, Deadline::after(Duration::from_secs(30)))
            .is_err()
    );
    assert!(
        f.control
            .check_all(&other.db, Deadline::after(Duration::from_secs(30)))
            .is_err()
    );
    let pool = &f.db.resources.query_memory;
    let before = pool.usage().used;
    let held = pool.reserve(pool.usage().limit - before).unwrap();
    assert!(
        f.control
            .inner_for_test()
            .query_binding(&f.db, "tenant-a", Deadline::after(Duration::from_secs(30)))
            .is_err()
    );
    binding
        .verify(&f.db, Deadline::after(Duration::from_secs(30)))
        .unwrap();
    drop(held);
    drop(binding);
    assert!(pool.usage().used < before);
}

#[test]
fn encrypted_control_cold_refresh_never_initializes_source_or_bootstraps_native_policy() {
    let root = tempfile::tempdir().unwrap();
    fs::create_dir(root.path().join("source")).unwrap();
    fs::set_permissions(
        root.path().join("source"),
        fs::Permissions::from_mode(0o700),
    )
    .unwrap();
    let db = EncryptedDatabase::open(config(&root.path().join("db")), runtime()).unwrap();
    private(
        &root.path().join("control.json"),
        document(root.path(), "publish").to_string(),
    );
    let control = db
        .prepare_object_security_anchor_control(
            &root.path().join("control.json"),
            &mut EncryptedObjectSecurityAnchorControl::startup_budget(),
        )
        .unwrap();
    assert!(control.refresh(&db, &AtomicBool::new(false)).is_err());
    assert_eq!(db.commit_seq().unwrap(), 0);
    assert!(
        fs::read_dir(root.path().join("source"))
            .unwrap()
            .next()
            .is_none()
    );
}
