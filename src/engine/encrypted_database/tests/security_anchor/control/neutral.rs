use super::*;

#[test]
fn encrypted_observe_control_caches_real_neutral_ancestry_but_never_publishes_policy_changes() {
    let f = fixture();
    private(
        &f.root.path().join("observe.json"),
        document(f.root.path(), "observe").to_string(),
    );
    let observe =
        f.db.prepare_object_security_anchor_control(
            &f.root.path().join("observe.json"),
            &mut EncryptedObjectSecurityAnchorControl::startup_budget(),
        )
        .unwrap();
    observe.refresh(&f.db, &AtomicBool::new(false)).unwrap();
    let before = fs::read(head(&f)).unwrap();
    create(&f.db, &f.control, "neutral-one");
    let report = observe.refresh(&f.db, &AtomicBool::new(false)).unwrap();
    assert_eq!(
        (report.current, report.failed, report.activation_attempts),
        (1, 0, 0)
    );
    assert!(
        observe
            .check_all(&f.db, Deadline::after(Duration::from_secs(30)))
            .is_err()
    );
    observe
        .check_data_tenant(&f.db, "tenant-a", Deadline::after(Duration::from_secs(30)))
        .unwrap();
    let binding = observe
        .inner_for_test()
        .query_binding(&f.db, "tenant-a", Deadline::after(Duration::from_secs(30)))
        .unwrap();
    binding
        .verify(&f.db, Deadline::after(Duration::from_secs(30)))
        .unwrap();
    assert_eq!(fs::read(head(&f)).unwrap(), before);
    let reads = f.db.metrics().unwrap().storage.point_gets_total;
    for _ in 0..8 {
        observe.refresh(&f.db, &AtomicBool::new(false)).unwrap();
    }
    assert_eq!(f.db.metrics().unwrap().storage.point_gets_total, reads);
    publish(&f, 2, "admin-a");
    let report = observe.refresh(&f.db, &AtomicBool::new(false)).unwrap();
    assert_eq!(
        (report.current, report.failed, report.activation_attempts),
        (0, 1, 0)
    );
    assert!(
        observe
            .check_data_tenant(&f.db, "tenant-a", Deadline::after(Duration::from_secs(30)))
            .is_err()
    );
    assert!(
        binding
            .verify(&f.db, Deadline::after(Duration::from_secs(30)))
            .is_err()
    );
    assert_eq!(fs::read(head(&f)).unwrap(), before);
}

#[test]
fn encrypted_control_preserves_original_63_64_neutral_publication_threshold_and_one_ledger() {
    let f = fixture();
    let before = fs::read(head(&f)).unwrap();
    for i in 0..63 {
        create(&f.db, &f.control, &format!("neutral-{i}"));
    }
    let report = f.control.refresh(&f.db, &AtomicBool::new(false)).unwrap();
    assert_eq!(
        (report.current, report.failed, report.activation_attempts),
        (1, 0, 0)
    );
    assert!(check(&f).is_err());
    data(&f).unwrap();
    assert_eq!(fs::read(head(&f)).unwrap(), before);
    create(&f.db, &f.control, "neutral-63");
    let report = f.control.refresh(&f.db, &AtomicBool::new(false)).unwrap();
    assert_eq!(
        (report.current, report.failed, report.activation_attempts),
        (1, 0, 1)
    );
    check(&f).unwrap();
    data(&f).unwrap();
    assert_ne!(fs::read(head(&f)).unwrap(), before);
}

fn reference_record(f: &Fixture) -> (IntegrationRecord, ObjectSecurityState) {
    let backup = f.root.path().join("neutral-reference-backup");
    f.db.backup(&backup).unwrap();
    let config = config(&f.root.path().join("neutral-reference"));
    EncryptedDatabase::restore(&backup, config.clone(), runtime()).unwrap();
    let reference = EncryptedDatabase::open(config, runtime()).unwrap();
    let reference_control = reference
        .prepare_object_security_anchor_control(
            &f.root.path().join("control.json"),
            &mut EncryptedObjectSecurityAnchorControl::startup_budget(),
        )
        .unwrap();
    reference_control
        .refresh(&reference, &AtomicBool::new(false))
        .unwrap();
    create(&reference, &reference_control, "neutral-reference-object");
    let record = reference
        .runtime
        .test_integration_record(reference.commit_seq().unwrap())
        .unwrap();
    let next = state(&reference, "admin-a");
    (record, next)
}

#[test]
fn encrypted_control_shared_pending_extension_confirms_actual_canonical_create_and_cancellation_refunds()
 {
    let f = fixture();
    let (record, next) = reference_record(&f);
    let previous = state(&f.db, "admin-a");
    let binding = f
        .control
        .inner_for_test()
        .query_binding(&f.db, "tenant-a", Deadline::after(Duration::from_secs(30)))
        .unwrap();
    let parent = f.db.resources.resource_governor.retained_memory();
    let before = parent.usage().used;
    let held = parent.reserve(parent.usage().limit - before).unwrap();
    assert!(
        binding
            .prepare_neutral_extension(
                &f.db,
                previous,
                next,
                Deadline::after(Duration::from_secs(30))
            )
            .is_err()
    );
    drop(held);
    assert_eq!(
        f.control
            .inner_for_test()
            .test_neutral_proof_counts("tenant-a"),
        (0, 0)
    );
    let preview = binding
        .prepare_neutral_extension(
            &f.db,
            previous,
            next,
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
    assert_eq!(
        f.control
            .inner_for_test()
            .test_neutral_proof_counts("tenant-a"),
        (0, 1)
    );
    drop(preview);
    assert_eq!(
        f.control
            .inner_for_test()
            .test_neutral_proof_counts("tenant-a"),
        (0, 0)
    );
    assert_eq!(parent.usage().used, before);
    let extension = binding
        .prepare_neutral_extension(
            &f.db,
            previous,
            next,
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
    // Exact record produced by the public encrypted typed planner on an actual
    // restored reference. This existing test-only bridge exercises pending/confirm;
    // This test isolates the shared pending/confirm protocol. The native_write
    // and native_faults modules cover automatic encrypted pre-WAL wiring.
    f.db.runtime
        .test_commit_security_transaction(record)
        .unwrap();
    assert_eq!(state(&f.db, "admin-a"), next);
    data(&f).unwrap();
    extension.confirm(&f.db).unwrap();
    assert_eq!(
        f.control
            .inner_for_test()
            .test_neutral_proof_counts("tenant-a"),
        (1, 0)
    );
    assert!(check(&f).is_err());
    data(&f).unwrap();
}

#[test]
fn encrypted_control_pending_confirmation_rejects_lifecycle_change_after_actual_create() {
    let f = fixture();
    let (record, next) = reference_record(&f);
    let binding = f
        .control
        .inner_for_test()
        .query_binding(&f.db, "tenant-a", Deadline::after(Duration::from_secs(30)))
        .unwrap();
    let extension = binding
        .prepare_neutral_extension(
            &f.db,
            state(&f.db, "admin-a"),
            next,
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
    f.db.runtime
        .test_commit_security_transaction(record)
        .unwrap();
    f.control.invalidate();
    assert!(extension.confirm(&f.db).is_err());
    assert_eq!(
        f.control
            .inner_for_test()
            .test_neutral_proof_counts("tenant-a"),
        (0, 0)
    );
    assert!(data(&f).is_err());
    assert!(
        binding
            .verify(&f.db, Deadline::after(Duration::from_secs(30)))
            .is_err()
    );
}

#[test]
fn encrypted_neutral_control_real_cache_expiry_and_same_head_recovery_never_revive_old_binding() {
    let f = fixture();
    create(&f.db, &f.control, "cache-object");
    let short =
        f.db.open_object_security_anchor_source(
            &f.root.path().join("source"),
            &authority(),
            Duration::from_secs(1),
            &mut f.control.operation_budget(),
        )
        .unwrap();
    f.control
        .inner_for_test()
        .test_install_source_host(&f.db, short)
        .unwrap();
    f.control.refresh(&f.db, &AtomicBool::new(false)).unwrap();
    data(&f).unwrap();
    let binding = f
        .control
        .inner_for_test()
        .query_binding(&f.db, "tenant-a", Deadline::after(Duration::from_secs(30)))
        .unwrap();
    std::thread::sleep(Duration::from_millis(1100));
    assert!(data(&f).is_err());
    assert!(
        binding
            .verify(&f.db, Deadline::after(Duration::from_secs(30)))
            .is_err()
    );
    f.control.refresh(&f.db, &AtomicBool::new(false)).unwrap();
    data(&f).unwrap();
    assert!(
        binding
            .verify(&f.db, Deadline::after(Duration::from_secs(30)))
            .is_err()
    );
}
