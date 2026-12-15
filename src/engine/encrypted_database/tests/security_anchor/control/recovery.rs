use super::*;

#[test]
fn encrypted_control_513_step_cancelled_publication_keeps_prefix_and_resumes_with_original_guard() {
    let f = fixture();
    for generation in 2..=514 {
        publish(&f, generation, "admin-a");
    }
    let cancel = Arc::new(AtomicBool::new(false));
    let hook = cancel.clone();
    super::super::super::security_anchor::set_publish_hook(Box::new(move |_| {
        hook.store(true, Ordering::Release);
    }));
    let report = f.control.refresh(&f.db, &cancel).unwrap();
    assert!(report.cancelled);
    assert_eq!((report.current, report.failed), (0, 1));
    let floor = source(&f)
        .current_floor("tenant-a", Instant::now() + Duration::from_secs(30))
        .unwrap();
    assert_eq!(floor.security.unwrap().generation, 258); // bootstrap generation2 + one256 chunk
    assert!(check(&f).is_err());
    cancel.store(false, Ordering::Release);
    let report = f.control.refresh(&f.db, &cancel).unwrap();
    assert_eq!(
        (report.current, report.failed, report.activation_attempts),
        (1, 0, 1)
    );
    check(&f).unwrap();
    assert_eq!(
        source(&f)
            .current_floor("tenant-a", Instant::now() + Duration::from_secs(30))
            .unwrap()
            .policy_generation,
        514
    );
}

#[test]
fn encrypted_control_rebinds_after_authenticated_checkpoint_reopen_and_fences_old_binding() {
    let f = fixture();
    let old = f
        .control
        .inner_for_test()
        .query_binding(&f.db, "tenant-a", Deadline::after(Duration::from_secs(30)))
        .unwrap();
    f.db.checkpoint(
        EncryptedCheckpointOptions {
            mode: EncryptedCheckpointMode::Advance,
            deadline: Deadline::after(Duration::from_secs(30)),
        },
        &AtomicBool::new(false),
    )
    .unwrap();
    let Fixture { root, db, control } = f;
    let config = db.config.clone();
    drop(db);
    let db = Arc::new(EncryptedDatabase::open(config, runtime()).unwrap());
    assert!(
        control
            .check_all(&db, Deadline::after(Duration::from_secs(30)))
            .is_err()
    );
    let report = control.refresh(&db, &AtomicBool::new(false)).unwrap();
    assert_eq!(
        (report.current, report.failed, report.activation_attempts),
        (1, 0, 0)
    );
    control
        .check_all(&db, Deadline::after(Duration::from_secs(30)))
        .unwrap();
    assert!(
        old.verify(&db, Deadline::after(Duration::from_secs(30)))
            .is_err()
    );
    let f = Fixture { root, db, control };
    let source = source(&f);
    assert!(source.shares_memory_account(f.db.resources.resource_governor.retained_memory()));
}

#[test]
fn encrypted_control_original_guard_rejects_actual_rolled_back_source_even_if_cold_restored_host_matches()
 {
    let f = fixture();
    let backup = f.root.path().join("control-old-backup");
    f.db.backup(&backup).unwrap();
    let old_head = fs::read(head(&f)).unwrap();
    publish(&f, 2, "admin-a");
    f.control.refresh(&f.db, &AtomicBool::new(false)).unwrap();
    let restored = config(&f.root.path().join("control-restored"));
    EncryptedDatabase::restore(&backup, restored.clone(), runtime()).unwrap();
    let db = EncryptedDatabase::open(restored, runtime()).unwrap();
    fs::write(head(&f), &old_head).unwrap();
    let cold = db
        .prepare_object_security_anchor_control(
            &f.root.path().join("control.json"),
            &mut EncryptedObjectSecurityAnchorControl::startup_budget(),
        )
        .unwrap();
    let cold_report = cold.refresh(&db, &AtomicBool::new(false)).unwrap();
    assert_eq!((cold_report.current, cold_report.failed), (1, 0));
    cold.check_all(&db, Deadline::after(Duration::from_secs(30)))
        .unwrap();
    let report = f.control.refresh(&db, &AtomicBool::new(false)).unwrap();
    assert_eq!((report.current, report.failed), (0, 1));
    assert!(
        f.control
            .check_all(&db, Deadline::after(Duration::from_secs(30)))
            .is_err()
    );
    assert_eq!(fs::read(head(&f)).unwrap(), old_head);
}
