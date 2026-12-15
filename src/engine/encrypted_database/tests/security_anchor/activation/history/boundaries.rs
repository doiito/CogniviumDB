use super::*;

#[test]
fn encrypted_history_foreign_maintenance_instance_scoped_and_unprivileged_managers_cannot_publish()
{
    let f = fixture(true);
    let other = fixture(true);
    populate(&f, 1);
    let original = fs::read(head_path(&f)).unwrap();
    let foreign = other.db.trusted_host_security_history_maintenance();
    assert!(matches!(f.db.prepare_object_security_history(
        &foreign, &admin(), &authority(), f.source.clone(), work(),
    ), Err(Error::CodedConflict { code, .. }) if code == "OBJECT_SECURITY_HISTORY_DATABASE_MISMATCH"));
    let privilege = f.db.trusted_host_security_history_maintenance();
    let scoped = ObjectPolicyPrincipal::authenticated(
        "tenant-a",
        "admin-a",
        7,
        [0x51; 32],
        ObjectPolicyRequestScope {
            agent: Some("host-adapter"),
            purpose: Some("administration"),
            workspace: Some("private"),
        },
    )
    .unwrap();
    for principal in [
        scoped,
        principal("tenant-a", "reader", false),
        principal("tenant-b", "admin-a", false),
    ] {
        assert!(
            f.db.prepare_object_security_history(
                &privilege,
                &principal,
                &authority(),
                f.source.clone(),
                work()
            )
            .is_err()
        );
    }
    let mut job = prepare(&f);
    let chunk = job.next_chunk(&f.db).unwrap().unwrap();
    assert!(chunk.proof(&other.db).is_err());
    assert!(job.publish_chunk(&other.db, &f.source, chunk).is_err());
    assert!(job.next_chunk(&f.db).is_err());
    assert_eq!(fs::read(head_path(&f)).unwrap(), original);
}

#[test]
fn encrypted_history_original_work_physical_io_capture_memory_and_deadline_reject_with_refund() {
    let f = fixture(true);
    populate(&f, 2);
    let warm = prepare(&f);
    let spent = work().remaining_io_bytes() - warm.remaining_io_bytes();
    drop(warm);
    let memory = f.db.resources.resource_governor.retained_memory();
    let before = memory.usage().used;
    let projection = f.db.resources.projection_memory.usage().used;
    let reads = f.db.metrics().unwrap().storage.point_gets_total;
    let zero = ResourceBudget::new(
        0,
        256 * 1024 * 1024,
        Deadline::after(Duration::from_secs(30)),
    );
    assert!(prepare_with(&f.db, f.source.clone(), zero).is_err());
    assert_eq!(f.db.metrics().unwrap().storage.point_gets_total, reads);
    let expired = ResourceBudget::new(65_536, 256 * 1024 * 1024, Deadline::after(Duration::ZERO));
    assert!(matches!(
        prepare_with(&f.db, f.source.clone(), expired),
        Err(Error::DeadlineExceeded)
    ));
    let held = memory
        .reserve(memory.usage().limit - before - object_policy::host::CAPTURE_BYTES + 1)
        .unwrap();
    assert!(prepare_with(&f.db, f.source.clone(), work()).is_err());
    drop(held);
    assert_eq!(f.db.metrics().unwrap().storage.point_gets_total, reads);
    let base_bytes = serde_json::to_vec(&f.db.runtime.test_integration_record(2).unwrap())
        .unwrap()
        .len() as u64;
    // Each point keeps the original 4MiB admission. The last admission follows
    // the actual bytes of policy and earlier points, plus the spool precharge.
    let threshold = spent - base_bytes + 4 * 1024 * 1024;
    let one_short = ResourceBudget::new(
        65_536,
        threshold - 1,
        Deadline::after(Duration::from_secs(30)),
    );
    assert!(prepare_with(&f.db, f.source.clone(), one_short).is_err());
    assert!(scratch_files(&f.db.config.data_dir).is_empty());
    let exact = ResourceBudget::new(65_536, threshold, Deadline::after(Duration::from_secs(30)));
    drop(prepare_with(&f.db, f.source.clone(), exact).unwrap());
    assert_eq!(memory.usage().used, before);
    assert_eq!(f.db.resources.projection_memory.usage().used, projection);
}

#[test]
fn encrypted_history_shared_scratch_initialization_never_reconciles_a_live_recipe() {
    let f = fixture(true);
    populate(&f, 2);
    let mut a = prepare(&f);
    let files = cipher_runs(&f.db);
    assert!(!files.is_empty());
    assert!(matches!(prepare_with(&f.db, f.source.clone(), work()),
        Err(Error::Backpressure { code, .. }) if code == "EXTERNAL_SORT_BUSY"));
    assert!(files.iter().all(|path| path.exists()));
    let held = f.db.history_scratch.lock().unwrap();
    assert!(matches!(prepare_with(&f.db, f.source.clone(), work()),
        Err(Error::Backpressure { code, .. }) if code == "OBJECT_SECURITY_HISTORY_RUNTIME_BUSY"));
    drop(held);
    assert_eq!(finish(&f, &mut a), [2]);
}

#[test]
fn encrypted_history_poisoned_scratch_runtime_requires_authenticated_reopen_without_io() {
    let f = fixture(true);
    populate(&f, 1);
    drop(prepare(&f));
    let state_before = state(&f.db, "admin-a");
    let head = fs::read(head_path(&f)).unwrap();
    let memory = f.db.resources.resource_governor.retained_memory();
    let used = memory.usage().used;
    let reads = f.db.metrics().unwrap().storage.point_gets_total;
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _held = f.db.history_scratch.lock().unwrap();
            panic!("test scratch initializer unwind");
        }))
        .is_err()
    );
    let scope =
        f.db.resources
            .resource_governor
            .device_io()
            .observe_scoped_read_operation(
                memory,
                cognivium_resource_governor::DeviceIoOperationLimits {
                    maximum_admitted_data_bytes: 1,
                    maximum_metadata_operations: 1,
                },
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap();
    scope
        .run(|| {
            for _ in 0..2 {
                assert!(matches!(prepare_with(&f.db, f.source.clone(), work()),
                Err(Error::RecoveryRequired { code, .. }) if code == "DATABASE_RECOVERY_REQUIRED"));
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(scope.receipt().unwrap().completed_read_bytes, 0);
    assert_eq!(scope.receipt().unwrap().metadata_operations, 0);
    drop(scope);
    assert_eq!(memory.usage().used, used);
    assert_eq!(f.db.metrics().unwrap().storage.point_gets_total, reads);
    assert_eq!(state(&f.db, "admin-a"), state_before);
    assert_eq!(fs::read(head_path(&f)).unwrap(), head);
    let Fixture {
        root,
        db,
        source,
        path,
    } = f;
    let config = db.config.clone();
    drop(source);
    drop(db);
    let db = Arc::new(EncryptedDatabase::open(config, runtime()).unwrap());
    let source = db
        .open_object_security_anchor_source(
            &path,
            &authority(),
            Duration::from_secs(30),
            &mut work(),
        )
        .unwrap();
    source.refresh_tenant("tenant-a", &mut work()).unwrap();
    let f = Fixture {
        root,
        db,
        source,
        path,
    };
    assert_eq!(finish(&f, &mut prepare(&f)), [1]);
}
