use super::*;
use cognivium_common::positioned_io::PositionedRead;

#[test]
fn concurrent_preparations_have_independent_anchors_and_hold_original_root_until_last_input() {
    let root = crate::test_root::FailureRoot::new(tempfile::tempdir().unwrap());
    let parent = SharedMemoryBudget::new(256 * 1024 * 1024);
    let scratch = SharedMemoryBudget::new(256 * 1024 * 1024);
    let provider = Arc::new(Provider::default());
    let (store, control) = setup(root.path(), provider.clone(), parent.clone());
    let captured = control
        .capture_catalog_snapshot(
            crate::EncryptedSourceBackupMode::TailOnly,
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
    let (first, second) = std::thread::scope(|scope| {
        let build = || {
            captured.prepare_backup_with_resources(
                &store.governor,
                &scratch,
                Deadline::after(Duration::from_secs(30)),
            )
        };
        let first = scope.spawn(build);
        let second = scope.spawn(build);
        (
            first.join().unwrap().unwrap(),
            second.join().unwrap().unwrap(),
        )
    });
    let one = first.input(BACKUP_ANCHOR_FILE).unwrap();
    let two = second.input(BACKUP_ANCHOR_FILE).unwrap();
    assert!(!Arc::ptr_eq(&one, &two));
    for (inventory, input) in [(&first, &one), (&second, &two)] {
        let file = inventory
            .files()
            .iter()
            .find(|f| f.relative_path() == BACKUP_ANCHOR_FILE)
            .unwrap();
        let mut bytes = vec![0; file.bytes() as usize];
        assert_eq!(input.read_at(&mut bytes, 0).unwrap(), bytes.len());
        assert_eq!(Digest::blake3(&bytes), *file.digest());
        assert_eq!(input.read_at(&mut [0; 1], u64::MAX).unwrap(), 0);
    }
    assert!(!root.path().join(BACKUP_ANCHOR_FILE).exists());
    assert!(
        !root
            .path()
            .join(crate::control::BACKUP_ANCHOR_NEXT_FILE)
            .exists()
    );
    let control_input = first.input(SOURCE_FILE).unwrap();
    drop(first);
    drop(second);
    drop(one);
    drop(two);
    drop(captured);
    drop(control);
    let io = store.governor.clone();
    drop(store);
    assert!(
        EncryptedPackageStore::open(
            root.path(),
            io.clone(),
            config(),
            provider.clone(),
            [1; 16],
            [2; 16],
            KEY_ID.into(),
            parent.clone(),
            Deadline::after(Duration::from_secs(30))
        )
        .is_err()
    );
    assert!(parent.usage().used > 0 && scratch.usage().used > 0);
    drop(control_input);
    assert_eq!(parent.usage().used, 0);
    assert_eq!(scratch.usage().used, 0);
    let reopened = EncryptedPackageStore::open(
        root.path(),
        io,
        config(),
        provider,
        [1; 16],
        [2; 16],
        KEY_ID.into(),
        parent,
        Deadline::after(Duration::from_secs(30)),
    )
    .unwrap();
    drop(reopened);
}

#[test]
fn admission_deadline_and_provider_error_unwind_refund_without_mutating_source() {
    let root = crate::test_root::FailureRoot::new(tempfile::tempdir().unwrap());
    let provider = Arc::new(AnchorProvider::default());
    let memory = SharedMemoryBudget::new(256 * 1024 * 1024);
    let (store, control) = setup(root.path(), provider.clone(), memory);
    let captured = control
        .capture_catalog_snapshot(
            crate::EncryptedSourceBackupMode::RetainedInventory,
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
    let one_short = SharedMemoryBudget::new(captured.backup_memory_bytes().unwrap() - 1);
    let generates = provider.inner.generates.load(Ordering::Relaxed);
    let decrypts = provider.inner.decrypts.load(Ordering::Relaxed);
    let before = backup_tree_bytes(root.path());
    assert!(
        captured
            .prepare_backup_with_resources(
                &store.governor,
                &one_short,
                Deadline::after(Duration::from_secs(30))
            )
            .is_err()
    );
    assert_eq!(one_short.usage().used, 0);
    assert_eq!(provider.inner.generates.load(Ordering::Relaxed), generates);
    assert_eq!(provider.inner.decrypts.load(Ordering::Relaxed), decrypts);
    let scratch = SharedMemoryBudget::new(captured.backup_memory_bytes().unwrap());
    assert!(
        captured
            .prepare_backup_with_resources(
                &store.governor,
                &scratch,
                Deadline::after(Duration::ZERO)
            )
            .is_err()
    );
    assert_eq!(scratch.usage().used, 0);
    for mode in [1, 2] {
        provider.failure.store(mode, Ordering::Relaxed);
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            captured.prepare_backup_with_resources(
                &store.governor,
                &scratch,
                Deadline::after(Duration::from_secs(30)),
            )
        }));
        if mode == 1 {
            assert_eq!(result.unwrap().unwrap_err().code, "REPLICATION_KEY_DENIED");
        } else {
            assert!(result.is_err());
        }
        assert_eq!(scratch.usage().used, 0);
        assert_eq!(backup_tree_bytes(root.path()), before);
        control.key_dependency_capture().unwrap();
    }
    provider.failure.store(0, Ordering::Relaxed);
    let prepared = captured
        .prepare_backup_with_resources(
            &store.governor,
            &scratch,
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
    drop(prepared);
    assert_eq!(scratch.usage().used, 0);
    assert_eq!(backup_tree_bytes(root.path()), before);
}

#[test]
fn caller_io_caps_and_foreign_domain_reject_before_anchor_without_refilling_accounts() {
    let root = crate::test_root::FailureRoot::new(tempfile::tempdir().unwrap());
    let parent = SharedMemoryBudget::new(256 * 1024 * 1024);
    let scratch = SharedMemoryBudget::new(256 * 1024 * 1024);
    let provider = Arc::new(Provider::default());
    let (store, base) = open_store_with_base(root.path(), provider.clone(), parent);
    let control = EncryptedSourceControl::initialize(
        store.clone(),
        vec![KEY_ID.into()],
        Digest::blake3(b"owned-backup-io"),
        seed(),
        Deadline::after(Duration::from_secs(30)),
    )
    .unwrap();
    let (_, publication, _) = export_package(&store, &control.state().unwrap(), 11, 12);
    control
        .record_published(&publication, Deadline::after(Duration::from_secs(30)))
        .unwrap();
    let captured = control
        .capture_catalog_snapshot(
            crate::EncryptedSourceBackupMode::RetainedInventory,
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
    let counts = (
        provider.generates.load(Ordering::Relaxed),
        provider.decrypts.load(Ordering::Relaxed),
    );
    let endpoint_memory = SharedMemoryBudget::new(1024 * 1024);
    for limits in [
        DeviceIoOperationLimits {
            maximum_admitted_data_bytes: 1,
            maximum_metadata_operations: 1000,
        },
        DeviceIoOperationLimits {
            maximum_admitted_data_bytes: 1024 * 1024 * 1024,
            maximum_metadata_operations: 1,
        },
    ] {
        let (caller, _observer) = base
            .observe_operation(
                &endpoint_memory,
                limits,
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap();
        assert!(
            captured
                .prepare_backup_with_resources(
                    &caller,
                    &scratch,
                    Deadline::after(Duration::from_secs(30))
                )
                .is_err()
        );
        assert_eq!(scratch.usage().used, 0);
        assert!(
            captured
                .prepare_backup_with_resources(
                    &caller,
                    &scratch,
                    Deadline::after(Duration::from_secs(30))
                )
                .is_err()
        );
        assert_eq!(scratch.usage().used, 0);
    }
    assert_eq!(provider.generates.load(Ordering::Relaxed), counts.0);
    assert_eq!(provider.decrypts.load(Ordering::Relaxed), counts.1);
    assert_eq!(
        captured
            .prepare_backup_with_resources(
                &governor(),
                &scratch,
                Deadline::after(Duration::from_secs(30))
            )
            .unwrap_err()
            .code,
        "IO_OPERATION_DOMAIN"
    );
    assert_eq!(scratch.usage().used, 0);
    assert!(!root.path().join(BACKUP_ANCHOR_FILE).exists());
}
