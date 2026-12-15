use super::*;

#[test]
fn capture_is_prepaid_clone_and_vacant_slot_reuse_charge_once_and_epoch_survives_control_clone() {
    let root = crate::test_root::FailureRoot::new(tempfile::tempdir().unwrap());
    let memory = SharedMemoryBudget::new(256 * 1024 * 1024);
    let provider = Arc::new(Provider::default());
    let (store, control) = configured(root.path(), provider.clone(), memory.clone());
    let baseline = memory.usage().used;
    let generates = provider.generates.load(Ordering::Relaxed);
    let decrypts = provider.decrypts.load(Ordering::Relaxed);
    let io_before = serde_json::to_value(store.governor.snapshot().unwrap()).unwrap();
    let tail = capture(&control, EncryptedSourceBackupMode::TailOnly);
    assert_eq!(
        serde_json::to_value(store.governor.snapshot().unwrap()).unwrap(),
        io_before
    );
    assert_eq!(provider.generates.load(Ordering::Relaxed), generates);
    assert_eq!(provider.decrypts.load(Ordering::Relaxed), decrypts);
    let charged = memory.usage().used;
    let clone = tail.clone();
    assert_eq!(memory.usage().used, charged);
    let full = capture(&control, EncryptedSourceBackupMode::RetainedInventory);
    let both = memory.usage().used;
    drop(full);
    let replacement = capture(&control, EncryptedSourceBackupMode::RetainedInventory);
    assert_eq!(memory.usage().used, both, "reuse a prepaid vacant slot");
    drop(replacement);
    let controls = clone.control_snapshot();
    drop(tail);
    let before = control.key_dependency_capture().unwrap();
    assert_eq!(control.runtime.catalog_pin_floor().unwrap(), Some(15));
    drop(clone);
    let after = control.key_dependency_capture().unwrap();
    assert_eq!(before.snapshot(), after.snapshot());
    assert_ne!(
        before, after,
        "range epoch changes while original Control clone still lives"
    );
    assert_eq!(control.runtime.catalog_pin_floor().unwrap(), None);
    drop(controls);
    assert_eq!(memory.usage().used, baseline);
    drop(control);
    drop(store);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn tail_model_does_not_retain_unneeded_reclaimed_prefix_models() {
    let root = crate::test_root::FailureRoot::new(tempfile::tempdir().unwrap());
    let memory = SharedMemoryBudget::new(256 * 1024 * 1024);
    let (store, control) = configured(root.path(), Arc::new(Provider::default()), memory.clone());
    let first = {
        let runtime = control.runtime.lock().unwrap();
        Arc::downgrade(
            &runtime
                .catalog
                .tail
                .as_ref()
                .unwrap()
                .previous
                .as_ref()
                .unwrap()
                .previous
                .as_ref()
                .unwrap()
                .data,
        )
    };
    let tail = capture(&control, EncryptedSourceBackupMode::TailOnly);
    assert_eq!(
        control
            .reclaim_acknowledged_prefix(Deadline::after(Duration::from_secs(30)))
            .unwrap()
            .catalogs(),
        2
    );
    assert!(
        first.upgrade().is_none(),
        "tail input must release unrelated prefix models after real GC"
    );
    tail.verify_with_resources(
        &store.governor,
        &memory,
        Deadline::after(Duration::from_secs(30)),
    )
    .unwrap();
}

#[test]
fn last_drop_never_waits_for_source_locks_and_owned_inputs_keep_root_exclusive() {
    let root = crate::test_root::FailureRoot::new(tempfile::tempdir().unwrap());
    let memory = SharedMemoryBudget::new(256 * 1024 * 1024);
    let provider = Arc::new(Provider::default());
    let (store, control) = configured(root.path(), provider.clone(), memory.clone());
    let owned = capture(&control, EncryptedSourceBackupMode::RetainedInventory);
    let operation = control.runtime.operation.lock().unwrap();
    let runtime = control.runtime.lock().unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let worker = std::thread::spawn(move || {
        drop(owned);
        tx.send(()).unwrap();
    });
    let early = rx.recv_timeout(Duration::from_secs(5));
    drop(runtime);
    drop(operation);
    worker.join().unwrap();
    assert!(early.is_ok());
    let owned = capture(&control, EncryptedSourceBackupMode::TailOnly);
    let clone = owned.clone();
    drop(control);
    drop(store);
    drop(owned);
    let result = EncryptedPackageStore::open(
        root.path(),
        governor(),
        config(),
        provider.clone(),
        [1; 16],
        [2; 16],
        KEY_ID.into(),
        memory.clone(),
        Deadline::after(Duration::from_secs(30)),
    );
    assert_eq!(result.unwrap_err().code, "REPLICATION_ENCRYPTED_BUSY");
    drop(clone);
    assert_eq!(memory.usage().used, 0);
    drop(open_store(root.path(), provider, memory.clone()));
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn expired_pressure_and_busy_capture_refund_before_kms_and_preserve_authority() {
    let root = crate::test_root::FailureRoot::new(tempfile::tempdir().unwrap());
    let memory = SharedMemoryBudget::new(256 * 1024 * 1024);
    let provider = Arc::new(Provider::default());
    let (store, control) = configured(root.path(), provider.clone(), memory.clone());
    let baseline = memory.usage().used;
    let kms = provider.decrypts.load(Ordering::Relaxed);
    let pressure = memory.reserve(memory.usage().limit - baseline).unwrap();
    assert_eq!(
        control
            .capture_catalog_snapshot(
                EncryptedSourceBackupMode::TailOnly,
                Deadline::after(Duration::ZERO)
            )
            .unwrap_err()
            .code,
        "DEADLINE_EXCEEDED"
    );
    assert_eq!(
        control
            .capture_catalog_snapshot(
                EncryptedSourceBackupMode::TailOnly,
                Deadline::after(Duration::from_secs(30))
            )
            .unwrap_err()
            .code,
        "MEMORY_BUDGET_EXCEEDED"
    );
    drop(pressure);
    let operation = control.runtime.operation.lock().unwrap();
    assert_eq!(
        control
            .capture_catalog_snapshot(
                EncryptedSourceBackupMode::RetainedInventory,
                Deadline::after(Duration::from_secs(30))
            )
            .unwrap_err()
            .code,
        "REPLICATION_SOURCE_BUSY"
    );
    drop(operation);
    assert_eq!(memory.usage().used, baseline);
    assert_eq!(provider.decrypts.load(Ordering::Relaxed), kms);
    let owned = capture(&control, EncryptedSourceBackupMode::TailOnly);
    let charged = memory.usage().used;
    assert_eq!(
        owned
            .verify_with_resources(
                &store.governor,
                &SharedMemoryBudget::new(1),
                Deadline::after(Duration::from_secs(30))
            )
            .unwrap_err()
            .code,
        "MEMORY_BUDGET_EXCEEDED"
    );
    assert_eq!(
        owned
            .verify_with_resources(
                &governor(),
                &memory,
                Deadline::after(Duration::from_secs(30))
            )
            .unwrap_err()
            .code,
        "IO_OPERATION_DOMAIN"
    );
    assert_eq!(provider.decrypts.load(Ordering::Relaxed), kms);
    assert_eq!(memory.usage().used, charged);
    drop(owned);
    assert_eq!(memory.usage().used, baseline);
}
