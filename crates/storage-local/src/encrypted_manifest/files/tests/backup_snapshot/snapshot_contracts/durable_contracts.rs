use super::*;

fn id() -> ResourceId {
    ResourceId::parse("storage-snapshot-row").unwrap()
}

#[test]
fn pending_replay_can_capture_original_durable_input_without_opening_write_gate() {
    let root = FailureRoot::new();
    let provider = Arc::new(TestProvider::new());
    let (storage, _) = live(root.path(), provider.clone());
    put(&storage, 1, b"pending-original-S");
    storage.flush_delta().unwrap();
    drop(storage);
    let config = LocalStorageConfig::default();
    let pending = LocalStorage::open_existing_encrypted_writable_with_resources(
        root.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider.clone(),
        trusted_root(),
    )
    .unwrap();
    assert_eq!(
        pending.flush_delta().unwrap_err().code,
        "STORAGE_RECOVERY_PENDING"
    );
    let io = pending.device_io.snapshot().unwrap();
    let keys = (
        provider.next.load(Ordering::SeqCst),
        provider.decrypted.load(Ordering::SeqCst),
    );
    let captured = pending.capture_encrypted_backup_snapshot().unwrap();
    assert_eq!(pending.device_io.snapshot().unwrap(), io);
    assert_eq!(
        (
            provider.next.load(Ordering::SeqCst),
            provider.decrypted.load(Ordering::SeqCst)
        ),
        keys
    );
    let captured = captured.authenticate().unwrap();
    captured
        .with_durable_snapshot(None, |snapshot| {
            assert_eq!(snapshot.get(&id())?, Some(b"pending-original-S".to_vec()));
            Ok(())
        })
        .unwrap();
    drop(captured);
    assert_eq!(
        pending.flush_delta().unwrap_err().code,
        "STORAGE_RECOVERY_PENDING"
    );
    pending
        .finish_encrypted_writable_replay_verified(CommitSeq(1))
        .unwrap();
    put(&pending, 2, b"explicitly-verified-replay-only");
    pending.flush_delta().unwrap();
}

#[test]
fn captured_durable_reader_keeps_original_s_after_suffix_flush_owner_drop_and_path_replacement() {
    let root = FailureRoot::new();
    let (storage, memory) = live(root.path(), Arc::new(TestProvider::new()));
    put(&storage, 1, b"original-durable-S");
    storage.flush_delta().unwrap();
    put(&storage, 2, b"mutable-H-suffix");
    let captured = storage
        .capture_encrypted_backup_snapshot()
        .unwrap()
        .authenticate()
        .unwrap();
    assert_eq!(captured.durable_head(), CommitSeq(1));
    assert_eq!(captured.logical_head(), CommitSeq(2));
    put(&storage, 3, b"advanced-S-plus-two");
    storage.flush_delta().unwrap();
    drop(storage);
    for file in captured.files() {
        let path = root.path().join("base").join(file.name().as_str());
        if path.exists() {
            let saved = path.with_file_name(format!(
                "saved-{}",
                path.file_name().unwrap().to_str().unwrap()
            ));
            fs::rename(&path, saved).unwrap();
            fs::write(&path, b"same named path is no longer the original input").unwrap();
        }
    }
    let before = memory.usage().used;
    captured
        .with_durable_snapshot(None, |snapshot| {
            assert_eq!(snapshot.get(&id())?, Some(b"original-durable-S".to_vec()));
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.usage().used, before);
    drop(captured);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn empty_physical_s_excludes_live_suffix_and_constructs_reader_without_io_or_kms() {
    let root = FailureRoot::new();
    let provider = Arc::new(TestProvider::new());
    let (storage, memory) = live(root.path(), provider.clone());
    put(&storage, 1, b"only-mutable");
    let captured = storage
        .capture_encrypted_backup_snapshot()
        .unwrap()
        .authenticate()
        .unwrap();
    assert_eq!(captured.durable_head(), CommitSeq(0));
    assert_eq!(captured.logical_head(), CommitSeq(1));
    let before = storage.device_io.snapshot().unwrap();
    let memory_before = memory.usage().used;
    let keys = (
        provider.next.load(Ordering::SeqCst),
        provider.decrypted.load(Ordering::SeqCst),
    );
    captured
        .with_durable_snapshot(None, |snapshot| {
            assert!(snapshot.get(&id())?.is_none());
            Ok(())
        })
        .unwrap();
    assert_eq!(storage.device_io.snapshot().unwrap(), before);
    assert_eq!(memory.usage().used, memory_before);
    assert_eq!(
        (
            provider.next.load(Ordering::SeqCst),
            provider.decrypted.load(Ordering::SeqCst)
        ),
        keys
    );
}

#[test]
fn durable_reader_exact_short_unwind_and_expired_priority_refund_original_metadata_account() {
    let root = FailureRoot::new();
    let (storage, memory) = live(root.path(), Arc::new(TestProvider::new()));
    let captured = storage
        .capture_encrypted_backup_snapshot()
        .unwrap()
        .authenticate()
        .unwrap();
    let before = memory.usage().used;
    let fee = captured
        .with_durable_snapshot(None, |_| Ok(memory.usage().used - before))
        .unwrap();
    assert!(fee > 0);
    assert_eq!(memory.usage().used, before);
    let exact = memory.reserve(memory.usage().limit - before - fee).unwrap();
    captured
        .with_durable_snapshot(None, |_| {
            assert_eq!(memory.usage().used, memory.usage().limit);
            Ok(())
        })
        .unwrap();
    drop(exact);
    let short = memory
        .reserve(memory.usage().limit - before - fee + 1)
        .unwrap();
    let mut entered = false;
    assert_eq!(
        captured
            .with_durable_snapshot(None, |_| {
                entered = true;
                Ok(())
            })
            .unwrap_err()
            .code,
        "MEMORY_BUDGET_EXCEEDED"
    );
    assert!(!entered);
    assert_eq!(
        captured
            .with_durable_snapshot(Some(Deadline::after(Duration::ZERO)), |_| {
                entered = true;
                Ok(())
            })
            .unwrap_err()
            .code,
        "IO_ADMISSION_TIMEOUT"
    );
    assert!(!entered);
    drop(short);
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| captured
            .with_durable_snapshot(None, |_| -> cognivium_common::Result<()> {
                panic!("durable reader callback unwind")
            })))
        .is_err()
    );
    assert_eq!(memory.usage().used, before);
    captured.with_durable_snapshot(None, |_| Ok(())).unwrap();
}

#[test]
fn durable_reader_cross_thread_keeps_original_readonly_cumulative_io_and_permissions() {
    let root = FailureRoot::new();
    let (storage, _) = live(root.path(), Arc::new(TestProvider::new()));
    put(&storage, 1, &b"x".repeat(65536));
    storage.flush_delta().unwrap();
    let original = storage.device_io.clone();
    let memory = SharedMemoryBudget::new(4096);
    let limits = DeviceIoOperationLimits {
        maximum_admitted_data_bytes: 2 * 1024 * 1024,
        maximum_metadata_operations: 100000,
    };
    let operation = original
        .observe_scoped_read_operation(&memory, limits, Deadline::unbounded())
        .unwrap();
    let captured = operation
        .run(|| storage.capture_encrypted_backup_snapshot()?.authenticate())
        .unwrap();
    captured
        .with_durable_snapshot(None, |snapshot| {
            assert_eq!(snapshot.get(&id())?.unwrap().len(), 65536);
            Ok(())
        })
        .unwrap();
    let first = operation.receipt().unwrap();
    assert!(first.admitted_data_bytes > 0);
    let remaining = limits.maximum_admitted_data_bytes - first.admitted_data_bytes;
    operation
        .run(|| {
            let mut reader = GovernedReader::new(
                io::repeat(0),
                original.clone(),
                cognivium_resource_governor::IoContext::bulk(),
            );
            io::copy(&mut reader.by_ref().take(remaining), &mut io::sink()).unwrap();
            Ok(())
        })
        .unwrap();
    let full = operation.receipt().unwrap();
    assert_eq!(full.admitted_data_bytes, limits.maximum_admitted_data_bytes);
    std::thread::spawn(move || {
        captured
            .with_durable_snapshot(None, |_| {
                assert_eq!(
                    original.capture_write_operation().unwrap_err().code,
                    "IO_OPERATION_READ_ONLY"
                );
                assert!(
                    GovernedReader::new(
                        io::Cursor::new(b"x"),
                        original,
                        cognivium_resource_governor::IoContext::bulk()
                    )
                    .read_exact(&mut [0; 1])
                    .is_err()
                );
                Ok(())
            })
            .unwrap()
    })
    .join()
    .unwrap();
    assert_eq!(
        operation.receipt().unwrap().admitted_data_bytes,
        full.admitted_data_bytes
    );
    assert_eq!(operation.receipt().unwrap().completed_write_bytes, 0);
}
