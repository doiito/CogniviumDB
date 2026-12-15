//! Original admission failures and paused KMS must not become State exclusion.
use super::*;

pub(super) fn names(path: &Path) -> Vec<std::ffi::OsString> {
    let mut names = fs::read_dir(path.join("base"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect::<Vec<_>>();
    names.sort();
    names
}

#[test]
fn original_no_plan_pending_and_metadata_refusals_keep_health_and_owned_inputs() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let root = Root::new();
    let provider = Arc::new(PausedProvider::new());
    let (storage, _) = open(root.path(), provider.clone());
    let io = format!("{:?}", storage.device_io.snapshot().unwrap());
    let calls = provider.calls.load(Ordering::SeqCst);
    assert_eq!(storage.compact_delta().unwrap(), 0);
    assert_eq!(format!("{:?}", storage.device_io.snapshot().unwrap()), io);
    assert_eq!(provider.calls.load(Ordering::SeqCst), calls);
    for value in 1..=4 {
        publish(&storage, value);
        assert!(storage.flush_delta().unwrap());
    }
    let pending = storage.prepare(&batch(5)).unwrap();
    let io = format!("{:?}", storage.device_io.snapshot().unwrap());
    let calls = provider.calls.load(Ordering::SeqCst);
    assert_eq!(
        storage.compact_delta().unwrap_err().code,
        "STORAGE_WRITE_PENDING"
    );
    assert_eq!(format!("{:?}", storage.device_io.snapshot().unwrap()), io);
    assert_eq!(provider.calls.load(Ordering::SeqCst), calls);
    drop(pending);
    let account = storage
        .read_state()
        .unwrap()
        .file_view
        .metadata_owner
        .as_ref()
        .unwrap()
        .budget
        .clone();
    let before = account.usage().used;
    let pressure = account.reserve(account.usage().limit - before - 1).unwrap();
    let old_names = names(root.path());
    let generation = storage.read_state().unwrap().file_view.manifest.generation;
    let calls = provider.calls.load(Ordering::SeqCst);
    let error = storage.compact_delta().unwrap_err();
    assert_eq!(error.code, "STORAGE_MANIFEST_MEMORY");
    assert!(error.retryable && storage.is_write_healthy());
    assert_eq!(provider.calls.load(Ordering::SeqCst), calls);
    assert_eq!(names(root.path()), old_names);
    assert_eq!(
        storage.read_state().unwrap().file_view.manifest.generation,
        generation
    );
    assert_eq!(account.usage().used, account.usage().limit - 1);
    drop(pressure);
    assert_eq!(account.usage().used, before);
    assert_eq!(storage.compact_delta().unwrap(), 1);
}

#[test]
fn original_directory_peak_refuses_before_provider_or_creation_and_can_retry() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let root = Root::new();
    let provider = Arc::new(PausedProvider::new());
    let config = LocalStorageConfig {
        freeze_rows: 1,
        max_active_runs: 8,
        l0_hard_runs: 8,
        max_base_segments: 1,
        max_directory_entries: 15,
        max_purge_files: 15,
        ..LocalStorageConfig::default()
    };
    let resources = StorageResources::isolated(&config).unwrap();
    let storage = super::origins::open_shared(root.path(), &config, resources, provider.clone());
    let orphans = (0..6)
        .map(|ordinal| {
            root.path()
                .join("base")
                .join(format!("RUN-00000000000000000100-{ordinal:04}.cvdelta.enc"))
        })
        .collect::<Vec<_>>();
    for path in &orphans {
        fs::write(path, b"known unreferenced capacity fixture").unwrap();
    }
    assert_eq!(names(root.path()).len(), 13);
    let old_names = names(root.path());
    let calls = provider.calls.load(Ordering::SeqCst);
    let error = storage.compact_delta().unwrap_err();
    assert_eq!(error.code, "STORAGE_BACKPRESSURE");
    assert!(error.retryable && storage.is_write_healthy());
    assert_eq!(provider.calls.load(Ordering::SeqCst), calls);
    assert_eq!(names(root.path()), old_names);
    assert_eq!(storage.head().unwrap(), CommitSeq(4));
    assert_eq!(
        storage
            .device_io
            .snapshot()
            .unwrap()
            .capacity
            .reserved_bytes,
        0
    );
    for path in &orphans {
        fs::remove_file(path).unwrap();
    }
    assert_eq!(storage.compact_delta().unwrap(), 1);
}

#[test]
fn actual_compaction_provider_pause_keeps_fresh_reader_and_health_observable() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let root = Root::new();
    let provider = Arc::new(PausedProvider::new());
    let (storage, _) = open(root.path(), provider.clone());
    for value in 1..=4 {
        publish(&storage, value);
        assert!(storage.flush_delta().unwrap());
    }
    provider.armed.store(true, Ordering::SeqCst);
    let writing = storage.clone();
    let worker = std::thread::spawn(move || writing.compact_delta());
    let (pause, _) = provider
        .changed
        .wait_timeout_while(
            provider.pause.lock().unwrap(),
            Duration::from_secs(10),
            |state| !state.entered,
        )
        .unwrap();
    let entered = pause.entered;
    drop(pause);
    if !entered {
        provider.release();
        panic!(
            "actual compaction Delta provider not reached: {:?}",
            worker.join()
        );
    }
    let account = storage
        .read_state()
        .unwrap()
        .file_view
        .metadata_owner
        .as_ref()
        .unwrap()
        .budget
        .clone();
    let pressure = account
        .reserve(account.usage().limit - account.usage().used - 1)
        .unwrap();
    let calls = provider.calls.load(Ordering::SeqCst);
    let io = format!("{:?}", storage.device_io.snapshot().unwrap());
    let (send, receive) = mpsc::channel();
    let observing = storage.clone();
    let observer = std::thread::spawn(move || {
        let _ = send.send((
            observing.is_write_healthy(),
            observing.encrypted_operational_snapshot(),
        ));
    });
    let health = receive.recv_timeout(Duration::from_secs(5));
    let after_io = format!("{:?}", storage.device_io.snapshot().unwrap());
    let calls_after = provider.calls.load(Ordering::SeqCst);
    drop(pressure);
    let (send, receive) = mpsc::channel();
    let reading = storage.clone();
    let reader = std::thread::spawn(move || {
        let id = batch(1).mutations.remove(0).resource_id;
        let result = reading
            .snapshot(CommitSeq(4))
            .and_then(|snapshot| snapshot.get(&id));
        let _ = send.send(result);
    });
    let query = receive.recv_timeout(Duration::from_secs(5));
    let pending = storage.prepare(&batch(5));
    provider.release();
    observer.join().unwrap();
    reader.join().unwrap();
    let compacted = worker.join().unwrap();
    let (healthy, snapshot) = health.expect("health waited for actual compaction KMS");
    assert!(healthy);
    let snapshot = snapshot.unwrap();
    assert_eq!(snapshot.logical_head, CommitSeq(4));
    assert!(!snapshot.publication.recovery_required && !snapshot.prepared_write_pending);
    assert_eq!(
        snapshot.metadata_scan_memory.used,
        account.usage().limit - 1
    );
    assert_eq!(io, after_io);
    assert_eq!(calls, calls_after);
    assert_eq!(
        query
            .expect("fresh reader waited for actual compaction KMS")
            .unwrap(),
        Some(vec![4; 8])
    );
    assert_eq!(pending.unwrap_err().code, "STORAGE_MAINTENANCE_BUSY");
    assert_eq!(compacted.unwrap(), 1);
    assert!(storage.is_write_healthy());
}
