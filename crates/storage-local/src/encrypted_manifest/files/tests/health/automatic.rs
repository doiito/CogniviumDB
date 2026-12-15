//! Actual provider pause, concurrent MVCC tail, and reversible gate contention.
use super::*;
mod compaction;
mod published;
mod source_preflight;

fn open(path: &Path, provider: Arc<PausedProvider>) -> (Arc<LocalStorage>, LocalStorageConfig) {
    write_root(path);
    let config = LocalStorageConfig {
        freeze_rows: 1,
        ..LocalStorageConfig::default()
    };
    let storage = LocalStorage::initialize_empty_encrypted_writable_with_resources(
        path,
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider,
        trusted_root(),
    )
    .unwrap();
    storage
        .finish_encrypted_writable_replay_verified(CommitSeq(0))
        .unwrap();
    (Arc::new(storage), config)
}

fn batch(value: u8) -> MutationBatch {
    MutationBatch {
        mutations: vec![Mutation {
            resource_id: ResourceId::parse("automatic-original-row").unwrap(),
            type_url: "automatic.mvcc".into(),
            schema_version: 1,
            operation: MutationOperation::Put,
            payload: vec![value; 8],
        }],
    }
}

fn publish(storage: &LocalStorage, value: u8) {
    let prepared = storage.prepare(&batch(value)).unwrap();
    storage
        .publish_encrypted_commit_deferred(
            prepared,
            CommitReceipt {
                commit_seq: CommitSeq(u64::from(value)),
                durable_lsn: u64::from(value),
            },
        )
        .unwrap();
}

fn paused(
    storage: &Arc<LocalStorage>,
    provider: &PausedProvider,
) -> std::thread::JoinHandle<Result<()>> {
    provider.armed.store(true, Ordering::SeqCst);
    let worker_storage = storage.clone();
    let worker = std::thread::spawn(move || worker_storage.finish_encrypted_commit_maintenance());
    let (pause, _) = provider
        .changed
        .wait_timeout_while(
            provider.pause.lock().unwrap(),
            Duration::from_secs(10),
            |p| !p.entered,
        )
        .unwrap();
    let entered = pause.entered;
    drop(pause);
    if !entered {
        provider.release();
        panic!("actual Delta generate not reached: {:?}", worker.join());
    }
    worker
}

#[test]
fn original_deadline_after_real_delta_provider_never_selects_new_control_and_replays_original_wal()
{
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let root = tempfile::tempdir().unwrap();
    let provider = Arc::new(PausedProvider::new());
    let (storage, config) = open(root.path(), provider.clone());
    publish(&storage, 1);
    let calls = provider.calls.load(Ordering::SeqCst);
    provider.armed.store(true, Ordering::SeqCst);
    let device = storage.device_io.clone();
    let deadline = cognivium_common::Deadline::after(Duration::from_secs(2));
    let worker_storage = storage.clone();
    let worker = std::thread::spawn(move || {
        device.run_with_write_deadline(Some(deadline), || {
            worker_storage.finish_encrypted_commit_maintenance()
        })
    });
    let (pause, _) = provider
        .changed
        .wait_timeout_while(
            provider.pause.lock().unwrap(),
            Duration::from_secs(10),
            |p| !p.entered,
        )
        .unwrap();
    let entered = pause.entered;
    let entered_before_expiry = deadline.check().is_ok();
    drop(pause);
    if entered {
        std::thread::sleep(deadline.remaining());
        while deadline.check().is_ok() {
            std::thread::yield_now();
        }
    }
    provider.release();
    let outcome = worker.join().unwrap();
    assert!(
        entered && entered_before_expiry,
        "actual Delta provider was not paused before expiry: {outcome:?}"
    );
    assert_eq!(outcome.unwrap_err().code, "IO_ADMISSION_TIMEOUT");
    assert_eq!(
        provider.calls.load(Ordering::SeqCst),
        calls + 1,
        "expired Delta generate must not reach Control generate or decrypt"
    );
    let status = storage.encrypted_operational_snapshot().unwrap();
    assert_eq!(
        (
            status.logical_head,
            status.durable_delta_watermark,
            status.freezes_total
        ),
        (CommitSeq(1), CommitSeq(0), 0)
    );
    assert!(!status.prepared_write_pending);
    assert_eq!(
        storage
            .snapshot(CommitSeq(1))
            .unwrap()
            .get(&batch(1).mutations[0].resource_id)
            .unwrap(),
        Some(vec![1; 8])
    );
    drop(storage);

    let authenticated = LocalStorage::open_existing_encrypted_read_only_with_resources(
        root.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider.as_ref(),
        trusted_root(),
    )
    .unwrap();
    assert_eq!(authenticated.read_state().unwrap().head, CommitSeq(0));
    drop(authenticated);
    let recovered = LocalStorage::open_existing_encrypted_writable_with_resources(
        root.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider,
        trusted_root(),
    )
    .unwrap();
    recovered
        .replay_encrypted_writable_verified(
            &batch(1),
            CommitReceipt {
                commit_seq: CommitSeq(1),
                durable_lsn: 1,
            },
        )
        .unwrap();
    recovered
        .finish_encrypted_writable_replay_verified(CommitSeq(1))
        .unwrap();
    assert_eq!(
        recovered
            .snapshot(CommitSeq(1))
            .unwrap()
            .get(&batch(1).mutations[0].resource_id)
            .unwrap(),
        Some(vec![1; 8])
    );
}

#[test]
fn explicit_reencryption_during_automatic_provider_work_returns_retryable_busy() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let root = tempfile::tempdir().unwrap();
    let provider = Arc::new(PausedProvider::new());
    let (storage, _) = open(root.path(), provider.clone());
    publish(&storage, 1);
    let automatic = paused(&storage, &provider);
    let (sender, receiver) = std::sync::mpsc::channel();
    let explicit_storage = storage.clone();
    let explicit = std::thread::spawn(move || {
        sender
            .send(explicit_storage.reencrypt_next_storage_file())
            .unwrap();
    });
    let result = receiver.recv_timeout(Duration::from_secs(5));
    // Release the real provider and join both workers before asserting, even
    // when a regression makes explicit admission wait for the format owner.
    provider.release();
    let explicit_done = explicit.join();
    let automatic_done = automatic.join();
    explicit_done.unwrap();
    automatic_done.unwrap().unwrap();
    let error = result
        .expect("explicit reencryption waited for the automatic format owner")
        .unwrap_err();
    assert_eq!(error.code, "STORAGE_MAINTENANCE_BUSY");
    assert!(error.retryable);
    let status = storage.encrypted_operational_snapshot().unwrap();
    assert!(!status.publication.recovery_required && !status.prepared_write_pending);
    assert_eq!(status.logical_head, CommitSeq(1));
    assert_eq!(status.durable_delta_watermark, CommitSeq(1));
    assert_eq!(status.freezes_total, 1);
}

#[test]
fn automatic_freeze_retains_real_concurrent_tail_and_old_snapshot_through_handoff_and_reopen() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let root = tempfile::tempdir().unwrap();
    let provider = Arc::new(PausedProvider::new());
    let (storage, config) = open(root.path(), provider.clone());
    publish(&storage, 1);
    let old = storage.snapshot(CommitSeq(1)).unwrap();
    let worker = paused(&storage, &provider);
    let concurrent = catch_unwind(AssertUnwindSafe(|| {
        publish(&storage, 2);
        storage.finish_encrypted_commit_maintenance().unwrap();
        storage
            .snapshot(CommitSeq(2))
            .unwrap()
            .get(&batch(2).mutations[0].resource_id)
            .unwrap()
    }));
    provider.release();
    let maintenance = worker.join().unwrap();
    assert_eq!(concurrent.unwrap().unwrap(), vec![2; 8]);
    maintenance.unwrap();
    let snapshot = storage.encrypted_operational_snapshot().unwrap();
    assert_eq!(
        (
            snapshot.logical_head,
            snapshot.durable_delta_watermark,
            snapshot.memtable_rows
        ),
        (CommitSeq(2), CommitSeq(1), 1)
    );
    assert!(!snapshot.publication.recovery_required && !snapshot.prepared_write_pending);
    assert_eq!(
        old.get(&batch(1).mutations[0].resource_id)
            .unwrap()
            .unwrap(),
        vec![1; 8]
    );
    assert_eq!(
        storage
            .snapshot(CommitSeq(2))
            .unwrap()
            .get(&batch(2).mutations[0].resource_id)
            .unwrap()
            .unwrap(),
        vec![2; 8]
    );
    storage.finish_encrypted_commit_maintenance().unwrap();
    assert_eq!(
        storage
            .encrypted_operational_snapshot()
            .unwrap()
            .durable_delta_watermark,
        CommitSeq(2)
    );
    drop(old);
    drop(storage);
    let reopened = LocalStorage::open_existing_encrypted_writable_with_resources(
        root.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider,
        trusted_root(),
    )
    .unwrap();
    reopened
        .finish_encrypted_writable_replay_verified(CommitSeq(2))
        .unwrap();
    assert_eq!(
        reopened
            .snapshot(CommitSeq(1))
            .unwrap()
            .get(&batch(1).mutations[0].resource_id)
            .unwrap()
            .unwrap(),
        vec![1; 8]
    );
    assert_eq!(
        reopened
            .snapshot(CommitSeq(2))
            .unwrap()
            .get(&batch(2).mutations[0].resource_id)
            .unwrap()
            .unwrap(),
        vec![2; 8]
    );
}

#[test]
fn automatic_gate_contention_removes_only_its_unpublished_run_and_preserves_admitted_writer() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let root = tempfile::tempdir().unwrap();
    let provider = Arc::new(PausedProvider::new());
    let (storage, _) = open(root.path(), provider.clone());
    publish(&storage, 1);
    let before = storage.encrypted_operational_snapshot().unwrap();
    let worker = paused(&storage, &provider);
    let admitted = storage.prepare(&batch(2));
    provider.release();
    worker.join().unwrap().unwrap();
    let admitted = admitted.unwrap();
    let after = storage.encrypted_operational_snapshot().unwrap();
    assert!(!after.publication.recovery_required && after.prepared_write_pending);
    assert_eq!(
        (
            after.logical_head,
            after.durable_delta_watermark,
            after.freezes_total
        ),
        (CommitSeq(1), CommitSeq(0), 0)
    );
    assert_eq!(
        (after.active_bytes, after.managed_bytes),
        (before.active_bytes, before.managed_bytes)
    );
    assert!(
        !fs::read_dir(root.path().join("base"))
            .unwrap()
            .any(|entry| entry
                .unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with("RUN-"))
    );
    storage
        .publish_encrypted_commit_deferred(
            admitted,
            CommitReceipt {
                commit_seq: CommitSeq(2),
                durable_lsn: 2,
            },
        )
        .unwrap();
    storage.finish_encrypted_commit_maintenance().unwrap();
    assert_eq!(
        storage
            .snapshot(CommitSeq(2))
            .unwrap()
            .get(&batch(2).mutations[0].resource_id)
            .unwrap()
            .unwrap(),
        vec![2; 8]
    );
    assert!(storage.is_write_healthy());
}
