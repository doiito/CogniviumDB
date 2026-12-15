//! Actual encrypted publication ownership; not Engine/WAL lifecycle acceptance.
use super::*;
use cognivium_common::{Deadline, SharedMemoryBudget};
use cognivium_storage_api::{PointBatchOptions, PreparedWrite};

mod boundaries;

struct FailureRoot(Option<tempfile::TempDir>);

impl FailureRoot {
    fn path(&self) -> &Path {
        self.0.as_ref().expect("fixture root is owned").path()
    }
}

impl Drop for FailureRoot {
    fn drop(&mut self) {
        if std::thread::panicking()
            && let Some(root) = self.0.take()
        {
            let kept = root.keep();
            let _ = writeln!(
                std::io::stderr().lock(),
                "retained_test_failure_root={kept:?}"
            );
        }
    }
}

fn root() -> FailureRoot {
    FailureRoot(Some(tempfile::tempdir().unwrap()))
}

fn receipt(seq: u64) -> CommitReceipt {
    CommitReceipt {
        commit_seq: CommitSeq(seq),
        durable_lsn: seq,
    }
}

fn shared_resources(config: &LocalStorageConfig) -> (StorageResources, SharedMemoryBudget) {
    let original = StorageResources::isolated(config).unwrap();
    let limits = [
        original.retained_memory().usage().limit,
        original.columnar_read_memory().usage().limit,
        original.metadata_memory().usage().limit,
    ];
    let parent = SharedMemoryBudget::new(limits.iter().sum());
    (
        StorageResources::new_with_memory_domains(
            parent.child(limits[0]),
            parent.child(limits[1]),
            parent.child(limits[2]),
            original.column_codecs().clone(),
            original.device_io().clone(),
        ),
        parent,
    )
}

fn open_shared(
    path: &Path,
    config: &LocalStorageConfig,
    resources: StorageResources,
    provider: Arc<PausedProvider>,
) -> Arc<LocalStorage> {
    write_root(path);
    let storage = LocalStorage::initialize_empty_encrypted_writable_with_resources(
        path,
        config.clone(),
        resources,
        provider,
        trusted_root(),
    )
    .unwrap();
    storage
        .finish_encrypted_writable_replay_verified(CommitSeq(0))
        .unwrap();
    Arc::new(storage)
}

fn reopen(
    path: &Path,
    config: &LocalStorageConfig,
    provider: Arc<PausedProvider>,
    head: u64,
) -> LocalStorage {
    let storage = LocalStorage::open_existing_encrypted_writable_with_resources(
        path,
        config.clone(),
        StorageResources::isolated(config).unwrap(),
        provider,
        trusted_root(),
    )
    .unwrap();
    storage
        .finish_encrypted_writable_replay_verified(CommitSeq(head))
        .unwrap();
    storage
}

#[test]
fn actual_published_head_preserves_mvcc_and_original_gate_until_cross_thread_drop() {
    let _physical = crate::test_load_admission::physical_maintenance_permit();
    fn send<T: Send>() {}
    send::<crate::EncryptedPublishedCommit<'_>>();
    let root = root();
    let provider = Arc::new(PausedProvider::new());
    let (storage, config) = open(root.path(), provider.clone());
    publish(&storage, 1);
    let old = storage.snapshot(CommitSeq(1)).unwrap();
    let write = storage.prepare(&batch(2)).unwrap();
    let address = write.as_ref() as *const dyn PreparedWrite as *const () as usize;
    let held = storage
        .publish_encrypted_commit_held(write, receipt(2))
        .unwrap();
    assert_eq!(held.original_box_address_for_test(), address);
    assert_eq!(held.commit_seq(), CommitSeq(2));
    held.require_current(&storage).unwrap();
    assert_eq!(storage.head().unwrap(), CommitSeq(2));
    assert_eq!(
        old.get(&batch(1).mutations[0].resource_id).unwrap(),
        Some(vec![1; 8])
    );
    assert_eq!(
        storage
            .snapshot(CommitSeq(2))
            .unwrap()
            .get(&batch(2).mutations[0].resource_id)
            .unwrap(),
        Some(vec![2; 8])
    );
    let errors = [
        storage.prepare(&batch(3)).unwrap_err(),
        storage.flush_delta().unwrap_err(),
        storage.compact_delta().unwrap_err(),
        storage.reclaim_storage().unwrap_err(),
        storage.backup_view().unwrap_err(),
    ];
    for error in errors {
        assert_eq!(error.code, "STORAGE_WRITE_PENDING");
        assert!(error.retryable);
    }
    // These compatibility APIs already reject the encrypted profile before
    // gate admission; preserve their exact original refusal and no mutation.
    for error in [
        storage.checkpoint(CommitSeq(2)).unwrap_err(),
        storage.augment_history(CommitSeq(2), []).unwrap_err(),
    ] {
        assert_eq!(error.code, "STORAGE_ENCRYPTED_PROFILE_INCOMPLETE");
    }
    let before = storage.encrypted_operational_snapshot().unwrap();
    assert!(before.prepared_write_pending);
    assert_eq!(before.durable_delta_watermark, CommitSeq(0));
    std::thread::scope(|scope| scope.spawn(move || drop(held)).join().unwrap());
    assert!(
        !storage
            .encrypted_operational_snapshot()
            .unwrap()
            .prepared_write_pending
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
    let storage = reopen(root.path(), &config, provider, 2);
    assert_eq!(
        storage
            .snapshot(CommitSeq(1))
            .unwrap()
            .get(&batch(1).mutations[0].resource_id)
            .unwrap(),
        Some(vec![1; 8])
    );
    assert_eq!(
        storage
            .snapshot(CommitSeq(2))
            .unwrap()
            .get(&batch(2).mutations[0].resource_id)
            .unwrap(),
        Some(vec![2; 8])
    );
}

#[test]
fn original_exhausted_ancestor_needs_no_new_admission_or_box_after_publication() {
    let _physical = crate::test_load_admission::physical_maintenance_permit();
    let root = root();
    let provider = Arc::new(PausedProvider::new());
    let config = LocalStorageConfig {
        freeze_rows: 1,
        ..Default::default()
    };
    let (resources, parent) = shared_resources(&config);
    let storage = open_shared(root.path(), &config, resources, provider.clone());
    publish(&storage, 1);
    let write = storage.prepare(&batch(2)).unwrap();
    let address = write.as_ref() as *const dyn PreparedWrite as *const () as usize;
    let original = parent.usage().used;
    let sibling = parent.child(parent.usage().limit);
    let pressure = sibling.reserve(parent.available_bytes()).unwrap();
    assert_eq!(parent.available_bytes(), 0);
    let held = storage
        .publish_encrypted_commit_held(write, receipt(2))
        .unwrap();
    assert_eq!(held.original_box_address_for_test(), address);
    held.require_current(&storage).unwrap();
    assert_eq!(
        parent.available_bytes(),
        0,
        "same prepaid old Delta owner survives publication"
    );
    assert_eq!(storage.head().unwrap(), CommitSeq(2));
    drop(held);
    assert!(
        parent.available_bytes() > 0,
        "old Delta's original fee refunds only after holder release"
    );
    drop(pressure);
    assert!(parent.usage().used < original);
    storage.finish_encrypted_commit_maintenance().unwrap();
    drop(storage);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn older_actual_maintenance_cannot_publish_over_held_new_head_then_retry_reopens_both() {
    let _physical = crate::test_load_admission::physical_maintenance_permit();
    let root = root();
    let provider = Arc::new(PausedProvider::new());
    let (storage, config) = open(root.path(), provider.clone());
    publish(&storage, 1);
    let old = storage.snapshot(CommitSeq(1)).unwrap();
    let worker = paused(&storage, &provider);
    let attempt = catch_unwind(AssertUnwindSafe(|| {
        let write = storage.prepare(&batch(2)).unwrap();
        let held = storage
            .publish_encrypted_commit_held(write, receipt(2))
            .unwrap();
        held.require_current(&storage).unwrap();
        held
    }));
    provider.release();
    let done = worker.join().unwrap();
    let held = attempt.unwrap();
    done.unwrap();
    held.require_current(&storage).unwrap();
    let status = storage.encrypted_operational_snapshot().unwrap();
    assert_eq!(
        (
            status.logical_head,
            status.durable_delta_watermark,
            status.freezes_total
        ),
        (CommitSeq(2), CommitSeq(0), 0)
    );
    assert!(status.prepared_write_pending && !status.publication.recovery_required);
    assert_eq!(
        storage.read_state().unwrap().last_error_code.as_deref(),
        Some("STORAGE_WRITE_PENDING")
    );
    assert_eq!(
        old.get(&batch(1).mutations[0].resource_id).unwrap(),
        Some(vec![1; 8])
    );
    drop(held);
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
    let storage = reopen(root.path(), &config, provider, 2);
    for value in [1, 2] {
        assert_eq!(
            storage
                .snapshot(CommitSeq(value))
                .unwrap()
                .get(&batch(value as u8).mutations[0].resource_id)
                .unwrap(),
            Some(vec![value as u8; 8])
        );
    }
}
