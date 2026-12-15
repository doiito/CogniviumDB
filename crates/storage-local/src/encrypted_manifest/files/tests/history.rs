use std::time::Duration;

use cognivium_common::{Deadline, Result, StableError};
use cognivium_storage_api::{Checkpoint, HistoryMutation, SnapshotReader};

use super::*;

const PREFIX: &str = "review:";
const TYPE_URL: &str = "review-locator";
const MARKER: &[u8] = b"encrypted-history-reconstruction-marker";

fn config() -> LocalStorageConfig {
    LocalStorageConfig {
        base_segment_target_rows: 1,
        ..LocalStorageConfig::default()
    }
}

fn row(id: &str, seq: u64, value: &[u8], delete: bool) -> HistoryMutation {
    HistoryMutation {
        commit_seq: CommitSeq(seq),
        mutation: Mutation {
            resource_id: ResourceId::parse(id).unwrap(),
            type_url: if id.starts_with(PREFIX) {
                TYPE_URL
            } else {
                "unrelated"
            }
            .into(),
            schema_version: 1,
            operation: if delete {
                MutationOperation::Delete
            } else {
                MutationOperation::Put
            },
            payload: value.to_vec(),
        },
    }
}

fn replay(storage: &LocalStorage, row: HistoryMutation) {
    storage
        .replay_encrypted_writable_verified(
            &MutationBatch {
                mutations: vec![row.mutation],
            },
            CommitReceipt {
                commit_seq: row.commit_seq,
                durable_lsn: row.commit_seq.0,
            },
        )
        .unwrap();
}

fn open_pending(path: &Path, provider: Arc<dyn KeyProvider>) -> LocalStorage {
    let config = config();
    LocalStorage::open_existing_encrypted_writable_with_resources(
        path,
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider,
        trusted_root(),
    )
    .unwrap()
}

pub(super) fn fixture(path: &Path, provider: Arc<dyn KeyProvider>) -> LocalStorage {
    write_root(path);
    let config = config();
    let storage = LocalStorage::initialize_empty_encrypted_writable_with_resources(
        path,
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider.clone(),
        trusted_root(),
    )
    .unwrap();
    replay(&storage, row("review:a", 1, MARKER, false));
    replay(&storage, row("unrelated", 2, b"preserved", false));
    storage
        .finish_encrypted_writable_replay_verified(CommitSeq(2))
        .unwrap();
    storage.flush_delta().unwrap();
    drop(storage);
    let storage = open_pending(path, provider);
    replay(&storage, row("review:a", 3, b"", true));
    storage
}

pub(super) fn history() -> Vec<Result<HistoryMutation>> {
    vec![
        Ok(row("meta:coverage", 3, b"complete", false)),
        Ok(row("review:a", 1, MARKER, false)),
        Ok(row("review:a", 3, b"", true)),
        Ok(row("review:b", 2, b"backfilled", false)),
        Ok(row("review:b", 3, b"", true)),
    ]
}

pub(super) fn reconcile(
    storage: &LocalStorage,
    rows: impl IntoIterator<Item = Result<HistoryMutation>>,
) -> Result<Checkpoint> {
    storage.reconcile_encrypted_history_pending_with_deadline(
        CommitSeq(3),
        rows,
        PREFIX,
        TYPE_URL,
        Deadline::after(Duration::from_secs(30)),
    )
}

fn head_bytes(path: &Path) -> Vec<u8> {
    fs::read(path.join("base/MANIFEST.head")).unwrap()
}

pub(super) fn get(snapshot: &dyn SnapshotReader, id: &str) -> Option<Vec<u8>> {
    snapshot.get(&ResourceId::parse(id).unwrap()).unwrap()
}

pub(super) fn readonly(path: &Path, provider: &dyn KeyProvider) -> LocalStorage {
    let config = config();
    LocalStorage::open_existing_encrypted_read_only_with_resources(
        path,
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider,
        trusted_root(),
    )
    .unwrap()
}

#[test]
fn history_scratch_generation_requires_the_exact_pending_encrypted_head() {
    let directory = tempfile::tempdir().unwrap();
    let provider = Arc::new(TestProvider::new());
    let storage = fixture(directory.path(), provider.clone());
    let before = head_bytes(directory.path());
    let keys = provider.next.load(Ordering::Relaxed);
    assert_eq!(
        storage
            .encrypted_history_target_generation(CommitSeq(3))
            .unwrap(),
        3
    );
    assert_eq!(
        storage
            .encrypted_history_target_generation(CommitSeq(4))
            .unwrap_err()
            .code,
        "HISTORY_HEAD_CHANGED"
    );
    assert_eq!(head_bytes(directory.path()), before);
    assert_eq!(provider.next.load(Ordering::Relaxed), keys);
    storage
        .finish_encrypted_writable_replay_verified(CommitSeq(3))
        .unwrap();
    assert_eq!(
        storage
            .encrypted_history_target_generation(CommitSeq(3))
            .unwrap_err()
            .code,
        "STORAGE_REPLAY_MODE"
    );
    drop(storage);
    let storage = readonly(directory.path(), provider.as_ref());
    assert_eq!(
        storage
            .encrypted_history_target_generation(CommitSeq(2))
            .unwrap_err()
            .code,
        "STORAGE_REPLAY_MODE"
    );
    let plain_directory = tempfile::tempdir().unwrap();
    let plain = LocalStorage::open(plain_directory.path()).unwrap();
    assert_eq!(
        plain
            .encrypted_history_target_generation(CommitSeq(0))
            .unwrap_err()
            .code,
        "STORAGE_REPLAY_MODE"
    );
}

#[test]
fn pending_history_reconciles_old_run_and_delta_with_one_authenticated_base_root() {
    let directory = tempfile::tempdir().unwrap();
    let provider = Arc::new(TestProvider::new());
    let storage = fixture(directory.path(), provider.clone());
    let old_history = storage.snapshot(CommitSeq(1)).unwrap();
    let old_head = storage.snapshot(CommitSeq(3)).unwrap();
    let previous = head_bytes(directory.path());
    let checkpoint = reconcile(&storage, history()).unwrap();
    assert_eq!(checkpoint.commit_seq, CommitSeq(3));
    assert_ne!(previous, head_bytes(directory.path()));
    assert!(get(old_head.as_ref(), "meta:coverage").is_none());
    assert_eq!(get(old_history.as_ref(), "review:a"), Some(MARKER.to_vec()));
    assert!(get(old_head.as_ref(), "review:b").is_none());
    let at_two = storage.snapshot(CommitSeq(2)).unwrap();
    assert_eq!(
        get(at_two.as_ref(), "review:b"),
        Some(b"backfilled".to_vec())
    );
    assert!(get(at_two.as_ref(), "meta:coverage").is_none());
    let at_three = storage.snapshot(CommitSeq(3)).unwrap();
    assert!(get(at_three.as_ref(), "review:a").is_none());
    assert!(get(at_three.as_ref(), "review:b").is_none());
    assert_eq!(
        get(at_three.as_ref(), "unrelated"),
        Some(b"preserved".to_vec())
    );
    assert_eq!(
        get(at_three.as_ref(), "meta:coverage"),
        Some(b"complete".to_vec())
    );
    let state = storage.read_state().unwrap();
    assert_eq!(state.file_view.manifest.base_watermark, CommitSeq(3));
    assert_eq!(state.file_view.bases.len(), 4);
    assert!(state.file_view.runs.is_empty());
    let owner = Arc::downgrade(state.file_view.metadata_owner.as_ref().unwrap());
    drop(state);
    assert_eq!(
        storage
            .prepare(&MutationBatch { mutations: vec![] })
            .unwrap_err()
            .code,
        "STORAGE_RECOVERY_PENDING"
    );
    storage
        .finish_encrypted_writable_replay_verified(CommitSeq(3))
        .unwrap();
    let backup = storage.backup_files().unwrap();
    assert!(
        backup
            .iter()
            .any(|path| path.file_name().unwrap() == "MANIFEST.head")
    );
    for path in backup {
        let bytes = fs::read(path).unwrap();
        assert!(!bytes.windows(MARKER.len()).any(|part| part == MARKER));
    }
    drop((old_history, old_head, at_two, storage));
    assert!(owner.upgrade().is_some());
    drop(at_three);
    assert!(owner.upgrade().is_none());
    let reopened = readonly(directory.path(), provider.as_ref());
    assert_eq!(reopened.head().unwrap(), CommitSeq(3));
    assert_eq!(
        get(
            reopened.snapshot(CommitSeq(2)).unwrap().as_ref(),
            "review:b"
        ),
        Some(b"backfilled".to_vec())
    );
}

#[test]
fn unmatched_managed_versions_and_conflicts_preserve_the_selected_control() {
    for damage in 0..4 {
        let directory = tempfile::tempdir().unwrap();
        let provider = Arc::new(TestProvider::new());
        let storage = fixture(directory.path(), provider.clone());
        let before = head_bytes(directory.path());
        let mut rows = history();
        match damage {
            0 => {
                drop(rows.remove(1));
            }
            1 => {
                drop(rows.remove(2));
            }
            2 => {
                rows[1].as_mut().unwrap().mutation.payload = b"conflict".to_vec();
            }
            3 => {
                rows[1].as_mut().unwrap().mutation.type_url = "wrong-binding".into();
            }
            _ => unreachable!(),
        }
        assert_eq!(
            reconcile(&storage, rows).unwrap_err().code,
            "STORAGE_CORRUPT"
        );
        assert_eq!(head_bytes(directory.path()), before);
        drop(storage);
        let reopened = readonly(directory.path(), provider.as_ref());
        assert_eq!(reopened.head().unwrap(), CommitSeq(2));
        assert!(
            get(
                reopened.snapshot(CommitSeq(2)).unwrap().as_ref(),
                "meta:coverage"
            )
            .is_none()
        );
    }
}

#[test]
fn terminal_input_failure_discards_partial_history_on_authenticated_reopen() {
    let directory = tempfile::tempdir().unwrap();
    let provider = Arc::new(TestProvider::new());
    let storage = fixture(directory.path(), provider.clone());
    let before = head_bytes(directory.path());
    let rows = history()
        .into_iter()
        .chain([Err(StableError::new("SOURCE_REJECTED", "changed"))]);
    assert_eq!(
        reconcile(&storage, rows).unwrap_err().code,
        "SOURCE_REJECTED"
    );
    assert_eq!(head_bytes(directory.path()), before);
    assert!(storage.publication_status().recovery_required);
    drop(storage);
    let reopened = open_pending(directory.path(), provider);
    assert!(
        reopened
            .maintenance_snapshot()
            .unwrap()
            .orphan_reconciled_total
            > 0
    );
    replay(&reopened, row("review:a", 3, b"", true));
    reconcile(&reopened, history()).unwrap();
    assert_eq!(
        get(
            reopened.snapshot(CommitSeq(3)).unwrap().as_ref(),
            "meta:coverage"
        ),
        Some(b"complete".to_vec())
    );
}

#[test]
fn wrong_modes_and_expired_deadline_fail_before_new_control_or_key_work() {
    let directory = tempfile::tempdir().unwrap();
    let provider = Arc::new(TestProvider::new());
    let storage = fixture(directory.path(), provider.clone());
    let before = head_bytes(directory.path());
    let next = provider.next.load(Ordering::Relaxed);
    assert_eq!(
        storage
            .reconcile_encrypted_history_pending_with_deadline(
                CommitSeq(3),
                history(),
                PREFIX,
                TYPE_URL,
                Deadline::after(Duration::ZERO),
            )
            .unwrap_err()
            .code,
        "DEADLINE_EXCEEDED"
    );
    storage
        .finish_encrypted_writable_replay_verified(CommitSeq(3))
        .unwrap();
    assert_eq!(
        reconcile(&storage, history()).unwrap_err().code,
        "STORAGE_REPLAY_MODE"
    );
    assert_eq!(provider.next.load(Ordering::Relaxed), next);
    assert_eq!(head_bytes(directory.path()), before);
    drop(storage);
    let storage = readonly(directory.path(), provider.as_ref());
    assert_eq!(
        reconcile(&storage, history()).unwrap_err().code,
        "STORAGE_REPLAY_MODE"
    );
    let plain_directory = tempfile::tempdir().unwrap();
    let plain = LocalStorage::open(plain_directory.path()).unwrap();
    assert_eq!(
        reconcile(&plain, history()).unwrap_err().code,
        "STORAGE_REPLAY_MODE"
    );
}

#[test]
fn metadata_admission_rejects_before_staging_and_releases_after_the_last_pin() {
    let directory = tempfile::tempdir().unwrap();
    let provider = Arc::new(TestProvider::new());
    let storage = fixture(directory.path(), provider.clone());
    let before = head_bytes(directory.path());
    let keys = provider.next.load(Ordering::Relaxed);
    let usage = storage.metadata_memory.usage();
    let blocker = storage
        .metadata_memory
        .reserve(usage.limit - usage.used)
        .unwrap();
    assert_eq!(
        reconcile(&storage, history()).unwrap_err().code,
        "STORAGE_MANIFEST_MEMORY"
    );
    assert_eq!(head_bytes(directory.path()), before);
    assert_eq!(provider.next.load(Ordering::Relaxed), keys);
    assert!(!storage.publication_status().recovery_required);
    drop(blocker);
    reconcile(&storage, history()).unwrap();
    let old = storage.snapshot(CommitSeq(3)).unwrap();
    let owner = Arc::downgrade(
        storage
            .read_state()
            .unwrap()
            .file_view
            .metadata_owner
            .as_ref()
            .unwrap(),
    );
    reconcile(&storage, history()).unwrap();
    let current_owner = Arc::downgrade(
        storage
            .read_state()
            .unwrap()
            .file_view
            .metadata_owner
            .as_ref()
            .unwrap(),
    );
    assert!(owner.upgrade().is_some());
    drop(old);
    assert!(owner.upgrade().is_none());
    drop(storage);
    assert!(current_owner.upgrade().is_none());
}

#[test]
fn online_freeze_after_history_owns_new_metadata_and_refunds_the_old_snapshot() {
    let directory = tempfile::tempdir().unwrap();
    let provider = Arc::new(TestProvider::new());
    let storage = fixture(directory.path(), provider.clone());
    reconcile(&storage, history()).unwrap();
    storage
        .finish_encrypted_writable_replay_verified(CommitSeq(3))
        .unwrap();
    let budget = storage.metadata_memory.clone();
    let old = storage.snapshot(CommitSeq(3)).unwrap();
    let (old_owner, old_bytes) = {
        let state = storage.read_state().unwrap();
        let owner = state.file_view.metadata_owner.as_ref().unwrap();
        (Arc::downgrade(owner), owner.bytes())
    };
    // The small installed view must release the max-config staging allowance.
    assert!(old_bytes < 128 * 1024);
    let batch = MutationBatch {
        mutations: vec![row("review:b", 4, b"online", false).mutation],
    };
    let prepared = storage.prepare(&batch).unwrap();
    storage
        .publish(
            prepared,
            CommitReceipt {
                commit_seq: CommitSeq(4),
                durable_lsn: 4,
            },
        )
        .unwrap();
    assert!(storage.flush_delta().unwrap());
    let current_owner = {
        let state = storage.read_state().unwrap();
        let owner = state.file_view.metadata_owner.as_ref().unwrap();
        assert!(owner.bytes() > old_bytes);
        Arc::downgrade(owner)
    };
    assert!(!old_owner.ptr_eq(&current_owner));
    assert!(old_owner.upgrade().is_some());
    assert_eq!(get(old.as_ref(), "review:b"), None);
    assert_eq!(
        get(storage.snapshot(CommitSeq(4)).unwrap().as_ref(), "review:b"),
        Some(b"online".to_vec())
    );
    let before = budget.usage().used;
    drop(old);
    assert!(old_owner.upgrade().is_none());
    assert_eq!(before - budget.usage().used, old_bytes);
    drop(storage);
    assert!(current_owner.upgrade().is_none());
    assert_eq!(budget.usage().used, 0);
    let storage = readonly(directory.path(), provider.as_ref());
    assert_eq!(storage.head().unwrap(), CommitSeq(4));
    assert_eq!(
        get(storage.snapshot(CommitSeq(4)).unwrap().as_ref(), "review:b"),
        Some(b"online".to_vec())
    );
}

#[test]
fn post_history_publication_rejects_one_byte_short_view_budget_before_head_change() {
    let directory = tempfile::tempdir().unwrap();
    let provider = Arc::new(TestProvider::new());
    let storage = fixture(directory.path(), provider.clone());
    reconcile(&storage, history()).unwrap();
    let old = storage.snapshot(CommitSeq(3)).unwrap();
    let before = head_bytes(directory.path());
    let runtime = storage.encrypted_runtime.as_ref().unwrap();
    runtime
        .lock()
        .unwrap()
        .with_owner(&storage, |owner, physical| {
            let prepared = owner.prepare_delta_freeze(
                physical,
                CommitSeq(4),
                CommitSeq(4),
                [cognivium_storage_columnar::PhysicalRow {
                    resource_id: ResourceId::parse("review:b").unwrap(),
                    commit_seq: CommitSeq(4),
                    type_url: TYPE_URL.into(),
                    schema_version: 1,
                    operation: cognivium_storage_columnar::RowOperation::Put,
                    payload: b"candidate".to_vec(),
                }],
            )?;
            let probe =
                crate::read_view::MetadataOwner::reserve(&prepared.manifest.logical, owner.memory)?;
            let required = probe.bytes();
            drop(probe);
            let payload_bytes = owner.config.max_manifest_bytes * 2;
            let usage = owner.memory.usage();
            let blocker = owner
                .memory
                .reserve(usage.limit - usage.used - payload_bytes - required + 1)?;
            let keys = provider.next.load(Ordering::Relaxed);
            assert_eq!(
                owner
                    .publish_prepared_delta(physical, &prepared)
                    .unwrap_err()
                    .code,
                "STORAGE_MANIFEST_MEMORY"
            );
            assert_eq!(head_bytes(directory.path()), before);
            assert_eq!(provider.next.load(Ordering::Relaxed), keys);
            drop(blocker);
            Ok(())
        })
        .unwrap();
    assert_eq!(get(old.as_ref(), "review:b"), None);
    drop((old, storage));
    let storage = readonly(directory.path(), provider.as_ref());
    assert_eq!(storage.head().unwrap(), CommitSeq(3));
    assert_eq!(
        get(storage.snapshot(CommitSeq(3)).unwrap().as_ref(), "review:b"),
        None
    );
}

#[test]
fn expired_original_deadline_during_control_key_work_never_selects_the_candidate() {
    use std::sync::{Mutex, mpsc};
    struct GatedProvider {
        inner: TestProvider,
        gate: Mutex<Option<(mpsc::SyncSender<()>, mpsc::Receiver<()>)>>,
    }
    impl KeyProvider for GatedProvider {
        fn generate_data_key(
            &self,
            key: &str,
            context: &[u8; KMS_CONTEXT_BYTES],
        ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
            if context[64] == cognivium_envelope_crypto::ObjectKind::Control as u8
                && let Some((ready, release)) = self.gate.lock().unwrap().take()
            {
                ready.send(()).map_err(|_| KeyProviderError::Unavailable)?;
                release
                    .recv_timeout(Duration::from_secs(10))
                    .map_err(|_| KeyProviderError::Unavailable)?;
            }
            self.inner.generate_data_key(key, context)
        }

        fn decrypt_data_key(
            &self,
            key: &str,
            wrapped: &[u8],
            context: &[u8; KMS_CONTEXT_BYTES],
        ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
            self.inner.decrypt_data_key(key, wrapped, context)
        }
    }
    let directory = tempfile::tempdir().unwrap();
    let provider = Arc::new(GatedProvider {
        inner: TestProvider::new(),
        gate: Mutex::new(None),
    });
    let storage = Arc::new(fixture(directory.path(), provider.clone()));
    let before = head_bytes(directory.path());
    let (ready, arrived) = mpsc::sync_channel(1);
    let (release, resume) = mpsc::sync_channel(1);
    *provider.gate.lock().unwrap() = Some((ready, resume));
    let deadline = Deadline::after(Duration::from_secs(5));
    let worker_storage = storage.clone();
    let worker = std::thread::spawn(move || {
        worker_storage.reconcile_encrypted_history_pending_with_deadline(
            CommitSeq(3),
            history(),
            PREFIX,
            TYPE_URL,
            deadline,
        )
    });
    arrived.recv_timeout(Duration::from_secs(5)).unwrap();
    std::thread::sleep(deadline.remaining() + Duration::from_millis(20));
    release.send(()).unwrap();
    assert_eq!(
        worker.join().unwrap().unwrap_err().code,
        "DEADLINE_EXCEEDED"
    );
    assert_eq!(head_bytes(directory.path()), before);
    drop(storage);
    let reopened = readonly(directory.path(), provider.as_ref());
    assert_eq!(reopened.head().unwrap(), CommitSeq(2));
    assert!(
        get(
            reopened.snapshot(CommitSeq(2)).unwrap().as_ref(),
            "meta:coverage"
        )
        .is_none()
    );
}

#[test]
fn history_publication_errors_and_panics_reopen_exactly_the_selected_generation() {
    for (point, published) in [
        (StorageFaultPoint::EncryptedHistoryPrepared, false),
        (StorageFaultPoint::EncryptedHistoryHeadFileSynced, false),
        (StorageFaultPoint::EncryptedHistoryHeadReplaced, true),
        (StorageFaultPoint::BeforeInstall, true),
        (StorageFaultPoint::Installed, true),
    ] {
        for action in [FaultAction::Error, FaultAction::Panic] {
            let directory = tempfile::tempdir().unwrap();
            let provider = Arc::new(TestProvider::new());
            let storage = fixture(directory.path(), provider.clone());
            let before = head_bytes(directory.path());
            storage.fault_controller().arm(point, 1, action).unwrap();
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                reconcile(&storage, history())
            }));
            match action {
                FaultAction::Error => assert!(result.unwrap().is_err()),
                FaultAction::Panic => assert!(result.is_err()),
                _ => unreachable!(),
            }
            assert_eq!(
                head_bytes(directory.path()) != before,
                published,
                "{point:?}"
            );
            drop(storage);
            let reopened = readonly(directory.path(), provider.as_ref());
            assert_eq!(
                reopened.head().unwrap(),
                CommitSeq(if published { 3 } else { 2 })
            );
            let snapshot = reopened.snapshot(reopened.head().unwrap()).unwrap();
            assert_eq!(get(snapshot.as_ref(), "meta:coverage").is_some(), published);
        }
    }
}
