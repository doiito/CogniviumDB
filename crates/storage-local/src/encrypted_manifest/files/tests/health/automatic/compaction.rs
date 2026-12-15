//! Public encrypted compaction keeps original MVCC, source policy and owners.
use super::*;
mod automatic_fee;
mod automatic_reclaim;
mod automatic_reclaim_concurrency;
mod automatic_reclaim_metrics;
mod busy_after_data;
mod continuous;
mod continuous_concurrency;
mod continuous_faults;
mod continuous_legacy;
#[cfg(unix)]
mod continuous_process;
mod continuous_publication;
mod continuous_support;
mod durable_retirement;
mod faults;
mod guards;
mod online_reclamation;
mod online_reclamation_batches;
mod online_reclamation_boundaries;
mod online_reclamation_catalog;
mod online_reclamation_clock;
mod online_reclamation_faults;
mod online_reclamation_guards;
mod online_reclamation_mixed;
#[cfg(unix)]
mod online_reclamation_namespace;
#[cfg(unix)]
mod online_reclamation_process;
mod origins;
mod retirement_authority;
mod retirement_boundaries;
mod retirement_lifecycle;

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
enum ReclaimEntry {
    Explicit,
    AfterCommit,
}

impl ReclaimEntry {
    fn config(self) -> LocalStorageConfig {
        match self {
            Self::Explicit => LocalStorageConfig {
                freeze_rows: 1,
                ..Default::default()
            },
            Self::AfterCommit => LocalStorageConfig::default(),
        }
    }
    fn logical_head(self) -> u64 {
        match self {
            Self::Explicit => 4,
            Self::AfterCommit => 5,
        }
    }
}

struct Root(Option<::tempfile::TempDir>);
impl Root {
    fn new() -> Self {
        Self(Some(::tempfile::tempdir().unwrap()))
    }
    fn path(&self) -> &Path {
        self.0.as_ref().unwrap().path()
    }
}
impl Drop for Root {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!(
                "retained_storage_compaction_failure_root={}",
                self.0.take().unwrap().keep().display()
            );
        }
    }
}

fn commit(storage: &LocalStorage, changes: &MutationBatch, value: u8) {
    let prepared = storage.prepare(changes).unwrap();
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

fn verify_original_backup(snapshot: crate::AuthenticatedEncryptedStorageBackupSnapshot) {
    let mut buffer = [0_u8; 8192];
    for file in snapshot.files() {
        let mut offset = 0;
        let mut digest = blake3::Hasher::new();
        while offset < file.bytes() {
            let count = usize::try_from((file.bytes() - offset).min(buffer.len() as u64)).unwrap();
            let read = file
                .pinned_source()
                .read_at(&mut buffer[..count], offset)
                .unwrap();
            assert!(read > 0 && read <= count);
            digest.update(&buffer[..read]);
            offset += u64::try_from(read).unwrap();
        }
        assert_eq!(*digest.finalize().as_bytes(), file.digest());
    }
}

#[test]
fn explicit_promote_keeps_every_mvcc_version_delta_tail_and_original_backup() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let root = Root::new();
    let provider = Arc::new(PausedProvider::new());
    let (storage, config) = open(root.path(), provider.clone());
    let id = batch(1).mutations.remove(0).resource_id;
    for value in 1..=4 {
        let mut changes = batch(value);
        if value == 2 {
            changes.mutations[0].operation = MutationOperation::Delete;
            changes.mutations[0].payload.clear();
        }
        commit(&storage, &changes, value);
        assert!(storage.flush_delta().unwrap());
    }
    let original = storage.snapshot(CommitSeq(1)).unwrap();
    let captured = storage.capture_encrypted_backup_snapshot().unwrap();
    let generation = captured.generation();
    publish(&storage, 5);
    assert_eq!(storage.read_state().unwrap().file_view.runs.len(), 4);
    assert_eq!(storage.compact_delta().unwrap(), 1);
    {
        let state = storage.read_state().unwrap();
        assert_eq!(state.head, CommitSeq(5));
        assert_eq!(state.file_view.manifest.generation, generation + 1);
        assert_eq!(
            state.file_view.manifest.durable_delta_watermark,
            CommitSeq(4)
        );
        assert_eq!(state.delta.len(), 1);
        assert_eq!(state.file_view.runs.len(), 1);
        assert_eq!(state.file_view.runs[0].level(), 1);
        assert_eq!(state.file_view.runs[0].row_count(), 4);
        assert_eq!(state.compactions_total, 1);
        assert_eq!(state.last_compaction_input_rows, 4);
        assert_eq!(state.last_compaction_output_rows, 4);
    }
    assert!(storage.is_write_healthy());
    assert_eq!(original.get(&id).unwrap(), Some(vec![1; 8]));
    for value in 1..=5 {
        assert_eq!(
            storage
                .snapshot(CommitSeq(u64::from(value)))
                .unwrap()
                .get(&id)
                .unwrap(),
            (value != 2).then(|| vec![value; 8])
        );
    }
    let captured = captured.authenticate().unwrap();
    assert_eq!(
        (captured.logical_head(), captured.durable_head()),
        (CommitSeq(4), CommitSeq(4))
    );
    assert_eq!(captured.generation(), generation);
    verify_original_backup(captured);
    drop(original);
    assert!(storage.flush_delta().unwrap());
    drop(storage);
    let readonly = LocalStorage::open_existing_encrypted_read_only_with_resources(
        root.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider.as_ref(),
        trusted_root(),
    )
    .unwrap();
    assert_eq!(readonly.head().unwrap(), CommitSeq(5));
    for value in 1..=5 {
        assert_eq!(
            readonly
                .snapshot(CommitSeq(u64::from(value)))
                .unwrap()
                .get(&id)
                .unwrap(),
            (value != 2).then(|| vec![value; 8])
        );
    }
    drop(readonly);
    let reopened = LocalStorage::open_existing_encrypted_writable_with_resources(
        root.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider,
        trusted_root(),
    )
    .unwrap();
    reopened
        .finish_encrypted_writable_replay_verified(CommitSeq(5))
        .unwrap();
    assert!(reopened.is_write_healthy());
    assert_eq!(
        reopened.snapshot(CommitSeq(2)).unwrap().get(&id).unwrap(),
        None
    );
    assert_eq!(
        reopened.snapshot(CommitSeq(5)).unwrap().get(&id).unwrap(),
        Some(vec![5; 8])
    );
}

#[test]
fn explicit_coalesce_frees_original_hard_limit_then_freezes_committed_suffix() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let root = Root::new();
    let provider = Arc::new(PausedProvider::new());
    let (storage, config) = open(root.path(), provider);
    assert_eq!(
        (
            config.range_source_soft_limit,
            config.range_source_hard_limit
        ),
        (4, 8)
    );
    for value in 1..=8 {
        publish(&storage, value);
        assert!(storage.flush_delta().unwrap());
        assert!(storage.is_write_healthy());
    }
    publish(&storage, 9);
    let Err(error) = storage.freeze_encrypted_captured(None) else {
        panic!("original hard source limit admitted a ninth overlapping freeze");
    };
    assert_eq!(error.code, "STORAGE_BACKPRESSURE");
    assert!(error.retryable);
    assert!(storage.is_write_healthy());
    let original = storage.capture_encrypted_backup_snapshot().unwrap();
    assert!(storage.compact_delta().unwrap() > 0);
    {
        let state = storage.read_state().unwrap();
        assert_eq!(state.head, CommitSeq(9));
        assert_eq!(
            state.file_view.manifest.durable_delta_watermark,
            CommitSeq(8)
        );
        assert_eq!(state.delta.len(), 1);
        assert!(state.file_view.range_sources.peak <= config.range_source_soft_limit);
    }
    assert!(storage.source_policy.coalesces.load(Ordering::Relaxed) > 0);
    let original = original.authenticate().unwrap();
    assert_eq!(
        (original.logical_head(), original.durable_head()),
        (CommitSeq(9), CommitSeq(8))
    );
    verify_original_backup(original);
    assert!(storage.flush_delta().unwrap());
    assert!(storage.is_write_healthy());
    assert_eq!(
        storage
            .encrypted_operational_snapshot()
            .unwrap()
            .durable_delta_watermark,
        CommitSeq(9)
    );
    let id = batch(1).mutations.remove(0).resource_id;
    for value in 1..=9 {
        assert_eq!(
            storage
                .snapshot(CommitSeq(u64::from(value)))
                .unwrap()
                .get(&id)
                .unwrap(),
            Some(vec![value; 8])
        );
    }
}

fn large_batch(value: u8) -> MutationBatch {
    let mut changes = batch(value);
    let mut state = u32::from(value) | 0x9e37_0000;
    changes.mutations[0].payload = (0..64 * 1024)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            state as u8
        })
        .collect();
    changes
}

#[test]
fn explicit_mixed_level_coalesce_reuses_original_byte_planner_without_history_loss() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let root = Root::new();
    let provider = Arc::new(PausedProvider::new());
    let (storage, _) = open(root.path(), provider);
    for value in 1..=4 {
        publish(&storage, value);
        assert!(storage.flush_delta().unwrap());
    }
    assert_eq!(storage.compact_delta().unwrap(), 1);
    for value in 5..=8 {
        commit(&storage, &large_batch(value), value);
        assert!(storage.flush_delta().unwrap());
    }
    {
        let state = storage.read_state().unwrap();
        let view = &state.file_view;
        assert_eq!(view.range_sources.peak, 5);
        let plan = crate::source_policy::select_scoped(
            &view.runs,
            view.range_sources,
            &storage.config,
            &view.coverage,
        )
        .unwrap()
        .plan
        .unwrap();
        assert_eq!(plan.kind, crate::source_policy::MergeKind::Coalesce);
        assert_eq!((plan.start, plan.end), (0, 2));
        assert_eq!((view.runs[0].level(), view.runs[1].level()), (1, 0));
    }
    assert_eq!(storage.compact_delta().unwrap(), 1);
    let id = batch(1).mutations.remove(0).resource_id;
    assert_eq!(storage.source_policy.coalesces.load(Ordering::Relaxed), 1);
    assert_eq!(
        storage.read_state().unwrap().file_view.range_sources.peak,
        4
    );
    assert_eq!(storage.head().unwrap(), CommitSeq(8));
    for value in 1..=8 {
        let expected = if value < 5 {
            batch(value)
        } else {
            large_batch(value)
        };
        assert_eq!(
            storage
                .snapshot(CommitSeq(u64::from(value)))
                .unwrap()
                .get(&id)
                .unwrap(),
            Some(expected.mutations[0].payload.clone())
        );
    }
}
