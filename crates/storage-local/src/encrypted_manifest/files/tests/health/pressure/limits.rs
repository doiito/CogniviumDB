//! Real configured active-Run and original default L0 hard-limit continuations.
use super::*;

struct Root(Option<tempfile::TempDir>);
impl Root {
    fn new() -> Self {
        Self(Some(tempfile::tempdir().unwrap()))
    }
    fn path(&self) -> &Path {
        self.0.as_ref().unwrap().path()
    }
}
impl Drop for Root {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!(
                "retained_pressure_limit_root={}",
                self.0.take().unwrap().keep().display()
            );
        }
    }
}

fn input(value: u8, bytes: usize) -> MutationBatch {
    let mut input = batch(value, bytes);
    input.mutations[0].resource_id =
        ResourceId::parse(format!("pressure-limit-{value:04}")).unwrap();
    input
}

fn freeze(storage: &LocalStorage, first: u8, last: u8) {
    for value in first..=last {
        let input = input(value, 8);
        publish(storage, storage.prepare(&input).unwrap(), u64::from(value));
        assert!(storage.flush_delta().unwrap());
    }
}

fn verify_backup(snapshot: crate::AuthenticatedEncryptedStorageBackupSnapshot) {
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

fn assert_progress(
    root: Root,
    storage: Arc<LocalStorage>,
    provider: Arc<PausedProvider>,
    config: LocalStorageConfig,
    initial: u8,
) {
    let metadata = storage.metadata_memory.clone();
    let before = storage.maintenance_snapshot().unwrap();
    assert_eq!(before.logical_head, CommitSeq(u64::from(initial)));
    assert_eq!(before.durable_delta_watermark, before.logical_head);
    assert_eq!(before.range_sources.peak, 1);
    assert_eq!(before.compactions_total, 0);
    let original = storage.snapshot(before.logical_head).unwrap();
    let backup = storage.capture_encrypted_backup_snapshot().unwrap();
    let committed = input(initial + 1, 64 * 1024);
    let pending = input(initial + 2, 8);
    fs::write(
        root.path().join("committed.payload"),
        &committed.mutations[0].payload,
    )
    .unwrap();
    fs::write(
        root.path().join("pending.payload"),
        &pending.mutations[0].payload,
    )
    .unwrap();
    publish(
        &storage,
        storage.prepare(&committed).unwrap(),
        u64::from(initial + 1),
    );
    let usage = storage.delta_budget.usage();
    let held = storage
        .delta_budget
        .reserve(usage.limit - usage.used - 1)
        .unwrap();
    let calls = provider.calls.load(Ordering::SeqCst);
    let ticket = match storage.prepare_encrypted_commit(&pending, None).unwrap() {
        EncryptedPrepare::Pressure(ticket) => ticket,
        EncryptedPrepare::Admitted(_) => panic!("original held Delta account must refuse"),
    };
    assert_eq!(provider.calls.load(Ordering::SeqCst), calls);
    assert!(
        !storage
            .encrypted_operational_snapshot()
            .unwrap()
            .prepared_write_pending
    );
    let resumed = storage.resume_encrypted_prepare(*ticket, &pending, None);
    assert!(
        resumed.is_ok(),
        "hard Run pressure must free the original slot without relaxing caps or replanning: {resumed:?}"
    );
    let write = resumed.unwrap();
    assert_eq!(write.commit_seq(), CommitSeq(u64::from(initial + 2)));
    let admitted = storage.maintenance_snapshot().unwrap();
    assert_eq!(admitted.logical_head, CommitSeq(u64::from(initial + 1)));
    assert_eq!(admitted.durable_delta_watermark, admitted.logical_head);
    assert_eq!(admitted.freezes_total, before.freezes_total + 1);
    assert_eq!(admitted.compactions_total, 1);
    assert!(admitted.prepared_write_pending);
    assert!(
        admitted
            .levels
            .iter()
            .map(|level| level.runs)
            .sum::<usize>()
            <= config.max_active_runs
    );
    assert!(
        admitted
            .levels
            .iter()
            .filter(|level| level.level == 0)
            .map(|level| level.runs)
            .sum::<usize>()
            <= config.l0_hard_runs
    );
    assert!(admitted.range_sources.peak <= config.range_source_hard_limit);
    publish(&storage, write, u64::from(initial + 2));
    assert!(storage.is_write_healthy());
    let after = storage.encrypted_operational_snapshot().unwrap();
    assert_eq!(after.logical_head, CommitSeq(u64::from(initial + 2)));
    assert_eq!(
        after.durable_delta_watermark,
        CommitSeq(u64::from(initial + 1))
    );
    assert!(!after.prepared_write_pending);
    for value in 1..=initial + 2 {
        let id = input(value, 8).mutations.remove(0).resource_id;
        let expected = vec![value; if value == initial + 1 { 64 * 1024 } else { 8 }];
        assert_eq!(
            storage
                .snapshot(CommitSeq(u64::from(value - 1)))
                .unwrap()
                .get(&id)
                .unwrap(),
            None
        );
        assert_eq!(
            storage
                .snapshot(CommitSeq(u64::from(value)))
                .unwrap()
                .get(&id)
                .unwrap(),
            Some(expected.clone())
        );
        assert_eq!(
            storage
                .snapshot(after.logical_head)
                .unwrap()
                .get(&id)
                .unwrap(),
            Some(expected)
        );
        assert_eq!(
            original.get(&id).unwrap(),
            (value <= initial).then(|| vec![value; 8])
        );
    }
    let backup = backup.authenticate().unwrap();
    assert_eq!(
        (backup.logical_head(), backup.durable_head()),
        (before.logical_head, before.logical_head)
    );
    verify_backup(backup);
    drop(original);
    drop(held);
    drop(storage);
    assert_eq!(metadata.usage().used, 0);
}

#[test]
fn pressure_at_mixed_active_run_limit_coalesces_before_freezing_original_suffix() {
    let root = Root::new();
    let database = root.path().join("database");
    fs::create_dir(&database).unwrap();
    let provider = Arc::new(PausedProvider::new());
    let original_config = LocalStorageConfig::default();
    let storage = super::super::storage(
        &database,
        StorageResources::isolated(&original_config).unwrap(),
        provider.clone(),
    );
    freeze(&storage, 1, 4);
    assert_eq!(storage.compact_delta().unwrap(), 1);
    assert_eq!(storage.read_state().unwrap().file_view.runs[0].level(), 1);
    drop(storage);
    // An independently configured boundary; no original defaults/gates change.
    let config = LocalStorageConfig {
        max_active_runs: 4,
        l0_hard_runs: 4,
        ..original_config
    };
    let storage = Arc::new(
        LocalStorage::open_existing_encrypted_writable_with_resources(
            &database,
            config.clone(),
            StorageResources::isolated(&config).unwrap(),
            provider.clone(),
            trusted_root(),
        )
        .unwrap(),
    );
    storage
        .finish_encrypted_writable_replay_verified(CommitSeq(4))
        .unwrap();
    freeze(&storage, 5, 7);
    {
        let state = storage.read_state().unwrap();
        assert_eq!(state.file_view.runs.len(), config.max_active_runs);
        assert_eq!(
            state
                .file_view
                .runs
                .iter()
                .filter(|run| run.level() == 0)
                .count(),
            3
        );
        assert_eq!(
            state
                .file_view
                .runs
                .iter()
                .filter(|run| run.level() == 1)
                .count(),
            1
        );
        assert_eq!(state.file_view.range_sources.peak, 1);
    }
    assert_progress(root, storage, provider, config, 7);
}

#[test]
fn pressure_at_default_l0_limit_preserves_original_caps_and_admits_its_original_batch() {
    let root = Root::new();
    let database = root.path().join("database");
    fs::create_dir(&database).unwrap();
    let config = LocalStorageConfig::default();
    assert_eq!(config.max_active_runs, 64);
    assert_eq!(config.l0_hard_runs, 16);
    assert_eq!(config.compaction_fan_in, 4);
    assert_eq!(config.range_source_hard_limit, 8);
    let provider = Arc::new(PausedProvider::new());
    let storage = super::super::storage(
        &database,
        StorageResources::isolated(&config).unwrap(),
        provider.clone(),
    );
    freeze(&storage, 1, 16);
    {
        let state = storage.read_state().unwrap();
        assert_eq!(state.file_view.runs.len(), 16);
        assert!(state.file_view.runs.iter().all(|run| run.level() == 0));
    }
    assert_progress(root, storage, provider, config, 16);
}
