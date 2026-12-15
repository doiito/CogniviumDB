//! Normal public four-run compaction; no trusted-restore retirement fixture.
use super::*;

pub(super) struct Fixture {
    pub(super) root: Root,
    pub(super) config: LocalStorageConfig,
    pub(super) resources: StorageResources,
    pub(super) memory: cognivium_common::SharedMemoryBudget,
    pub(super) provider: Arc<PausedProvider>,
}

impl Fixture {
    pub(super) fn new(max_quarantine_files: usize) -> Self {
        let config = LocalStorageConfig {
            freeze_rows: 1,
            quarantine_grace_seconds: 3600,
            max_quarantine_files,
            ..Default::default()
        };
        let resources = StorageResources::isolated(&config).unwrap();
        Self {
            root: Root::new(),
            memory: resources.metadata_memory().clone(),
            resources,
            provider: Arc::new(PausedProvider::new()),
            config,
        }
    }

    pub(super) fn open_seeded(&self) -> Arc<LocalStorage> {
        let storage = super::super::origins::open_shared(
            self.root.path(),
            &self.config,
            self.resources.clone(),
            self.provider.clone(),
        );
        assert_eq!(storage.compact_delta().unwrap(), 1);
        assert_eq!(catalog(&storage).len(), 4);
        storage
    }

    pub(super) fn readonly(&self, expected_generation: u64, pending: usize) {
        let before = namespace(self.root.path());
        let clock = ClockGuard::install([]);
        let storage = LocalStorage::open_existing_encrypted_read_only_with_resources(
            self.root.path(),
            self.config.clone(),
            self.resources.clone(),
            self.provider.as_ref(),
            trusted_root(),
        )
        .unwrap();
        assert_eq!(generation(&storage), expected_generation);
        assert_eq!(
            storage.maintenance_snapshot().unwrap().retired_pending,
            pending
        );
        assert_eq!(namespace(self.root.path()), before);
        verify_mvcc(&storage);
        assert_eq!(clock.remaining(), 0);
    }

    pub(super) fn reopen(&self) -> LocalStorage {
        let clock = ClockGuard::install([]);
        let storage = LocalStorage::open_existing_encrypted_writable_with_resources(
            self.root.path(),
            self.config.clone(),
            self.resources.clone(),
            self.provider.clone(),
            trusted_root(),
        )
        .unwrap();
        storage
            .finish_encrypted_writable_replay_verified(CommitSeq(4))
            .unwrap();
        assert_eq!(clock.remaining(), 0);
        storage
    }
}

pub(super) fn time(millis: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_millis(millis)
}

pub(super) fn reclaim_at(
    storage: &LocalStorage,
    millis: impl IntoIterator<Item = u64>,
) -> cognivium_common::Result<crate::StorageReclaimReport> {
    let clock = ClockGuard::install(millis.into_iter().map(time));
    let report = storage.reclaim_storage();
    assert_eq!(clock.remaining(), 0);
    report
}

pub(super) fn catalog(storage: &LocalStorage) -> Vec<RetirementRecord> {
    storage
        .lock_encrypted_runtime()
        .unwrap()
        .manifest
        .retired
        .iter()
        .cloned()
        .collect()
}

pub(super) fn starts(storage: &LocalStorage) -> BTreeMap<String, u64> {
    catalog(storage)
        .into_iter()
        .filter_map(|r| match r.phase {
            RetirementPhase::Quarantined {
                started_unix_millis,
            } => Some((r.name, started_unix_millis)),
            _ => None,
        })
        .collect()
}

pub(super) fn generation(storage: &LocalStorage) -> u64 {
    storage.read_state().unwrap().file_view.manifest.generation
}

pub(super) fn namespace(path: &Path) -> BTreeMap<std::ffi::OsString, [u8; 32]> {
    super::super::guards::names(path)
        .into_iter()
        .map(|name| {
            let digest =
                *blake3::hash(&fs::read(path.join("base").join(&name)).unwrap()).as_bytes();
            (name, digest)
        })
        .collect()
}

pub(super) fn verify_mvcc(storage: &LocalStorage) {
    let id = batch(1).mutations.remove(0).resource_id;
    assert_eq!(storage.head().unwrap(), CommitSeq(4));
    for seq in 1..=4 {
        assert_eq!(
            storage.snapshot(CommitSeq(seq)).unwrap().get(&id).unwrap(),
            Some(vec![seq as u8; 8])
        );
    }
}

pub(super) fn assert_unchanged(storage: &LocalStorage, fixture: &Fixture, now: u64) {
    let before = namespace(fixture.root.path());
    let records = catalog(storage);
    let initial_generation = generation(storage);
    let used = fixture.memory.usage().used;
    let calls = fixture.provider.calls.load(Ordering::SeqCst);
    let report = reclaim_at(storage, [now]).unwrap();
    assert_eq!(
        (
            report.quarantined_files,
            report.purged_files,
            report.retired_pending
        ),
        (0, 0, 4)
    );
    assert_eq!(fixture.provider.calls.load(Ordering::SeqCst), calls);
    assert_eq!(generation(storage), initial_generation);
    assert_eq!(catalog(storage), records);
    assert_eq!(namespace(fixture.root.path()), before);
    assert_eq!(fixture.memory.usage().used, used);
    assert!(storage.is_write_healthy());
}
