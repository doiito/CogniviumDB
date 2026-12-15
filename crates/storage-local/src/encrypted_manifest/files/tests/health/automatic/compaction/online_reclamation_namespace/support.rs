//! Snapshots never follow a symlink, including links to original ciphertext.
use super::*;

#[derive(Debug, Eq, PartialEq)]
pub(super) enum Entry {
    File(u64, [u8; 32]),
    Directory,
    Link(PathBuf),
}

pub(super) fn namespace(root: &Path) -> BTreeMap<PathBuf, Entry> {
    fn walk(root: &Path, current: &Path, entries: &mut BTreeMap<PathBuf, Entry>) {
        for item in fs::read_dir(current).unwrap() {
            let path = item.unwrap().path();
            let metadata = fs::symlink_metadata(&path).unwrap();
            let entry = if metadata.is_symlink() {
                Entry::Link(fs::read_link(&path).unwrap())
            } else if metadata.is_dir() {
                walk(root, &path, entries);
                Entry::Directory
            } else {
                assert!(metadata.is_file());
                Entry::File(
                    metadata.len(),
                    *blake3::hash(&fs::read(&path).unwrap()).as_bytes(),
                )
            };
            entries.insert(path.strip_prefix(root).unwrap().to_owned(), entry);
        }
    }
    let mut entries = BTreeMap::new();
    walk(&root.join("base"), &root.join("base"), &mut entries);
    entries
}

pub(super) fn config() -> LocalStorageConfig {
    LocalStorageConfig {
        freeze_rows: 1,
        quarantine_grace_seconds: 3600,
        ..Default::default()
    }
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

pub(super) fn quarantine(root: &Path, record: &RetirementRecord) -> PathBuf {
    root.join("base").join(format!(
        ".retired-{:020}-{}",
        record.retired_generation, record.name
    ))
}

pub(super) fn generation(storage: &LocalStorage) -> u64 {
    storage.read_state().unwrap().file_view.manifest.generation
}

pub(super) fn seed(
    root: &Path,
    config: &LocalStorageConfig,
    resources: &StorageResources,
    provider: &Arc<PausedProvider>,
) -> Arc<LocalStorage> {
    let storage =
        super::super::origins::open_shared(root, config, resources.clone(), provider.clone());
    assert_eq!(storage.compact_delta().unwrap(), 1);
    assert_eq!(catalog(&storage).len(), 4);
    storage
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

pub(super) fn reject_live(storage: &LocalStorage, root: &Path, provider: &PausedProvider) {
    let before = namespace(root);
    let current = generation(storage);
    let calls = provider.calls.load(Ordering::SeqCst);
    storage
        .publication_hooks
        .controller
        .arm(
            StorageFaultPoint::EncryptedReclaimSlotFileSynced,
            1,
            FaultAction::Error,
        )
        .unwrap();
    assert_eq!(
        storage.reclaim_storage().unwrap_err().code,
        "STORAGE_CORRUPT"
    );
    assert_eq!(provider.calls.load(Ordering::SeqCst), calls);
    assert!(!storage.publication_hooks.controller.was_triggered());
    assert_eq!(generation(storage), current);
    assert_eq!(namespace(root), before);
    assert!(!storage.is_write_healthy());
    assert!(storage.publication_status().recovery_required);
    verify_mvcc(storage);
}

pub(super) fn reject_reopen(
    root: &Path,
    config: &LocalStorageConfig,
    resources: &StorageResources,
    provider: &Arc<PausedProvider>,
    code: &str,
) {
    let before = namespace(root);
    let used = resources.metadata_memory().usage().used;
    let readonly = LocalStorage::open_existing_encrypted_read_only_with_resources(
        root,
        config.clone(),
        resources.clone(),
        provider.as_ref(),
        trusted_root(),
    );
    assert_eq!(readonly.expect_err("readonly must refuse").code, code);
    assert_eq!(namespace(root), before);
    assert_eq!(resources.metadata_memory().usage().used, used);
    let writable = LocalStorage::open_existing_encrypted_writable_with_resources(
        root,
        config.clone(),
        resources.clone(),
        provider.clone(),
        trusted_root(),
    );
    assert_eq!(writable.expect_err("writable must refuse").code, code);
    assert_eq!(namespace(root), before);
    assert_eq!(resources.metadata_memory().usage().used, used);
}

pub(super) fn readonly(
    root: &Path,
    config: &LocalStorageConfig,
    resources: &StorageResources,
    provider: &Arc<PausedProvider>,
    pending: usize,
    expected_generation: u64,
) {
    let before = namespace(root);
    let storage = LocalStorage::open_existing_encrypted_read_only_with_resources(
        root,
        config.clone(),
        resources.clone(),
        provider.as_ref(),
        trusted_root(),
    )
    .unwrap();
    assert_eq!(
        storage.maintenance_snapshot().unwrap().retired_pending,
        pending
    );
    assert_eq!(generation(&storage), expected_generation);
    verify_mvcc(&storage);
    assert_eq!(namespace(root), before);
}

pub(super) fn physical(root: &Path) -> (usize, u64) {
    let entries = fs::read_dir(root.join("base"))
        .unwrap()
        .map(|e| e.unwrap().metadata().unwrap().len())
        .collect::<Vec<_>>();
    (entries.len(), entries.iter().sum())
}

pub(super) fn observe_control_peaks(
    storage: &LocalStorage,
    root: &Path,
    phases: usize,
    expiry: Option<u64>,
    config: &LocalStorageConfig,
) -> crate::StorageReclaimReport {
    use StorageFaultPoint::{
        EncryptedReclaimHeadFileSynced as Head, EncryptedReclaimSlotFileSynced as Slot,
    };
    std::thread::scope(|scope| {
        let mut pause = storage
            .publication_hooks
            .controller
            .arm_releasable_pause(Slot, 1)
            .unwrap();
        let worker = scope.spawn(|| {
            let clock =
                expiry.map(|n| ClockGuard::install([UNIX_EPOCH + Duration::from_millis(n)]));
            let result = storage.reclaim_storage();
            if let Some(clock) = clock {
                assert_eq!(clock.remaining(), 0);
            }
            eprintln!("reclaim-capacity-worker result={result:?}");
            result
        });
        for index in 0..phases * 2 {
            assert!(
                pause.wait_until_entered(Duration::from_secs(30)).unwrap(),
                "actual Control peak {index} not reached"
            );
            let (entries, bytes) = physical(root);
            assert!(entries <= config.max_directory_entries);
            assert!(bytes <= config.max_storage_directory_bytes);
            eprintln!(
                "reclaim-control-peak phases={phases} index={index} entries={entries} bytes={bytes} entry_cap={} byte_cap={}",
                config.max_directory_entries, config.max_storage_directory_bytes
            );
            if config.max_directory_entries == 15 {
                assert_eq!(entries, if index < 4 { 15 } else { 11 });
            }
            let next = if index + 1 < phases * 2 {
                Some(
                    storage
                        .publication_hooks
                        .controller
                        .arm_releasable_pause(if index % 2 == 0 { Head } else { Slot }, 1)
                        .unwrap(),
                )
            } else {
                None
            };
            pause.release();
            if let Some(next) = next {
                pause = next;
            }
        }
        worker.join().unwrap().unwrap()
    })
}
