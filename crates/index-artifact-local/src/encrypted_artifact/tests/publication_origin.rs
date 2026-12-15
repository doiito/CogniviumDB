//! Native AEAD publications retain the publisher, including after rejection.
use super::*;

struct Fixture {
    directory: Option<tempfile::TempDir>,
    store: Arc<EncryptedLocalArtifactStore>,
    provider: Arc<Provider>,
    governor: DeviceIoGovernor,
    load: ArtifactLoadMemory,
}

impl Fixture {
    fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let provider = Arc::new(Provider::default());
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let load = ArtifactLoadMemory::isolated(128 * 1024 * 1024);
        let store = Arc::new(
            EncryptedLocalArtifactStore::open_writable_with_resources(
                directory.path().join("index-artifacts"),
                governor.clone(),
                load.clone(),
                SharedMemoryBudget::new(2 * 1024 * 1024),
                provider.clone(),
                root_config(),
            )
            .unwrap(),
        );
        Self {
            directory: Some(directory),
            store,
            provider,
            governor,
            load,
        }
    }

    fn publish(&self) -> PreparedEncryptedArtifactPublication<'_> {
        self.store
            .publish_buffered_for_catalog(
                seed(),
                BTreeMap::from([("data.bin".into(), "真实中文发布内容".as_bytes().to_vec())]),
            )
            .unwrap()
    }

    fn same_path_reader(&self) -> EncryptedLocalArtifactStore {
        EncryptedLocalArtifactStore::open_existing_read_only_with_resources(
            self.directory
                .as_ref()
                .unwrap()
                .path()
                .join("index-artifacts"),
            self.governor.clone(),
            self.load.clone(),
            SharedMemoryBudget::new(2 * 1024 * 1024),
            self.provider.clone(),
            root_config(),
        )
        .unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        if std::thread::panicking()
            && let Some(directory) = self.directory.take()
        {
            eprintln!(
                "publication origin retained_failure_root={:?}",
                directory.keep()
            );
        }
    }
}

#[test]
fn original_arc_alias_passes_without_io_and_handoff_preserves_authenticated_generation() {
    let f = Fixture::new();
    let alias = f.store.clone();
    let publication = f.publish();
    let before = f.governor.snapshot().unwrap();
    let used = f.load.snapshot().memory.used;
    let decrypt = f.provider.decrypt_calls.load(Ordering::SeqCst);
    let generate = f.provider.generate_calls.load(Ordering::SeqCst);
    publication.require_original_store(&alias).unwrap();
    publication.require_original_store(&f.store).unwrap();
    assert_eq!(before, f.governor.snapshot().unwrap());
    assert_eq!(used, f.load.snapshot().memory.used);
    assert_eq!(decrypt, f.provider.decrypt_calls.load(Ordering::SeqCst));
    assert_eq!(generate, f.provider.generate_calls.load(Ordering::SeqCst));
    let outer = publication.receipt().encrypted_manifest_digest().clone();
    let logical = publication.receipt().logical_manifest_digest().clone();
    publication.begin_catalog_commit();
    let reopened = f.store.open_range(&key(), &outer).unwrap();
    assert_eq!(reopened.manifest.manifest_digest, logical);
    drop(reopened);
    assert_eq!(f.load.snapshot().memory.used, 0);
}

#[test]
fn foreign_and_same_path_handles_refuse_without_io_or_consuming_original_owner() {
    let f = Fixture::new();
    let foreign = Fixture::new();
    let publication = f.publish();
    let reader = f.same_path_reader();
    let before = f.governor.snapshot().unwrap();
    let foreign_before = foreign.governor.snapshot().unwrap();
    let used = f.load.snapshot().memory.used;
    let decrypt = f.provider.decrypt_calls.load(Ordering::SeqCst);
    for store in [&*foreign.store, &reader] {
        assert_eq!(
            publication.require_original_store(store).unwrap_err().code,
            "ARTIFACT_PUBLICATION_SOURCE"
        );
    }
    publication.require_original_store(&f.store).unwrap();
    assert_eq!(before, f.governor.snapshot().unwrap());
    assert_eq!(foreign_before, foreign.governor.snapshot().unwrap());
    assert_eq!(used, f.load.snapshot().memory.used);
    assert_eq!(decrypt, f.provider.decrypt_calls.load(Ordering::SeqCst));
    let outer = publication.receipt().encrypted_manifest_digest().clone();
    publication.begin_catalog_commit();
    f.store.open_range(&key(), &outer).unwrap();
}

#[test]
fn dropping_rejected_owner_quarantines_only_its_real_original_generation() {
    let f = Fixture::new();
    let foreign = Fixture::new();
    let publication = f.publish();
    let other = foreign.publish();
    let foreign_outer = other.receipt().encrypted_manifest_digest().clone();
    other.begin_catalog_commit();
    let original_path = f.store.store.generation_path(&key()).unwrap();
    assert!(original_path.is_dir());
    assert_eq!(
        publication
            .require_original_store(&foreign.store)
            .unwrap_err()
            .code,
        "ARTIFACT_PUBLICATION_SOURCE"
    );
    drop(publication);
    assert!(!original_path.exists());
    assert!(
        foreign
            .store
            .store
            .generation_path(&key())
            .unwrap()
            .is_dir()
    );
    foreign.store.open_range(&key(), &foreign_outer).unwrap();
    assert_eq!(f.load.snapshot().memory.used, 0);
}
