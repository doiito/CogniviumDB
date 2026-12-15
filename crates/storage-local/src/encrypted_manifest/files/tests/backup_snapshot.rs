//! Retained original Storage versions must keep historical keys non-retirable.
use super::*;
mod snapshot_contracts;

struct FailureRoot(Option<tempfile::TempDir>);
impl FailureRoot {
    fn new() -> Self {
        Self(Some(tempfile::tempdir().unwrap()))
    }
    fn path(&self) -> &Path {
        self.0.as_ref().unwrap().path()
    }
}
impl Drop for FailureRoot {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!(
                "retained_storage_snapshot_failure_root={}",
                self.0.take().unwrap().keep().display()
            );
        }
    }
}

#[test]
fn old_read_view_blocks_historical_key_retirement_after_actual_reencryption() {
    let directory = FailureRoot::new();
    write_root(directory.path());
    let config = LocalStorageConfig::default();
    let provider = Arc::new(RotationProvider::new());
    let storage = LocalStorage::initialize_empty_encrypted_writable_with_resources(
        directory.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider.clone(),
        trusted_root(),
    )
    .unwrap();
    storage
        .finish_encrypted_writable_replay_verified(CommitSeq(0))
        .unwrap();
    let id = ResourceId::parse("old-view-key-lease").unwrap();
    let batch = MutationBatch {
        mutations: vec![Mutation {
            resource_id: id.clone(),
            type_url: "snapshot.key.lease".into(),
            schema_version: 1,
            operation: MutationOperation::Put,
            payload: b"original-old-key-payload".to_vec(),
        }],
    };
    storage
        .publish(
            storage.prepare(&batch).unwrap(),
            CommitReceipt {
                commit_seq: CommitSeq(1),
                durable_lsn: 1,
            },
        )
        .unwrap();
    storage.flush_delta().unwrap();
    drop(storage);
    let storage = LocalStorage::open_existing_encrypted_writable_with_resources(
        directory.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider.clone(),
        rotating_root(),
    )
    .unwrap();
    storage
        .finish_encrypted_writable_replay_verified(CommitSeq(1))
        .unwrap();
    let old = storage.snapshot(CommitSeq(1)).unwrap();
    let before = storage.encrypted_key_dependency_snapshot().unwrap();
    assert!(before.historical_files > 0 && !before.retirement_ready());
    let progress = storage.reencrypt_next_storage_file().unwrap();
    assert!(progress.manifest_advanced && progress.file_reencrypted);
    assert_eq!(progress.remaining_historical_files, 0);
    assert_eq!(
        old.get(&id).unwrap(),
        Some(b"original-old-key-payload".to_vec())
    );
    let current = storage.encrypted_key_dependency_snapshot().unwrap();
    assert_eq!(current.historical_files, 0);
    assert!(!current.control_uses_historical_key);
    assert!(
        !current.retirement_ready(),
        "a live original historical FileReadView still owns old ciphertext"
    );
    assert!(!progress.retirement_ready);
    drop(old);
    assert!(
        storage
            .encrypted_key_dependency_snapshot()
            .unwrap()
            .retirement_ready()
    );
}

#[test]
fn old_control_blocks_historical_key_retirement_after_both_slots_are_replaced() {
    let directory = FailureRoot::new();
    write_root(directory.path());
    let config = LocalStorageConfig::default();
    let (cache, codecs) = reader_context(&config);
    let readers = SemanticReaders {
        cache: &cache,
        codecs: &codecs,
    };
    let governor = governor();
    let memory = memory();
    let provider = RotationProvider::new();
    let (owner, _) = EncryptedManifestFiles::initialize(
        directory.path(),
        &config,
        readers,
        &governor,
        &memory,
        &provider,
        trusted_root(),
    )
    .unwrap();
    drop(owner);
    let (mut owner, original) = EncryptedManifestFiles::reopen(
        directory.path(),
        &config,
        readers,
        &governor,
        &memory,
        &provider,
        rotating_root(),
    )
    .unwrap();
    let control = owner.control.as_ref().unwrap().clone();
    let mut current = original.clone();
    for _ in 0..3 {
        let next = next_generation(&current);
        owner.publish_from(Some(&current), &next).unwrap();
        current = next;
    }
    let before = provider.old_decrypted.load(Ordering::SeqCst);
    let authenticated = control.authenticate(&owner).unwrap();
    assert_eq!(authenticated.1.manifest, original);
    assert_eq!(provider.old_decrypted.load(Ordering::SeqCst), before + 2);
    drop(authenticated);
    let report = owner.key_dependency_snapshot(&current).unwrap();
    assert_eq!(report.historical_files, 0);
    assert!(!report.control_uses_historical_key);
    provider.deny_old.store(true, Ordering::SeqCst);
    assert_eq!(
        control.authenticate(&owner).err().unwrap().code,
        "STORAGE_KEY_DENIED"
    );
    assert!(
        !report.retirement_ready(),
        "retained original Control still needs historical KMS unwrap"
    );
    drop(control);
    assert!(
        owner
            .key_dependency_snapshot(&current)
            .unwrap()
            .retirement_ready()
    );
}
