//! Bounded quarantine work on actual encrypted restored Base objects.
use super::*;
use crate::encrypted_manifest::retired::{RetirementCatalog, RetirementPhase, RetirementRecord};
use std::collections::BTreeMap;
mod bytes;
mod fairness;
mod faults;
mod fixture;

fn namespace(path: &Path) -> BTreeMap<std::ffi::OsString, [u8; 32]> {
    super::guards::names(path)
        .into_iter()
        .map(|name| {
            let digest =
                *blake3::hash(&fs::read(path.join("base").join(&name)).unwrap()).as_bytes();
            (name, digest)
        })
        .collect()
}

fn catalog(storage: &LocalStorage) -> Vec<RetirementRecord> {
    storage
        .lock_encrypted_runtime()
        .unwrap()
        .manifest
        .retired
        .iter()
        .cloned()
        .collect()
}

fn starts(storage: &LocalStorage) -> BTreeMap<String, u64> {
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

fn quarantine(path: &Path, record: &RetirementRecord) -> std::path::PathBuf {
    path.join("base").join(format!(
        ".retired-{:020}-{}",
        record.retired_generation, record.name
    ))
}

#[test]
fn default_quarantine_batch_moves_256_of_257_and_reopen_resumes_remaining_with_old_grace() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let root = Root::new();
    let config = LocalStorageConfig {
        quarantine_grace_seconds: 3600,
        ..Default::default()
    };
    let resources = StorageResources::isolated(&config).unwrap();
    let memory = resources.metadata_memory().clone();
    let baseline = memory.usage().used;
    let provider = Arc::new(PausedProvider::new());
    let records = fixture::seed(root.path(), &config, &resources, &provider, 257);
    assert_eq!(memory.usage().used, baseline);
    let storage = fixture::open(root.path(), &config, &resources, &provider);
    let original = storage.capture_encrypted_backup_snapshot().unwrap();
    let calls = provider.calls.load(Ordering::SeqCst);
    let first = storage.reclaim_storage().unwrap();
    eprintln!(
        "quarantine-batch-default input=257 limit=256 moved={} pending={} provider_calls={}",
        first.quarantined_files,
        first.retired_pending,
        provider.calls.load(Ordering::SeqCst) - calls
    );
    assert_eq!(
        (
            first.quarantined_files,
            first.purged_files,
            first.retired_pending
        ),
        (256, 0, 257)
    );
    assert_eq!(provider.calls.load(Ordering::SeqCst) - calls, 4);
    assert_eq!(
        storage.read_state().unwrap().file_view.manifest.generation,
        5
    );
    let old = starts(&storage);
    assert_eq!(old.len(), 256);
    for record in &records[..256] {
        assert!(!root.path().join("base").join(&record.name).exists());
        assert!(quarantine(root.path(), record).is_file());
    }
    assert!(root.path().join("base").join(&records[256].name).is_file());
    verify_original_backup(original.authenticate().unwrap());
    drop(storage);
    assert_eq!(memory.usage().used, baseline);
    let names = super::guards::names(root.path());
    let readonly = LocalStorage::open_existing_encrypted_read_only_with_resources(
        root.path(),
        config.clone(),
        resources.clone(),
        provider.as_ref(),
        trusted_root(),
    )
    .unwrap();
    assert_eq!(
        readonly.maintenance_snapshot().unwrap().retired_pending,
        257
    );
    assert_eq!(
        readonly.read_state().unwrap().file_view.manifest.generation,
        5
    );
    assert_eq!(super::guards::names(root.path()), names);
    drop(readonly);
    let writable = fixture::open(root.path(), &config, &resources, &provider);
    assert_eq!(starts(&writable), old);
    let second = writable.reclaim_storage().unwrap();
    assert_eq!(
        (
            second.quarantined_files,
            second.purged_files,
            second.retired_pending
        ),
        (1, 0, 257)
    );
    let all = starts(&writable);
    assert_eq!(all.len(), 257);
    for (name, start) in old {
        assert_eq!(all[&name], start);
    }
    assert_eq!(
        writable.read_state().unwrap().file_view.manifest.generation,
        7
    );
    assert!(writable.is_write_healthy());
    let calls = provider.calls.load(Ordering::SeqCst);
    assert_eq!(writable.reclaim_storage().unwrap().quarantined_files, 0);
    assert_eq!(provider.calls.load(Ordering::SeqCst), calls);
    drop(writable);
    assert_eq!(memory.usage().used, baseline);
}
