//! A real failure after the 256th move resumes only the admitted old intent.
use super::*;

#[test]
fn actual_256th_move_failure_reopens_exact_intent_and_resumes_within_quarantine_cap() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let root = Root::new();
    let config = LocalStorageConfig {
        quarantine_grace_seconds: 3600,
        ..Default::default()
    };
    let resources = StorageResources::isolated(&config).unwrap();
    let memory = resources.metadata_memory().clone();
    let provider = Arc::new(PausedProvider::new());
    let records = fixture::seed(root.path(), &config, &resources, &provider, 257);
    let storage = fixture::open(root.path(), &config, &resources, &provider);
    storage
        .publication_hooks
        .controller
        .arm(
            StorageFaultPoint::EncryptedReclaimMoved,
            256,
            FaultAction::Error,
        )
        .unwrap();
    assert_eq!(
        storage.reclaim_storage().unwrap_err().code,
        "INJECTED_IO_ERROR"
    );
    assert!(storage.publication_hooks.controller.was_triggered());
    assert!(!storage.is_write_healthy());
    assert!(storage.publication_status().recovery_required);
    assert_eq!(
        records
            .iter()
            .filter(|r| quarantine(root.path(), r).is_file())
            .count(),
        256
    );
    drop(storage);
    assert_eq!(memory.usage().used, 0);
    let before = namespace(root.path());
    let readonly = LocalStorage::open_existing_encrypted_read_only_with_resources(
        root.path(),
        config.clone(),
        resources.clone(),
        provider.as_ref(),
        trusted_root(),
    )
    .unwrap();
    assert_eq!(
        readonly.read_state().unwrap().file_view.manifest.generation,
        4
    );
    assert_eq!(
        readonly.maintenance_snapshot().unwrap().retired_pending,
        257
    );
    assert_eq!(namespace(root.path()), before);
    drop(readonly);
    let storage = fixture::open(root.path(), &config, &resources, &provider);
    let restored = catalog(&storage);
    assert_eq!(
        restored
            .iter()
            .filter(|r| r.phase == RetirementPhase::MoveIntent)
            .count(),
        256
    );
    assert_eq!(
        restored
            .iter()
            .filter(|r| r.phase == RetirementPhase::Published)
            .count(),
        1
    );
    let calls = provider.calls.load(Ordering::SeqCst);
    let resumed = storage.reclaim_storage().unwrap();
    assert_eq!(
        (
            resumed.quarantined_files,
            resumed.purged_files,
            resumed.retired_pending
        ),
        (256, 0, 257)
    );
    assert_eq!(provider.calls.load(Ordering::SeqCst) - calls, 2);
    assert_eq!(
        storage.read_state().unwrap().file_view.manifest.generation,
        5
    );
    assert_eq!(starts(&storage).len(), 256);
    assert_eq!(
        catalog(&storage)
            .iter()
            .filter(|r| r.phase == RetirementPhase::Published)
            .count(),
        1
    );
    let old = starts(&storage);
    assert_eq!(storage.reclaim_storage().unwrap().quarantined_files, 1);
    let all = starts(&storage);
    for (name, start) in old {
        assert_eq!(all[&name], start);
    }
    assert_eq!(all.len(), 257);
    assert_eq!(
        storage.read_state().unwrap().file_view.manifest.generation,
        7
    );
    assert!(storage.is_write_healthy());
    drop(storage);
    assert_eq!(memory.usage().used, 0);
    eprintln!(
        "quarantine-batch-fault occurrence=256 reached=true exact_intent=256 published_deferred=1 resumed=256 then=1 readonly_unchanged=true"
    );
}
