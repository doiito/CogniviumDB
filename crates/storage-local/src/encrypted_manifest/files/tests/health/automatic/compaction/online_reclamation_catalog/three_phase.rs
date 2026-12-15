//! Real compaction mixed with a large authenticated restored catalog.
use super::*;

#[test]
fn large_restored_catalog_and_real_compaction_complete_all_three_reclaim_phases() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let root = Root::new();
    let config = LocalStorageConfig {
        freeze_rows: 1,
        ..Default::default()
    };
    assert_eq!(config.metadata_scan_memory_hard_bytes, 64 * 1024 * 1024);
    assert_eq!(config.max_manifest_bytes, 16 * 1024 * 1024);
    assert_eq!(config.max_directory_entries, 100_000);
    let resources = StorageResources::isolated(&config).unwrap();
    let memory = resources.metadata_memory().clone();
    let baseline = memory.usage().used;
    let provider = Arc::new(PausedProvider::new());
    restored_control(root.path(), &config, &resources, &provider);
    let storage = LocalStorage::open_existing_encrypted_writable_with_resources(
        root.path(),
        config.clone(),
        resources.clone(),
        provider.clone(),
        trusted_root(),
    )
    .unwrap();
    storage
        .finish_encrypted_writable_replay_verified(CommitSeq(0))
        .unwrap();
    for value in 1..=4 {
        publish(&storage, value);
        assert!(storage.flush_delta().unwrap());
    }
    assert_eq!(storage.compact_delta().unwrap(), 1);
    assert_eq!(
        storage.maintenance_snapshot().unwrap().retired_pending,
        DEBT + 4
    );
    let (generation, physical_bytes) = {
        let runtime = storage.lock_encrypted_runtime().unwrap();
        assert_eq!(
            runtime
                .manifest
                .retired
                .iter()
                .filter(|r| r.phase == RetirementPhase::Published)
                .count(),
            4
        );
        (
            runtime.manifest.generation,
            runtime
                .manifest
                .retired
                .iter()
                .filter(|r| r.phase == RetirementPhase::Published)
                .map(|r| r.physical.physical_bytes)
                .sum::<u64>(),
        )
    };
    let original = storage.capture_encrypted_backup_snapshot().unwrap();
    let calls = provider.calls.load(Ordering::SeqCst);
    let before = memory.usage().used;
    let result = storage.reclaim_storage();
    eprintln!(
        "reclaim-large-three-phase missing={DEBT} real=4 limit={} resident_before={before} resident_after={} provider_calls={} result={result:?}",
        memory.usage().limit,
        memory.usage().used,
        provider.calls.load(Ordering::SeqCst) - calls
    );
    let report = result.unwrap();
    assert_eq!(
        (
            report.quarantined_files,
            report.purged_files,
            report.retired_pending
        ),
        (4, 4, 0)
    );
    assert_eq!(
        (report.quarantined_bytes, report.purged_bytes),
        (physical_bytes, physical_bytes)
    );
    assert_eq!(provider.calls.load(Ordering::SeqCst) - calls, 6);
    assert_eq!(
        storage.read_state().unwrap().file_view.manifest.generation,
        generation + 3
    );
    assert!(storage.is_write_healthy());
    verify_original_backup(original.authenticate().unwrap());
    let id = batch(1).mutations.remove(0).resource_id;
    for value in 1..=4 {
        assert_eq!(
            storage
                .snapshot(CommitSeq(u64::from(value)))
                .unwrap()
                .get(&id)
                .unwrap(),
            Some(vec![value; 8])
        );
    }
    drop(storage);
    assert_eq!(memory.usage().used, baseline);
    let readonly = LocalStorage::open_existing_encrypted_read_only_with_resources(
        root.path(),
        config,
        resources,
        provider.as_ref(),
        trusted_root(),
    )
    .unwrap();
    assert_eq!(readonly.maintenance_snapshot().unwrap().retired_pending, 0);
    assert_eq!(
        readonly.read_state().unwrap().file_view.manifest.generation,
        generation + 3
    );
    for value in 1..=4 {
        assert_eq!(
            readonly
                .snapshot(CommitSeq(u64::from(value)))
                .unwrap()
                .get(&id)
                .unwrap(),
            Some(vec![value; 8])
        );
    }
    drop(readonly);
    assert_eq!(memory.usage().used, baseline);
}
