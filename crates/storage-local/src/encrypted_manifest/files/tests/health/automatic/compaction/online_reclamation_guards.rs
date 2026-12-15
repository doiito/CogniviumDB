//! Refuse unsafe output without treating an original live FD as a visible name.
use super::*;

#[test]
fn full_directory_reclaim_refuses_before_control_provider_and_output_and_stays_retryable() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let root = Root::new();
    let config = LocalStorageConfig {
        freeze_rows: 1,
        max_active_runs: 8,
        l0_hard_runs: 8,
        max_base_segments: 1,
        max_directory_entries: 15,
        max_purge_files: 15,
        ..Default::default()
    };
    let provider = Arc::new(PausedProvider::new());
    let mut storage = super::origins::open_shared(
        root.path(),
        &config,
        StorageResources::isolated(&config).unwrap(),
        provider.clone(),
    );
    assert_eq!(storage.compact_delta().unwrap(), 1);
    let mut orphans = Vec::new();
    for ordinal in 0..config.max_directory_entries - super::guards::names(root.path()).len() {
        let path = root
            .path()
            .join("base")
            .join(format!("RUN-00000000000000000100-{ordinal:04}.cvdelta.enc"));
        fs::write(&path, b"bounded original capacity fixture").unwrap();
        orphans.push(path);
    }
    let original_names = super::guards::names(root.path());
    assert_eq!(original_names.len(), config.max_directory_entries);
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
    let error = storage.reclaim_storage().unwrap_err();
    eprintln!(
        "reclaim-full-directory code={} output_reached={} entries={} cap={} provider_calls={}",
        error.code,
        storage.publication_hooks.controller.was_triggered(),
        super::guards::names(root.path()).len(),
        config.max_directory_entries,
        provider.calls.load(Ordering::SeqCst) - calls
    );
    assert_eq!(error.code, "STORAGE_BACKPRESSURE");
    assert!(error.retryable && storage.is_write_healthy());
    assert!(!storage.publication_hooks.controller.was_triggered());
    assert_eq!(provider.calls.load(Ordering::SeqCst), calls);
    assert_eq!(super::guards::names(root.path()), original_names);
    assert_eq!(storage.head().unwrap(), CommitSeq(4));
    Arc::get_mut(&mut storage)
        .unwrap()
        .publication_hooks
        .controller = Default::default();
    for path in orphans {
        fs::remove_file(path).unwrap();
    }
    assert_eq!(storage.reclaim_storage().unwrap().retired_pending, 0);
}

#[test]
fn missing_active_visible_name_refuses_before_control_output_despite_original_reader_fd() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let root = Root::new();
    let config = LocalStorageConfig {
        freeze_rows: 1,
        ..Default::default()
    };
    let provider = Arc::new(PausedProvider::new());
    let storage = super::origins::open_shared(
        root.path(),
        &config,
        StorageResources::isolated(&config).unwrap(),
        provider.clone(),
    );
    assert_eq!(storage.compact_delta().unwrap(), 1);
    let retained = storage.snapshot(CommitSeq(4)).unwrap();
    let source = root.path().join("base").join(
        &storage.read_state().unwrap().file_view.manifest.runs[0]
            .file
            .name,
    );
    let target = root
        .path()
        .join("base/RUN-00000000000000000100-9999.cvdelta.enc");
    fs::rename(&source, &target).unwrap();
    let original_names = super::guards::names(root.path());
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
    let error = storage.reclaim_storage().unwrap_err();
    eprintln!(
        "reclaim-missing-active code={} output_reached={} source_exists={} provider_calls={}",
        error.code,
        storage.publication_hooks.controller.was_triggered(),
        source.exists(),
        provider.calls.load(Ordering::SeqCst) - calls
    );
    assert_eq!(error.code, "STORAGE_CORRUPT");
    assert!(!storage.is_write_healthy());
    assert!(!storage.publication_hooks.controller.was_triggered());
    assert_eq!(provider.calls.load(Ordering::SeqCst), calls);
    assert_eq!(super::guards::names(root.path()), original_names);
    let id = batch(1).mutations.remove(0).resource_id;
    assert_eq!(retained.get(&id).unwrap(), Some(vec![4; 8]));
}

#[test]
fn readonly_reopen_rejects_quarantined_source_target_conflict_without_namespace_changes() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let root = Root::new();
    let config = LocalStorageConfig {
        freeze_rows: 1,
        quarantine_grace_seconds: 3600,
        ..Default::default()
    };
    let provider = Arc::new(PausedProvider::new());
    let storage = super::origins::open_shared(
        root.path(),
        &config,
        StorageResources::isolated(&config).unwrap(),
        provider.clone(),
    );
    assert_eq!(storage.compact_delta().unwrap(), 1);
    assert_eq!(storage.reclaim_storage().unwrap().quarantined_files, 4);
    let record = storage
        .lock_encrypted_runtime()
        .unwrap()
        .manifest
        .retired
        .iter()
        .next()
        .unwrap()
        .clone();
    let target = root.path().join("base").join(format!(
        ".retired-{:020}-{}",
        record.retired_generation, record.name
    ));
    let source = root.path().join("base").join(&record.name);
    fs::copy(&target, &source).unwrap();
    let source_bytes = fs::read(&source).unwrap();
    let target_bytes = fs::read(&target).unwrap();
    let names = super::guards::names(root.path());
    drop(storage);
    let result = LocalStorage::open_existing_encrypted_read_only_with_resources(
        root.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider.as_ref(),
        trusted_root(),
    );
    let code = result.err().map(|error| error.code);
    eprintln!(
        "reclaim-readonly-conflict code={code:?} source={} target={}",
        source.is_file(),
        target.is_file()
    );
    assert_eq!(code.as_deref(), Some("STORAGE_CORRUPT"));
    assert_eq!(fs::read(&source).unwrap(), source_bytes);
    assert_eq!(fs::read(&target).unwrap(), target_bytes);
    assert_eq!(super::guards::names(root.path()), names);
}
