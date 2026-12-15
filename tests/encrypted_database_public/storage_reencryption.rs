use super::*;

impl RotatingProvider {
    fn generated_count(&self, key_id: &str) -> usize {
        self.generates
            .lock()
            .unwrap()
            .iter()
            .filter(|candidate| candidate.as_str() == key_id)
            .count()
    }
}

#[test]
fn active_only_empty_database_has_no_local_historical_key_dependencies() {
    let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let target = parent.path().join("active-only-key-dependencies");
    let provider = Arc::new(RotatingProvider::default());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider)
        .unwrap();
    let database = EncryptedDatabase::open(
        rotation_config(&target, DATABASE_ID, ROTATION_KEY_B, &[]),
        runtime,
    )
    .unwrap();

    let snapshot = database.key_dependency_snapshot().unwrap();
    assert_eq!(snapshot.snapshot_seq, 0);
    assert_eq!(snapshot.storage_historical_files, 0);
    assert!(!snapshot.storage_control_uses_historical_key);
    assert_eq!(snapshot.wal_historical_objects, 0);
    assert!(!snapshot.recovery_pack_uses_historical_key);
    assert_eq!(snapshot.index_historical_generations, 0);
    assert_eq!(snapshot.index_historical_files, 0);
    assert!(snapshot.local_retirement_ready);
    assert!(snapshot.external_backup_attestation_required);
    let debug = format!("{snapshot:?}");
    assert!(!debug.contains(ROTATION_KEY_A));
    assert!(!debug.contains(ROTATION_KEY_B));
    assert!(!debug.contains(target.to_str().unwrap()));
}

#[test]
fn key_dependency_audit_is_isolated_between_databases_sharing_one_runtime() {
    let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let provider = Arc::new(RotatingProvider::default());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider)
        .unwrap();
    let first = EncryptedDatabase::open(
        rotation_config(
            &parent.path().join("audit-database-a"),
            DATABASE_ID,
            ROTATION_KEY_B,
            &[],
        ),
        runtime.clone(),
    )
    .unwrap();
    let second = EncryptedDatabase::open(
        rotation_config(
            &parent.path().join("audit-database-b"),
            [83; 16],
            ROTATION_KEY_B,
            &[],
        ),
        runtime,
    )
    .unwrap();

    first
        .ingest(
            "tenant-audit-isolation",
            "audit-database-a-write",
            input("entity:audit-database-a"),
        )
        .unwrap();
    let first_snapshot = first.key_dependency_snapshot().unwrap();
    let second_snapshot = second.key_dependency_snapshot().unwrap();
    assert_eq!(first_snapshot.snapshot_seq, 1);
    assert_eq!(second_snapshot.snapshot_seq, 0);
    assert!(first_snapshot.local_retirement_ready);
    assert!(second_snapshot.local_retirement_ready);
}

#[test]
fn storage_reencryption_is_disabled_by_default_and_rejected_for_plaintext() {
    let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let mut config = DatabaseConfig::new(parent.path().join("plaintext-reencryption"));
    assert!(!config.storage_reencryption.enabled);
    config.storage_reencryption.enabled = true;
    let error = Database::open(config).unwrap_err();
    assert!(matches!(error, cogniviumdb::Error::InvalidInput(_)));
    assert!(error.to_string().contains("encrypted database profile"));
}

#[test]
fn background_storage_reencryption_advances_one_file_per_tick_and_retries() {
    let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let target = parent.path().join("background-storage-reencryption");
    let provider = Arc::new(RotatingProvider::default());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider.clone())
        .unwrap();
    let old = EncryptedDatabase::open(
        rotation_config(&target, DATABASE_ID, ROTATION_KEY_A, &[]),
        runtime.clone(),
    )
    .unwrap();
    for ordinal in 0..3 {
        old.ingest(
            "tenant-storage-reencryption",
            &format!("old-storage-{ordinal}"),
            input(&format!("entity:storage-reencryption-{ordinal}")),
        )
        .unwrap();
    }
    assert!(old.metrics().unwrap().storage.freezes_total >= 3);
    drop(old);

    let mut rotated_config =
        rotation_config(&target, DATABASE_ID, ROTATION_KEY_B, &[ROTATION_KEY_A]);
    rotated_config.storage_reencryption.enabled = true;
    rotated_config.artifact_purge.enabled = true;
    rotated_config.artifact_purge.grace_seconds = 3_600;
    rotated_config.artifact_purge.window_candidates = 256;
    rotated_config.artifact_purge.batch_limit = 16;
    rotated_config.artifact_purge.cycle_interval_millis = 1_000;
    let rotated = EncryptedDatabase::open(rotated_config, runtime).unwrap();
    assert_eq!(rotated.commit_seq().unwrap(), 3);

    let generated_before_failure = provider.generated_count(ROTATION_KEY_B);
    provider.unavailable.store(true, Ordering::SeqCst);
    let error = rotated.run_background_maintenance().unwrap_err();
    assert!(matches!(error, cogniviumdb::Error::Backpressure { .. }));
    assert_eq!(
        provider.generated_count(ROTATION_KEY_B),
        generated_before_failure
    );
    assert_eq!(rotated.commit_seq().unwrap(), 3);
    provider.unavailable.store(false, Ordering::SeqCst);

    let generated_before_first = provider.generated_count(ROTATION_KEY_B);
    let first = rotated
        .run_background_maintenance()
        .unwrap()
        .expect("enabled Storage maintenance must report progress");
    assert_eq!(first.storage_manifest_advanced, Some(true));
    assert_eq!(first.storage_file_reencrypted, Some(true));
    assert_eq!(first.storage_retirement_ready, Some(false));
    let mut previous_generation = first.storage_generation.unwrap();
    let mut remaining = first.storage_remaining_historical_files.unwrap();
    assert!(
        remaining >= 1,
        "the first tick must leave another old-key Run"
    );
    assert!(
        provider.generated_count(ROTATION_KEY_B) > generated_before_first,
        "a migrated file and replacement Control must use the active key"
    );
    assert_eq!(
        (
            first.scan_complete,
            first.complete,
            first.scanned,
            first.purged,
            first.purged_bytes,
        ),
        (false, false, 0, 0, 0)
    );

    let mut artifact_completed_after_storage = false;
    while remaining > 0 {
        let generated_before_tick = provider.generated_count(ROTATION_KEY_B);
        let progress = rotated
            .run_background_maintenance()
            .unwrap()
            .expect("Storage reencryption tick must report progress");
        assert_eq!(progress.storage_manifest_advanced, Some(true));
        assert_eq!(progress.storage_file_reencrypted, Some(true));
        assert_eq!(progress.storage_generation, Some(previous_generation + 1));
        let next_remaining = progress.storage_remaining_historical_files.unwrap();
        assert_eq!(next_remaining + 1, remaining);
        assert!(
            provider.generated_count(ROTATION_KEY_B) > generated_before_tick,
            "a migration tick must use only new active-key envelopes"
        );
        previous_generation += 1;
        remaining = next_remaining;
        artifact_completed_after_storage = progress.complete;
        assert_eq!(
            progress.storage_retirement_ready,
            Some(remaining == 0),
            "readiness is scoped to active Storage files"
        );
    }
    assert!(
        artifact_completed_after_storage,
        "artifact purge may advance only after Storage historical files reach zero"
    );

    let generated_before_complete = provider.generated_count(ROTATION_KEY_B);
    let complete = rotated
        .run_background_maintenance()
        .unwrap()
        .expect("completed Storage maintenance remains observable");
    assert_eq!(complete.storage_generation, Some(previous_generation));
    assert_eq!(complete.storage_manifest_advanced, Some(false));
    assert_eq!(complete.storage_file_reencrypted, Some(false));
    assert_eq!(complete.storage_remaining_historical_files, Some(0));
    assert_eq!(complete.storage_retirement_ready, Some(true));
    assert_eq!(
        provider.generated_count(ROTATION_KEY_B),
        generated_before_complete,
        "complete ticks must not create keys or manifests"
    );
    assert_eq!(rotated.commit_seq().unwrap(), 3);
    assert!(!format!("{complete:?}").contains(ROTATION_KEY_A));
    assert!(!format!("{complete:?}").contains(ROTATION_KEY_B));
}

#[test]
fn background_storage_reencryption_rotates_control_once_for_an_empty_database() {
    let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let target = parent.path().join("empty-storage-control-reencryption");
    let provider = Arc::new(RotatingProvider::default());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider.clone())
        .unwrap();
    let old = EncryptedDatabase::open(
        rotation_config(&target, DATABASE_ID, ROTATION_KEY_A, &[]),
        runtime.clone(),
    )
    .unwrap();
    assert_eq!(old.commit_seq().unwrap(), 0);
    drop(old);

    let mut rotated_config =
        rotation_config(&target, DATABASE_ID, ROTATION_KEY_B, &[ROTATION_KEY_A]);
    rotated_config.storage_reencryption.enabled = true;
    let rotated = EncryptedDatabase::open(rotated_config, runtime).unwrap();
    let generated_before = provider.generated_count(ROTATION_KEY_B);
    let control = rotated
        .run_background_maintenance()
        .unwrap()
        .expect("Control-only rotation must report progress");
    assert_eq!(control.storage_manifest_advanced, Some(true));
    assert_eq!(control.storage_file_reencrypted, Some(false));
    assert_eq!(control.storage_remaining_historical_files, Some(0));
    assert_eq!(control.storage_retirement_ready, Some(true));
    assert!(provider.generated_count(ROTATION_KEY_B) > generated_before);

    let generated_before_complete = provider.generated_count(ROTATION_KEY_B);
    let complete = rotated
        .run_background_maintenance()
        .unwrap()
        .expect("complete Storage maintenance must remain observable");
    assert_eq!(complete.storage_generation, control.storage_generation);
    assert_eq!(complete.storage_manifest_advanced, Some(false));
    assert_eq!(complete.storage_file_reencrypted, Some(false));
    assert_eq!(complete.storage_retirement_ready, Some(true));
    assert_eq!(
        provider.generated_count(ROTATION_KEY_B),
        generated_before_complete
    );
}

#[test]
fn background_storage_reencryption_releases_transaction_lock_and_rejects_reentry() {
    let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let target = parent.path().join("concurrent-storage-reencryption");
    let provider = Arc::new(RotatingProvider::default());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider.clone())
        .unwrap();
    let old = EncryptedDatabase::open(
        rotation_config(&target, DATABASE_ID, ROTATION_KEY_A, &[]),
        runtime.clone(),
    )
    .unwrap();
    old.ingest(
        "tenant-storage-reencryption",
        "concurrent-old-storage",
        input("entity:concurrent-storage-reencryption"),
    )
    .unwrap();
    drop(old);

    let mut rotated_config =
        rotation_config(&target, DATABASE_ID, ROTATION_KEY_B, &[ROTATION_KEY_A]);
    rotated_config.storage_reencryption.enabled = true;
    let database = Arc::new(EncryptedDatabase::open(rotated_config, runtime).unwrap());
    let (gate, entered) = BuildGate::new();
    let gate = Arc::new(gate);
    *provider.reencryption_gate.lock().unwrap() = Some(gate.clone());

    let maintenance_database = database.clone();
    let maintenance = std::thread::Builder::new()
        .name("encrypted-storage-reencryption".into())
        .spawn(move || maintenance_database.run_background_maintenance())
        .unwrap();
    if entered
        .recv_timeout(std::time::Duration::from_secs(10))
        .is_err()
    {
        gate.release();
        let _ = maintenance.join();
        panic!("Storage reencryption did not reach its lock-free KMS phase");
    }

    let busy = database.run_background_maintenance().unwrap_err();
    assert!(matches!(
        busy,
        cogniviumdb::Error::Backpressure { ref code, .. }
            if code == "ENCRYPTED_MAINTENANCE_BUSY"
    ));
    let audit_busy = database.key_dependency_snapshot().unwrap_err();
    assert!(matches!(
        audit_busy,
        cogniviumdb::Error::Backpressure { ref code, .. }
            if code == "ENCRYPTED_MAINTENANCE_BUSY"
    ));
    let (reader_send, reader_receive) = std::sync::mpsc::channel();
    let reader_database = database.clone();
    let reader = std::thread::spawn(move || {
        let _ = reader_send.send(reader_database.commit_seq());
    });
    let head = reader_receive.recv_timeout(std::time::Duration::from_secs(10));
    gate.release();
    let head = head
        .expect("foreground read remained blocked behind Storage KMS I/O")
        .unwrap();
    reader.join().unwrap();
    assert_eq!(head, 1);
    let progress = maintenance.join().unwrap().unwrap().unwrap();
    assert_eq!(progress.storage_file_reencrypted, Some(true));
    assert_eq!(database.commit_seq().unwrap(), 1);
}
