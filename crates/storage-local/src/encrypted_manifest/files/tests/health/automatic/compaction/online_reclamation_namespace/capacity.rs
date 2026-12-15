//! Fixed legal policies, real temporary-file peaks and one-unit pressure release.
use super::*;

#[test]
fn directory_entry_peak_exact_fifteen_accepts_and_one_more_refuses_then_retries() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    for extra in [0, 1] {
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
        config.validate().unwrap();
        let resources = StorageResources::isolated(&config).unwrap();
        let provider = Arc::new(PausedProvider::new());
        let mut storage = seed(root.path(), &config, &resources, &provider);
        let initial = generation(&storage);
        let original = storage.capture_encrypted_backup_snapshot().unwrap();
        let mut fillers = Vec::new();
        for ordinal in 0..6 + extra {
            let path = root
                .path()
                .join("base")
                .join(format!("RUN-00000000000000000100-{ordinal:04}.cvdelta.enc"));
            fs::write(&path, b"retained capacity filler").unwrap();
            fillers.push(path);
        }
        assert_eq!(physical(root.path()).0, 14 + extra);
        let calls = provider.calls.load(Ordering::SeqCst);
        if extra == 1 {
            let before = namespace(root.path());
            let used = resources.metadata_memory().usage().used;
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
            assert_eq!(error.code, "STORAGE_BACKPRESSURE");
            assert!(error.retryable && storage.is_write_healthy());
            assert!(!storage.publication_hooks.controller.was_triggered());
            assert_eq!(provider.calls.load(Ordering::SeqCst), calls);
            assert_eq!(namespace(root.path()), before);
            assert_eq!(generation(&storage), initial);
            assert_eq!(resources.metadata_memory().usage().used, used);
            Arc::get_mut(&mut storage)
                .unwrap()
                .publication_hooks
                .controller = Default::default();
            fs::remove_file(fillers.pop().unwrap()).unwrap();
        }
        let report = observe_control_peaks(&storage, root.path(), 3, None, &config);
        assert_eq!(
            (
                report.quarantined_files,
                report.purged_files,
                report.retired_pending
            ),
            (4, 4, 0)
        );
        assert_eq!(provider.calls.load(Ordering::SeqCst) - calls, 6);
        assert_eq!(generation(&storage), initial + 3);
        verify_mvcc(&storage);
        verify_original_backup(original.authenticate().unwrap());
        for path in fillers {
            assert_eq!(fs::read(path).unwrap(), b"retained capacity filler");
        }
        drop(storage);
        readonly(root.path(), &config, &resources, &provider, 0, initial + 3);
        assert_eq!(resources.metadata_memory().usage().used, 0);
        eprintln!(
            "reclaim-entry-boundary extra={extra} exact_peak=15 real_control_peaks=6 provider_calls=6 one_slot_retry=true readonly_unchanged=true original_backup=true refund=true"
        );
    }
}

#[test]
fn single_acknowledgement_byte_upper_bound_exact_accepts_and_one_more_refuses_then_retries() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    const STARTED: u64 = 1_700_000_000_000;
    for extra in [0, 1] {
        let root = Root::new();
        let config = LocalStorageConfig {
            freeze_rows: 1,
            quarantine_grace_seconds: 3600,
            max_quarantine_files: 2,
            columnar: cognivium_storage_columnar::ColumnarLimits {
                max_segment_bytes: 1024 * 1024,
                max_cached_row_group_bytes: 1024 * 1024,
                max_row_group_bytes: 1024 * 1024,
                ..Default::default()
            },
            max_base_segment_bytes: 1024 * 1024,
            base_segment_target_bytes: 256 * 1024,
            max_manifest_bytes: 64 * 1024,
            max_storage_directory_bytes: 2 * 1024 * 1024,
            max_purge_bytes: 2 * 1024 * 1024,
            ..Default::default()
        };
        config.validate().unwrap();
        let resources = StorageResources::isolated(&config).unwrap();
        let provider = Arc::new(PausedProvider::new());
        let mut storage = seed(root.path(), &config, &resources, &provider);
        let original = storage.capture_encrypted_backup_snapshot().unwrap();
        for _ in 0..2 {
            let clock = ClockGuard::install([UNIX_EPOCH + Duration::from_millis(STARTED); 2]);
            assert_eq!(storage.reclaim_storage().unwrap().quarantined_files, 2);
            assert_eq!(clock.remaining(), 0);
        }
        let initial = generation(&storage);
        let retired = catalog(&storage);
        assert!(retired.iter().all(|r| r.phase
            == RetirementPhase::Quarantined {
                started_unix_millis: STARTED
            }));
        let purged_bytes: u64 = retired.iter().map(|r| r.physical.physical_bytes).sum();
        // Independent wire fixture for the single expected acknowledgement.
        // Protocol upper bounds include maximum envelope and head sizes; this
        // admission threshold is not a claim that actual bytes fill the disk.
        let (mut next, slot) = {
            let mut runtime = storage.lock_encrypted_runtime().unwrap();
            let next = runtime.manifest.clone();
            let slot = runtime
                .with_owner(&storage, |owner, _| {
                    Ok(1 - owner.head.as_ref().unwrap().slot)
                })
                .unwrap();
            (next, slot)
        };
        next.generation += 1;
        next.logical.generation = next.generation;
        next.retired = RetirementCatalog::default();
        let wire = serde_json::to_vec(&next).unwrap();
        let slot_upper = crate::encrypted_manifest::stream::maximum_sealed_file_bytes(wire.len())
            .unwrap() as u64;
        let head_upper = crate::encrypted_manifest::head::MAX_FILE_BYTES as u64;
        let old_slot = fs::metadata(
            root.path()
                .join("base")
                .join(format!("MANIFEST-{slot}.enc")),
        )
        .unwrap()
        .len();
        drop(next);
        let used = physical(root.path()).1;
        let peak_without_filler =
            used - purged_bytes + slot_upper + head_upper.saturating_sub(old_slot);
        let filler = root
            .path()
            .join("base/RUN-00000000000000000100-9999.cvdelta.enc");
        let filler_bytes = config.max_storage_directory_bytes - peak_without_filler + extra;
        fs::File::create(&filler)
            .unwrap()
            .set_len(filler_bytes)
            .unwrap();
        assert!(physical(root.path()).1 <= config.max_storage_directory_bytes);
        let calls = provider.calls.load(Ordering::SeqCst);
        if extra == 1 {
            let before = namespace(root.path());
            let used = resources.metadata_memory().usage().used;
            storage
                .publication_hooks
                .controller
                .arm(
                    StorageFaultPoint::EncryptedReclaimSlotFileSynced,
                    1,
                    FaultAction::Error,
                )
                .unwrap();
            {
                let clock =
                    ClockGuard::install([UNIX_EPOCH + Duration::from_millis(STARTED + 3_600_000)]);
                let error = storage.reclaim_storage().unwrap_err();
                assert_eq!(error.code, "STORAGE_BACKPRESSURE");
                assert!(error.retryable && storage.is_write_healthy());
                assert_eq!(clock.remaining(), 0);
            }
            assert!(!storage.publication_hooks.controller.was_triggered());
            assert_eq!(provider.calls.load(Ordering::SeqCst), calls);
            assert_eq!(namespace(root.path()), before);
            assert_eq!(generation(&storage), initial);
            assert_eq!(resources.metadata_memory().usage().used, used);
            Arc::get_mut(&mut storage)
                .unwrap()
                .publication_hooks
                .controller = Default::default();
            fs::OpenOptions::new()
                .write(true)
                .open(&filler)
                .unwrap()
                .set_len(filler_bytes - 1)
                .unwrap();
        }
        let report =
            observe_control_peaks(&storage, root.path(), 1, Some(STARTED + 3_600_000), &config);
        assert_eq!(
            (
                report.quarantined_files,
                report.purged_files,
                report.retired_pending
            ),
            (0, 4, 0)
        );
        assert_eq!(report.purged_bytes, purged_bytes);
        assert_eq!(provider.calls.load(Ordering::SeqCst) - calls, 2);
        assert_eq!(generation(&storage), initial + 1);
        assert_eq!(fs::metadata(&filler).unwrap().len(), filler_bytes - extra);
        verify_mvcc(&storage);
        verify_original_backup(original.authenticate().unwrap());
        drop(storage);
        readonly(root.path(), &config, &resources, &provider, 0, initial + 1);
        assert_eq!(resources.metadata_memory().usage().used, 0);
        eprintln!(
            "reclaim-byte-boundary extra={extra} cap=2097152 slot_upper={slot_upper} head_upper={head_upper} policy_upper_exact=true real_control_peaks=2 one_byte_retry=true original_backup=true refund=true"
        );
    }
}
