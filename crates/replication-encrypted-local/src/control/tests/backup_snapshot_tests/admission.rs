use super::*;
use cognivium_backup_local::BackupIo;
use cognivium_resource_governor::IoContext;

#[test]
fn sixteen_real_packages_fit_original_root_admission_at_authorized_path_ceiling() {
    let live = crate::test_root::FailureRoot::new(tempfile::tempdir().unwrap());
    let output_root = crate::test_root::FailureRoot::new(tempfile::tempdir().unwrap());
    let provider = Arc::new(Provider::default());
    let storage_config = EncryptedReplicationConfig {
        max_path_bytes: 1024 * 1024,
        ..config()
    };
    let (store, base) = open_store_with_base_and_config(
        live.path(),
        provider.clone(),
        SharedMemoryBudget::new(256 * 1024 * 1024),
        storage_config,
    );
    let hook = Digest::blake3(b"owned-backup-generated-path-admission");
    let control = EncryptedSourceControl::initialize(
        store.clone(),
        vec![KEY_ID.into()],
        hook.clone(),
        seed(),
        Deadline::after(Duration::from_secs(30)),
    )
    .unwrap();
    // Sixteen independent export requests, each completed before the next.
    // The store registration endpoint is not a fixture-wide request.
    let endpoint_memory = SharedMemoryBudget::new(1024 * 1024);
    let limits = DeviceIoOperationLimits {
        maximum_admitted_data_bytes: 1024 * 1024 * 1024,
        maximum_metadata_operations: 10_000,
    };
    for offset in 0..16 {
        let first = 11 + offset * 2;
        let deadline = Deadline::after(Duration::from_secs(30));
        let (operation, observer) = base
            .observe_operation(&endpoint_memory, limits, deadline)
            .unwrap();
        let mut export = control
            .begin_export_with_io(
                first + 1,
                EncryptedReplicationExportRequest {
                    last_commit_seq: Some(first + 1),
                    target_page_bytes: 16 * 1024,
                    maximum_pages: 8,
                    maximum_payload_bytes: 1024 * 1024,
                    encoding: ReplicationExportEncoding::raw(),
                },
                &operation,
                deadline,
            )
            .unwrap()
            .unwrap();
        for sequence in first..=first + 1 {
            export
                .push_authenticated_record(
                    sequence,
                    format!("encrypted-catalog-record-{sequence}").as_bytes(),
                )
                .unwrap();
        }
        let receipt = export.finish().unwrap();
        assert_eq!(receipt.batch().last_commit_seq, first + 1);
        assert!(observer.seal().unwrap().completed_data_bytes > 0);
    }
    // ONE new backup request, including capture/prepare/copy/semantic readback.
    // Its absolute deadline and cumulative account are never renewed.
    let backup_deadline = Deadline::after(Duration::from_secs(30));
    let (backup_io, _observer) = base
        .observe_operation(&endpoint_memory, limits, backup_deadline)
        .unwrap();
    let captured = control
        .capture_catalog_snapshot(
            crate::EncryptedSourceBackupMode::RetainedInventory,
            backup_deadline,
        )
        .unwrap();
    assert_eq!(captured.entry_count(), 16);
    let original_budget = minimum_source_retained_backup_memory_bytes(storage_config)
        .unwrap()
        .max(minimum_source_tail_restore_memory_bytes(storage_config).unwrap());
    let required = captured.backup_memory_bytes().unwrap();
    eprintln!(
        "OWNED_BACKUP_PATH_ADMISSION entries=16 files=66 max_path_bytes={} root_bytes={} required={} original_root_leaf_budget={}",
        storage_config.max_path_bytes,
        live.path().as_os_str().as_encoded_bytes().len(),
        required,
        original_budget
    );
    assert!(
        required <= original_budget,
        "actual fixed-format paths must not consume per-file maximum authorization ceiling"
    );
    let memory = SharedMemoryBudget::new(original_budget);
    let inventory = captured
        .prepare_backup_with_resources(&backup_io, &memory, backup_deadline)
        .unwrap();
    assert_eq!(inventory.files().len(), 66);
    let plan = super::publication::plan(&inventory, &memory);
    drop(inventory);
    drop(captured);
    let output = output_root.path().join("backup");
    let io = BackupIo::shared(backup_io.clone(), IoContext::bulk());
    cognivium_backup_local::publish_with_io(plan, &output, 42, 1, &io, |staging| {
        let root = staging.join("replication");
        let resources = EncryptedSourceBackupResources::new(
            &root,
            &backup_io,
            &memory,
            provider.clone(),
            [1; 16],
            [2; 16],
            KEY_ID,
            &[],
            &hook,
            storage_config,
        )?;
        let receipt = verify_source_tail_backup_with_resources(resources, backup_deadline)?;
        assert_eq!((receipt.files().len(), receipt.available_after()), (66, 10));
        Ok(())
    })
    .unwrap();
    assert_eq!(memory.usage().used, 0);
    assert!(!live.path().join(BACKUP_ANCHOR_FILE).exists());
}
