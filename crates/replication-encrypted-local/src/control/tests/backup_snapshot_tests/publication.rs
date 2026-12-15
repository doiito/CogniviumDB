use super::*;
use cognivium_backup_local::{
    BackupIo, BackupLimits, BackupPlan, BackupReadSource, BackupSource, BackupSourceExtent,
};
use cognivium_common::positioned_io::PositionedRead;
use cognivium_resource_governor::IoContext;

#[derive(Debug)]
struct OriginalInput(Arc<EncryptedSourceBackupInput>);
impl PositionedRead for OriginalInput {
    fn read_at(&self, output: &mut [u8], offset: u64) -> std::io::Result<usize> {
        self.0.read_at(output, offset)
    }
}
impl BackupReadSource for OriginalInput {
    fn physical_bytes(&self) -> std::io::Result<u64> {
        self.0.physical_bytes()
    }
}

pub(super) fn plan(
    inventory: &EncryptedSourceBackupSnapshot,
    memory: &SharedMemoryBudget,
) -> BackupPlan {
    let mut plan = BackupPlan::new(BackupLimits::default())
        .unwrap()
        .with_source_owner_memory(memory)
        .unwrap();
    plan.retain_source_owner(inventory.source_owner()).unwrap();
    for file in inventory.files() {
        let name = format!("replication/{}", file.relative_path());
        let source = BackupSource {
            source: file.source().to_owned(),
            bytes: file.bytes(),
            expected_digest: Some(file.digest().clone()),
        };
        if let Some(input) = inventory.input(file.relative_path()) {
            plan.add_pinned(
                name,
                source,
                Arc::new(OriginalInput(input)),
                BackupSourceExtent::Complete,
            )
            .unwrap();
        } else {
            plan.add(name, source).unwrap();
        }
    }
    plan
}

#[test]
fn captured_retained_inventory_publishes_and_restores_original_controls_after_ack_export_and_gc() {
    let live = crate::test_root::FailureRoot::new(tempfile::tempdir().unwrap());
    let destination = crate::test_root::FailureRoot::new(tempfile::tempdir().unwrap());
    let source_memory = SharedMemoryBudget::new(256 * 1024 * 1024);
    let scratch = SharedMemoryBudget::new(256 * 1024 * 1024);
    let provider = Arc::new(Provider::default());
    let hook = Digest::blake3(b"original-retained-inventory");
    let (store, control, _) = super::super::retention_tests::setup_three_package_reclamation(
        live.path(),
        provider.clone(),
        source_memory,
        hook.clone(),
        config(),
    );
    let captured = control
        .capture_catalog_snapshot(
            crate::EncryptedSourceBackupMode::RetainedInventory,
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
    let expected = captured.state().clone();
    let (batch, publication, _) = export_package(&store, &control.state().unwrap(), 17, 18);
    control
        .record_published(&publication, Deadline::after(Duration::from_secs(30)))
        .unwrap();
    control
        .acknowledge_replica(
            super::super::retention_tests::acknowledgement(
                &control.state().unwrap(),
                cognivium_replication_api::ReplicaId::parse("memory-reclamation-replica").unwrap(),
                batch.last_commit_seq,
                batch.package_digest,
                2,
            ),
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
    assert_eq!(
        control
            .reclaim_acknowledged_prefix(Deadline::after(Duration::from_secs(30)))
            .unwrap()
            .catalogs(),
        0
    );
    assert_eq!(control.state().unwrap().exported_head, 18);
    let inventory = captured
        .prepare_backup_with_resources(
            &store.governor,
            &scratch,
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
    assert_eq!(
        (inventory.available_after(), inventory.files().len()),
        (10, 15)
    );
    assert!(!live.path().join(BACKUP_ANCHOR_FILE).exists());
    let plan_memory = SharedMemoryBudget::new(1024 * 1024);
    let plan = plan(&inventory, &plan_memory);
    drop(inventory);
    drop(captured);
    let output = destination.path().join("backup");
    let verify_memory = SharedMemoryBudget::new(
        minimum_source_tail_restore_memory_bytes(config())
            .unwrap()
            .max(minimum_source_retained_backup_memory_bytes_for_entries(config(), 3).unwrap()),
    );
    let io = BackupIo::shared(store.governor.clone(), IoContext::bulk());
    let manifest = cognivium_backup_local::publish_with_io(plan, &output, 16, 1, &io, |root| {
        assert!(
            scratch.usage().used > 0,
            "inventory owner must survive real publication validation"
        );
        assert!(!root.join("MANIFEST.json").exists());
        let root = root.join("replication");
        let resources = EncryptedSourceBackupResources::new(
            &root,
            &store.governor,
            &verify_memory,
            provider.clone(),
            [1; 16],
            [2; 16],
            KEY_ID,
            &[],
            &hook,
            config(),
        )?;
        let receipt = verify_source_tail_backup_with_resources(
            resources,
            Deadline::after(Duration::from_secs(30)),
        )?;
        assert_eq!((receipt.available_after(), receipt.files().len()), (10, 15));
        Ok(())
    })
    .unwrap();
    assert_eq!(manifest.files.len(), 15);
    assert_eq!(scratch.usage().used, 0);
    assert_eq!(plan_memory.usage().used, 0);
    assert_eq!(
        control
            .reclaim_acknowledged_prefix(Deadline::after(Duration::from_secs(30)))
            .unwrap()
            .catalogs(),
        3
    );
    let root = output.join("replication");
    let resources = || {
        EncryptedSourceBackupResources::new(
            &root,
            &store.governor,
            &verify_memory,
            provider.clone(),
            [1; 16],
            [2; 16],
            KEY_ID,
            &[],
            &hook,
            config(),
        )
        .unwrap()
    };
    let receipt = verify_source_tail_backup_with_resources(
        resources(),
        Deadline::after(Duration::from_secs(30)),
    )
    .unwrap();
    assert!(
        restore_source_tail_backup_with_resources(
            resources(),
            &receipt,
            Deadline::after(Duration::from_secs(30))
        )
        .unwrap()
        .rewritten()
    );
    let restored_store = EncryptedPackageStore::open(
        &root,
        store.governor.clone(),
        config(),
        provider,
        [1; 16],
        [2; 16],
        KEY_ID.into(),
        SharedMemoryBudget::new(256 * 1024 * 1024),
        Deadline::after(Duration::from_secs(30)),
    )
    .unwrap();
    let restored = EncryptedSourceControl::open(
        restored_store,
        vec![KEY_ID.into()],
        hook,
        Deadline::after(Duration::from_secs(30)),
    )
    .unwrap();
    assert_eq!(*restored.state().unwrap(), expected);
    assert_eq!(verify_memory.usage().used, 0);
}

#[test]
fn original_control_inode_growth_is_reported_and_rejected_by_actual_publisher() {
    let live = crate::test_root::FailureRoot::new(tempfile::tempdir().unwrap());
    let output_root = crate::test_root::FailureRoot::new(tempfile::tempdir().unwrap());
    let memory = SharedMemoryBudget::new(256 * 1024 * 1024);
    let scratch = SharedMemoryBudget::new(256 * 1024 * 1024);
    let (store, control) = setup(live.path(), Arc::new(Provider::default()), memory);
    let mut original = fs::OpenOptions::new()
        .append(true)
        .open(live.path().join(SOURCE_FILE))
        .unwrap();
    let captured = control
        .capture_catalog_snapshot(
            crate::EncryptedSourceBackupMode::TailOnly,
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
    let inventory = captured
        .prepare_backup_with_resources(
            &store.governor,
            &scratch,
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
    let input = inventory.input(SOURCE_FILE).unwrap();
    let before = input.physical_bytes().unwrap();
    assert_eq!(
        cognivium_common::positioned_io::PositionedRead::physical_len(input.as_ref()).unwrap(),
        before
    );
    original.write_all(b"x").unwrap();
    assert_eq!(input.physical_bytes().unwrap(), before + 1);
    assert_eq!(
        cognivium_common::positioned_io::PositionedRead::physical_len(input.as_ref()).unwrap(),
        before + 1
    );
    let plan_memory = SharedMemoryBudget::new(1024 * 1024);
    let p = plan(&inventory, &plan_memory);
    let output = output_root.path().join("backup");
    let io = BackupIo::shared(store.governor.clone(), IoContext::bulk());
    assert!(
        cognivium_backup_local::publish_with_io(p, &output, 12, 1, &io, |_| panic!(
            "changed original EOF must fail before semantic validation"
        ))
        .is_err()
    );
    assert!(!output.join("MANIFEST.json").exists());
    drop(input);
    drop(inventory);
    assert_eq!(scratch.usage().used, 0);
    assert_eq!(plan_memory.usage().used, 0);
}

#[test]
fn seed_and_tail_inventories_publish_and_restore_after_disjoint_prefix_reclamation() {
    for seed_only in [true, false] {
        let live = crate::test_root::FailureRoot::new(tempfile::tempdir().unwrap());
        let destination = crate::test_root::FailureRoot::new(tempfile::tempdir().unwrap());
        let provider = Arc::new(Provider::default());
        let source_memory = SharedMemoryBudget::new(256 * 1024 * 1024);
        let scratch = SharedMemoryBudget::new(256 * 1024 * 1024);
        let hook = Digest::blake3(if seed_only {
            b"owned-backup-inventory"
        } else {
            b"owned-tail-publish"
        });
        let (store, control) = if seed_only {
            setup_seed(live.path(), provider.clone(), source_memory)
        } else {
            let (store, control, _) =
                super::super::retention_tests::setup_three_package_reclamation(
                    live.path(),
                    provider.clone(),
                    source_memory,
                    hook.clone(),
                    config(),
                );
            (store, control)
        };
        let captured = control
            .capture_catalog_snapshot(
                crate::EncryptedSourceBackupMode::TailOnly,
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap();
        if !seed_only {
            assert_eq!(
                control
                    .reclaim_acknowledged_prefix(Deadline::after(Duration::from_secs(30)))
                    .unwrap()
                    .catalogs(),
                2
            );
        }
        let inventory = captured
            .prepare_backup_with_resources(
                &store.governor,
                &scratch,
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap();
        let expected_after = if seed_only { 10 } else { 14 };
        let expected_files = if seed_only { 2 } else { 7 };
        assert_eq!(
            (inventory.available_after(), inventory.files().len()),
            (expected_after, expected_files)
        );
        let plan_memory = SharedMemoryBudget::new(1024 * 1024);
        let p = plan(&inventory, &plan_memory);
        let head = captured.state().exported_head;
        drop(captured);
        drop(inventory);
        let output = destination.path().join("backup");
        let verify_memory =
            SharedMemoryBudget::new(minimum_source_tail_restore_memory_bytes(config()).unwrap());
        let io = BackupIo::shared(store.governor.clone(), IoContext::bulk());
        cognivium_backup_local::publish_with_io(p, &output, head, 1, &io, |target| {
            let root = target.join("replication");
            let resources = EncryptedSourceBackupResources::new(
                &root,
                &store.governor,
                &verify_memory,
                provider.clone(),
                [1; 16],
                [2; 16],
                KEY_ID,
                &[],
                &hook,
                config(),
            )?;
            let receipt = verify_source_tail_backup_with_resources(
                resources,
                Deadline::after(Duration::from_secs(30)),
            )?;
            assert_eq!(receipt.available_after(), expected_after);
            assert_eq!(receipt.mode(), crate::EncryptedSourceBackupMode::TailOnly);
            Ok(())
        })
        .unwrap();
        let root = output.join("replication");
        let resources = || {
            EncryptedSourceBackupResources::new(
                &root,
                &store.governor,
                &verify_memory,
                provider.clone(),
                [1; 16],
                [2; 16],
                KEY_ID,
                &[],
                &hook,
                config(),
            )
            .unwrap()
        };
        let receipt = verify_source_tail_backup_with_resources(
            resources(),
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
        let restored = restore_source_tail_backup_with_resources(
            resources(),
            &receipt,
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
        assert_eq!(restored.rewritten(), !seed_only);
        assert_eq!(
            verify_restored_source_tail_backup_with_resources(
                resources(),
                &receipt,
                Deadline::after(Duration::from_secs(30))
            )
            .unwrap()
            .available_after(),
            expected_after
        );
        assert_eq!(scratch.usage().used, 0);
        assert_eq!(plan_memory.usage().used, 0);
        assert!(!live.path().join(BACKUP_ANCHOR_FILE).exists());
    }
}
