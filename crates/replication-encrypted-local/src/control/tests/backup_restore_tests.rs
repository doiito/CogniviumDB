use super::*;
use cognivium_replication_api::{ReplicaId, ReplicationAcknowledgement};

#[test]
fn retained_inventory_binds_every_catalog_and_package_without_reroot() {
    let live = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let provider = Arc::new(Provider::default());
    let control_memory = SharedMemoryBudget::new(256 * 1024 * 1024);
    let (store, base_governor) =
        open_store_with_base(live.path(), provider.clone(), control_memory.clone());
    let hook = Digest::blake3(b"hook-trust-snapshot");
    let control = EncryptedSourceControl::initialize(
        store.clone(),
        vec![KEY_ID.into()],
        hook.clone(),
        seed(),
        Deadline::after(Duration::from_secs(30)),
    )
    .unwrap();
    for (first, last) in [(11, 12), (13, 14)] {
        let state = control.state().unwrap();
        let (_, publication, _) = export_package(&store, &state, first, last);
        drop(state);
        control
            .record_published(&publication, Deadline::after(Duration::from_secs(30)))
            .unwrap();
    }
    let expected_state = (*control.state().unwrap()).clone();
    let exact_required =
        minimum_source_retained_backup_memory_bytes_for_entries(config(), 2).unwrap();
    let one_short = SharedMemoryBudget::new(exact_required - 1);
    let generates = provider.generates.load(Ordering::Relaxed);
    assert!(
        control
            .backup_retained_view_with_resources(
                &observed_governor(&base_governor),
                &one_short,
                Deadline::after(Duration::from_secs(30)),
            )
            .is_err()
    );
    assert_eq!(provider.generates.load(Ordering::Relaxed), generates);
    assert!(!live.path().join(BACKUP_ANCHOR_FILE).exists());
    assert_eq!(one_short.usage().used, 0);
    let backup_memory = SharedMemoryBudget::new(exact_required);
    let view = control
        .backup_retained_view_with_resources(
            &observed_governor(&base_governor),
            &backup_memory,
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
    assert_eq!(
        view.mode(),
        crate::EncryptedSourceBackupMode::RetainedInventory
    );
    assert_eq!((view.available_after(), view.files().len()), (10, 10));
    let original = copy_backup_view(&view, backup.path());
    drop(view);
    assert_eq!(backup_memory.usage().used, 0);

    let restore_memory =
        SharedMemoryBudget::new(minimum_source_tail_restore_memory_bytes(config()).unwrap());
    let operation = observed_governor(&base_governor);
    let resources = EncryptedSourceBackupResources::new(
        backup.path(),
        &operation,
        &restore_memory,
        provider.clone(),
        [1; 16],
        [2; 16],
        KEY_ID,
        &[],
        &hook,
        config(),
    )
    .unwrap();
    let receipt = verify_source_tail_backup_with_resources(
        resources,
        Deadline::after(Duration::from_secs(30)),
    )
    .unwrap();
    assert_eq!(
        receipt.mode(),
        crate::EncryptedSourceBackupMode::RetainedInventory
    );
    assert_eq!((receipt.available_after(), receipt.files().len()), (10, 10));
    let resources = EncryptedSourceBackupResources::new(
        backup.path(),
        &operation,
        &restore_memory,
        provider.clone(),
        [1; 16],
        [2; 16],
        KEY_ID,
        &[],
        &hook,
        config(),
    )
    .unwrap();
    let imported = restore_source_tail_backup_with_resources(
        resources,
        &receipt,
        Deadline::after(Duration::from_secs(30)),
    )
    .unwrap();
    assert!(!imported.rewritten());
    assert_eq!(backup_tree_bytes(backup.path()), original);
    assert_eq!(restore_memory.usage().used, 0);

    for (relative, bytes) in &original {
        for mutation in ["replace", "missing"] {
            let mutated = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
            materialize_backup_tree(mutated.path(), &original);
            let target = mutated.path().join(relative);
            if mutation == "replace" {
                let mut corrupted = bytes.clone();
                let middle = corrupted.len() / 2;
                corrupted[middle] ^= 0x80;
                fs::write(target, corrupted).unwrap();
            } else {
                fs::remove_file(target).unwrap();
            }
            let resources = EncryptedSourceBackupResources::new(
                mutated.path(),
                &operation,
                &restore_memory,
                provider.clone(),
                [1; 16],
                [2; 16],
                KEY_ID,
                &[],
                &hook,
                config(),
            )
            .unwrap();
            assert!(
                verify_source_tail_backup_with_resources(
                    resources,
                    Deadline::after(Duration::from_secs(30)),
                )
                .is_err(),
                "member={relative} mutation={mutation}"
            );
            assert_eq!(restore_memory.usage().used, 0);
        }
    }
    assert_eq!(*control.state().unwrap(), expected_state);
    drop(control);
    drop(store);
    assert_eq!(control_memory.usage().used, 0);
}

#[test]
fn published_tail_backup_verifier_rejects_every_member_mutation_and_wrong_context() {
    let live = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let template = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let provider = Arc::new(Provider::default());
    let control_memory = SharedMemoryBudget::new(128 * 1024 * 1024);
    let (store, base_governor) =
        open_store_with_base(live.path(), provider.clone(), control_memory.clone());
    let hook = Digest::blake3(b"hook-trust-snapshot");
    let control = EncryptedSourceControl::initialize(
        store.clone(),
        vec![KEY_ID.into()],
        hook.clone(),
        seed(),
        Deadline::after(Duration::from_secs(30)),
    )
    .unwrap();
    let state = control.state().unwrap();
    let (_, publication, _) = export_package(&store, &state, 11, 12);
    drop(state);
    control
        .record_published(&publication, Deadline::after(Duration::from_secs(30)))
        .unwrap();
    let backup_memory =
        SharedMemoryBudget::new(minimum_source_tail_backup_memory_bytes(config()).unwrap());
    let view = control
        .backup_tail_view_with_resources(
            &observed_governor(&base_governor),
            &backup_memory,
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
    let original = copy_backup_view(&view, template.path());
    assert_eq!(original.len(), 6);
    drop(view);
    drop(control);
    drop(store);
    assert_eq!(backup_memory.usage().used, 0);
    assert_eq!(control_memory.usage().used, 0);

    let restore_memory =
        SharedMemoryBudget::new(minimum_source_tail_restore_memory_bytes(config()).unwrap());
    for (relative, original_bytes) in &original {
        for mutation in ["replace", "truncate", "append", "missing"] {
            let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
            materialize_backup_tree(root.path(), &original);
            let target = root.path().join(relative);
            match mutation {
                "replace" => {
                    let mut bytes = original_bytes.clone();
                    let middle = bytes.len() / 2;
                    bytes[middle] ^= 0x80;
                    fs::write(&target, bytes).unwrap();
                }
                "truncate" => {
                    let mut bytes = original_bytes.clone();
                    bytes.pop().unwrap();
                    fs::write(&target, bytes).unwrap();
                }
                "append" => {
                    let mut bytes = original_bytes.clone();
                    bytes.push(0xa5);
                    fs::write(&target, bytes).unwrap();
                }
                "missing" => fs::remove_file(&target).unwrap(),
                _ => unreachable!(),
            }
            let before = backup_tree_bytes(root.path());
            let operation = observed_governor(&base_governor);
            let resources = EncryptedSourceBackupResources::new(
                root.path(),
                &operation,
                &restore_memory,
                provider.clone(),
                [1; 16],
                [2; 16],
                KEY_ID,
                &[],
                &hook,
                config(),
            )
            .unwrap();
            assert!(
                verify_source_tail_backup_with_resources(
                    resources,
                    Deadline::after(Duration::from_secs(30)),
                )
                .is_err(),
                "member={relative} mutation={mutation}"
            );
            assert_eq!(
                backup_tree_bytes(root.path()),
                before,
                "member={relative} mutation={mutation}"
            );
            assert_eq!(restore_memory.usage().used, 0);
        }
    }

    for context_mutation in 0..4 {
        let database_id = if context_mutation == 0 {
            [9; 16]
        } else {
            [1; 16]
        };
        let security_domain = if context_mutation == 1 {
            [9; 16]
        } else {
            [2; 16]
        };
        let expected_hook = if context_mutation == 2 {
            Digest::blake3(b"wrong-hook-trust-snapshot")
        } else {
            hook.clone()
        };
        let historical = if context_mutation == 3 {
            vec!["arn:aws:kms:local:key/unexpected-historical".to_owned()]
        } else {
            Vec::new()
        };
        let operation = observed_governor(&base_governor);
        let resources = EncryptedSourceBackupResources::new(
            template.path(),
            &operation,
            &restore_memory,
            provider.clone(),
            database_id,
            security_domain,
            KEY_ID,
            &historical,
            &expected_hook,
            config(),
        )
        .unwrap();
        assert!(
            verify_source_tail_backup_with_resources(
                resources,
                Deadline::after(Duration::from_secs(30)),
            )
            .is_err(),
            "context mutation {context_mutation}"
        );
        assert_eq!(backup_tree_bytes(template.path()), original);
        assert_eq!(restore_memory.usage().used, 0);
    }
}

#[test]
fn seed_backup_verify_is_readonly_and_restore_memory_preflight_is_exact() {
    let live = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let provider = Arc::new(Provider::default());
    let control_memory = SharedMemoryBudget::new(128 * 1024 * 1024);
    let (store, base_governor) =
        open_store_with_base(live.path(), provider.clone(), control_memory.clone());
    let hook = Digest::blake3(b"hook-trust-snapshot");
    let control = EncryptedSourceControl::initialize(
        store.clone(),
        vec![KEY_ID.into()],
        hook.clone(),
        seed(),
        Deadline::after(Duration::from_secs(30)),
    )
    .unwrap();
    let backup_memory =
        SharedMemoryBudget::new(minimum_source_tail_backup_memory_bytes(config()).unwrap());
    let view = control
        .backup_tail_view_with_resources(
            &observed_governor(&base_governor),
            &backup_memory,
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
    let original = copy_backup_view(&view, backup.path());
    drop(view);
    let retained = control
        .backup_retained_view_with_resources(
            &observed_governor(&base_governor),
            &backup_memory,
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
    assert_eq!(
        retained.mode(),
        crate::EncryptedSourceBackupMode::RetainedInventory
    );
    assert_eq!(retained.files().len(), 2);
    assert_backup_view_files(&retained);
    drop(retained);
    drop(control);
    drop(store);

    let required = minimum_source_tail_restore_memory_bytes(config()).unwrap();
    let one_short = SharedMemoryBudget::new(required - 1);
    let operation = observed_governor(&base_governor);
    let crypto: Arc<dyn KeyProvider> = provider.clone();
    let decrypts = provider.decrypts.load(Ordering::Relaxed);
    let resources = EncryptedSourceBackupResources::new(
        backup.path(),
        &operation,
        &one_short,
        crypto.clone(),
        [1; 16],
        [2; 16],
        KEY_ID,
        &[],
        &hook,
        config(),
    )
    .unwrap();
    assert!(
        verify_source_tail_backup_with_resources(
            resources,
            Deadline::after(Duration::from_secs(30)),
        )
        .is_err()
    );
    assert_eq!(provider.decrypts.load(Ordering::Relaxed), decrypts);
    assert_eq!(backup_tree_bytes(backup.path()), original);
    assert_eq!(one_short.usage().used, 0);

    let exact = SharedMemoryBudget::new(required);
    let resources = EncryptedSourceBackupResources::new(
        backup.path(),
        &operation,
        &exact,
        crypto.clone(),
        [1; 16],
        [2; 16],
        KEY_ID,
        &[],
        &hook,
        config(),
    )
    .unwrap();
    let receipt = verify_source_tail_backup_with_resources(
        resources,
        Deadline::after(Duration::from_secs(30)),
    )
    .unwrap();
    assert_eq!((receipt.available_after(), receipt.files().len()), (10, 2));
    assert_eq!(backup_tree_bytes(backup.path()), original);
    let resources = EncryptedSourceBackupResources::new(
        backup.path(),
        &operation,
        &exact,
        crypto,
        [1; 16],
        [2; 16],
        KEY_ID,
        &[],
        &hook,
        config(),
    )
    .unwrap();
    assert!(
        !restore_source_tail_backup_with_resources(
            resources,
            &receipt,
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap()
        .rewritten()
    );
    assert_eq!(backup_tree_bytes(backup.path()), original);
    assert_eq!(exact.usage().used, 0);

    fs::write(backup.path().join("EXTRA"), b"unexpected").unwrap();
    fs::set_permissions(
        backup.path().join("EXTRA"),
        fs::Permissions::from_mode(0o600),
    )
    .unwrap();
    let resources = EncryptedSourceBackupResources::new(
        backup.path(),
        &operation,
        &exact,
        Arc::new(Provider::default()),
        [1; 16],
        [2; 16],
        KEY_ID,
        &[],
        &hook,
        config(),
    )
    .unwrap();
    assert!(
        verify_source_tail_backup_with_resources(
            resources,
            Deadline::after(Duration::from_secs(30)),
        )
        .is_err()
    );
    assert_eq!(exact.usage().used, 0);
    drop(control_memory);
}

pub(super) fn run_restore_source_process_fault_child() {
    let Some(root) = std::env::var_os(RESTORE_PROCESS_CHILD_ROOT_ENV) else {
        return;
    };
    let root = Path::new(&root);
    let provider = Arc::new(Provider::default());
    let memory =
        SharedMemoryBudget::new(minimum_source_tail_restore_memory_bytes(config()).unwrap());
    let base = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
    let operation = observed_governor(&base);
    let hook = Digest::blake3(b"hook-trust-snapshot");
    let resources = EncryptedSourceBackupResources::new(
        root,
        &operation,
        &memory,
        provider.clone(),
        [1; 16],
        [2; 16],
        KEY_ID,
        &[],
        &hook,
        config(),
    )
    .unwrap();
    let receipt = verify_source_tail_backup_with_resources(
        resources,
        Deadline::after(Duration::from_secs(30)),
    )
    .unwrap();
    let resources = EncryptedSourceBackupResources::new(
        root,
        &operation,
        &memory,
        provider,
        [1; 16],
        [2; 16],
        KEY_ID,
        &[],
        &hook,
        config(),
    )
    .unwrap();
    let result = restore_source_tail_backup_with_resources(
        resources,
        &receipt,
        Deadline::after(Duration::from_secs(30)),
    );
    if std::env::var(crate::fault::process_fault_action_env()).as_deref() == Ok("error") {
        let point = std::env::var(crate::fault::process_fault_env()).unwrap();
        let expected = if matches!(
            point.as_str(),
            "restore_source_replace"
                | "restore_source_root_sync"
                | "restore_retention_replace"
                | "restore_retention_root_sync"
        ) {
            "RECOVERY_REQUIRED"
        } else {
            "REPLICATION_ENCRYPTED_INJECTED"
        };
        assert_eq!(result.unwrap_err().code, expected);
        std::process::exit(85);
    }
    panic!("restored source fault did not interrupt the child process");
}

#[test]
fn real_process_restore_source_faults_retry_from_only_original_or_authenticated_restored() {
    const POINTS: &[(&str, bool, bool)] = &[
        ("restore_source_kms", false, false),
        ("restore_source_write", false, false),
        ("restore_source_file_sync", false, false),
        ("restore_source_replace", true, false),
        ("restore_source_root_sync", true, false),
        ("restore_retention_kms", true, false),
        ("restore_retention_write", true, false),
        ("restore_retention_file_sync", true, false),
        ("restore_retention_replace", true, true),
        ("restore_retention_root_sync", true, true),
    ];
    const ACTIONS: &[(&str, Option<i32>, Option<i32>)] = &[
        ("error", Some(85), None),
        ("panic", Some(101), None),
        ("term", None, Some(15)),
        ("kill", None, Some(9)),
    ];

    let live = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let template = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let provider = Arc::new(Provider::default());
    let control_memory = SharedMemoryBudget::new(128 * 1024 * 1024);
    let (store, base_governor) =
        open_store_with_base(live.path(), provider.clone(), control_memory.clone());
    let hook = Digest::blake3(b"hook-trust-snapshot");
    let control = EncryptedSourceControl::initialize(
        store.clone(),
        vec![KEY_ID.into()],
        hook.clone(),
        seed(),
        Deadline::after(Duration::from_secs(30)),
    )
    .unwrap();
    let state = control.state().unwrap();
    let (_, first, _) = export_package(&store, &state, 11, 12);
    drop(state);
    control
        .record_published(&first, Deadline::after(Duration::from_secs(30)))
        .unwrap();
    let state = control.state().unwrap();
    let (tail_batch, tail, _) = export_package(&store, &state, 13, 14);
    drop(state);
    control
        .record_published(&tail, Deadline::after(Duration::from_secs(30)))
        .unwrap();
    let replica = ReplicaId::parse("restore-retention-replica").unwrap();
    control
        .register_replica(replica.clone(), Deadline::after(Duration::from_secs(30)))
        .unwrap();
    let acknowledged = control.state().unwrap();
    control
        .acknowledge_replica(
            ReplicationAcknowledgement {
                replica_id: replica.clone(),
                lineage_id: acknowledged.seed.lineage_id.clone(),
                source_id: acknowledged.source_id.clone(),
                term: acknowledged.term,
                seed_digest: acknowledged.seed.canonical_digest(),
                installed_head: acknowledged.exported_head,
                last_package_digest: acknowledged.last_package_digest.clone(),
                receiver_revision: 1,
            },
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
    drop(acknowledged);
    let expected_state = control.state().unwrap().deref().clone();
    let backup_memory =
        SharedMemoryBudget::new(minimum_source_tail_backup_memory_bytes(config()).unwrap());
    let view = control
        .backup_tail_view_with_resources(
            &observed_governor(&base_governor),
            &backup_memory,
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
    let original_tree = copy_backup_view(&view, template.path());
    let original_source = original_tree.get(SOURCE_FILE).unwrap().clone();
    let original_retention = original_tree.get(RETENTION_FILE).unwrap().clone();
    drop(view);
    drop(control);
    drop(store);
    assert_eq!(backup_memory.usage().used, 0);
    assert_eq!(control_memory.usage().used, 0);

    let restore_memory =
        SharedMemoryBudget::new(minimum_source_tail_restore_memory_bytes(config()).unwrap());
    let operation = observed_governor(&base_governor);
    let resources = EncryptedSourceBackupResources::new(
        template.path(),
        &operation,
        &restore_memory,
        provider.clone(),
        [1; 16],
        [2; 16],
        KEY_ID,
        &[],
        &hook,
        config(),
    )
    .unwrap();
    let receipt = verify_source_tail_backup_with_resources(
        resources,
        Deadline::after(Duration::from_secs(30)),
    )
    .unwrap();
    assert_eq!(restore_memory.usage().used, 0);

    for (point, expects_source_restored, expects_retention_reset) in POINTS {
        for (action, expected_code, expected_signal) in ACTIONS {
            let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
            materialize_backup_tree(root.path(), &original_tree);
            let output = Command::new(std::env::current_exe().unwrap())
                .arg("--exact")
                .arg("control::tests::restore_source_process_fault_child")
                .arg("--nocapture")
                .arg("--test-threads=1")
                .env(RESTORE_PROCESS_CHILD_ROOT_ENV, root.path())
                .env(crate::fault::process_fault_env(), point)
                .env(crate::fault::process_fault_action_env(), action)
                .output()
                .unwrap();
            assert_eq!(
                output.status.code(),
                *expected_code,
                "point={point} action={action} stderr={}",
                String::from_utf8_lossy(&output.stderr)
            );
            assert_eq!(
                output.status.signal(),
                *expected_signal,
                "point={point} action={action} stderr={}",
                String::from_utf8_lossy(&output.stderr)
            );
            let current_source = fs::read(root.path().join(SOURCE_FILE)).unwrap();
            if *expects_source_restored {
                assert_ne!(
                    current_source, original_source,
                    "point={point} action={action}"
                );
            } else {
                assert_eq!(
                    current_source, original_source,
                    "point={point} action={action}"
                );
            }
            let current_retention = fs::read(root.path().join(RETENTION_FILE)).unwrap();
            if *expects_retention_reset {
                assert_ne!(
                    current_retention, original_retention,
                    "point={point} action={action}"
                );
            } else {
                assert_eq!(
                    current_retention, original_retention,
                    "point={point} action={action}"
                );
            }

            let operation = observed_governor(&base_governor);
            if *expects_source_restored && *expects_retention_reset {
                let resources = EncryptedSourceBackupResources::new(
                    root.path(),
                    &operation,
                    &restore_memory,
                    provider.clone(),
                    [1; 16],
                    [2; 16],
                    KEY_ID,
                    &[],
                    &hook,
                    config(),
                )
                .unwrap();
                verify_restored_source_tail_backup_with_resources(
                    resources,
                    &receipt,
                    Deadline::after(Duration::from_secs(30)),
                )
                .unwrap();
            }
            let resources = EncryptedSourceBackupResources::new(
                root.path(),
                &operation,
                &restore_memory,
                provider.clone(),
                [1; 16],
                [2; 16],
                KEY_ID,
                &[],
                &hook,
                config(),
            )
            .unwrap();
            let retried = restore_source_tail_backup_with_resources(
                resources,
                &receipt,
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap_or_else(|error| panic!("point={point} action={action} retry failed: {error}"));
            assert_eq!(
                retried.rewritten(),
                !(*expects_source_restored && *expects_retention_reset),
                "point={point} action={action}"
            );
            assert!(!root.path().join(NEXT_FILE).exists());
            assert!(!root.path().join(RETENTION_NEXT_FILE).exists());
            let resources = EncryptedSourceBackupResources::new(
                root.path(),
                &operation,
                &restore_memory,
                provider.clone(),
                [1; 16],
                [2; 16],
                KEY_ID,
                &[],
                &hook,
                config(),
            )
            .unwrap();
            verify_restored_source_tail_backup_with_resources(
                resources,
                &receipt,
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap();
            assert_eq!(restore_memory.usage().used, 0);

            let reopened_memory = SharedMemoryBudget::new(128 * 1024 * 1024);
            let reopened_store = open_store(root.path(), provider.clone(), reopened_memory.clone());
            let reopened = EncryptedSourceControl::open(
                reopened_store.clone(),
                vec![KEY_ID.into()],
                hook.clone(),
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap();
            assert_eq!(*reopened.state().unwrap(), expected_state);
            assert_eq!(reopened.runtime.lock().unwrap().catalog.entries, 1);
            assert_eq!(
                reopened.retention_state().unwrap().replicas.get(&replica),
                Some(&None),
                "point={point} action={action}"
            );
            let source = reopened
                .package_source(Deadline::after(Duration::from_secs(30)))
                .unwrap();
            assert_eq!(
                source.next_batch(10).unwrap_err().code,
                "REPLICA_RESEED_REQUIRED"
            );
            assert_eq!(source.next_batch(12).unwrap(), Some(tail_batch.clone()));
            drop(source);
            drop(reopened);
            drop(reopened_store);
            assert_eq!(
                reopened_memory.usage().used,
                0,
                "point={point} action={action}"
            );
        }
    }
}
