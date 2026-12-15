use super::*;

#[test]
fn repeated_factories_share_state_operation_and_release_live_metadata() {
    with_root(|root| {
        let provider = Arc::new(RotatingProvider::default());
        let memory = SharedMemoryBudget::new(256 * 1024 * 1024);
        let (store, first) = configured(root, provider.clone(), memory.clone());
        let baseline = memory.usage().used;
        let second = reopen(&store).unwrap();
        assert!(Arc::ptr_eq(&first.runtime, &second.runtime));
        assert_eq!(provider.decrypts.load(Ordering::Relaxed), 2);
        assert_eq!(memory.usage().used, baseline);
        let clone = store.clone();
        assert_eq!(memory.usage().used, baseline);
        let snapshot = capture(&first);
        transition(&second);
        assert_eq!(first.state().unwrap().term, snapshot.state().term + 1);
        snapshot.require_owner(&second).unwrap();
        let operation = first.runtime.operation.lock().unwrap();
        assert_eq!(reopen(&clone).unwrap_err().code, "REPLICATION_SOURCE_BUSY");
        drop(operation);
        drop(snapshot);
        drop(first);
        drop(second);
        assert_eq!(memory.usage().used, crate::store::root_owner_memory_bytes());
        drop(store);
        assert_eq!(memory.usage().used, crate::store::root_owner_memory_bytes());
        drop(clone);
        assert_eq!(memory.usage().used, 0);
    });
}

#[test]
fn expired_weak_coordinator_rebuilds_without_cycles_or_extra_root_charge() {
    with_root(|root| {
        let provider = Arc::new(RotatingProvider::default());
        let memory = SharedMemoryBudget::new(256 * 1024 * 1024);
        let (store, first) = configured(root, provider.clone(), memory.clone());
        let before = memory.usage().used;
        let weak = Arc::downgrade(&first.runtime);
        drop(first);
        assert!(weak.upgrade().is_none());
        assert_eq!(memory.usage().used, crate::store::root_owner_memory_bytes());
        let second = reopen(&store).unwrap();
        assert_eq!(memory.usage().used, before);
        assert_eq!(provider.decrypts.load(Ordering::Relaxed), 2);
        assert!(weak.upgrade().is_none());
        drop(weak);
        drop(second);
        assert_eq!(memory.usage().used, crate::store::root_owner_memory_bytes());
        drop(store);
        assert_eq!(memory.usage().used, 0);
    });
}

#[test]
fn mismatched_shared_capabilities_are_rejected_before_kms_or_namespace_changes() {
    with_root(|root| {
        let provider = Arc::new(RotatingProvider::default());
        let memory = SharedMemoryBudget::new(256 * 1024 * 1024);
        let (store, control) = configured(root, provider.clone(), memory.clone());
        let before = memory.usage().used;
        let original = fs::read(root.join(SOURCE_FILE)).unwrap();
        for case in 0..10 {
            let mut candidate = store.clone();
            let mut keys = vec![KEY_ID.into()];
            let mut hook = Digest::blake3(b"snapshot-owner");
            match case {
                0 => candidate.database_id = [3; 16],
                1 => candidate.security_domain = [3; 16],
                2 => candidate.config.max_path_bytes += 1,
                3 => candidate.memory = SharedMemoryBudget::new(256 * 1024 * 1024),
                4 => candidate.provider = Arc::new(RotatingProvider::default()),
                5 => candidate.governor = governor(),
                6 => {
                    candidate.context = cognivium_resource_governor::IoContext::interactive(
                        cognivium_resource_governor::WorkloadId(123),
                    )
                }
                7 => keys.push(NEXT_KEY_ID.into()),
                8 => hook.algorithm = "another-algorithm".into(),
                9 => hook = Digest::blake3(b"another-hook"),
                _ => unreachable!(),
            }
            let error = EncryptedSourceControl::open(
                candidate,
                keys,
                hook,
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap_err();
            assert_eq!(error.code, "REPLICATION_ENCRYPTED_CORRUPT", "case={case}");
            assert_eq!(provider.decrypts.load(Ordering::Relaxed), 0, "case={case}");
            assert_eq!(memory.usage().used, before, "case={case}");
            assert_eq!(fs::read(root.join(SOURCE_FILE)).unwrap(), original);
            control.key_dependency_capture().unwrap();
        }
        assert!(Arc::ptr_eq(
            &control.runtime,
            &reopen(&store).unwrap().runtime
        ));
    });
}

#[test]
fn warm_open_reauthenticates_source_catalog_and_lagging_retention_without_repair() {
    for role in 0..3 {
        with_root(|root| {
            let provider = Arc::new(RotatingProvider::default());
            let memory = SharedMemoryBudget::new(256 * 1024 * 1024);
            let (store, control) = configured(root, provider, memory);
            let (_, publication, _) = export_package(&store, &control.state().unwrap(), 11, 12);
            control
                .record_published(&publication, Deadline::after(Duration::from_secs(30)))
                .unwrap();
            let retention_before = fs::read(root.join(retention::RETENTION_FILE)).unwrap();
            let joined = reopen(&store).unwrap();
            assert!(Arc::ptr_eq(&control.runtime, &joined.runtime));
            assert_eq!(
                fs::read(root.join(retention::RETENTION_FILE)).unwrap(),
                retention_before
            );
            drop(joined);
            let catalog = fs::read_dir(root.join(CATALOG_DIRECTORY))
                .unwrap()
                .map(|e| e.unwrap().path())
                .find(|p| p.is_file())
                .unwrap();
            let path = match role {
                0 => root.join(SOURCE_FILE),
                1 => root.join(retention::RETENTION_FILE),
                2 => catalog,
                _ => unreachable!(),
            };
            let original = fs::read(&path).unwrap();
            let mut damaged = original.clone();
            damaged.push(1);
            fs::write(&path, &damaged).unwrap();
            assert!(reopen(&store).is_err(), "tampered member accepted");
            fs::write(&path, &original).unwrap();
            assert!(Arc::ptr_eq(
                &control.runtime,
                &reopen(&store).unwrap().runtime
            ));
            assert_eq!(control.state().unwrap().exported_head, 12);
            fs::remove_file(&path).unwrap();
            assert!(reopen(&store).is_err(), "missing member accepted");
            fs::write(&path, &original).unwrap();
            fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
            if role == 1 {
                // Missing selected retention is an authenticated option change:
                // restoring a file must never silently clear the live fence.
                assert_eq!(control.state().unwrap_err().code, "RECOVERY_REQUIRED");
                assert_eq!(reopen(&store).unwrap_err().code, "RECOVERY_REQUIRED");
            } else {
                assert!(Arc::ptr_eq(
                    &control.runtime,
                    &reopen(&store).unwrap().runtime
                ));
            }
        });
    }
}

#[test]
fn authenticated_rollback_fences_existing_writer_instead_of_replacing_its_owner() {
    with_root(|root| {
        let (store, control) = configured(
            root,
            Arc::new(RotatingProvider::default()),
            SharedMemoryBudget::new(256 * 1024 * 1024),
        );
        let source = fs::read(root.join(SOURCE_FILE)).unwrap();
        let retention = fs::read(root.join(retention::RETENTION_FILE)).unwrap();
        transition(&control);
        fs::write(root.join(SOURCE_FILE), source).unwrap();
        fs::write(root.join(retention::RETENTION_FILE), retention).unwrap();
        assert_eq!(
            reopen(&store).unwrap_err().code,
            "REPLICATION_ENCRYPTED_CORRUPT"
        );
        assert_eq!(control.state().unwrap_err().code, "RECOVERY_REQUIRED");
        assert_eq!(reopen(&store).unwrap_err().code, "RECOVERY_REQUIRED");
    });
}

#[test]
fn root_fixed_memory_is_admitted_before_any_store_io_and_refunded_on_failure() {
    with_root(|root| {
        let provider = Arc::new(RotatingProvider::default());
        let memory = SharedMemoryBudget::new(crate::store::root_owner_memory_bytes() - 1);
        let result = EncryptedPackageStore::open(
            root,
            governor(),
            config(),
            provider.clone(),
            [1; 16],
            [2; 16],
            KEY_ID.into(),
            memory.clone(),
            Deadline::after(Duration::from_secs(30)),
        );
        assert_eq!(result.unwrap_err().code, "MEMORY_BUDGET_EXCEEDED");
        assert_eq!(memory.usage().used, 0);
        assert_eq!(provider.generates.load(Ordering::Relaxed), 0);
        assert_eq!(fs::read_dir(root).unwrap().count(), 0);
    });
}
