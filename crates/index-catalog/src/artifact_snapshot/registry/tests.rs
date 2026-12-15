use super::*;

fn setup() -> (
    IndexCatalog,
    SharedMemoryBudget,
    IndexArtifactSnapshot,
    Arc<Registry>,
) {
    let catalog = IndexCatalog::default();
    catalog
        .publish_ready(crate::artifact_snapshot_tests::bound(1, 10))
        .unwrap();
    let memory = SharedMemoryBudget::new(64 * 1024);
    let snapshot = catalog
        .capture_artifact_snapshot(&memory, Deadline::unbounded())
        .unwrap();
    let registry = catalog.read().unwrap().artifact_snapshots.clone().unwrap();
    (catalog, memory, snapshot, registry)
}

#[test]
fn registration_overflow_fences_old_pins_and_refunds_only_at_root_end() {
    for field in 0..3 {
        let (catalog, memory, snapshot, registry) = setup();
        {
            let mut state = registry.leases.lock().unwrap();
            match field {
                0 => state.epoch = u64::MAX,
                1 => state.owners = usize::MAX,
                _ => state.bindings = usize::MAX,
            }
        }
        assert_eq!(
            catalog
                .capture_artifact_snapshot(&memory, Deadline::unbounded())
                .unwrap_err()
                .code,
            "INDEX_ARTIFACT_SNAPSHOT_CORRUPT"
        );
        assert_eq!(
            snapshot.require_owner(&catalog).unwrap_err().code,
            "INDEX_ARTIFACT_SNAPSHOT_CORRUPT"
        );
        assert_eq!(
            registry
                .require_unpinned(&IndexId::parse("other").unwrap(), &[Generation(1)])
                .unwrap_err()
                .code,
            "INDEX_ARTIFACT_SNAPSHOT_CORRUPT"
        );
        drop(snapshot);
        assert!(memory.usage().used > 0);
        drop((catalog, registry));
        assert_eq!(memory.usage().used, 0);
    }
}

#[test]
fn last_drop_epoch_overflow_and_counter_underflow_fail_closed() {
    for field in 0..3 {
        let (catalog, memory, snapshot, registry) = setup();
        {
            let mut state = registry.leases.lock().unwrap();
            match field {
                0 => state.epoch = u64::MAX,
                1 => state.owners = 0,
                _ => state.bindings = 0,
            }
        }
        drop(snapshot);
        assert_eq!(
            registry.audit().unwrap_err().code,
            "INDEX_ARTIFACT_SNAPSHOT_CORRUPT"
        );
        assert!(registry.leases.lock().unwrap().slots[0].is_some());
        drop((catalog, registry));
        assert_eq!(memory.usage().used, 0);
    }
}

#[test]
fn stale_release_token_cannot_remove_reused_slot_and_fences_registry() {
    let (catalog, memory, first, registry) = setup();
    let first_token = registry.leases.lock().unwrap().slots[0]
        .as_ref()
        .unwrap()
        .token;
    let second = catalog
        .capture_artifact_snapshot(&memory, Deadline::unbounded())
        .unwrap();
    drop(first);
    let third = catalog
        .capture_artifact_snapshot(&memory, Deadline::unbounded())
        .unwrap();
    assert_ne!(
        registry.leases.lock().unwrap().slots[0]
            .as_ref()
            .unwrap()
            .token,
        first_token
    );
    registry.release(0, first_token);
    assert_eq!(
        third.require_owner(&catalog).unwrap_err().code,
        "INDEX_ARTIFACT_SNAPSHOT_CORRUPT"
    );
    assert!(registry.leases.lock().unwrap().slots[0].is_some());
    drop((second, third, registry, catalog));
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn registry_busy_and_poison_reject_new_captures_and_preserve_old_bindings() {
    let (catalog, memory, snapshot, registry) = setup();
    let used = memory.usage().used;
    let guard = registry.leases.lock().unwrap();
    assert!(
        catalog
            .capture_artifact_snapshot(&memory, Deadline::unbounded())
            .unwrap_err()
            .retryable
    );
    assert!(snapshot.require_owner(&catalog).unwrap_err().retryable);
    drop(guard);
    assert_eq!(memory.usage().used, used);
    let worker = {
        let registry = registry.clone();
        std::thread::spawn(move || {
            let _guard = registry.leases.lock().unwrap();
            panic!("poison short metadata lock");
        })
    };
    assert!(worker.join().is_err());
    assert_eq!(
        snapshot.require_owner(&catalog).unwrap_err().code,
        "INDEX_ARTIFACT_SNAPSHOT_CORRUPT"
    );
    assert_eq!(
        catalog
            .capture_artifact_snapshot(&memory, Deadline::unbounded())
            .unwrap_err()
            .code,
        "INDEX_ARTIFACT_SNAPSHOT_CORRUPT"
    );
    drop(snapshot);
    assert_eq!(memory.usage().used, used);
    drop((catalog, registry));
    assert_eq!(memory.usage().used, 0);
}
