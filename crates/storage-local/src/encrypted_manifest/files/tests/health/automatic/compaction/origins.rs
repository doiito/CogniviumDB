//! A detached admission owns its fee and cannot cross even a shared account.
use super::*;

pub(super) fn open_shared(
    path: &Path,
    config: &LocalStorageConfig,
    resources: StorageResources,
    provider: Arc<PausedProvider>,
) -> Arc<LocalStorage> {
    write_root(path);
    let storage = LocalStorage::initialize_empty_encrypted_writable_with_resources(
        path,
        config.clone(),
        resources,
        provider,
        trusted_root(),
    )
    .unwrap();
    storage
        .finish_encrypted_writable_replay_verified(CommitSeq(0))
        .unwrap();
    let storage = Arc::new(storage);
    for value in 1..=4 {
        publish(&storage, value);
        assert!(storage.flush_delta().unwrap());
    }
    storage
}

#[test]
fn linear_admission_charges_original_account_and_rejects_foreign_owner_before_io() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let root_a = Root::new();
    let root_b = Root::new();
    let config = LocalStorageConfig {
        freeze_rows: 1,
        ..LocalStorageConfig::default()
    };
    let resources = StorageResources::isolated(&config).unwrap();
    let account = resources.metadata_memory().clone();
    let provider = Arc::new(PausedProvider::new());
    let a = open_shared(root_a.path(), &config, resources.clone(), provider.clone());
    let b = open_shared(root_b.path(), &config, resources, provider.clone());
    let before = account.usage().used;
    let admitted = {
        let _maintenance = a.lock_maintenance().unwrap();
        let state = a.read_state().unwrap();
        let view = state.file_view.clone();
        let plan = a.select_compaction(&state).unwrap().unwrap();
        assert!(
            view.metadata_owner
                .as_ref()
                .unwrap()
                .budget
                .shares_account(&account)
        );
        drop(state);
        a.lock_encrypted_runtime()
            .unwrap()
            .with_owner(&a, |owner, physical| {
                owner.admit_compaction(physical, &view, plan, None)
            })
            .unwrap()
    };
    let claimed = account.usage().used;
    assert!(
        claimed > before,
        "detached candidate had no original-account fee: before={before}, after={claimed}"
    );
    let created = std::cell::Cell::new(false);
    let outcome = {
        let _maintenance = b.lock_maintenance().unwrap();
        b.lock_encrypted_runtime()
            .unwrap()
            .with_owner(&b, |owner, _physical| {
                let before_io = format!("{:?}", b.device_io.snapshot().unwrap());
                let calls = provider.calls.load(Ordering::SeqCst);
                let result = owner.prepare_compaction(admitted, || {
                    created.set(true);
                    Ok(())
                });
                assert_eq!(format!("{:?}", b.device_io.snapshot().unwrap()), before_io);
                assert_eq!(provider.calls.load(Ordering::SeqCst), calls);
                result.map(|_| ())
            })
    };
    assert_eq!(outcome.unwrap_err().code, "STORAGE_COMPACTION_STALE");
    assert!(!created.get());
    assert_eq!(account.usage().used, before);
    assert!(a.is_write_healthy() && b.is_write_healthy());
    assert_eq!(
        (a.head().unwrap(), b.head().unwrap()),
        (CommitSeq(4), CommitSeq(4))
    );
    assert_eq!(a.compact_delta().unwrap(), 1);
    assert_eq!(b.compact_delta().unwrap(), 1);
}
