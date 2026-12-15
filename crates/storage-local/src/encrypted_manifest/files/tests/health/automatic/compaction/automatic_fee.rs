//! The automatic merge must pay its entire admission fee on the captured account.
use super::*;

#[test]
fn automatic_merge_exact_fee_and_one_byte_short_preserve_original_account_and_inputs() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let root = Root::new();
    let foreign_root = Root::new();
    let config = LocalStorageConfig {
        freeze_rows: 1,
        ..Default::default()
    };
    let provider = Arc::new(PausedProvider::new());
    let resources = StorageResources::isolated(&config).unwrap();
    let account = resources.metadata_memory().clone();
    let storage = origins::open_shared(root.path(), &config, resources, provider.clone());
    let foreign_resources = StorageResources::isolated(&config).unwrap();
    let foreign_account = foreign_resources.metadata_memory().clone();
    let foreign = origins::open_shared(
        foreign_root.path(),
        &config,
        foreign_resources,
        provider.clone(),
    );
    let pinned = storage.snapshot(CommitSeq(1)).unwrap();
    let (view, plan) = {
        let state = storage.read_state().unwrap();
        (
            state.file_view.clone(),
            storage.select_compaction(&state).unwrap().unwrap(),
        )
    };
    let prepay = || {
        storage
            .lock_encrypted_runtime()
            .unwrap()
            .prepay_compaction(&view, plan)
    };
    let before = account.usage();
    let measured = prepay().unwrap();
    let charge = account.usage().used - before.used;
    assert!(charge > 1);
    drop(measured);
    assert_eq!(account.usage().used, before.used);
    let names = guards::names(root.path());
    let calls = provider.calls.load(Ordering::SeqCst);
    let io = format!("{:?}", storage.device_io.snapshot().unwrap());
    let one_short = account
        .reserve(before.limit - before.used - (charge - 1))
        .unwrap();
    storage.finish_encrypted_commit_maintenance().unwrap();
    assert_eq!(account.usage().used, before.limit - charge + 1);
    assert_eq!(format!("{:?}", storage.device_io.snapshot().unwrap()), io);
    assert_eq!(provider.calls.load(Ordering::SeqCst), calls);
    assert_eq!(guards::names(root.path()), names);
    {
        let state = storage.read_state().unwrap();
        assert!(Arc::ptr_eq(&state.file_view, &view));
        assert_eq!(
            state.last_error_code.as_deref(),
            Some("STORAGE_MANIFEST_MEMORY")
        );
        assert_eq!(state.compactions_total, 0);
    }
    assert!(storage.is_write_healthy());
    drop(one_short);

    let exact = account
        .reserve(before.limit - before.used - charge)
        .unwrap();
    let fees = prepay().unwrap();
    assert_eq!(account.usage().used, before.limit);
    let foreign_before = foreign_account.usage().used;
    let (foreign_view, foreign_plan) = {
        let state = foreign.read_state().unwrap();
        (
            state.file_view.clone(),
            foreign.select_compaction(&state).unwrap().unwrap(),
        )
    };
    let rejected =
        foreign
            .lock_encrypted_runtime()
            .unwrap()
            .with_owner(&foreign, |owner, physical| {
                let before_io = format!("{:?}", foreign.device_io.snapshot().unwrap());
                let result =
                    owner.admit_compaction(physical, &foreign_view, foreign_plan, Some(fees));
                assert_eq!(
                    format!("{:?}", foreign.device_io.snapshot().unwrap()),
                    before_io
                );
                result.map(|_| ())
            });
    assert_eq!(rejected.unwrap_err().code, "STORAGE_COMPACTION_STALE");
    assert_eq!(foreign_account.usage().used, foreign_before);
    assert_eq!(provider.calls.load(Ordering::SeqCst), calls);
    assert_eq!(account.usage().used, before.limit - charge);
    drop(exact);
    assert_eq!(account.usage().used, before.used);
    storage.finish_encrypted_commit_maintenance().unwrap();
    assert_eq!(storage.read_state().unwrap().compactions_total, 1);
    assert!(storage.is_write_healthy());
    let id = batch(1).mutations.remove(0).resource_id;
    assert_eq!(pinned.get(&id).unwrap(), Some(vec![1; 8]));
    drop(pinned);
    drop(view);
    drop(storage);
    assert_eq!(account.usage().used, 0);
}
