//! Paid publication authority across owner, parent, fault and producer boundaries.
use super::*;
use crate::encrypted_manifest::files::PrepaidCompactionFees;
use crate::publication_faults::FaultPoint as StoragePoint;

fn view_plan(
    storage: &LocalStorage,
) -> (
    Arc<crate::read_view::FileReadView>,
    crate::source_policy::MergePlan,
) {
    let state = storage.read_state().unwrap();
    (
        state.file_view.clone(),
        storage.select_compaction(&state).unwrap().unwrap(),
    )
}

fn refuse(
    storage: &LocalStorage,
    fees: PrepaidCompactionFees,
    plan: crate::source_policy::MergePlan,
) {
    let view = storage.read_state().unwrap().file_view.clone();
    let _maintenance = storage.lock_maintenance().unwrap();
    let result =
        storage
            .lock_encrypted_runtime()
            .unwrap()
            .with_owner(storage, |owner, physical| {
                let io = format!("{:?}", storage.device_io.snapshot().unwrap());
                let result = owner.admit_compaction(physical, &view, plan, Some(fees));
                assert_eq!(format!("{:?}", storage.device_io.snapshot().unwrap()), io);
                result.map(|_| ())
            });
    assert_eq!(result.unwrap_err().code, "STORAGE_COMPACTION_STALE");
    assert!(storage.is_write_healthy());
}

#[test]
fn same_account_fees_refuse_foreign_owner_changed_plan_and_advanced_parent_before_output_io() {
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
    let a =
        super::origins::open_shared(root_a.path(), &config, resources.clone(), provider.clone());
    let b = super::origins::open_shared(root_b.path(), &config, resources, provider.clone());
    let (view, plan) = view_plan(&a);
    let before = account.usage().used;
    let io = format!("{:?}", a.device_io.snapshot().unwrap());
    let fees = a
        .lock_encrypted_runtime()
        .unwrap()
        .prepay_compaction(&view, plan)
        .unwrap();
    assert_eq!(format!("{:?}", a.device_io.snapshot().unwrap()), io);
    assert!(account.usage().used > before);
    let calls = provider.calls.load(Ordering::SeqCst);
    let (_, foreign_plan) = view_plan(&b);
    refuse(&b, fees, foreign_plan);
    assert_eq!(provider.calls.load(Ordering::SeqCst), calls);
    assert_eq!(account.usage().used, before);

    let fees = a
        .lock_encrypted_runtime()
        .unwrap()
        .prepay_compaction(&view, plan)
        .unwrap();
    let mut changed = plan;
    changed.end -= 1;
    refuse(&a, fees, changed);
    assert_eq!(account.usage().used, before);

    let fees = a
        .lock_encrypted_runtime()
        .unwrap()
        .prepay_compaction(&view, plan)
        .unwrap();
    let charge = account.usage().used - before;
    publish(&a, 5);
    assert!(a.flush_delta().unwrap());
    let charged_after_advance = account.usage().used;
    let calls = provider.calls.load(Ordering::SeqCst);
    refuse(&a, fees, plan);
    assert_eq!(provider.calls.load(Ordering::SeqCst), calls);
    assert_eq!(account.usage().used, charged_after_advance - charge);
    assert_eq!(a.head().unwrap(), CommitSeq(5));
    assert_eq!(b.head().unwrap(), CommitSeq(4));
    assert_eq!(a.compact_delta().unwrap(), 2);
    assert_eq!(b.compact_delta().unwrap(), 1);
}

#[test]
fn original_publication_errors_keep_paid_debt_only_after_format_install_and_old_reader_usable() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    for (point, pending) in [
        (StoragePoint::EncryptedRunPrepared, 0),
        (StoragePoint::BeforeInstall, 4),
        (StoragePoint::Installed, 4),
    ] {
        let root = Root::new();
        let provider = Arc::new(PausedProvider::new());
        let (storage, _) = open(root.path(), provider);
        for value in 1..=4 {
            publish(&storage, value);
            assert!(storage.flush_delta().unwrap());
        }
        let original = storage.snapshot(CommitSeq(1)).unwrap();
        let names = super::guards::names(root.path());
        let hooks = storage.fault_controller();
        hooks.arm(point, 1, FaultAction::Error).unwrap();
        assert!(storage.compact_delta().is_err());
        assert!(hooks.was_triggered());
        assert!(!storage.is_write_healthy());
        assert_eq!(
            storage
                .encrypted_physical
                .as_ref()
                .unwrap()
                .retired_pending()
                .unwrap(),
            pending
        );
        assert_eq!(storage.head().unwrap(), CommitSeq(4));
        let id = batch(1).mutations.remove(0).resource_id;
        assert_eq!(original.get(&id).unwrap(), Some(vec![1; 8]));
        assert!(
            names
                .iter()
                .all(|name| root.path().join("base").join(name).is_file())
        );
    }
}

#[test]
fn history_replacement_uses_the_paid_format_ledger_without_parallel_state_records() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    use crate::encrypted_manifest::files::tests::history as history_fixture;
    let root = Root::new();
    let provider = Arc::new(TestProvider::new());
    let storage = history_fixture::fixture(root.path(), provider);
    let original = storage.snapshot(CommitSeq(1)).unwrap();
    let (old_count, weak) = {
        let state = storage.read_state().unwrap();
        (
            state.file_view.bases.len() + state.file_view.runs.len(),
            state
                .file_view
                .runs
                .iter()
                .map(Arc::downgrade)
                .collect::<Vec<_>>(),
        )
    };
    assert!(old_count > 0 && !weak.is_empty());
    history_fixture::reconcile(&storage, history_fixture::history()).unwrap();
    assert!(storage.read_state().unwrap().retired.is_empty());
    storage
        .finish_encrypted_writable_replay_verified(CommitSeq(3))
        .unwrap();
    assert_eq!(
        storage.maintenance_snapshot().unwrap().retired_pending,
        old_count
    );
    assert!(weak.iter().all(|lease| lease.upgrade().is_some()));
    assert_eq!(
        history_fixture::get(original.as_ref(), "review:a"),
        Some(b"encrypted-history-reconstruction-marker".to_vec())
    );
    drop(original);
    assert!(weak.iter().all(|lease| lease.upgrade().is_none()));
    assert_eq!(storage.head().unwrap(), CommitSeq(3));
}

#[test]
fn reencryption_records_each_replaced_run_without_pinning_old_key_readers() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let root = Root::new();
    let provider = Arc::new(RotationProvider::new());
    let config = LocalStorageConfig {
        freeze_rows: 1,
        ..LocalStorageConfig::default()
    };
    write_root(root.path());
    let storage = LocalStorage::initialize_empty_encrypted_writable_with_resources(
        root.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider.clone(),
        trusted_root(),
    )
    .unwrap();
    storage
        .finish_encrypted_writable_replay_verified(CommitSeq(0))
        .unwrap();
    for value in 1..=4 {
        publish(&storage, value);
        assert!(storage.flush_delta().unwrap());
    }
    drop(storage);
    let storage = LocalStorage::open_existing_encrypted_writable_with_resources(
        root.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider,
        rotating_root(),
    )
    .unwrap();
    storage
        .finish_encrypted_writable_replay_verified(CommitSeq(4))
        .unwrap();
    let original = storage.snapshot(CommitSeq(1)).unwrap();
    for expected in 1..=4 {
        let progress = storage.reencrypt_next_storage_file().unwrap();
        assert!(progress.file_reencrypted);
        assert_eq!(progress.remaining_historical_files, 4 - expected);
        assert!(!progress.retirement_ready);
        assert_eq!(
            storage.maintenance_snapshot().unwrap().retired_pending,
            expected
        );
    }
    let id = batch(1).mutations.remove(0).resource_id;
    assert_eq!(original.get(&id).unwrap(), Some(vec![1; 8]));
    drop(original);
    assert!(
        storage
            .encrypted_key_dependency_snapshot()
            .unwrap()
            .retirement_ready()
    );
    assert_eq!(storage.head().unwrap(), CommitSeq(4));
}
