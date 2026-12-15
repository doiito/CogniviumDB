use super::super::verification::CallbackProvider;
use super::*;

#[test]
fn cold_initialize_retries_key_error_and_unwind_then_serializes_first_publication() {
    with_root(|root| {
        let provider = Arc::new(CallbackProvider::default());
        let memory = SharedMemoryBudget::new(256 * 1024 * 1024);
        let store = rotating_store(root, provider.clone(), memory.clone(), KEY_ID);
        let initialize = |store: EncryptedPackageStore| {
            EncryptedSourceControl::initialize(
                store,
                vec![KEY_ID.into()],
                Digest::blake3(b"snapshot-owner"),
                seed(),
                Deadline::after(Duration::from_secs(30)),
            )
        };
        let before = memory.usage().used;
        provider.generate_mode.store(2, Ordering::Relaxed);
        assert_eq!(
            initialize(store.clone()).unwrap_err().code,
            "REPLICATION_KEY_DENIED"
        );
        assert_eq!(memory.usage().used, before);
        provider.generate_mode.store(3, Ordering::Relaxed);
        assert!(catch_unwind(AssertUnwindSafe(|| initialize(store.clone()))).is_err());
        assert_eq!(memory.usage().used, before);
        provider.generate_mode.store(1, Ordering::Relaxed);
        let worker = {
            let store = store.clone();
            std::thread::spawn(move || initialize(store))
        };
        let hit = provider.wait_hit();
        let duplicate = initialize(store.clone());
        provider.release();
        let control = worker.join().unwrap().unwrap();
        assert!(hit);
        assert_eq!(duplicate.unwrap_err().code, "REPLICATION_SOURCE_BUSY");
        assert_eq!(provider.inner.generates.load(Ordering::Relaxed), 1);
        let joined = reopen(&store).unwrap();
        assert!(Arc::ptr_eq(&control.runtime, &joined.runtime));
        assert!(!root.join(INITIAL_FILE).exists());
        assert!(!root.join(NEXT_FILE).exists());
        drop(joined);
        drop(control);
        drop(store);
        assert_eq!(memory.usage().used, 0);
    });
}

#[test]
fn warm_initialize_preserves_invalid_seed_validation_before_conflict() {
    with_root(|root| {
        let provider = Arc::new(RotatingProvider::default());
        let (store, control) = configured(
            root,
            provider.clone(),
            SharedMemoryBudget::new(256 * 1024 * 1024),
        );
        let mut invalid = seed();
        invalid.term = 0;
        let expected = invalid.validate().unwrap_err().code;
        let error = EncryptedSourceControl::initialize(
            store.clone(),
            vec![KEY_ID.into()],
            Digest::blake3(b"snapshot-owner"),
            invalid,
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap_err();
        assert_eq!(error.code, expected);
        assert_eq!(provider.decrypts.load(Ordering::Relaxed), 0);
        assert!(Arc::ptr_eq(
            &control.runtime,
            &reopen(&store).unwrap().runtime
        ));
    });
}

#[test]
fn concurrent_factory_is_busy_during_kms_while_state_and_another_root_progress() {
    with_root(|root| {
        let provider = Arc::new(CallbackProvider::default());
        let (store, control) = configured(
            root,
            provider.clone(),
            SharedMemoryBudget::new(256 * 1024 * 1024),
        );
        provider.mode.store(1, Ordering::Relaxed);
        let worker = {
            let store = store.clone();
            std::thread::spawn(move || reopen(&store))
        };
        let hit = provider.wait_hit();
        let second = reopen(&store);
        let state = control.state();
        let snapshot = control.capture_control_snapshot(Deadline::after(Duration::from_secs(30)));
        let other = tempfile::tempdir().unwrap();
        let (other_store, other_control) = configured(
            other.path(),
            Arc::new(RotatingProvider::default()),
            SharedMemoryBudget::new(256 * 1024 * 1024),
        );
        let independent = reopen(&other_store);
        provider.release();
        let joined = worker.join().unwrap();
        assert!(hit);
        assert_eq!(second.unwrap_err().code, "REPLICATION_SOURCE_BUSY");
        state.unwrap();
        assert_eq!(
            snapshot.unwrap_err().code,
            "REPLICATION_SOURCE_SNAPSHOT_BUSY"
        );
        assert!(Arc::ptr_eq(
            &other_control.runtime,
            &independent.unwrap().runtime
        ));
        assert!(Arc::ptr_eq(&control.runtime, &joined.unwrap().runtime));
    });
}

#[test]
fn provider_error_expired_deadline_conflict_and_pressure_refund_without_replacing_owner() {
    with_root(|root| {
        let provider = Arc::new(CallbackProvider::default());
        let memory = SharedMemoryBudget::new(256 * 1024 * 1024);
        let (store, control) = configured(root, provider.clone(), memory.clone());
        let before = memory.usage().used;
        provider.mode.store(2, Ordering::Relaxed);
        assert_eq!(reopen(&store).unwrap_err().code, "REPLICATION_KEY_DENIED");
        assert_eq!(memory.usage().used, before);
        assert_eq!(
            EncryptedSourceControl::open(
                store.clone(),
                vec![KEY_ID.into()],
                Digest::blake3(b"snapshot-owner"),
                Deadline::after(Duration::ZERO)
            )
            .unwrap_err()
            .code,
            "DEADLINE_EXCEEDED"
        );
        let mut foreign = seed();
        foreign.term += 1;
        assert_eq!(
            EncryptedSourceControl::initialize(
                store.clone(),
                vec![KEY_ID.into()],
                Digest::blake3(b"snapshot-owner"),
                foreign,
                Deadline::after(Duration::from_secs(30))
            )
            .unwrap_err()
            .code,
            "REPLICATION_SOURCE_CONFLICT"
        );
        let pressure = memory.reserve(memory.usage().limit - before).unwrap();
        assert_eq!(reopen(&store).unwrap_err().code, "MEMORY_BUDGET_EXCEEDED");
        drop(pressure);
        provider.mode.store(0, Ordering::Relaxed);
        assert!(Arc::ptr_eq(
            &control.runtime,
            &reopen(&store).unwrap().runtime
        ));
        assert_eq!(memory.usage().used, before);
    });
}

#[test]
fn cold_factory_unwind_refunds_and_retry_authenticates_before_joining_new_owner() {
    with_root(|root| {
        let provider = Arc::new(CallbackProvider::default());
        let memory = SharedMemoryBudget::new(256 * 1024 * 1024);
        let (store, control) = configured(root, provider.clone(), memory.clone());
        drop(control);
        let before = memory.usage().used;
        assert_eq!(before, crate::store::root_owner_memory_bytes());
        provider.mode.store(3, Ordering::Relaxed);
        assert!(catch_unwind(AssertUnwindSafe(|| reopen(&store))).is_err());
        assert_eq!(memory.usage().used, before);
        provider.mode.store(0, Ordering::Relaxed);
        let control = reopen(&store).unwrap();
        assert_eq!(provider.inner.decrypts.load(Ordering::Relaxed), 2);
        assert!(Arc::ptr_eq(
            &control.runtime,
            &reopen(&store).unwrap().runtime
        ));
        drop(control);
        drop(store);
        assert_eq!(memory.usage().used, 0);
    });
}

#[test]
fn live_operation_runtime_poison_and_recovery_fence_cannot_be_reset_by_constructor() {
    for case in 0..3 {
        with_root(|root| {
            let provider = Arc::new(CallbackProvider::default());
            let (store, control) = configured(
                root,
                provider.clone(),
                SharedMemoryBudget::new(256 * 1024 * 1024),
            );
            match case {
                0 => {
                    provider.mode.store(3, Ordering::Relaxed);
                    assert!(catch_unwind(AssertUnwindSafe(|| reopen(&store))).is_err());
                    provider.mode.store(0, Ordering::Relaxed);
                }
                1 => {
                    assert!(
                        catch_unwind(AssertUnwindSafe(|| {
                            let _runtime = control.runtime.lock().unwrap();
                            panic!("controlled source runtime poison");
                        }))
                        .is_err()
                    );
                }
                2 => control.runtime.lock().unwrap().recovery_required = true,
                _ => unreachable!(),
            }
            let kms = provider.inner.decrypts.load(Ordering::Relaxed);
            let expected = if case == 2 {
                "RECOVERY_REQUIRED"
            } else {
                "REPLICATION_ENCRYPTED_LOCK"
            };
            assert_eq!(reopen(&store).unwrap_err().code, expected, "case={case}");
            assert_eq!(provider.inner.decrypts.load(Ordering::Relaxed), kms);
        });
    }
}
