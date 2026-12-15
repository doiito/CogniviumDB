//! Original owner validation and the actual physical compensation namespace.
use super::*;
use cognivium_envelope_crypto::KeyProviderError;

#[test]
fn rebind_wal_window_rechecks_original_store_registry_then_retries() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for kind in Kind::ALL {
        for registry in [false, true] {
            let f = kind.fixture();
            let foreign = kind.fixture();
            let foreign_head = foreign.runtime.heads().unwrap();
            let foreign_generations = generation_count(foreign.directory.path());
            let head = f.runtime.heads().unwrap().0;
            let id = IndexId::parse("claim-fulltext").unwrap();
            let active = f.runtime.active_index_for_test(&id).unwrap().unwrap();
            let gate = Arc::new(Gate::default());
            let entered = gate.clone();
            let calls = AtomicUsize::new(0);
            observe_wal_control(
                &f.provider,
                Arc::new(move |_| {
                    if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                        entered.enter();
                    }
                    Ok(())
                }),
            );
            let runtime = f.runtime.clone();
            let generation = f.target_generation;
            let worker = std::thread::spawn(move || {
                runtime.reencrypt_index_generation_once(&id, generation)
            });
            if !gate.wait() {
                gate.release();
                panic!("WAL owner phase not reached: {:?}", worker.join());
            }
            let original = f
                .runtime
                .test_swap_publication_owner_from(&foreign.runtime, registry);
            gate.release();
            let result = worker.join().unwrap();
            f.runtime
                .test_restore_publication_owner(original.unwrap())
                .unwrap();
            assert!(
                matches!(result, Err(Error::Backpressure { ref code, .. }) if code == "ENCRYPTED_INDEX_REENCRYPT_STALE"),
                "{kind:?}/registry={registry}: {result:?}"
            );
            assert_original(&f, head, &active);
            assert_eq!(foreign.runtime.heads().unwrap(), foreign_head);
            assert_eq!(
                generation_count(foreign.directory.path()),
                foreign_generations
            );
            assert_eq!(quarantine_count(foreign.directory.path()), 0);
            observe_wal_control(&f.provider, Arc::new(|_| Ok(())));
            assert!(
                f.runtime
                    .reencrypt_index_generation_once(
                        &IndexId::parse("claim-fulltext").unwrap(),
                        generation
                    )
                    .unwrap()
                    .migrated
            );
        }
    }
}

#[test]
fn rebind_compensation_actual_io_queue_releases_engine_and_retains_original_fee() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    use cognivium_resource_governor::{IoClass, IoRequest, WorkloadId};
    let f = Kind::Active.fixture();
    let id = IndexId::parse("claim-fulltext").unwrap();
    let head = f.runtime.heads().unwrap().0;
    let active = f.runtime.active_index_for_test(&id).unwrap().unwrap();
    let gate = Arc::new(Gate::default());
    let entered = gate.clone();
    let calls = AtomicUsize::new(0);
    observe_wal_control(
        &f.provider,
        Arc::new(move |_| {
            if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                entered.enter();
                return Err(KeyProviderError::AccessDenied);
            }
            Ok(())
        }),
    );
    let runtime = f.runtime.clone();
    let generation = f.target_generation;
    let worker =
        std::thread::spawn(move || runtime.reencrypt_index_generation_once(&id, generation));
    if !gate.wait() {
        gate.release();
        panic!("WAL denial not reached: {:?}", worker.join());
    }
    let mut held = Vec::new();
    for ordinal in 0..f.device_io.snapshot().unwrap().max_inflight_operations {
        match f.device_io.acquire(
            IoRequest::metadata(IoClass::Bulk, WorkloadId(99_000 + ordinal as u64)),
            Deadline::after(Duration::from_secs(5)),
        ) {
            Ok(permit) => held.push(permit),
            Err(error) => {
                drop(held);
                gate.release();
                panic!(
                    "cannot hold original compensation device: {error:?}; {:?}",
                    worker.join()
                );
            }
        }
    }
    gate.release();
    let start = std::time::Instant::now();
    let queued = loop {
        if f.device_io
            .snapshot()
            .unwrap()
            .classes
            .values()
            .any(|class| class.queued != 0)
        {
            break true;
        }
        if start.elapsed() >= Duration::from_secs(5) {
            break false;
        }
        std::thread::sleep(Duration::from_millis(1));
    };
    if !queued {
        drop(held);
        panic!(
            "real compensation metadata never queued: {:?}",
            worker.join()
        );
    }
    let runtime = f.runtime.clone();
    let (send, receive) = mpsc::channel();
    let observer = std::thread::spawn(move || {
        let _ = send.send(runtime.metrics_snapshot().map(|m| {
            (
                m.ready,
                m.state_head,
                m.storage.prepared_write_pending,
                m.transaction_memory.used,
            )
        }));
    });
    let observed = receive.recv_timeout(Duration::from_secs(5));
    drop(held);
    observer.join().unwrap();
    let rejected = worker.join().unwrap();
    let (ready, actual_head, pending, retained) = observed.unwrap().unwrap();
    assert!(
        ready && !pending && retained > 0,
        "{ready}/{pending}/{retained}"
    );
    assert_eq!(actual_head, head);
    assert!(rejected.is_err());
    assert_original(&f, head, &active);
    observe_wal_control(&f.provider, Arc::new(|_| Ok(())));
    assert!(
        f.runtime
            .reencrypt_index_generation_once(&IndexId::parse("claim-fulltext").unwrap(), generation)
            .unwrap()
            .migrated
    );
}

#[test]
fn rebind_actual_compensation_namespace_failure_and_provider_unwind_require_recovery() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for unwind in [false, true] {
        let f = Kind::Active.fixture();
        let head = f.runtime.heads().unwrap().0;
        let account = f.runtime.test_reencryption_transaction_account().unwrap();
        let quarantine = f.directory.path().join("index-artifacts/quarantine");
        let saved = f
            .directory
            .path()
            .join("index-artifacts/quarantine-saved-for-rebind");
        let target = quarantine.clone();
        let original = saved.clone();
        let calls = AtomicUsize::new(0);
        observe_wal_control(
            &f.provider,
            Arc::new(move |_| {
                if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                    std::fs::rename(&target, &original).unwrap();
                    std::fs::write(&target, b"block actual revision quarantine namespace").unwrap();
                    if unwind {
                        panic!("original rebinding provider unwind with cleanup debt");
                    }
                    return Err(KeyProviderError::AccessDenied);
                }
                Ok(())
            }),
        );
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            f.runtime.reencrypt_index_generation_once(
                &IndexId::parse("claim-fulltext").unwrap(),
                f.target_generation,
            )
        }));
        std::fs::remove_file(&quarantine).unwrap();
        std::fs::rename(&saved, &quarantine).unwrap();
        if unwind {
            let payload = result.unwrap_err();
            assert_eq!(
                payload.downcast_ref::<&str>(),
                Some(&"original rebinding provider unwind with cleanup debt")
            );
        } else {
            let error = result.unwrap().unwrap_err();
            assert!(
                matches!(error, Error::RecoveryRequired { ref code, .. } if code == "ENCRYPTED_INDEX_REBIND_COMPENSATION_FAILED"),
                "{error:?}"
            );
        }
        assert!(f.runtime.test_publication_fenced_even_if_engine_poisoned());
        assert!(!f.runtime.metrics_snapshot().unwrap().ready);
        assert_eq!(account.usage().used, 0);
        assert_eq!(f.runtime.heads().unwrap(), (head, head, head));
        observe_wal_control(&f.provider, Arc::new(|_| Ok(())));
        let ReencryptionRuntimeFixture {
            runtime,
            directory,
            provider,
            ..
        } = f;
        drop(runtime);
        let config = reopen_config(directory.path());
        let resources = crate::engine::DatabaseRuntime::default()
            .with_encryption_key_provider(provider)
            .unwrap();
        let reopened = crate::engine::EncryptedDatabase::open(config, resources).unwrap();
        assert_eq!(reopened.commit_seq().unwrap(), head);
        assert_eq!(quarantine_count(directory.path()), 1);
        assert_eq!(
            reopened
                .ingest(
                    "after-rebind-compensation",
                    "continue",
                    crate::engine::tests::input()
                )
                .unwrap()
                .commit_seq,
            head + 1
        );
    }
}
