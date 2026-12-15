//! Separate original Store, maintenance epoch, and same-epoch binding windows.
use super::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Changed {
    Store,
    Epoch,
    Binding,
}

fn check_window(changed: Changed) {
    for leased in [false, true] {
        let f = fixture();
        let foreign = (changed != Changed::Epoch).then(fixture);
        let lease = leased.then(|| f.runtime.pin_reclamation_generation_for_test().unwrap());
        let head = f.runtime.heads().unwrap().0;
        let id = IndexId::parse("claim-fulltext").unwrap();
        let active = f.runtime.active_index_for_test(&id).unwrap().unwrap();
        let original_files = generation_count(f.directory.path());
        let foreign_files = foreign
            .as_ref()
            .map(|f| generation_count(f.directory.path()));
        let gate = Arc::new(Gate::default());
        let entered = gate.clone();
        let calls = Arc::new(AtomicUsize::new(0));
        let observed = calls.clone();
        observe_wal_control(
            &f.provider,
            Arc::new(move |phase| {
                if observed.fetch_add(1, Ordering::SeqCst) == 0 {
                    eprintln!("reclaim {changed:?} leased={leased} actual WAL phase={phase:?}");
                    entered.enter();
                }
                Ok(())
            }),
        );
        let runtime = f.runtime.clone();
        let worker = std::thread::spawn(move || {
            runtime.reclaim_index_generations(
                "system",
                "claim-fulltext",
                "changed-original-reclaim",
                &request(),
            )
        });
        if !gate.wait() {
            gate.release();
            panic!("original WAL pause missing: {:?}", worker.join());
        }
        let mut store = None;
        let mut catalog = None;
        let exchanged = match changed {
            Changed::Store => f
                .runtime
                .test_swap_publication_owner_from(&foreign.as_ref().unwrap().runtime, false)
                .map(|owner| store = Some(owner)),
            Changed::Binding => f
                .runtime
                .test_swap_reclamation_catalog_from(&foreign.as_ref().unwrap().runtime)
                .map(|owner| catalog = Some(owner)),
            Changed::Epoch => f
                .runtime
                .test_advance_reclamation_epoch_with_restored_records(),
        };
        gate.release();
        let result = worker.join().unwrap();
        if let Some(owner) = store {
            f.runtime.test_restore_publication_owner(owner).unwrap();
        }
        if let Some(owner) = catalog {
            f.runtime.test_restore_reclamation_catalog(owner).unwrap();
        }
        exchanged.unwrap();
        assert!(
            matches!(result, Err(Error::Backpressure { ref code, .. })
            if code == "ENCRYPTED_INDEX_RECLAIM_STALE"),
            "{changed:?}/{leased}: {result:?}"
        );
        assert!(
            calls.load(Ordering::SeqCst) >= 8,
            "actual WAL authentication must finish"
        );
        assert_eq!(f.runtime.heads().unwrap(), (head, head, head));
        let metrics = f.runtime.metrics_snapshot().unwrap();
        assert!(metrics.ready && !metrics.storage.prepared_write_pending);
        assert_eq!(metrics.transaction_memory.used, 0);
        assert!(Arc::ptr_eq(
            &active,
            &f.runtime.active_index_for_test(&id).unwrap().unwrap()
        ));
        assert_eq!(
            f.runtime
                .index_generation_snapshot("system", id.as_str(), Some(Generation(2)))
                .unwrap()
                .unwrap()
                .state,
            LifecycleState::Retired
        );
        assert_eq!(generation_count(f.directory.path()), original_files);
        assert_eq!(quarantine_count(f.directory.path()), 0);
        if let Some(foreign) = foreign {
            assert_eq!(foreign.runtime.heads().unwrap(), (head, head, head));
            assert_eq!(
                generation_count(foreign.directory.path()),
                foreign_files.unwrap()
            );
            assert_eq!(quarantine_count(foreign.directory.path()), 0);
            assert_eq!(
                foreign
                    .runtime
                    .index_generation_snapshot("system", id.as_str(), Some(Generation(2)))
                    .unwrap()
                    .unwrap()
                    .state,
                LifecycleState::Retired
            );
        }
        observe_wal_control(&f.provider, Arc::new(|_| Ok(())));
        let retry = f
            .runtime
            .reclaim_index_generations(
                "system",
                id.as_str(),
                "changed-original-reclaim",
                &request(),
            )
            .unwrap();
        assert_eq!(retry.transaction.commit_seq, head + 1);
        assert!(!retry.transaction.idempotent_replay);
        assert_eq!(
            retry.reclaimed_generations,
            if leased { vec![] } else { vec![2] }
        );
        assert_eq!(retry.physical_pending, 0);
        drop(lease);
        assert_eq!(
            f.runtime
                .metrics_snapshot()
                .unwrap()
                .transaction_memory
                .used,
            0
        );
    }
}

#[test]
fn reclaim_original_wal_window_refuses_changed_store_then_retries() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    check_window(Changed::Store);
}
#[test]
fn reclaim_original_wal_window_refuses_epoch_drift_with_exact_records_restored() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    check_window(Changed::Epoch);
}
#[test]
fn reclaim_original_wal_window_refuses_different_binding_at_the_same_epoch() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    check_window(Changed::Binding);
}
