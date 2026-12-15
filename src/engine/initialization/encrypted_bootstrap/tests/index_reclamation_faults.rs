//! The same real claims, provider phases and durable record on rejection/reopen.
use super::super::rebinding_commit::reopen_config;
use super::*;
use crate::engine::encrypted_index_commit::ReclamationFault;
use crate::engine::test_tempdir as tempfile;
use cognivium_envelope_crypto::{KeyProviderError, ObjectKind};
use std::sync::atomic::AtomicBool;

fn reclaim(
    f: &ReencryptionRuntimeFixture,
    key: &str,
) -> crate::engine::Result<crate::model::IndexReclaimResponse> {
    f.runtime
        .reclaim_index_generations("system", "claim-fulltext", key, &request())
}

fn original(f: &ReencryptionRuntimeFixture, head: u64) {
    assert_eq!(f.runtime.heads().unwrap(), (head, head, head));
    let metrics = f.runtime.metrics_snapshot().unwrap();
    assert!(metrics.ready && !metrics.storage.prepared_write_pending);
    assert_eq!(metrics.transaction_memory.used, 0);
    assert_eq!(quarantine_count(f.directory.path()), 0);
    let id = IndexId::parse("claim-fulltext").unwrap();
    assert_eq!(
        f.runtime
            .active_index_for_test(&id)
            .unwrap()
            .unwrap()
            .watermark()
            .delta_seq,
        CommitSeq(head)
    );
    assert_eq!(
        f.runtime
            .index_generation_snapshot("system", id.as_str(), Some(Generation(2)))
            .unwrap()
            .unwrap()
            .state,
        LifecycleState::Retired
    );
}

fn reopen(f: ReencryptionRuntimeFixture) -> (crate::engine::EncryptedDatabase, tempfile::TempDir) {
    let ReencryptionRuntimeFixture {
        runtime,
        directory,
        provider,
        ..
    } = f;
    drop(runtime);
    let resources = crate::engine::DatabaseRuntime::default()
        .with_encryption_key_provider(provider)
        .unwrap();
    let db =
        crate::engine::EncryptedDatabase::open(reopen_config(directory.path()), resources).unwrap();
    (db, directory)
}

#[test]
fn reclaim_nonempty_and_lease_empty_each_actual_key_denial_refund_and_retry() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for leased in [false, true] {
        for (offset, phase) in phases_for(leased).into_iter().enumerate() {
            let f = fixture();
            let lease = leased.then(|| f.runtime.pin_reclamation_generation_for_test().unwrap());
            let head = f.runtime.heads().unwrap().0;
            let reached = Arc::new(AtomicBool::new(false));
            let seen = reached.clone();
            let calls = AtomicUsize::new(0);
            observe_wal_control(
                &f.provider,
                Arc::new(move |actual| {
                    if calls.fetch_add(1, Ordering::SeqCst) == offset {
                        assert_eq!(actual, phase);
                        seen.store(true, Ordering::SeqCst);
                        return Err(KeyProviderError::AccessDenied);
                    }
                    Ok(())
                }),
            );
            let result = reclaim(&f, "original-reclaim-denied");
            assert!(
                reached.load(Ordering::SeqCst),
                "leased={leased}/{offset}/{phase:?}"
            );
            assert!(
                result.is_err(),
                "leased={leased}/{offset}/{phase:?}: {result:?}"
            );
            original(&f, head);
            observe_wal_control(&f.provider, Arc::new(|_| Ok(())));
            let retried = reclaim(&f, "original-reclaim-denied").unwrap();
            assert_eq!(retried.transaction.commit_seq, head + 1);
            assert_eq!(
                retried.reclaimed_generations,
                if leased { vec![] } else { vec![2] }
            );
            assert_eq!(
                retried.leased_generations,
                if leased { vec![2] } else { vec![] }
            );
            assert_eq!(retried.physical_pending, 0);
            drop(lease);
            if leased {
                let replay = reclaim(&f, "original-reclaim-denied").unwrap();
                assert!(replay.transaction.idempotent_replay);
                assert!(replay.reclaimed_generations.is_empty());
                assert_eq!(replay.transaction.trace_id, retried.transaction.trace_id);
                let fresh = reclaim(&f, "released-lease-fresh").unwrap();
                assert_eq!(fresh.transaction.commit_seq, head + 2);
                assert_eq!(fresh.reclaimed_generations, [2]);
            }
        }
    }
}

#[test]
fn reclaim_native_factory_selection_and_final_foreign_account_reject_before_handoff() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for leased in [false, true] {
        let phases = phases_for(leased).len();
        for fault in [
            ReclamationFault::WrongOperation,
            ReclamationFault::WrongSelection,
            ReclamationFault::ForeignFinalAccount,
        ] {
            let f = fixture();
            let _lease = leased.then(|| f.runtime.pin_reclamation_generation_for_test().unwrap());
            let head = f.runtime.heads().unwrap().0;
            let calls = Arc::new(AtomicUsize::new(0));
            let observed = calls.clone();
            observe_wal_control(
                &f.provider,
                Arc::new(move |_| {
                    observed.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                }),
            );
            let result = f.runtime.reclaim_with_commit_fault_for_test(
                "wrong-original-owner",
                &request(),
                fault,
            );
            assert!(result.is_err(), "leased={leased}/{fault:?}: {result:?}");
            if fault == ReclamationFault::ForeignFinalAccount {
                assert_eq!(calls.load(Ordering::SeqCst), phases);
                assert!(
                    matches!(result, Err(Error::Backpressure { ref code, .. }) if code == "ENCRYPTED_INDEX_COMMIT_STALE")
                );
            } else {
                assert_eq!(calls.load(Ordering::SeqCst), 0);
            }
            original(&f, head);
            observe_wal_control(&f.provider, Arc::new(|_| Ok(())));
            let retried = reclaim(&f, "wrong-original-owner").unwrap();
            assert_eq!(retried.transaction.commit_seq, head + 1);
            assert_eq!(
                retried.reclaimed_generations,
                if leased { vec![] } else { vec![2] }
            );
            assert_eq!(retried.physical_pending, 0);
        }
    }
}

#[test]
fn reclaim_each_actual_provider_unwind_keeps_engine_usable_and_requires_reclamation_reopen() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for leased in [false, true] {
        for (offset, phase) in phases_for(leased).into_iter().enumerate() {
            let f = fixture();
            let lease = leased.then(|| f.runtime.pin_reclamation_generation_for_test().unwrap());
            let head = f.runtime.heads().unwrap().0;
            let reached = Arc::new(AtomicBool::new(false));
            let seen = reached.clone();
            let calls = AtomicUsize::new(0);
            observe_wal_control(
                &f.provider,
                Arc::new(move |actual| {
                    if calls.fetch_add(1, Ordering::SeqCst) == offset {
                        assert_eq!(actual, phase);
                        seen.store(true, Ordering::SeqCst);
                        panic!("original reclamation WAL provider unwind");
                    }
                    Ok(())
                }),
            );
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                reclaim(&f, "provider-unwind")
            }));
            assert!(
                reached.load(Ordering::SeqCst),
                "leased={leased}/{offset}/{phase:?}"
            );
            assert_eq!(
                result.unwrap_err().downcast_ref::<&str>(),
                Some(&"original reclamation WAL provider unwind")
            );
            original(&f, head);
            observe_wal_control(&f.provider, Arc::new(|_| Ok(())));
            assert!(
                matches!(reclaim(&f, "provider-unwind"), Err(Error::RecoveryRequired { ref code, .. }) if code == "ENCRYPTED_INDEX_RECLAMATION_POISONED")
            );
            assert_eq!(
                f.runtime
                    .ingest(
                        "unwind-independent",
                        "continue",
                        crate::engine::tests::input()
                    )
                    .unwrap()
                    .commit_seq,
                head + 1
            );
            drop(lease);
            let (db, _root) = reopen(f);
            assert_eq!(db.commit_seq().unwrap(), head + 1);
            let retry = db
                .reclaim_index_generations(
                    "system",
                    "claim-fulltext",
                    "provider-unwind",
                    &request(),
                )
                .unwrap();
            assert_eq!(retry.transaction.commit_seq, head + 2);
            assert!(!retry.transaction.idempotent_replay);
            assert_eq!(retry.reclaimed_generations, [2]);
            assert_eq!(retry.physical_pending, 0);
        }
    }
}

#[test]
fn reclaim_lease_empty_each_actual_wal_phase_releases_engine_and_rejects_old_parent() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for (offset, phase) in phases_for(true).into_iter().enumerate() {
        let f = fixture();
        let lease = f.runtime.pin_reclamation_generation_for_test().unwrap();
        let head = f.runtime.heads().unwrap().0;
        let gate = Arc::new(Gate::default());
        let entered = gate.clone();
        let calls = AtomicUsize::new(0);
        observe_wal_control(
            &f.provider,
            Arc::new(move |actual| {
                if calls.fetch_add(1, Ordering::SeqCst) == offset {
                    assert_eq!(actual, phase);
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
                "lease-empty-parent",
                &request(),
            )
        });
        if !gate.wait() {
            gate.release();
            panic!(
                "lease-empty {offset}/{phase:?} not reached: {:?}",
                worker.join()
            );
        }
        let (send, receive) = mpsc::channel();
        let runtime = f.runtime.clone();
        let independent = std::thread::spawn(move || {
            let native = crate::engine::test_native_wait::sampler::Sampler::start(
                std::env::var_os("COGNIVIUM_NATIVE_WAIT_DIAGNOSTIC")
                    .is_some_and(|value| value == "1"),
                "reclaim-lease-independent",
                "reclaim-lease-native",
            );
            let began = std::time::Instant::now();
            let metrics = runtime
                .metrics_snapshot()
                .map(|m| (m.state_head, m.storage.prepared_write_pending));
            let metrics_ms = began.elapsed().as_millis();
            let write = runtime.ingest(
                "lease-independent",
                "advance",
                crate::engine::tests::input(),
            );
            let _ = send.send((metrics, metrics_ms, write, began.elapsed().as_millis()));
            native.map(crate::engine::test_native_wait::sampler::Sampler::finish)
        });
        let progressed = receive.recv_timeout(Duration::from_secs(5));
        gate.release();
        let native = independent.join().unwrap();
        let result = worker.join().unwrap();
        eprintln!(
            "reclaim-lease-independent-native offset={offset} phase={phase:?} native={native:?}"
        );
        let (metrics, metrics_ms, write, total_ms) = progressed.unwrap_or_else(|error| panic!("lease-empty original5s {offset}/{phase:?}: {error:?}; late={:?}; result={result:?}", receive.try_recv()));
        assert_eq!(metrics.unwrap(), (head, false));
        assert_eq!(write.unwrap().commit_seq, head + 1);
        assert!(
            matches!(result, Err(Error::Backpressure { ref code, .. }) if code == "ENCRYPTED_INDEX_RECLAIM_STALE" || code == "ENCRYPTED_INDEX_COMMIT_STALE"),
            "{result:?}"
        );
        original(&f, head + 1);
        eprintln!(
            "reclaim lease-empty {offset}/{phase:?} metrics_ms={metrics_ms} independent_total_ms={total_ms}"
        );
        observe_wal_control(&f.provider, Arc::new(|_| Ok(())));
        drop(lease);
        let retry = reclaim(&f, "lease-empty-parent").unwrap();
        assert_eq!(retry.transaction.commit_seq, head + 2);
        assert_eq!(retry.reclaimed_generations, [2]);
        assert_eq!(retry.physical_pending, 0);
    }
}

#[test]
fn reclaim_nonempty_and_lease_empty_local_tail_calls_no_provider_after_authentication() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for leased in [false, true] {
        let total = phases_for(leased).len();
        let f = fixture();
        let _lease = leased.then(|| f.runtime.pin_reclamation_generation_for_test().unwrap());
        let forbidden = Arc::new(AtomicBool::new(false));
        let last = forbidden.clone();
        let calls = AtomicUsize::new(0);
        type Hook = dyn Fn(&[u8; KMS_CONTEXT_BYTES]) + Send + Sync;
        let hook: Arc<Hook> = Arc::new(move |context| {
            assert!(
                !last.load(Ordering::SeqCst),
                "provider after final reclamation authentication"
            );
            if matches!(context[KMS_CONTEXT_BYTES-1], kind if kind == ObjectKind::Wal as u8 || kind == ObjectKind::Control as u8)
                && calls.fetch_add(1, Ordering::SeqCst) + 1 == total
            {
                last.store(true, Ordering::SeqCst);
            }
        });
        let generate = hook.clone();
        f.provider.set_generate_hook(Arc::new(move |context| {
            generate(context);
            Ok(())
        }));
        f.provider.set_decrypt_hook(Arc::new(move |context| {
            hook(context);
            Ok(())
        }));
        let response = reclaim(&f, "forbidden-tail").unwrap();
        assert!(forbidden.load(Ordering::SeqCst));
        assert_eq!(
            response.reclaimed_generations,
            if leased { vec![] } else { vec![2] }
        );
        assert_eq!(response.physical_pending, 0);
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
fn reclaim_real_durable_errors_and_unwind_fence_and_authenticated_reopen_preserve_exact_record() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for leased in [false, true] {
        for fault in [
            ReclamationFault::MissingRotationAuthority,
            ReclamationFault::AfterWalAppend,
            ReclamationFault::AfterStateApply,
            ReclamationFault::UnwindAfterStateApply,
        ] {
            let f = fixture();
            let lease = leased.then(|| f.runtime.pin_reclamation_generation_for_test().unwrap());
            let head = f.runtime.heads().unwrap().0;
            let account = f.runtime.test_reencryption_transaction_account().unwrap();
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                f.runtime
                    .reclaim_with_commit_fault_for_test("durable-reclaim", &request(), fault)
            }));
            if fault == ReclamationFault::UnwindAfterStateApply {
                assert_eq!(
                    result.unwrap_err().downcast_ref::<&str>(),
                    Some(&"original reclamation unwind after durable State apply")
                );
            } else {
                assert!(
                    matches!(result, Ok(Err(Error::RecoveryRequired { .. }))),
                    "leased={leased}/{fault:?}: {result:?}"
                );
            }
            assert!(f.runtime.test_publication_fenced_even_if_engine_poisoned());
            assert_eq!(account.usage().used, 0);
            assert_eq!(quarantine_count(f.directory.path()), 0);
            assert!(matches!(
                f.runtime.ingest(
                    "durable-independent",
                    "blocked",
                    crate::engine::tests::input()
                ),
                Err(Error::RecoveryRequired { .. })
            ));
            drop(lease);
            let before_wal = fault == ReclamationFault::MissingRotationAuthority;
            let (db, _root) = reopen(f);
            assert_eq!(db.commit_seq().unwrap(), head + u64::from(!before_wal));
            let response = db
                .reclaim_index_generations(
                    "system",
                    "claim-fulltext",
                    "durable-reclaim",
                    &request(),
                )
                .unwrap();
            assert_eq!(response.transaction.commit_seq, head + 1);
            assert_eq!(response.transaction.idempotent_replay, !before_wal);
            assert_eq!(
                response.reclaimed_generations,
                if leased && !before_wal {
                    vec![]
                } else {
                    vec![2]
                }
            );
            assert_eq!(response.physical_pending, 0);
            assert_eq!(
                db.ingest("after-recovery", "continue", crate::engine::tests::input())
                    .unwrap()
                    .commit_seq,
                head + 2
            );
        }
    }
}
