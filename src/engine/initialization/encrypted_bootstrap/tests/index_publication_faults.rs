//! Actual producer validation and authenticated recovery of handoff failures.
use super::*;
use crate::engine::encrypted_index_commit::PublicationFault;
use cognivium_envelope_crypto::ObjectKind;
use std::sync::atomic::AtomicBool;

#[test]
fn publication_native_factory_rejects_wrong_operation_and_receipt_before_wal_then_retries() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for fault in [
        PublicationFault::WrongOperation,
        PublicationFault::WrongReceipt,
    ] {
        let f = fixture();
        let count = Arc::new(AtomicUsize::new(0));
        let observed = count.clone();
        observe_wal_control(
            &f.provider,
            Arc::new(move |_| {
                observed.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }),
        );
        let result =
            f.runtime
                .test_build_publication_commit("invalid-publication", &request(), fault);
        match fault {
            PublicationFault::WrongOperation => {
                assert!(matches!(result, Err(Error::InvalidInput(_))), "{result:?}")
            }
            PublicationFault::WrongReceipt => assert!(
                matches!(result, Err(Error::Corruption { .. })),
                "{result:?}"
            ),
            _ => unreachable!(),
        }
        assert_eq!(count.load(Ordering::SeqCst), 0);
        assert_original(&f);
        assert_eq!(
            execute(&f.runtime, "invalid-publication").unwrap().version,
            4
        );
    }
}

#[test]
fn publication_actual_handoff_errors_and_unwind_leave_a_sticky_fence_and_reopen_exactly_once() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for fault in [
        PublicationFault::AfterArtifactHandoff,
        PublicationFault::MissingRotationAuthority,
        PublicationFault::AfterWalAppend,
        PublicationFault::AfterStateApply,
        PublicationFault::UnwindAfterArtifactHandoff,
        PublicationFault::UnwindAfterStateApply,
    ] {
        let f = fixture();
        let account = f.runtime.test_reencryption_transaction_account().unwrap();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            f.runtime
                .test_build_publication_commit("fault-publication", &request(), fault)
        }));
        let unwinds = matches!(
            fault,
            PublicationFault::UnwindAfterArtifactHandoff | PublicationFault::UnwindAfterStateApply
        );
        if unwinds {
            assert!(result.is_err(), "{fault:?}: {result:?}");
        } else {
            assert!(
                matches!(result, Ok(Err(Error::RecoveryRequired { .. }))),
                "{fault:?}: {result:?}"
            );
        }
        // Reads coordinator state through a test-only poisoned-guard observer;
        // a poisoned Engine mutex alone is insufficient to satisfy this fence.
        assert!(
            f.runtime.test_publication_fenced_even_if_engine_poisoned(),
            "{fault:?}"
        );
        assert_eq!(account.usage().used, 0);
        assert_eq!(quarantine_count(f.directory.path()), 0);
        assert!(matches!(
            f.runtime.ingest(
                "fenced-publication",
                "blocked",
                crate::engine::tests::input()
            ),
            Err(Error::RecoveryRequired { .. })
        ));
        let before_wal = matches!(
            fault,
            PublicationFault::AfterArtifactHandoff
                | PublicationFault::MissingRotationAuthority
                | PublicationFault::UnwindAfterArtifactHandoff
        );
        let ReencryptionRuntimeFixture {
            runtime,
            directory,
            provider,
            ..
        } = f;
        drop(runtime);
        let mut config = DatabaseConfig::new(directory.path()).with_encryption(
            crate::engine::DatabaseEncryptionConfig::from_key_policy(
                DATABASE_ID,
                SECURITY_DOMAIN,
                BRIDGE_NEW_KEY_ID,
                vec![BRIDGE_OLD_KEY_ID.to_owned()],
            )
            .unwrap(),
        );
        config.wal.segment_bytes = 1024;
        let runtime = crate::engine::DatabaseRuntime::default()
            .with_encryption_key_provider(provider)
            .unwrap();
        let reopened = crate::engine::EncryptedDatabase::open(config, runtime).unwrap();
        assert_eq!(
            reopened.commit_seq().unwrap(),
            if before_wal { 5 } else { 6 }
        );
        assert_eq!(
            reopened
                .index_generation("system", "claim-fulltext", 4)
                .unwrap()
                .is_some(),
            !before_wal
        );
        let response = reopened
            .build_index_generation("system", "fault-publication", &request())
            .unwrap();
        assert_eq!(
            (
                response.commit_seq,
                response.version,
                response.idempotent_replay
            ),
            (6, 4, !before_wal)
        );
        assert_eq!(
            reopened
                .ingest(
                    "after-publication-recovery",
                    "continue",
                    crate::engine::tests::input()
                )
                .unwrap()
                .commit_seq,
            7
        );
    }
}

type ContextHook = dyn Fn(&[u8; KMS_CONTEXT_BYTES]) + Send + Sync;

#[test]
fn publication_final_local_tail_invokes_no_provider_after_original_authentication() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for online in [false, true] {
        let total = phases(online).len();
        let f = fixture();
        let caller = Caller::new(&f, online);
        let forbidden = Arc::new(AtomicBool::new(false));
        let last = forbidden.clone();
        let counter = AtomicUsize::new(0);
        let hook: Arc<ContextHook> = Arc::new(move |context| {
            assert!(
                !last.load(Ordering::SeqCst),
                "provider after final publication WAL authentication"
            );
            if matches!(context[KMS_CONTEXT_BYTES - 1], n if n == ObjectKind::Wal as u8 || n == ObjectKind::Control as u8)
                && counter.fetch_add(1, Ordering::SeqCst) + 1 == total
            {
                last.store(true, Ordering::SeqCst);
            }
        });
        let generated = hook.clone();
        f.provider.set_generate_hook(Arc::new(move |context| {
            generated(context);
            Ok(())
        }));
        f.provider.set_decrypt_hook(Arc::new(move |context| {
            hook(context);
            Ok(())
        }));
        assert_eq!(
            caller
                .execute(&f.runtime, "publication-local-tail")
                .unwrap()
                .commit_seq,
            6
        );
        assert!(forbidden.load(Ordering::SeqCst));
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
fn publication_real_compensation_io_queue_releases_engine_and_retains_original_fee_until_cleanup() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    use cognivium_resource_governor::{IoClass, IoRequest, WorkloadId};
    let f = fixture();
    let gate = Arc::new(Gate::default());
    let entered = gate.clone();
    let counter = AtomicUsize::new(0);
    observe_wal_control(
        &f.provider,
        Arc::new(move |phase| {
            if counter.fetch_add(1, Ordering::SeqCst) == 0 {
                assert_eq!(phase, Phase::Decrypt);
                entered.enter();
                return Err(KeyProviderError::AccessDenied);
            }
            Ok(())
        }),
    );
    let runtime = f.runtime.clone();
    let builder = std::thread::spawn(move || execute(&runtime, "queued-publication-cleanup"));
    if !gate.wait() {
        gate.release();
        panic!(
            "publication never reached original WAL authentication: {:?}",
            builder.join()
        );
    }
    let mut held = Vec::new();
    for ordinal in 0..f.device_io.snapshot().unwrap().max_inflight_operations {
        match f.device_io.acquire(
            IoRequest::metadata(IoClass::Bulk, WorkloadId(98_000 + ordinal as u64)),
            Deadline::after(Duration::from_secs(5)),
        ) {
            Ok(permit) => held.push(permit),
            Err(error) => {
                drop(held);
                gate.release();
                panic!(
                    "cannot hold original compensation device: {error:?}; {:?}",
                    builder.join()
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
            "compensation never entered the actual metadata queue: {:?}",
            builder.join()
        );
    }
    let runtime = f.runtime.clone();
    let (send, receive) = mpsc::channel();
    let observer = std::thread::spawn(move || {
        let _ = send.send(runtime.metrics_snapshot().map(|metrics| {
            (
                metrics.ready,
                metrics.state_head,
                metrics.storage.prepared_write_pending,
                metrics.transaction_memory.used,
            )
        }));
    });
    let observed = receive.recv_timeout(Duration::from_secs(5));
    drop(held);
    observer.join().unwrap();
    let rejected = builder.join().unwrap();
    let (ready, head, pending, retained) = observed.unwrap().unwrap();
    assert!(
        ready && !pending && retained > 0,
        "{ready}/{pending}/{retained}"
    );
    assert_eq!(head, 5);
    assert!(rejected.is_err(), "{rejected:?}");
    // Successful physical quarantine also proves that the opened candidate's
    // reader lease was released before compensation acquired its namespace.
    assert_original(&f);
    observe_wal_control(&f.provider, Arc::new(|_| Ok(())));
    assert_eq!(
        execute(&f.runtime, "queued-publication-cleanup")
            .unwrap()
            .commit_seq,
        6
    );
}

#[test]
fn publication_real_compensation_error_and_original_provider_unwind_both_leave_recoverable_debt() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for unwind in [false, true] {
        let f = fixture();
        let account = f.runtime.test_reencryption_transaction_account().unwrap();
        let quarantine = f.directory.path().join("index-artifacts/quarantine");
        let saved = f
            .directory
            .path()
            .join("index-artifacts/quarantine-saved-for-test");
        let target = quarantine.clone();
        let original = saved.clone();
        let counter = AtomicUsize::new(0);
        observe_wal_control(
            &f.provider,
            Arc::new(move |_| {
                if counter.fetch_add(1, Ordering::SeqCst) == 0 {
                    // Replace only this fixture's physical compensation namespace.
                    // No provider mock substitutes for the resulting filesystem error.
                    std::fs::rename(&target, &original).unwrap();
                    std::fs::write(&target, b"block actual quarantine namespace").unwrap();
                    if unwind {
                        panic!("original publication provider unwind");
                    }
                    return Err(KeyProviderError::AccessDenied);
                }
                Ok(())
            }),
        );
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            execute(&f.runtime, "failed-publication-compensation")
        }));
        std::fs::remove_file(&quarantine).unwrap();
        std::fs::rename(&saved, &quarantine).unwrap();
        if unwind {
            let payload = result.unwrap_err();
            assert_eq!(
                payload.downcast_ref::<&str>(),
                Some(&"original publication provider unwind")
            );
        } else {
            let error = result.unwrap().unwrap_err();
            assert!(
                matches!(error, Error::RecoveryRequired { ref code, .. }
                if code == "ENCRYPTED_INDEX_COMPENSATION_FAILED"),
                "{error:?}"
            );
        }
        assert!(f.runtime.test_publication_fenced_even_if_engine_poisoned());
        assert!(!f.runtime.metrics_snapshot().unwrap().ready);
        assert_eq!(account.usage().used, 0);
        assert_eq!(f.runtime.heads().unwrap(), (5, 5, 5));
        assert_eq!(generation_count(f.directory.path()), 3);
        observe_wal_control(&f.provider, Arc::new(|_| Ok(())));
        let ReencryptionRuntimeFixture {
            runtime,
            directory,
            provider,
            ..
        } = f;
        drop(runtime);
        let mut config = DatabaseConfig::new(directory.path()).with_encryption(
            crate::engine::DatabaseEncryptionConfig::from_key_policy(
                DATABASE_ID,
                SECURITY_DOMAIN,
                BRIDGE_NEW_KEY_ID,
                vec![BRIDGE_OLD_KEY_ID.to_owned()],
            )
            .unwrap(),
        );
        config.wal.segment_bytes = 1024;
        let runtime = crate::engine::DatabaseRuntime::default()
            .with_encryption_key_provider(provider)
            .unwrap();
        let reopened = crate::engine::EncryptedDatabase::open(config, runtime).unwrap();
        assert_eq!(reopened.commit_seq().unwrap(), 5);
        assert_eq!(quarantine_count(directory.path()), 1);
        let response = reopened
            .build_index_generation("system", "failed-publication-compensation", &request())
            .unwrap();
        assert_eq!(
            (
                response.commit_seq,
                response.version,
                response.idempotent_replay
            ),
            (6, 4, false)
        );
    }
}
