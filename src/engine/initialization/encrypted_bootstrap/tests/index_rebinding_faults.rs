//! Real native producer failures, never a fabricated durable record success.
use super::*;
use crate::engine::encrypted_index_commit::RebindingFault;
use cognivium_envelope_crypto::{KeyProviderError, ObjectKind};
use std::sync::atomic::AtomicBool;

#[test]
fn rebind_each_actual_wal_key_denial_refunds_old_owner_and_exact_generation_retries() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for kind in Kind::ALL {
        for (offset, phase) in phases(kind).into_iter().enumerate() {
            let f = kind.fixture();
            let id = IndexId::parse("claim-fulltext").unwrap();
            let active = f.runtime.active_index_for_test(&id).unwrap().unwrap();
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
            let result = f
                .runtime
                .reencrypt_index_generation_once(&id, f.target_generation);
            assert!(
                reached.load(Ordering::SeqCst),
                "{kind:?}/{offset}/{phase:?}"
            );
            assert!(result.is_err(), "{kind:?}/{offset}/{phase:?}: {result:?}");
            assert_original(&f, head, &active);
            observe_wal_control(&f.provider, Arc::new(|_| Ok(())));
            let retry = f
                .runtime
                .reencrypt_index_generation_once(&id, f.target_generation)
                .unwrap();
            assert!(retry.migrated);
            assert_eq!(retry.commit_seq, Some(head + 1));
            assert_eq!(retry.active_handle_replaced, matches!(kind, Kind::Active));
            assert_eq!(f.runtime.heads().unwrap(), (head + 1, head + 1, head + 1));
        }
    }
}

#[test]
fn rebind_each_actual_wal_provider_unwind_refunds_without_poisoning_engine() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for kind in Kind::ALL {
        for (offset, phase) in phases(kind).into_iter().enumerate() {
            let f = kind.fixture();
            let id = IndexId::parse("claim-fulltext").unwrap();
            let head = f.runtime.heads().unwrap().0;
            let active = f.runtime.active_index_for_test(&id).unwrap().unwrap();
            let reached = Arc::new(AtomicBool::new(false));
            let seen = reached.clone();
            let calls = AtomicUsize::new(0);
            observe_wal_control(
                &f.provider,
                Arc::new(move |actual| {
                    if calls.fetch_add(1, Ordering::SeqCst) == offset {
                        assert_eq!(actual, phase);
                        seen.store(true, Ordering::SeqCst);
                        panic!("original rebinding WAL provider unwind");
                    }
                    Ok(())
                }),
            );
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                f.runtime
                    .reencrypt_index_generation_once(&id, f.target_generation)
            }));
            assert!(
                reached.load(Ordering::SeqCst),
                "{kind:?}/{offset}/{phase:?}"
            );
            let payload = result.unwrap_err();
            assert_eq!(
                payload.downcast_ref::<&str>(),
                Some(&"original rebinding WAL provider unwind")
            );
            assert_original(&f, head, &active);
            observe_wal_control(&f.provider, Arc::new(|_| Ok(())));
            assert_eq!(
                f.runtime
                    .reencrypt_index_generation_once(&id, f.target_generation)
                    .unwrap()
                    .commit_seq,
                Some(head + 1)
            );
        }
    }
}

#[test]
fn rebind_native_factory_rejects_wrong_operation_receipt_and_missing_active_before_wal() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for kind in Kind::ALL {
        for fault in [
            RebindingFault::WrongOperation,
            RebindingFault::WrongReceipt,
            RebindingFault::MissingActivePreparation,
        ] {
            if fault == RebindingFault::MissingActivePreparation && !matches!(kind, Kind::Active) {
                continue;
            }
            let f = kind.fixture();
            let id = IndexId::parse("claim-fulltext").unwrap();
            let head = f.runtime.heads().unwrap().0;
            let active = f.runtime.active_index_for_test(&id).unwrap().unwrap();
            let count = Arc::new(AtomicUsize::new(0));
            let seen = count.clone();
            observe_wal_control(
                &f.provider,
                Arc::new(move |_| {
                    seen.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                }),
            );
            let result = f
                .runtime
                .test_rebinding_commit_fault(&id, f.target_generation, fault);
            assert!(result.is_err(), "{kind:?}/{fault:?}: {result:?}");
            assert_eq!(
                count.load(Ordering::SeqCst),
                0,
                "must reject before any WAL key work"
            );
            assert_original(&f, head, &active);
            assert_eq!(
                f.runtime
                    .reencrypt_index_generation_once(&id, f.target_generation)
                    .unwrap()
                    .commit_seq,
                Some(head + 1)
            );
        }
    }
}

#[test]
fn rebind_final_local_tail_calls_no_provider_after_original_authentication() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for kind in Kind::ALL {
        let total = phases(kind).len();
        let f = kind.fixture();
        let forbidden = Arc::new(AtomicBool::new(false));
        let last = forbidden.clone();
        let calls = AtomicUsize::new(0);
        type Hook = dyn Fn(&[u8; KMS_CONTEXT_BYTES]) + Send + Sync;
        let hook: Arc<Hook> = Arc::new(move |context| {
            assert!(
                !last.load(Ordering::SeqCst),
                "provider after final rebinding authentication"
            );
            if matches!(context[KMS_CONTEXT_BYTES-1], n if n == ObjectKind::Wal as u8 || n == ObjectKind::Control as u8)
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
        assert!(
            f.runtime
                .reencrypt_index_generation_once(
                    &IndexId::parse("claim-fulltext").unwrap(),
                    f.target_generation
                )
                .unwrap()
                .migrated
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
fn rebind_actual_handoff_errors_unwind_sticky_fence_and_authenticated_reopen() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for kind in Kind::ALL {
        for fault in [
            RebindingFault::AfterArtifactHandoff,
            RebindingFault::MissingRotationAuthority,
            RebindingFault::AfterWalAppend,
            RebindingFault::AfterStateApply,
            RebindingFault::UnwindAfterArtifactHandoff,
            RebindingFault::UnwindAfterStateApply,
        ] {
            let f = kind.fixture();
            let id = IndexId::parse("claim-fulltext").unwrap();
            let generation = f.target_generation;
            let before = f
                .runtime
                .index_generation_snapshot("system", id.as_str(), Some(generation))
                .unwrap()
                .unwrap();
            let head = f.runtime.heads().unwrap().0;
            let dependencies_before = f
                .runtime
                .key_dependency_snapshot()
                .unwrap()
                .index_historical_generations;
            let account = f.runtime.test_reencryption_transaction_account().unwrap();
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                f.runtime
                    .test_rebinding_commit_fault(&id, generation, fault)
            }));
            if matches!(
                fault,
                RebindingFault::UnwindAfterArtifactHandoff | RebindingFault::UnwindAfterStateApply
            ) {
                assert!(result.is_err(), "{kind:?}/{fault:?}: {result:?}");
            } else {
                assert!(
                    matches!(result, Ok(Err(Error::RecoveryRequired { .. }))),
                    "{kind:?}/{fault:?}: {result:?}"
                );
            }
            assert!(f.runtime.test_publication_fenced_even_if_engine_poisoned());
            assert_eq!(account.usage().used, 0);
            assert_eq!(quarantine_count(f.directory.path()), 0);
            assert!(matches!(
                f.runtime
                    .ingest("fenced-rebind", "blocked", crate::engine::tests::input()),
                Err(Error::RecoveryRequired { .. })
            ));
            let before_wal = matches!(
                fault,
                RebindingFault::AfterArtifactHandoff
                    | RebindingFault::MissingRotationAuthority
                    | RebindingFault::UnwindAfterArtifactHandoff
            );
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
            let committed_head = if before_wal { head } else { head + 1 };
            assert_eq!(reopened.commit_seq().unwrap(), committed_head);
            let after = reopened
                .index_generation("system", id.as_str(), generation.0)
                .unwrap()
                .unwrap();
            assert_eq!(
                after, before,
                "physical rebind preserves logical Catalog metadata"
            );
            assert_eq!(
                reopened
                    .key_dependency_snapshot()
                    .unwrap()
                    .index_historical_generations,
                dependencies_before - u64::from(!before_wal)
            );
            assert_eq!(
                reopened
                    .ingest(
                        "after-rebind-recovery",
                        "continue",
                        crate::engine::tests::input()
                    )
                    .unwrap()
                    .commit_seq,
                committed_head + 1
            );
        }
    }
}
