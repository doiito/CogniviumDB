//! Real detached-ticket replay and same-capacity foreign-account rejection.
use super::*;
use crate::engine::encrypted_index_commit::RebindingFault;

#[test]
fn rebind_actual_original_ticket_replay_wins_parent_pressure_and_protects_owned_revision() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for kind in Kind::ALL {
        let f = kind.fixture();
        let id = IndexId::parse("claim-fulltext").unwrap();
        let head = f.runtime.heads().unwrap().0;
        let before = f
            .runtime
            .index_generation_snapshot("system", id.as_str(), Some(f.target_generation))
            .unwrap()
            .unwrap();
        let dependencies = f
            .runtime
            .key_dependency_snapshot()
            .unwrap()
            .index_historical_generations;
        let account = f.runtime.test_reencryption_transaction_account().unwrap();
        let observed = account.clone();
        let calls = Arc::new(AtomicUsize::new(0));
        let seen = calls.clone();
        observe_wal_control(
            &f.provider,
            Arc::new(move |_| {
                let usage = observed.usage();
                assert_ne!(
                    usage.used, usage.limit,
                    "cached original ticket must not call provider under full original account"
                );
                seen.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }),
        );
        let response = f
            .runtime
            .test_rebinding_commit_fault(
                &id,
                f.target_generation,
                RebindingFault::ReplayOriginalTicket,
            )
            .unwrap();
        assert!(
            calls.load(Ordering::SeqCst) > 0,
            "competing native record must use actual WAL authentication"
        );
        assert_eq!(response.commit_seq, Some(head + 1));
        assert!(response.migrated);
        assert_eq!(
            response.active_handle_replaced,
            matches!(kind, Kind::Active)
        );
        assert_eq!(account.usage().used, 0);
        assert_eq!(f.runtime.heads().unwrap(), (head + 1, head + 1, head + 1));
        assert!(f.runtime.metrics_snapshot().unwrap().ready);
        assert_eq!(quarantine_count(f.directory.path()), 0);
        assert_eq!(
            f.runtime
                .index_generation_snapshot("system", id.as_str(), Some(f.target_generation))
                .unwrap()
                .unwrap(),
            before
        );
        assert_eq!(
            f.runtime
                .key_dependency_snapshot()
                .unwrap()
                .index_historical_generations,
            dependencies - 1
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
        assert_eq!(reopened.commit_seq().unwrap(), head + 1);
        assert_eq!(
            reopened
                .index_generation("system", id.as_str(), before.generation)
                .unwrap()
                .unwrap(),
            before
        );
        assert_eq!(
            reopened
                .key_dependency_snapshot()
                .unwrap()
                .index_historical_generations,
            dependencies - 1
        );
        assert_eq!(
            reopened
                .ingest(
                    "after-rebind-replay",
                    "continue",
                    crate::engine::tests::input()
                )
                .unwrap()
                .commit_seq,
            head + 2
        );
    }
}

#[test]
fn rebind_actual_final_refuses_foreign_account_after_wal_authentication_and_retries() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for kind in Kind::ALL {
        let f = kind.fixture();
        let id = IndexId::parse("claim-fulltext").unwrap();
        let head = f.runtime.heads().unwrap().0;
        let active = f.runtime.active_index_for_test(&id).unwrap().unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let seen = calls.clone();
        observe_wal_control(
            &f.provider,
            Arc::new(move |_| {
                seen.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }),
        );
        let result = f.runtime.test_rebinding_commit_fault(
            &id,
            f.target_generation,
            RebindingFault::ForeignFinalAccount,
        );
        assert!(
            calls.load(Ordering::SeqCst) > 0,
            "must reach real WAL preparation before negative account fixture"
        );
        assert!(
            matches!(result, Err(Error::Backpressure { ref code, .. }) if code == "ENCRYPTED_INDEX_COMMIT_STALE"),
            "{kind:?}: {result:?}"
        );
        assert_original(&f, head, &active);
        let retried = f
            .runtime
            .reencrypt_index_generation_once(&id, f.target_generation)
            .unwrap();
        assert_eq!(retried.commit_seq, Some(head + 1));
        assert_eq!(retried.active_handle_replaced, matches!(kind, Kind::Active));
        assert_eq!(f.runtime.heads().unwrap(), (head + 1, head + 1, head + 1));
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
