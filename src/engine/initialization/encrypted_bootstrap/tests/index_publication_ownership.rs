//! Preserve captured publication owners across real external WAL key work.
use super::*;

#[test]
fn publication_wal_window_refuses_changed_store_and_registry_before_handoff_then_retries() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for online in [false, true] {
        for registry in [false, true] {
            let f = fixture();
            let foreign = fixture();
            let caller = Caller::new(&f, online);
            let gate = Arc::new(Gate::default());
            let entered = gate.clone();
            let counter = AtomicUsize::new(0);
            observe_wal_control(
                &f.provider,
                Arc::new(move |phase| {
                    if counter.fetch_add(1, Ordering::SeqCst) == 0 {
                        assert_eq!(phase, Phase::Decrypt);
                        entered.enter();
                    }
                    Ok(())
                }),
            );
            let runtime = f.runtime.clone();
            let worker_caller = caller.clone();
            let builder =
                std::thread::spawn(move || worker_caller.execute(&runtime, "owner-publication"));
            if !gate.wait() {
                gate.release();
                panic!("owner WAL pause not reached: {:?}", builder.join());
            }
            let original = f
                .runtime
                .test_swap_publication_owner_from(&foreign.runtime, registry);
            gate.release();
            let built = builder.join().unwrap();
            f.runtime
                .test_restore_publication_owner(original.unwrap())
                .unwrap();
            assert!(
                matches!(built, Err(Error::Backpressure { ref code, .. })
                if code == "ENCRYPTED_INDEX_PUBLICATION_OWNERS_CHANGED"),
                "online={online}, registry={registry}: {built:?}"
            );
            assert_original(&f);
            assert_eq!(caller.source.usage().used, 0);
            assert_eq!(foreign.runtime.heads().unwrap(), (5, 5, 5));
            assert_eq!(generation_count(foreign.directory.path()), 2);
            assert_eq!(quarantine_count(foreign.directory.path()), 0);
            observe_wal_control(&f.provider, Arc::new(|_| Ok(())));
            let response = caller.execute(&f.runtime, "owner-publication").unwrap();
            assert_eq!((response.commit_seq, response.version), (6, 4));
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
}

#[test]
fn publication_actual_ticket_replay_wins_original_parent_pressure_and_keeps_catalog_owned_physical_files()
 {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    use crate::engine::encrypted_index_commit::PublicationFault;
    let f = fixture();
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
                "cached ticket must not invoke provider under original full account"
            );
            seen.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }),
    );
    let response = f
        .runtime
        .test_build_publication_commit(
            "actual-ticket-replay",
            &request(),
            PublicationFault::ReplayOriginalTicket,
        )
        .unwrap();
    assert!(
        calls.load(Ordering::SeqCst) > 0,
        "competing record must use real WAL keys"
    );
    assert_eq!(
        (
            response.commit_seq,
            response.version,
            response.idempotent_replay
        ),
        (6, 4, true)
    );
    assert_eq!(account.usage().used, 0);
    assert_eq!(f.runtime.heads().unwrap(), (6, 6, 6));
    assert!(f.runtime.metrics_snapshot().unwrap().ready);
    assert_eq!(generation_count(f.directory.path()), 3);
    assert_eq!(quarantine_count(f.directory.path()), 0);
    assert!(
        f.runtime
            .index_generation_snapshot("system", "claim-fulltext", Some(Generation(4)))
            .unwrap()
            .is_some()
    );
    let record = f.runtime.test_integration_record(6).unwrap();
    assert_eq!(record.audit.id, response.trace_id);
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
    assert_eq!(reopened.commit_seq().unwrap(), 6);
    let replay = reopened
        .build_index_generation("system", "actual-ticket-replay", &request())
        .unwrap();
    assert_eq!(
        (
            replay.commit_seq,
            replay.version,
            replay.idempotent_replay,
            replay.trace_id
        ),
        (6, 4, true, response.trace_id)
    );
    assert_eq!(quarantine_count(directory.path()), 0);
    assert_eq!(
        reopened
            .ingest(
                "after-ticket-replay",
                "continue",
                crate::engine::tests::input()
            )
            .unwrap()
            .commit_seq,
        7
    );
}
