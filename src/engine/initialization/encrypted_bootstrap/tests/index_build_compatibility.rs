//! Compatibility calls keep their original clocks and source account.
use super::kms::{Phase, observe};
use super::rebinding_open::Gate;
use super::*;
use cognivium_envelope_crypto::KeyProviderError;
use std::sync::{Mutex, atomic::AtomicUsize, mpsc};

fn execute(
    f: &crate::engine::initialization::encrypted_bootstrap::index_runtime::EncryptedDatabaseRuntime,
    key: &str,
) -> crate::engine::Result<cognivium_resource_api::ManagedWriteResponse> {
    f.build_index_generation(
        "system",
        key,
        &crate::model::IndexBuildRequest {
            index_id: "claim-fulltext".into(),
            provider: "builtin.bm25.paged".into(),
            config: paged_fulltext_config(),
        },
    )
}

fn phases() -> Vec<Phase> {
    let f = reencryption_runtime_fixture_for(ReencryptionTarget::Ready);
    let observed = Arc::new(Mutex::new(Vec::new()));
    let captured = observed.clone();
    observe(
        &f.provider,
        Arc::new(move |phase| {
            captured.lock().unwrap().push(phase);
            Ok(())
        }),
    );
    let response = execute(&f.runtime, "compatibility-inventory").unwrap();
    assert_eq!((response.commit_seq, response.version), (5, 4));
    let phases = observed.lock().unwrap().clone();
    assert_eq!(
        phases.len(),
        18,
        "all original Index KMS phases: {phases:?}"
    );
    assert!(phases.contains(&Phase::Generate) && phases.contains(&Phase::Decrypt));
    eprintln!(
        "compatibility actual_IndexKMS_phases={} inventory={phases:?}",
        phases.len()
    );
    phases
}

#[test]
fn compatibility_build_every_index_kms_phase_releases_engine_and_catches_up_writer() {
    for (offset, phase) in phases().into_iter().enumerate() {
        let f = reencryption_runtime_fixture_for(ReencryptionTarget::Ready);
        let id = IndexId::parse("claim-fulltext").unwrap();
        let old = f.runtime.active_index_for_test(&id).unwrap().unwrap();
        let gate = Arc::new(Gate::default());
        let entered = gate.clone();
        let count = AtomicUsize::new(0);
        observe(
            &f.provider,
            Arc::new(move |actual| {
                if count.fetch_add(1, Ordering::SeqCst) == offset {
                    assert_eq!(actual, phase);
                    entered.enter();
                }
                Ok(())
            }),
        );
        let runtime = f.runtime.clone();
        let builder = std::thread::spawn(move || execute(&runtime, "paused-compatibility"));
        if !gate.wait() {
            gate.release();
            panic!(
                "compatibility phase={offset}/{phase:?} not reached: {:?}",
                builder.join()
            );
        }
        let (send, receive) = mpsc::channel();
        let runtime = f.runtime.clone();
        let writer = std::thread::spawn(move || {
            let metrics = runtime
                .metrics_snapshot()
                .map(|m| (m.state_head, m.storage.prepared_write_pending));
            let result = runtime.ingest(
                "tenant-live-set",
                "compatibility-independent",
                crate::engine::tests::input(),
            );
            let _ = send.send((metrics, result));
        });
        let concurrent = receive.recv_timeout(Duration::from_secs(5));
        // Always release and join before asserting a lock counterexample.
        gate.release();
        writer.join().unwrap();
        let built = builder.join().unwrap();
        let (metrics, result) = concurrent.unwrap_or_else(|error| {
            panic!("compatibility phase={}/{phase:?} original_five_seconds={error:?} late={:?} built={built:?}", offset+1, receive.try_recv());
        });
        assert_eq!(metrics.unwrap(), (4, false));
        assert_eq!(result.unwrap().commit_seq, 5);
        let built = built.unwrap();
        assert_eq!((built.commit_seq, built.version), (6, 4));
        let ready = f
            .runtime
            .index_generation_snapshot("system", "claim-fulltext", Some(Generation(4)))
            .unwrap()
            .unwrap();
        assert_eq!(ready.state, LifecycleState::Ready);
        assert_eq!(
            (ready.target_seq, ready.base_seq, ready.delta_seq),
            (6, 4, 6)
        );
        let active = f.runtime.active_index_for_test(&id).unwrap().unwrap();
        assert!(Arc::ptr_eq(&old, &active));
        assert_eq!(active.watermark().delta_seq, CommitSeq(6));
        assert_eq!(f.runtime.heads().unwrap(), (6, 6, 6));
        assert_eq!(
            f.runtime
                .metrics_snapshot()
                .unwrap()
                .transaction_memory
                .used,
            0
        );
        assert_eq!(quarantine_count(f.directory.path()), 0);
    }
}

fn assert_original(
    f: &ReencryptionRuntimeFixture,
    old: &Arc<dyn MutableIndex>,
    source_baseline: usize,
) {
    assert_eq!(f.runtime.heads().unwrap(), (4, 4, 4));
    assert!(Arc::ptr_eq(
        old,
        &f.runtime
            .active_index_for_test(&IndexId::parse("claim-fulltext").unwrap())
            .unwrap()
            .unwrap()
    ));
    let metrics = f.runtime.metrics_snapshot().unwrap();
    assert_eq!(metrics.transaction_memory.used, 0);
    assert_eq!(metrics.index_provider.memory.used, source_baseline);
    assert!(!metrics.storage.prepared_write_pending);
    assert_eq!(generation_count(f.directory.path()), 2);
    assert!(
        f.runtime
            .index_generation_snapshot("system", "claim-fulltext", Some(Generation(4)))
            .unwrap()
            .is_none()
    );
}

#[test]
fn compatibility_build_each_index_key_denial_refunds_original_accounts_and_retries() {
    for (offset, phase) in phases().into_iter().enumerate() {
        let f = reencryption_runtime_fixture_for(ReencryptionTarget::Ready);
        let account = f.runtime.test_index_source_account().unwrap();
        let baseline = account.usage().used;
        let old = f
            .runtime
            .active_index_for_test(&IndexId::parse("claim-fulltext").unwrap())
            .unwrap()
            .unwrap();
        let count = AtomicUsize::new(0);
        observe(
            &f.provider,
            Arc::new(move |actual| {
                if count.fetch_add(1, Ordering::SeqCst) == offset {
                    assert_eq!(actual, phase);
                    return Err(KeyProviderError::AccessDenied);
                }
                Ok(())
            }),
        );
        let result = execute(&f.runtime, "denied-compatibility");
        assert!(
            result.is_err(),
            "phase={}/{phase:?}: {result:?}",
            offset + 1
        );
        assert_original(&f, &old, baseline);
        assert_eq!(account.usage().used, baseline);
        observe(&f.provider, Arc::new(|_| Ok(())));
        let retried = execute(&f.runtime, "denied-compatibility").unwrap();
        assert_eq!((retried.commit_seq, retried.version), (5, 4));
        assert_eq!(account.usage().used, baseline);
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
fn compatibility_build_each_index_unwind_keeps_engine_healthy_and_build_reopen_barrier() {
    for (offset, phase) in phases().into_iter().enumerate() {
        let f = reencryption_runtime_fixture_for(ReencryptionTarget::Ready);
        let account = f.runtime.test_index_source_account().unwrap();
        let baseline = account.usage().used;
        let old = f
            .runtime
            .active_index_for_test(&IndexId::parse("claim-fulltext").unwrap())
            .unwrap()
            .unwrap();
        let count = AtomicUsize::new(0);
        observe(
            &f.provider,
            Arc::new(move |actual| {
                if count.fetch_add(1, Ordering::SeqCst) == offset {
                    assert_eq!(actual, phase);
                    panic!("compatibility Index unwind phase={}/{phase:?}", offset + 1);
                }
                Ok(())
            }),
        );
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| execute(
                &f.runtime,
                "unwind-compatibility"
            )))
            .is_err()
        );
        assert_original(&f, &old, baseline);
        observe(&f.provider, Arc::new(|_| Ok(())));
        assert!(
            matches!(execute(&f.runtime, "unwind-compatibility"), Err(Error::RecoveryRequired {ref code, ..}) if code == "ENCRYPTED_INDEX_BUILD_POISONED")
        );
        assert_eq!(
            f.runtime
                .ingest(
                    "tenant-live-set",
                    "after-compatibility-unwind",
                    crate::engine::tests::input()
                )
                .unwrap()
                .commit_seq,
            5
        );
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
fn compatibility_build_original_account_pressure_and_replay_precede_index_kms() {
    for source_pressure in [false, true] {
        let f = reencryption_runtime_fixture_for(ReencryptionTarget::Ready);
        let transaction = f.runtime.test_reencryption_transaction_account().unwrap();
        let source = f.runtime.test_index_source_account().unwrap();
        let original = if source_pressure {
            &source
        } else {
            &transaction
        };
        let baseline = original.usage().used;
        let pressure = original
            .reserve(original.usage().limit - baseline - 1)
            .unwrap();
        let count = Arc::new(AtomicUsize::new(0));
        let observed = count.clone();
        observe(
            &f.provider,
            Arc::new(move |_| {
                observed.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }),
        );
        let result = execute(&f.runtime, "pressured-compatibility");
        assert!(
            matches!(result, Err(Error::Backpressure { ref code, .. }) if matches!(code.as_str(), "MEMORY_BUDGET_EXCEEDED" | "INDEX_MEMORY" | "AUTHORITY_RETRIEVAL_MEMORY")),
            "source={source_pressure}: {result:?}"
        );
        assert_eq!(count.load(Ordering::SeqCst), 0);
        assert_eq!(original.usage().used, original.usage().limit - 1);
        assert_eq!(f.runtime.heads().unwrap(), (4, 4, 4));
        assert_eq!(quarantine_count(f.directory.path()), 0);
        drop(pressure);
        assert_eq!(original.usage().used, baseline);
        let committed = execute(&f.runtime, "pressured-compatibility").unwrap();
        assert_eq!((committed.commit_seq, committed.version), (5, 4));

        let source_baseline = source.usage().used;
        let transaction_pressure = transaction.reserve(transaction.usage().limit - 1).unwrap();
        let source_pressure = source
            .reserve(source.usage().limit - source_baseline - 1)
            .unwrap();
        count.store(0, Ordering::SeqCst);
        let observed = count.clone();
        observe(
            &f.provider,
            Arc::new(move |_| {
                observed.fetch_add(1, Ordering::SeqCst);
                Err(KeyProviderError::AccessDenied)
            }),
        );
        let replay = execute(&f.runtime, "pressured-compatibility").unwrap();
        assert!(replay.idempotent_replay);
        assert_eq!(
            (
                replay.id,
                replay.version,
                replay.commit_seq,
                replay.trace_id
            ),
            (
                committed.id,
                committed.version,
                committed.commit_seq,
                committed.trace_id
            )
        );
        assert_eq!(count.load(Ordering::SeqCst), 0);
        assert_eq!(f.runtime.heads().unwrap(), (5, 5, 5));
        drop((transaction_pressure, source_pressure));
        assert_eq!(source.usage().used, source_baseline);
        assert_eq!(transaction.usage().used, 0);
    }
}
