//! Observe actual public-profile Index KMS, including the final receipt open.
use super::kms::{Phase, observe};
use super::rebinding_open::Gate;
use super::*;
use cognivium_envelope_crypto::KeyProviderError;
use std::sync::{Mutex, atomic::AtomicUsize, mpsc};

struct Caller {
    source_memory: SharedMemoryBudget,
    maximum_source_bytes: u64,
    maximum_source_work: usize,
    timeout: Duration,
}
impl Caller {
    fn new(f: &ReencryptionRuntimeFixture) -> Self {
        // The fixture keeps the public owner's configured limits, with one
        // caller source account retained across the whole genuine request.
        let config = DatabaseConfig::new(f.directory.path());
        let maximum_source_bytes = config.index_scrub_io_budget_bytes;
        Self {
            source_memory: SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes),
            maximum_source_bytes,
            maximum_source_work: usize::try_from(maximum_source_bytes).unwrap_or(usize::MAX),
            timeout: Duration::from_millis(config.index_scrub_timeout_millis),
        }
    }
    fn execute(
        &self,
        runtime: &crate::engine::initialization::encrypted_bootstrap::index_runtime::EncryptedDatabaseRuntime,
        key: &str,
    ) -> crate::engine::Result<cognivium_resource_api::ManagedWriteResponse> {
        runtime.build_index_generation_online(
            "system",
            key,
            &crate::model::IndexBuildRequest {
                index_id: "claim-fulltext".into(),
                provider: "builtin.bm25.paged".into(),
                config: paged_fulltext_config(),
            },
            &self.source_memory,
            self.maximum_source_work,
            self.maximum_source_bytes,
            Deadline::after(self.timeout),
        )
    }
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
    let caller = Caller::new(&f);
    let response = caller.execute(&f.runtime, "build-open-inventory").unwrap();
    assert_eq!((response.commit_seq, response.version), (5, 4));
    assert_eq!(caller.source_memory.usage().used, 0);
    let phases = observed.lock().unwrap().clone();
    assert!(phases.contains(&Phase::Generate) && phases.contains(&Phase::Decrypt));
    eprintln!(
        "build-open actual_IndexKMS_phases={} inventory={phases:?}",
        phases.len()
    );
    phases
}

#[test]
fn online_build_every_actual_index_kms_phase_releases_engine_and_catches_up_writer() {
    for (offset, phase) in phases().into_iter().enumerate() {
        let f = reencryption_runtime_fixture_for(ReencryptionTarget::Ready);
        let id = IndexId::parse("claim-fulltext").unwrap();
        let old = f.runtime.active_index_for_test(&id).unwrap().unwrap();
        let caller = Caller::new(&f);
        let source_memory = caller.source_memory.clone();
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
        let builder = std::thread::spawn(move || caller.execute(&runtime, "paused-online-build"));
        if !gate.wait() {
            gate.release();
            panic!(
                "build phase={offset}/{phase:?} not reached: {:?}",
                builder.join()
            );
        }
        let (send, receive) = mpsc::channel();
        let runtime = f.runtime.clone();
        let writer = std::thread::spawn(move || {
            let started = std::time::Instant::now();
            let metrics = runtime
                .metrics_snapshot()
                .map(|m| (m.state_head, m.storage.prepared_write_pending));
            let metrics_ms = started.elapsed().as_millis();
            let result = runtime.ingest(
                "tenant-live-set",
                "online-build-independent",
                crate::engine::tests::input(),
            );
            let _ = send.send((metrics, metrics_ms, result, started.elapsed().as_millis()));
        });
        let concurrent = receive.recv_timeout(Duration::from_secs(5));
        gate.release();
        writer.join().unwrap();
        let built = builder.join().unwrap();
        let (metrics, metrics_ms, result, elapsed_ms) = concurrent.unwrap_or_else(|error| {
            panic!(
                "build-open phase={}/{phase:?} five_seconds={error:?} late={:?} built={built:?}",
                offset + 1,
                receive.try_recv()
            );
        });
        assert_eq!(
            metrics.unwrap(),
            (4, false),
            "phase={}/{phase:?} metrics_ms={metrics_ms}",
            offset + 1
        );
        assert_eq!(
            result.unwrap().commit_seq,
            5,
            "phase={}/{phase:?} elapsed_ms={elapsed_ms}",
            offset + 1
        );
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
        assert_eq!(f.runtime.heads().unwrap(), (6, 6, 6));
        let active = f.runtime.active_index_for_test(&id).unwrap().unwrap();
        assert!(Arc::ptr_eq(&old, &active));
        assert_eq!(active.watermark().delta_seq, CommitSeq(6));
        assert_eq!(
            f.runtime
                .metrics_snapshot()
                .unwrap()
                .transaction_memory
                .used,
            0
        );
        assert_eq!(source_memory.usage().used, 0);
        assert_eq!(quarantine_count(f.directory.path()), 0);
    }
}

fn assert_original(f: &ReencryptionRuntimeFixture, caller: &Caller, old: &Arc<dyn MutableIndex>) {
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
    assert!(!metrics.storage.prepared_write_pending);
    assert_eq!(caller.source_memory.usage().used, 0);
    assert_eq!(generation_count(f.directory.path()), 2);
    assert!(
        f.runtime
            .index_generation_snapshot("system", "claim-fulltext", Some(Generation(4)))
            .unwrap()
            .is_none()
    );
}

#[test]
fn online_build_each_index_key_denial_refunds_and_retries_original_generation() {
    for (offset, phase) in phases().into_iter().enumerate() {
        let f = reencryption_runtime_fixture_for(ReencryptionTarget::Ready);
        let caller = Caller::new(&f);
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
        let result = caller.execute(&f.runtime, "denied-online-build");
        assert!(
            result.is_err(),
            "phase={}/{phase:?}: {result:?}",
            offset + 1
        );
        assert_original(&f, &caller, &old);
        observe(&f.provider, Arc::new(|_| Ok(())));
        let retried = caller.execute(&f.runtime, "denied-online-build").unwrap();
        assert_eq!((retried.commit_seq, retried.version), (5, 4));
        assert_eq!(caller.source_memory.usage().used, 0);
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
fn online_build_each_index_unwind_releases_engine_and_preserves_build_reopen_contract() {
    for (offset, phase) in phases().into_iter().enumerate() {
        let f = reencryption_runtime_fixture_for(ReencryptionTarget::Ready);
        let caller = Caller::new(&f);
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
                    panic!(
                        "online Index provider unwind phase={}/{phase:?}",
                        offset + 1
                    );
                }
                Ok(())
            }),
        );
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                caller.execute(&f.runtime, "unwind-online-build")
            }))
            .is_err()
        );
        assert_original(&f, &caller, &old);
        observe(&f.provider, Arc::new(|_| Ok(())));
        assert!(matches!(caller.execute(&f.runtime, "unwind-online-build"),
            Err(Error::RecoveryRequired { ref code, .. }) if code == "ENCRYPTED_INDEX_BUILD_POISONED"));
        // The separate build serializer keeps its existing reopen requirement;
        // a genuine independent Engine commit remains healthy after unwind.
        assert_eq!(
            f.runtime
                .ingest(
                    "tenant-live-set",
                    "after-build-unwind",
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
fn online_build_original_transaction_pressure_precedes_index_kms_and_retries() {
    let f = reencryption_runtime_fixture_for(ReencryptionTarget::Ready);
    let caller = Caller::new(&f);
    let account = f.runtime.test_reencryption_transaction_account().unwrap();
    let pressure = account.reserve(account.usage().limit - 1).unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let observed = count.clone();
    observe(
        &f.provider,
        Arc::new(move |_| {
            observed.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }),
    );
    let result = caller.execute(&f.runtime, "pressured-online-build");
    assert!(
        matches!(result, Err(Error::Backpressure { ref code, .. }) if code == "MEMORY_BUDGET_EXCEEDED"),
        "{result:?}"
    );
    assert_eq!(count.load(Ordering::SeqCst), 0);
    assert_eq!(account.usage().used, account.usage().limit - 1);
    assert_eq!(caller.source_memory.usage().used, 0);
    assert_eq!(f.runtime.heads().unwrap(), (4, 4, 4));
    assert_eq!(quarantine_count(f.directory.path()), 0);
    drop(pressure);
    assert_eq!(account.usage().used, 0);
    let retry = caller
        .execute(&f.runtime, "pressured-online-build")
        .unwrap();
    assert_eq!((retry.commit_seq, retry.version), (5, 4));
    assert_eq!(account.usage().used, 0);
}

#[test]
fn online_build_success_replay_precedes_source_planning_and_all_provider_calls() {
    let f = reencryption_runtime_fixture_for(ReencryptionTarget::Ready);
    let caller = Caller::new(&f);
    let committed = caller.execute(&f.runtime, "replayed-online-build").unwrap();
    assert!(!committed.idempotent_replay);
    let account = f.runtime.test_reencryption_transaction_account().unwrap();
    let pressure = account.reserve(account.usage().limit - 1).unwrap();
    let source_pressure = caller
        .source_memory
        .reserve(caller.source_memory.usage().limit - 1)
        .unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let observed = count.clone();
    observe(
        &f.provider,
        Arc::new(move |_| {
            observed.fetch_add(1, Ordering::SeqCst);
            Err(KeyProviderError::AccessDenied)
        }),
    );
    let replay = caller.execute(&f.runtime, "replayed-online-build").unwrap();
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
    drop((pressure, source_pressure));
    assert_eq!(account.usage().used, 0);
    assert_eq!(caller.source_memory.usage().used, 0);
}
