//! Real lifecycle producers at their actual WAL/Control provider boundary.
use super::kms::Phase;
use super::rebinding_open::Gate;
use super::*;
use crate::engine::test_native_wait::native_task_wait;
use cognivium_envelope_crypto::{KeyProviderError, ObjectKind};
use std::sync::{Mutex, atomic::AtomicUsize, mpsc};
#[path = "index_transition_pressure.rs"]
mod pressure;

#[derive(Clone, Copy, Debug)]
enum Kind {
    Activate,
    Rollback,
}
impl Kind {
    const ALL: [Self; 2] = [Self::Activate, Self::Rollback];
    fn fixture(self) -> ReencryptionRuntimeFixture {
        let fixture = reencryption_runtime_fixture_with_wal(
            match self {
                Self::Activate => ReencryptionTarget::Ready,
                Self::Rollback => ReencryptionTarget::Retired,
            },
            false,
            crate::engine::DEFAULT_INDEX_REENCRYPTION_IO_BUDGET_BYTES,
            Some(1024),
        );
        // Reopen starts with an empty current writer. Fill it with a genuine
        // committed record before observing the next lifecycle's rotation.
        let mut input = crate::engine::tests::input();
        input.text = "actual lifecycle rotation predecessor ".repeat(128);
        assert_eq!(
            fixture
                .runtime
                .ingest("rotation-predecessor", "fill-current", input)
                .unwrap()
                .commit_seq,
            self.head()
        );
        fixture
    }
    fn head(self) -> u64 {
        match self {
            Self::Activate => 5,
            Self::Rollback => 6,
        }
    }
    fn execute(
        self,
        runtime: &crate::engine::initialization::encrypted_bootstrap::index_runtime::EncryptedDatabaseRuntime,
        key: &str,
    ) -> crate::engine::Result<cognivium_resource_api::ManagedWriteResponse> {
        match self {
            Self::Activate => runtime.activate_index_generation(
                "system",
                "claim-fulltext",
                key,
                &crate::model::IndexActivationRequest {
                    generation: 3,
                    expected_active_generation: Some(2),
                },
            ),
            Self::Rollback => runtime.rollback_index_generation(
                "system",
                "claim-fulltext",
                key,
                &crate::model::IndexRollbackRequest {
                    target_generation: 2,
                    expected_active_generation: 3,
                },
            ),
        }
    }
}
type Hook = dyn Fn(Phase) -> std::result::Result<(), KeyProviderError> + Send + Sync;
type ContextHook = dyn Fn(&[u8; KMS_CONTEXT_BYTES]) + Send + Sync;
fn observe(provider: &BridgeProvider, hook: Arc<Hook>) {
    let generated = hook.clone();
    provider.set_generate_hook(Arc::new(move |context| {
        if matches!(context[KMS_CONTEXT_BYTES-1], n if n==ObjectKind::Wal as u8 || n==ObjectKind::Control as u8) {generated(Phase::Generate)} else {Ok(())}
    }));
    provider.set_decrypt_hook(Arc::new(move |context| {
        if matches!(context[KMS_CONTEXT_BYTES-1], n if n==ObjectKind::Wal as u8 || n==ObjectKind::Control as u8) {hook(Phase::Decrypt)} else {Ok(())}
    }));
}
fn phases(kind: Kind) -> Vec<Phase> {
    let f = kind.fixture();
    let phases = Arc::new(Mutex::new(Vec::new()));
    let seen = phases.clone();
    observe(
        &f.provider,
        Arc::new(move |phase| {
            seen.lock().unwrap().push(phase);
            Ok(())
        }),
    );
    assert_eq!(
        kind.execute(&f.runtime, "rotation-inventory")
            .unwrap()
            .commit_seq,
        kind.head() + 1
    );
    let observed = phases.lock().unwrap().clone();
    assert_eq!(
        observed.iter().filter(|p| **p == Phase::Generate).count(),
        4,
        "{kind:?}: {observed:?}"
    );
    assert!(
        observed.iter().filter(|p| **p == Phase::Decrypt).count() >= 4,
        "{kind:?}: {observed:?}"
    );
    // The original Automatic path actually has four decrypts; explicit
    // parent authentication may add phases. Visit every observed phase,
    // including any added authentication, without truncating to a fixed count.
    eprintln!("index-commit {kind:?} actual_Wal_Control_phases={observed:?}");
    observed
}
#[test]
fn lifecycle_every_wal_rotation_kms_phase_releases_engine_and_storage_and_rejects_old_parent() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for kind in Kind::ALL {
        for (offset, phase) in phases(kind).into_iter().enumerate() {
            let f = kind.fixture();
            let gate = Arc::new(Gate::default());
            let entered = gate.clone();
            let counter = AtomicUsize::new(0);
            observe(
                &f.provider,
                Arc::new(move |actual| {
                    if counter.fetch_add(1, Ordering::SeqCst) == offset {
                        assert_eq!(actual, phase);
                        entered.enter();
                    }
                    Ok(())
                }),
            );
            let runtime = f.runtime.clone();
            let first = std::thread::spawn(move || kind.execute(&runtime, "paused-index-commit"));
            if !gate.wait() {
                gate.release();
                panic!(
                    "{kind:?}/{offset}/{phase:?} not reached: {:?}",
                    first.join()
                );
            }
            let (send, receive) = mpsc::channel();
            let (task_send, task_receive) = mpsc::channel();
            let runtime = f.runtime.clone();
            let before_io = f.device_io.snapshot().unwrap();
            let writer = std::thread::spawn(move || {
                let _ = task_send.send(std::fs::read_link("/proc/thread-self"));
                let started = std::time::Instant::now();
                let metrics = runtime
                    .metrics_snapshot()
                    .map(|m| (m.state_head, m.storage.prepared_write_pending));
                let metrics_ms = started.elapsed().as_millis();
                let write = runtime.ingest(
                    "independent-tenant",
                    "independent-index-commit",
                    crate::engine::tests::input(),
                );
                let _ = send.send((metrics, metrics_ms, write, started.elapsed().as_millis()));
            });
            let concurrent = receive.recv_timeout(Duration::from_secs(5));
            let paused_io = concurrent
                .as_ref()
                .err()
                .map(|_| f.device_io.snapshot().unwrap());
            let native_wait = concurrent
                .as_ref()
                .err()
                .map(|_| match task_receive.try_recv() {
                    Ok(Ok(task)) => native_task_wait(&task),
                    other => format!("native task unavailable: {other:?}"),
                });
            gate.release();
            writer.join().unwrap();
            let result = first.join().unwrap();
            let (metrics,metrics_ms,write,total_ms)=concurrent.unwrap_or_else(|error|panic!("{kind:?}/{offset}/{phase:?} original_five_seconds={error:?} late={:?} result={result:?} before_io={before_io:?} paused_io={paused_io:?} native_wait={native_wait:?}",receive.try_recv()));
            eprintln!(
                "index-commit independent {kind:?}/{offset}/{phase:?} metrics_ms={metrics_ms} total_ms={total_ms}"
            );
            assert_eq!(metrics.unwrap(), (kind.head(), false));
            assert_eq!(write.unwrap().commit_seq, kind.head() + 1);
            assert!(
                matches!(result, Err(Error::Backpressure { .. })),
                "{kind:?}/{offset}: {result:?}"
            );
            assert_eq!(
                f.runtime.heads().unwrap(),
                (kind.head() + 1, kind.head() + 1, kind.head() + 1)
            );
            let metrics = f.runtime.metrics_snapshot().unwrap();
            assert!(metrics.ready && !metrics.storage.prepared_write_pending);
            assert_eq!(metrics.transaction_memory.used, 0);
        }
    }
}

#[test]
fn lifecycle_final_local_tail_invokes_no_provider_after_original_authentication() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    use std::sync::atomic::AtomicBool;
    for kind in Kind::ALL {
        let last = phases(kind).len();
        let f = kind.fixture();
        let forbidden = Arc::new(AtomicBool::new(false));
        let count = Arc::new(AtomicUsize::new(0));
        let observe: Arc<ContextHook> = Arc::new({
            let forbidden = forbidden.clone();
            let count = count.clone();
            move |context| {
                assert!(
                    !forbidden.load(Ordering::SeqCst),
                    "provider called after final Index WAL authentication {kind:?}"
                );
                if matches!(context[KMS_CONTEXT_BYTES-1],n if n==ObjectKind::Wal as u8 || n==ObjectKind::Control as u8)
                    && count.fetch_add(1, Ordering::SeqCst) + 1 == last
                {
                    forbidden.store(true, Ordering::SeqCst);
                }
            }
        });
        let generated = observe.clone();
        f.provider.set_generate_hook(Arc::new(move |context| {
            generated(context);
            Ok(())
        }));
        f.provider.set_decrypt_hook(Arc::new(move |context| {
            observe(context);
            Ok(())
        }));
        assert_eq!(
            kind.execute(&f.runtime, "local-tail-without-provider")
                .unwrap()
                .commit_seq,
            kind.head() + 1
        );
        assert!(forbidden.load(Ordering::SeqCst));
        assert_eq!(count.load(Ordering::SeqCst), last);
        f.provider.set_generate_hook(Arc::new(|_| Ok(())));
        f.provider.set_decrypt_hook(Arc::new(|_| Ok(())));
        let metrics = f.runtime.metrics_snapshot().unwrap();
        assert!(metrics.ready && !metrics.storage.prepared_write_pending);
        assert_eq!(metrics.transaction_memory.used, 0);
    }
}

fn assert_original(f: &ReencryptionRuntimeFixture, kind: Kind, old: &Arc<dyn MutableIndex>) {
    let metrics = f.runtime.metrics_snapshot().unwrap();
    assert!(metrics.ready && !metrics.storage.prepared_write_pending);
    assert_eq!(
        (metrics.wal_head, metrics.storage_head, metrics.state_head),
        (kind.head(), kind.head(), kind.head())
    );
    assert_eq!(metrics.transaction_memory.used, 0);
    assert!(Arc::ptr_eq(
        old,
        &f.runtime
            .active_index_for_test(&IndexId::parse("claim-fulltext").unwrap())
            .unwrap()
            .unwrap()
    ));
    assert_eq!(quarantine_count(f.directory.path()), 0);
}

#[test]
fn lifecycle_each_wal_rotation_key_denial_refunds_original_ticket_and_retries() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for kind in Kind::ALL {
        for (offset, phase) in phases(kind).into_iter().enumerate() {
            let f = kind.fixture();
            let old = f
                .runtime
                .active_index_for_test(&IndexId::parse("claim-fulltext").unwrap())
                .unwrap()
                .unwrap();
            let counter = AtomicUsize::new(0);
            observe(
                &f.provider,
                Arc::new(move |actual| {
                    if counter.fetch_add(1, Ordering::SeqCst) == offset {
                        assert_eq!(actual, phase);
                        return Err(KeyProviderError::AccessDenied);
                    }
                    Ok(())
                }),
            );
            let result = kind.execute(&f.runtime, "denied-index-rotation");
            assert!(result.is_err(), "{kind:?}/{offset}/{phase:?}: {result:?}");
            assert_original(&f, kind, &old);
            observe(&f.provider, Arc::new(|_| Ok(())));
            let committed = kind.execute(&f.runtime, "denied-index-rotation").unwrap();
            assert_eq!(committed.commit_seq, kind.head() + 1);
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
fn lifecycle_each_wal_rotation_unwind_keeps_engine_and_original_ticket_healthy() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for kind in Kind::ALL {
        for (offset, phase) in phases(kind).into_iter().enumerate() {
            let f = kind.fixture();
            let old = f
                .runtime
                .active_index_for_test(&IndexId::parse("claim-fulltext").unwrap())
                .unwrap()
                .unwrap();
            let counter = AtomicUsize::new(0);
            observe(
                &f.provider,
                Arc::new(move |actual| {
                    if counter.fetch_add(1, Ordering::SeqCst) == offset {
                        assert_eq!(actual, phase);
                        panic!("Index WAL provider unwind {kind:?}/{offset}");
                    }
                    Ok(())
                }),
            );
            assert!(
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(
                    || kind.execute(&f.runtime, "unwind-index-rotation")
                ))
                .is_err()
            );
            assert_original(&f, kind, &old);
            observe(&f.provider, Arc::new(|_| Ok(())));
            assert_eq!(
                kind.execute(&f.runtime, "unwind-index-rotation")
                    .unwrap()
                    .commit_seq,
                kind.head() + 1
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
}

#[test]
fn lifecycle_rotation_same_request_replay_wins_over_changed_parent_and_pressure() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for kind in Kind::ALL {
        let f = kind.fixture();
        let gate = Arc::new(Gate::default());
        let entered = gate.clone();
        let counter = AtomicUsize::new(0);
        observe(
            &f.provider,
            Arc::new(move |_| {
                if counter.fetch_add(1, Ordering::SeqCst) == 0 {
                    entered.enter();
                }
                Ok(())
            }),
        );
        let runtime = f.runtime.clone();
        let first = std::thread::spawn(move || kind.execute(&runtime, "same-index-rotation"));
        if !gate.wait() {
            gate.release();
            panic!("same request pause not reached: {:?}", first.join());
        }
        let (send, receive) = mpsc::channel();
        let runtime = f.runtime.clone();
        let second = std::thread::spawn(move || {
            let _ = send.send(kind.execute(&runtime, "same-index-rotation"));
        });
        let concurrent = receive.recv_timeout(Duration::from_secs(5));
        gate.release();
        second.join().unwrap();
        let replay = first.join().unwrap().unwrap();
        let committed = concurrent.unwrap().unwrap();
        assert!(replay.idempotent_replay && !committed.idempotent_replay);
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
        let account = f.runtime.test_reencryption_transaction_account().unwrap();
        assert_eq!(account.usage().used, 0);
        let pressure = account.reserve(account.usage().limit - 1).unwrap();
        observe(
            &f.provider,
            Arc::new(|_| Err(KeyProviderError::AccessDenied)),
        );
        assert!(
            kind.execute(&f.runtime, "same-index-rotation")
                .unwrap()
                .idempotent_replay
        );
        drop(pressure);
        assert_eq!(account.usage().used, 0);
    }
}

#[test]
fn lifecycle_original_factory_rejects_wrong_operation_before_wal_and_retries() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    use crate::engine::encrypted_index_commit::CommitFault;
    for kind in Kind::ALL {
        let f = kind.fixture();
        let old = f
            .runtime
            .active_index_for_test(&IndexId::parse("claim-fulltext").unwrap())
            .unwrap()
            .unwrap();
        let count = Arc::new(AtomicUsize::new(0));
        let seen = count.clone();
        observe(
            &f.provider,
            Arc::new(move |_| {
                seen.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }),
        );
        let result = f.runtime.test_lifecycle_commit(
            "wrong-index-operation",
            matches!(kind, Kind::Rollback),
            CommitFault::None,
            true,
        );
        assert!(
            matches!(result, Err(Error::InvalidInput(_))),
            "{kind:?}: {result:?}"
        );
        assert_eq!(count.load(Ordering::SeqCst), 0);
        assert_original(&f, kind, &old);
        assert_eq!(
            kind.execute(&f.runtime, "wrong-index-operation")
                .unwrap()
                .commit_seq,
            kind.head() + 1
        );
    }
}

#[test]
fn lifecycle_actual_durable_faults_fence_and_reopen_to_the_original_record() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    use crate::engine::encrypted_index_commit::CommitFault;
    for kind in Kind::ALL {
        for fault in [CommitFault::AfterWalAppend, CommitFault::AfterStateApply] {
            let f = kind.fixture();
            let result = f.runtime.test_lifecycle_commit(
                "fault-index-rotation",
                matches!(kind, Kind::Rollback),
                fault,
                false,
            );
            assert!(
                matches!(result, Err(Error::RecoveryRequired { .. })),
                "{kind:?}/{fault:?}: {result:?}"
            );
            let metrics = f.runtime.metrics_snapshot().unwrap();
            assert!(!metrics.ready);
            assert_eq!(metrics.wal_head, kind.head() + 1);
            assert_eq!(metrics.transaction_memory.used, 0);
            assert_eq!(quarantine_count(f.directory.path()), 0);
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
            assert_eq!(reopened.commit_seq().unwrap(), kind.head() + 1);
            let response = match kind {
                Kind::Activate => reopened.activate_index_generation(
                    "system",
                    "claim-fulltext",
                    "fault-index-rotation",
                    &crate::model::IndexActivationRequest {
                        generation: 3,
                        expected_active_generation: Some(2),
                    },
                ),
                Kind::Rollback => reopened.rollback_index_generation(
                    "system",
                    "claim-fulltext",
                    "fault-index-rotation",
                    &crate::model::IndexRollbackRequest {
                        target_generation: 2,
                        expected_active_generation: 3,
                    },
                ),
            }
            .unwrap();
            assert!(response.idempotent_replay);
            assert_eq!(response.commit_seq, kind.head() + 1);
            assert_eq!(
                reopened
                    .active_index_generation("system", "claim-fulltext")
                    .unwrap()
                    .unwrap()
                    .generation,
                match kind {
                    Kind::Activate => 3,
                    Kind::Rollback => 2,
                }
            );
            assert_eq!(
                reopened
                    .ingest("after-recovery", "continue", crate::engine::tests::input())
                    .unwrap()
                    .commit_seq,
                kind.head() + 2
            );
        }
    }
}
