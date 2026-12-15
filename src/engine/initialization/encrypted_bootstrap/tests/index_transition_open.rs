use super::rebinding_open::{Gate, artifact_context};
use super::*;
use cognivium_envelope_crypto::KeyProviderError;
use std::sync::{atomic::AtomicUsize, mpsc};

#[derive(Clone, Copy, Debug)]
enum Kind {
    Activate,
    Rollback,
}

fn assert_unchanged(f: &ReencryptionRuntimeFixture, kind: Kind, original: &Arc<dyn MutableIndex>) {
    assert_eq!(
        f.runtime.heads().unwrap(),
        (kind.head(), kind.head(), kind.head())
    );
    assert!(Arc::ptr_eq(
        original,
        &f.runtime
            .active_index_for_test(&IndexId::parse("claim-fulltext").unwrap())
            .unwrap()
            .unwrap()
    ));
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

#[test]
fn lifecycle_each_index_key_denial_refunds_without_quarantining_authority_and_retries() {
    for kind in Kind::ALL {
        for offset in 1..=kind.phases() {
            let f = kind.fixture();
            let original = f
                .runtime
                .active_index_for_test(&IndexId::parse("claim-fulltext").unwrap())
                .unwrap()
                .unwrap();
            let count = AtomicUsize::new(0);
            f.provider.set_decrypt_hook(Arc::new(move |context| {
                if artifact_context(context) && count.fetch_add(1, Ordering::SeqCst) + 1 == offset {
                    return Err(KeyProviderError::AccessDenied);
                }
                Ok(())
            }));
            assert!(
                kind.execute(&f.runtime, "denied-transition").is_err(),
                "{kind:?}/{offset}"
            );
            assert_unchanged(&f, kind, &original);
            f.provider.set_decrypt_hook(Arc::new(|_| Ok(())));
            assert_eq!(
                kind.execute(&f.runtime, "denied-transition")
                    .unwrap()
                    .commit_seq,
                kind.head() + 1
            );
        }
    }
}

#[test]
fn lifecycle_each_index_provider_unwind_refunds_without_poisoning_engine_and_retries() {
    for kind in Kind::ALL {
        for offset in 1..=kind.phases() {
            let f = kind.fixture();
            let original = f
                .runtime
                .active_index_for_test(&IndexId::parse("claim-fulltext").unwrap())
                .unwrap()
                .unwrap();
            let count = AtomicUsize::new(0);
            f.provider.set_decrypt_hook(Arc::new(move |context| {
                assert!(
                    !(artifact_context(context)
                        && count.fetch_add(1, Ordering::SeqCst) + 1 == offset),
                    "lifecycle provider unwind {kind:?}/{offset}"
                );
                Ok(())
            }));
            assert!(
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    kind.execute(&f.runtime, "unwind-transition")
                }))
                .is_err()
            );
            assert_unchanged(&f, kind, &original);
            f.provider.set_decrypt_hook(Arc::new(|_| Ok(())));
            assert_eq!(
                kind.execute(&f.runtime, "unwind-transition")
                    .unwrap()
                    .commit_seq,
                kind.head() + 1
            );
        }
    }
}

#[test]
fn lifecycle_success_and_original_request_replay_do_not_reopen_artifacts() {
    for kind in Kind::ALL {
        let f = kind.fixture();
        let committed = kind.execute(&f.runtime, "replayed-transition").unwrap();
        assert!(!committed.idempotent_replay);
        let attempts = Arc::new(AtomicUsize::new(0));
        let observed = attempts.clone();
        f.provider.set_decrypt_hook(Arc::new(move |_| {
            observed.fetch_add(1, Ordering::SeqCst);
            Err(KeyProviderError::AccessDenied)
        }));
        let replay = kind.execute(&f.runtime, "replayed-transition").unwrap();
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
        assert_eq!(attempts.load(Ordering::SeqCst), 0);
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

#[test]
fn lifecycle_same_request_committed_during_each_open_phase_returns_original_replay() {
    for kind in Kind::ALL {
        for offset in 1..=kind.phases() {
            let f = kind.fixture();
            let gate = Arc::new(Gate::default());
            let entered = gate.clone();
            let count = AtomicUsize::new(0);
            f.provider.set_decrypt_hook(Arc::new(move |context| {
                if artifact_context(context) && count.fetch_add(1, Ordering::SeqCst) + 1 == offset {
                    entered.enter();
                }
                Ok(())
            }));
            let runtime = f.runtime.clone();
            let first = std::thread::spawn(move || kind.execute(&runtime, "same-transition"));
            if !gate.wait() {
                gate.release();
                panic!("{kind:?}/{offset} phase not reached: {:?}", first.join());
            }
            let (send, receive) = mpsc::channel();
            let runtime = f.runtime.clone();
            let second = std::thread::spawn(move || {
                let _ = send.send(kind.execute(&runtime, "same-transition"));
            });
            let concurrent = receive.recv_timeout(Duration::from_secs(5));
            gate.release();
            second.join().unwrap();
            let replay = first.join().unwrap();
            let committed = concurrent.unwrap_or_else(|error| {
                panic!("same lifecycle {kind:?}/{offset} five_seconds={error:?} late={:?} first={replay:?}", receive.try_recv());
            }).unwrap();
            let replay = replay.unwrap();
            assert!(!committed.idempotent_replay);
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
            assert_eq!(
                f.runtime.heads().unwrap(),
                (kind.head() + 1, kind.head() + 1, kind.head() + 1)
            );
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
}

#[test]
fn lifecycle_original_account_pressure_precedes_any_artifact_provider_and_refunds() {
    for kind in Kind::ALL {
        let f = kind.fixture();
        let account = f.runtime.test_reencryption_transaction_account().unwrap();
        let pressure = account.reserve(account.usage().limit - 1).unwrap();
        let attempts = Arc::new(AtomicUsize::new(0));
        let observed = attempts.clone();
        f.provider.set_decrypt_hook(Arc::new(move |_| {
            observed.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }));
        let result = kind.execute(&f.runtime, "pressured-transition");
        assert!(
            matches!(result, Err(Error::Backpressure { ref code, .. }) if code == "MEMORY_BUDGET_EXCEEDED"),
            "{kind:?}: {result:?}"
        );
        assert_eq!(attempts.load(Ordering::SeqCst), 0);
        assert_eq!(
            f.runtime.heads().unwrap(),
            (kind.head(), kind.head(), kind.head())
        );
        assert_eq!(account.usage().used, account.usage().limit - 1);
        drop(pressure);
        assert_eq!(account.usage().used, 0);
        assert_eq!(
            kind.execute(&f.runtime, "pressured-transition")
                .unwrap()
                .commit_seq,
            kind.head() + 1
        );
        assert_eq!(quarantine_count(f.directory.path()), 0);
    }
}

#[test]
fn lifecycle_actual_capture_exact_and_one_byte_short_keep_the_original_account() {
    for kind in Kind::ALL {
        let f = kind.fixture();
        let account = f.runtime.test_reencryption_transaction_account().unwrap();
        let original = f
            .runtime
            .active_index_for_test(&IndexId::parse("claim-fulltext").unwrap())
            .unwrap()
            .unwrap();
        let charge = Arc::new(AtomicUsize::new(0));
        let observed = charge.clone();
        let same_account = account.clone();
        f.provider.set_decrypt_hook(Arc::new(move |context| {
            if artifact_context(context) {
                observed.store(same_account.usage().used, Ordering::SeqCst);
                return Err(KeyProviderError::AccessDenied);
            }
            Ok(())
        }));
        assert!(kind.execute(&f.runtime, "measured-transition").is_err());
        let bytes = charge.load(Ordering::SeqCst);
        assert!(bytes > 0);
        assert_unchanged(&f, kind, &original);
        for short in [true, false] {
            let available = bytes - usize::from(short);
            let pressure = account.reserve(account.usage().limit - available).unwrap();
            let attempts = Arc::new(AtomicUsize::new(0));
            let observed = attempts.clone();
            f.provider.set_decrypt_hook(Arc::new(move |context| {
                if artifact_context(context) {
                    observed.fetch_add(1, Ordering::SeqCst);
                    return Err(KeyProviderError::AccessDenied);
                }
                Ok(())
            }));
            let result = kind.execute(&f.runtime, "bounded-transition");
            assert!(result.is_err());
            if short {
                assert!(
                    matches!(result, Err(Error::Backpressure { ref code, .. }) if code == "MEMORY_BUDGET_EXCEEDED"),
                    "{kind:?}: {result:?}"
                );
                assert_eq!(attempts.load(Ordering::SeqCst), 0);
            } else {
                assert_eq!(attempts.load(Ordering::SeqCst), 1);
            }
            assert_eq!(account.usage().used, account.usage().limit - available);
            drop(pressure);
            assert_unchanged(&f, kind, &original);
        }
        f.provider.set_decrypt_hook(Arc::new(|_| Ok(())));
        assert_eq!(
            kind.execute(&f.runtime, "bounded-transition")
                .unwrap()
                .commit_seq,
            kind.head() + 1
        );
    }
}
impl Kind {
    const ALL: [Self; 2] = [Self::Activate, Self::Rollback];
    fn fixture(self) -> ReencryptionRuntimeFixture {
        reencryption_runtime_fixture_for(match self {
            Self::Activate => ReencryptionTarget::Ready,
            Self::Rollback => ReencryptionTarget::Retired,
        })
    }
    fn head(self) -> u64 {
        match self {
            Self::Activate => 4,
            Self::Rollback => 5,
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
    fn phases(self) -> usize {
        let f = self.fixture();
        let count = Arc::new(AtomicUsize::new(0));
        let observed = count.clone();
        f.provider.set_decrypt_hook(Arc::new(move |context| {
            if artifact_context(context) {
                observed.fetch_add(1, Ordering::SeqCst);
            }
            Ok(())
        }));
        let result = self
            .execute(&f.runtime, "transition-phase-inventory")
            .unwrap();
        assert_eq!(result.commit_seq, self.head() + 1);
        let count = count.load(Ordering::SeqCst);
        assert!(count > 0);
        eprintln!("transition-open kind={self:?} actual_IndexKMS_decrypt_phases={count}");
        count
    }
}

#[test]
fn lifecycle_all_actual_index_kms_phases_release_engine_and_reject_old_parent() {
    for kind in Kind::ALL {
        for offset in 1..=kind.phases() {
            let f = kind.fixture();
            let id = IndexId::parse("claim-fulltext").unwrap();
            let old = f.runtime.active_index_for_test(&id).unwrap().unwrap();
            let gate = Arc::new(Gate::default());
            let entered = gate.clone();
            let count = AtomicUsize::new(0);
            f.provider.set_decrypt_hook(Arc::new(move |context| {
                if artifact_context(context) && count.fetch_add(1, Ordering::SeqCst) + 1 == offset {
                    entered.enter();
                }
                Ok(())
            }));
            let writing = f.runtime.clone();
            let first = std::thread::spawn(move || kind.execute(&writing, "paused-transition"));
            if !gate.wait() {
                gate.release();
                panic!("{kind:?}/{offset} phase not reached: {:?}", first.join());
            }
            let (send, receive) = mpsc::channel();
            let independent = f.runtime.clone();
            let writer = std::thread::spawn(move || {
                let started = std::time::Instant::now();
                let metrics = independent
                    .metrics_snapshot()
                    .map(|m| (m.state_head, m.storage.prepared_write_pending));
                let metrics_ms = started.elapsed().as_millis();
                let result = independent.ingest(
                    "tenant-live-set",
                    "transition-independent",
                    crate::engine::tests::input(),
                );
                let _ = send.send((metrics, metrics_ms, result, started.elapsed().as_millis()));
            });
            let concurrent = receive.recv_timeout(Duration::from_secs(5));
            gate.release();
            writer.join().unwrap();
            let original = first.join().unwrap();
            let (metrics, metrics_ms, result, elapsed_ms) = concurrent.unwrap_or_else(|error| {
                panic!("transition-open kind={kind:?} phase={offset} five_seconds={error:?} late={:?} original={original:?}", receive.try_recv());
            });
            assert_eq!(
                metrics.unwrap(),
                (kind.head(), false),
                "{kind:?}/{offset} metrics_ms={metrics_ms}"
            );
            assert_eq!(
                result.unwrap().commit_seq,
                kind.head() + 1,
                "{kind:?}/{offset} elapsed_ms={elapsed_ms}"
            );
            assert!(
                matches!(original, Err(Error::Backpressure { .. })),
                "{kind:?}/{offset}: {original:?}"
            );
            assert_eq!(
                f.runtime.heads().unwrap(),
                (kind.head() + 1, kind.head() + 1, kind.head() + 1)
            );
            assert!(Arc::ptr_eq(
                &old,
                &f.runtime.active_index_for_test(&id).unwrap().unwrap()
            ));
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
}
