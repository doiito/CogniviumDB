//! Real original-cap pressure and real provider windows, never simulated tickets.
use super::*;
use crate::engine::initialization::encrypted_bootstrap::tests::FakeProvider;
use cognivium_envelope_crypto::{
    GeneratedDataKey, KMS_CONTEXT_BYTES, KeyProvider, KeyProviderError, ObjectKind,
};
use std::sync::{
    Condvar, Mutex,
    atomic::{AtomicBool, Ordering},
};
use zeroize::Zeroizing;

type Hook = dyn Fn(&[u8; KMS_CONTEXT_BYTES], bool) -> std::result::Result<(), KeyProviderError>
    + Send
    + Sync;
struct ObservedProvider {
    inner: Arc<FakeProvider>,
    hook: Mutex<Option<Arc<Hook>>>,
}
impl std::fmt::Debug for ObservedProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ObservedProvider").finish_non_exhaustive()
    }
}
impl ObservedProvider {
    fn observe(
        &self,
        context: &[u8; KMS_CONTEXT_BYTES],
        generate: bool,
    ) -> std::result::Result<(), KeyProviderError> {
        let hook = self.hook.lock().unwrap().clone();
        if let Some(hook) = hook {
            hook(context, generate)?;
        }
        Ok(())
    }
}
impl KeyProvider for ObservedProvider {
    fn generate_data_key(
        &self,
        key: &str,
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
        self.observe(context, true)?;
        self.inner.generate_data_key(key, context)
    }
    fn decrypt_data_key(
        &self,
        key: &str,
        wrapped: &[u8],
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        self.observe(context, false)?;
        self.inner.decrypt_data_key(key, wrapped, context)
    }
}

#[derive(Default)]
struct Gate {
    state: Mutex<(bool, bool)>,
    changed: Condvar,
}
impl Gate {
    fn enter(&self) {
        let mut state = self.state.lock().unwrap();
        state.0 = true;
        self.changed.notify_all();
        while !state.1 {
            state = self.changed.wait(state).unwrap();
        }
    }
    fn wait(&self) -> bool {
        self.changed
            .wait_timeout_while(self.state.lock().unwrap(), Duration::from_secs(5), |s| !s.0)
            .unwrap()
            .0
            .0
    }
    fn release(&self) {
        self.state.lock().unwrap().1 = true;
        self.changed.notify_all();
    }
}
struct Release(Arc<Gate>);
impl Drop for Release {
    fn drop(&mut self) {
        self.0.release();
    }
}

fn observed_fixture(rotating: bool) -> (Fixture, Arc<ObservedProvider>) {
    let mut actual = None;
    let f = Fixture::unpublished_with_provider(true, &mut |inner, config| {
        if rotating {
            config.wal.segment_bytes = 1024;
        }
        let provider = Arc::new(ObservedProvider {
            inner,
            hook: Mutex::new(None),
        });
        actual = Some(provider.clone());
        provider
    });
    (f, actual.unwrap())
}

#[test]
fn real_wal_kms_keeps_original_fees_off_engine_and_rejects_changed_owners() {
    let _physical = physical();
    // Success, actual concurrent head, equal-capacity foreign account, real
    // KMS refusal and actual KMS unwind use the same original prepared path.
    for mode in 0..5 {
        let (mut f, provider) = observed_fixture(true);
        let store = source(&f);
        let publication = f.prepare_publication(&store);
        // Replay opens a fresh current segment. Fill that real writer before
        // requiring external rotation; the first append may exceed its limit.
        f.runtime
            .ingest(
                "retention-kms-prefix",
                "prefix",
                crate::engine::tests::input(),
            )
            .unwrap();
        assert!(
            f.runtime
                .lock()
                .unwrap()
                .replayed
                .wal
                .access()
                .unwrap()
                .capture_append_rotation(1)
                .unwrap()
                .is_some(),
            "actual nonempty original segment must require rotation"
        );
        let root = f.fence();
        let digest = digest();
        let gate = Arc::new(Gate::default());
        let entered = gate.clone();
        let once = AtomicBool::new(true);
        *provider.hook.lock().unwrap() = Some(Arc::new(move |context, _| {
            if matches!(context[KMS_CONTEXT_BYTES-1], kind if kind == ObjectKind::Wal as u8 || kind == ObjectKind::Control as u8)
                && once.swap(false, Ordering::SeqCst)
            {
                entered.enter();
                if mode == 3 {
                    return Err(KeyProviderError::AccessDenied);
                }
                if mode == 4 {
                    panic!("actual Retention WAL key-provider unwind");
                }
            }
            Ok(())
        }));
        let tx = f.runtime.lock().unwrap().transaction_memory.clone();
        let request = request(&f, &store, &digest, Deadline::unbounded());
        let result = std::thread::scope(|scope| {
            let runtime = &f.runtime;
            let worker = scope.spawn(move || {
                runtime.publish_ready_retention_generation(
                    request,
                    Some(publication),
                    Some(root),
                    RetentionPublicationFault::None,
                )
            });
            let _release = Release(gate.clone());
            if !gate.wait() {
                gate.release();
                panic!(
                    "real Retention WAL KMS window not reached: {:?}",
                    worker.join()
                );
            }
            assert!(
                f.runtime.inner.try_lock().is_ok(),
                "actual original Engine is held during KMS"
            );
            let metrics = f.runtime.metrics_snapshot().unwrap();
            assert_eq!(metrics.state_head, 2);
            assert!(
                !metrics.storage.prepared_write_pending,
                "actual Storage ticket must be detached during KMS"
            );
            assert!(tx.usage().used > 0 && store.load_memory_snapshot().memory.used > 0);
            if mode == 1 {
                let (send, receive) = std::sync::mpsc::channel();
                let runtime = &f.runtime;
                let writer = scope.spawn(move || {
                    let result = runtime.ingest(
                        "independent-retention",
                        "advance",
                        crate::engine::tests::input(),
                    );
                    let _ = send.send(result);
                });
                let received = receive.recv_timeout(Duration::from_secs(5));
                if received.is_err() {
                    gate.release();
                }
                writer.join().unwrap();
                assert_eq!(
                    received
                        .expect("original independent-write five-second contract")
                        .unwrap()
                        .commit_seq,
                    3
                );
            }
            let old = if mode == 2 {
                let mut inner = f.runtime.lock().unwrap();
                Some(std::mem::replace(
                    &mut inner.transaction_memory,
                    SharedMemoryBudget::new(tx.usage().limit),
                ))
            } else {
                None
            };
            gate.release();
            let result = worker.join();
            if let Some(original) = old {
                f.runtime.lock().unwrap().transaction_memory = original;
            }
            result
        });
        *provider.hook.lock().unwrap() = None;
        assert_eq!(tx.usage().used, 0, "mode={mode}");
        assert_eq!(store.load_memory_snapshot().memory.used, 0, "mode={mode}");
        if mode == 0 {
            let response = result.unwrap().unwrap();
            assert_eq!((response.commit_seq, response.version), (3, 7));
            drop(tx);
            drop(store);
            f.assert_authenticated_reopen_at(3);
        } else {
            if mode == 4 {
                assert!(result.is_err());
            } else {
                let error = result.unwrap().unwrap_err();
                assert!(
                    !matches!(error, Error::RecoveryRequired { .. }),
                    "mode={mode}: {error:?}"
                );
            }
            assert_eq!(
                f.runtime.heads().unwrap(),
                if mode == 1 { (3, 3, 3) } else { (2, 2, 2) }
            );
            assert!(!f.runtime.lock().unwrap().coordinator.is_fenced());
            if mode != 1 {
                f.runtime
                    .ingest("ordinary-after-kms", "retry", crate::engine::tests::input())
                    .unwrap();
            }
        }
    }
}

#[test]
fn real_original_memtable_pressure_freezes_off_engine_then_commits_same_retention_ticket() {
    let _physical = physical();
    let (mut f, provider) = observed_fixture(false);
    let store = source(&f);
    let publication = f.prepare_publication(&store);
    f.runtime
        .ingest(
            "retention-pressure-prefix",
            "prefix",
            crate::engine::tests::input(),
        )
        .unwrap();
    let root = f.fence();
    let digest = digest();
    let account = f.runtime.test_storage_pressure_account().unwrap();
    let before = f.runtime.metrics_snapshot().unwrap();
    assert!(before.storage.memtable_rows > 0);
    assert!(account.usage().used > 0);
    let pressure = account.reserve(account.available_bytes() - 1).unwrap();
    let gate = Arc::new(Gate::default());
    let entered = gate.clone();
    let once = AtomicBool::new(true);
    *provider.hook.lock().unwrap() = Some(Arc::new(move |context, generate| {
        if generate
            && context[KMS_CONTEXT_BYTES - 1] == ObjectKind::Delta as u8
            && once.swap(false, Ordering::SeqCst)
        {
            entered.enter();
        }
        Ok(())
    }));
    let request = request(&f, &store, &digest, Deadline::unbounded());
    let result = std::thread::scope(|scope| {
        let runtime = &f.runtime;
        let worker = scope.spawn(move || {
            runtime.publish_ready_retention_generation(
                request,
                Some(publication),
                Some(root),
                RetentionPublicationFault::None,
            )
        });
        let _release = Release(gate.clone());
        if !gate.wait() {
            gate.release();
            drop(pressure);
            panic!(
                "actual original-pressure Delta KMS not reached: {:?}",
                worker.join()
            );
        }
        assert!(
            f.runtime.inner.try_lock().is_ok(),
            "actual original Engine is held during pressure I/O"
        );
        let metrics = f.runtime.metrics_snapshot().unwrap();
        assert_eq!(metrics.state_head, 2);
        assert!(metrics.transaction_memory.used > 0);
        drop(pressure);
        gate.release();
        worker.join().unwrap()
    });
    *provider.hook.lock().unwrap() = None;
    let response = result.unwrap();
    let after = f.runtime.metrics_snapshot().unwrap();
    assert_eq!((response.commit_seq, response.version), (3, 7));
    assert!(after.storage.freezes_total > before.storage.freezes_total);
    assert_eq!(after.transaction_memory.used, 0);
    assert_eq!(
        account.usage().limit,
        before.storage.memtable_retained_limit_bytes
    );
    drop(account);
    drop(store);
    f.assert_authenticated_reopen_at(3);
}

#[test]
fn real_foreign_plan_cannot_prepare_another_publications_storage_or_catalog() {
    let _physical = physical();
    let mut f = Fixture::unpublished(true);
    let mut other = Fixture::unpublished(true);
    let store = source(&f);
    let foreign = source(&other);
    let tx = f.runtime.lock().unwrap().transaction_memory.clone();
    let digest = digest();
    let identity = || PublicationIdentity {
        subject: "system",
        tenant: "system",
        key: "typed-ready",
        digest: &digest,
        source_head: 1,
        deadline: Deadline::unbounded(),
    };
    let mut raw = Some(f.prepare_publication(&store));
    let (owned, planned) = admit(&store, &mut raw, f.generation(), &tx, identity()).unwrap();
    let mut raw_other = Some(other.prepare_publication(&foreign));
    // Both real plans deliberately use the same original account. Only actual
    // Arc plan identity, not equal limits or account identity, separates them.
    let (foreign_owned, foreign_planned) = admit(
        &foreign,
        &mut raw_other,
        other.generation(),
        &tx,
        identity(),
    )
    .unwrap();
    let before = (f.keys(), f.io.snapshot().unwrap(), tx.usage().used);
    {
        let inner = f.runtime.lock().unwrap();
        let result = inner.coordinator.prepare_retention_generation_admissions(
            &inner.replayed.wal.access().unwrap(),
            &inner.replayed.storage,
            &inner.replayed.state,
            &tx,
            &owned,
            &foreign_planned,
            &store,
            Deadline::unbounded(),
        );
        assert!(result.is_err());
    }
    assert_eq!(
        (f.keys(), f.io.snapshot().unwrap(), tx.usage().used),
        before
    );
    assert!(
        !f.runtime
            .metrics_snapshot()
            .unwrap()
            .storage
            .prepared_write_pending
    );
    assert_eq!(f.runtime.heads().unwrap(), (1, 1, 1));
    drop(owned);
    drop(foreign_owned);
    drop(planned);
    drop(foreign_planned);
    assert_eq!(tx.usage().used, 0);
}
