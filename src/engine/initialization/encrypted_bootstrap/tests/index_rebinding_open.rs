//! Real post-publication Index KMS phases, excluding WAL/Control contexts.
use super::*;
use cognivium_envelope_crypto::KeyProviderError;
use std::sync::{Condvar, Mutex, atomic::AtomicUsize, mpsc};

#[derive(Default)]
struct Pause {
    entered: bool,
    released: bool,
}
#[derive(Default)]
pub(super) struct Gate {
    pause: Mutex<Pause>,
    changed: Condvar,
}
impl Gate {
    pub(super) fn enter(&self) {
        let mut pause = self.pause.lock().unwrap();
        pause.entered = true;
        self.changed.notify_all();
        while !pause.released {
            pause = self.changed.wait(pause).unwrap();
        }
    }
    pub(super) fn wait(&self) -> bool {
        let (pause, timed) = self
            .changed
            .wait_timeout_while(self.pause.lock().unwrap(), Duration::from_secs(10), |p| {
                !p.entered
            })
            .unwrap();
        !timed.timed_out() || pause.entered
    }
    pub(super) fn release(&self) {
        self.pause.lock().unwrap().released = true;
        self.changed.notify_all();
    }
}
pub(super) fn artifact_context(context: &[u8; KMS_CONTEXT_BYTES]) -> bool {
    context[KMS_CONTEXT_BYTES - 1] == cognivium_envelope_crypto::ObjectKind::Index as u8
}

fn actual_phases() -> usize {
    let f = reencryption_runtime_fixture();
    let provider = f.provider.clone();
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = calls.clone();
    let result = f
        .runtime
        .reencrypt_index_generation_with_owner_hook(
            &IndexId::parse("claim-fulltext").unwrap(),
            Generation(2),
            move || {
                provider.set_decrypt_hook(Arc::new(move |context| {
                    if artifact_context(context) {
                        observed.fetch_add(1, Ordering::SeqCst);
                    }
                    Ok(())
                }));
            },
        )
        .unwrap();
    assert!(result.migrated && result.active_handle_replaced);
    let count = calls.load(Ordering::SeqCst);
    assert!(
        count > 0,
        "actual final artifact KMS phase inventory must not be empty"
    );
    eprintln!("rebind-open inventory actual_index_decrypt_phases={count}");
    count
}

#[test]
fn rebind_every_actual_artifact_open_phase_releases_engine_and_rejects_changed_head() {
    for offset in 1..=actual_phases() {
        let f = reencryption_runtime_fixture();
        let id = IndexId::parse("claim-fulltext").unwrap();
        let before = f.runtime.active_index_for_test(&id).unwrap().unwrap();
        let provider = f.provider.clone();
        let gate = Arc::new(Gate::default());
        let entered = gate.clone();
        let runtime = f.runtime.clone();
        let first = std::thread::spawn(move || {
            runtime.reencrypt_index_generation_with_owner_hook(&id, Generation(2), move || {
                let calls = AtomicUsize::new(0);
                provider.set_decrypt_hook(Arc::new(move |context| {
                    if artifact_context(context)
                        && calls.fetch_add(1, Ordering::SeqCst) + 1 == offset
                    {
                        entered.enter();
                    }
                    Ok(())
                }));
            })
        });
        if !gate.wait() {
            gate.release();
            panic!("artifact phase {offset} not reached: {:?}", first.join());
        }
        let independent = f.runtime.clone();
        let (send, receive) = mpsc::channel();
        let writer = std::thread::spawn(move || {
            let started = std::time::Instant::now();
            let metrics = independent
                .metrics_snapshot()
                .map(|m| (m.storage.prepared_write_pending, m.state_head));
            let metrics_ms = started.elapsed().as_millis();
            let result = independent.ingest(
                "tenant-live-set",
                "rebind-open-independent",
                crate::engine::tests::input(),
            );
            let _ = send.send((metrics, metrics_ms, result, started.elapsed().as_millis()));
        });
        let concurrent = receive.recv_timeout(Duration::from_secs(5));
        gate.release();
        writer.join().unwrap();
        let original = first.join().unwrap();
        let (metrics, metrics_ms, committed, elapsed_ms) = concurrent.unwrap_or_else(|error| {
            panic!(
                "rebind-open phase={offset} original5s={error:?} late={:?} original={original:?}",
                receive.try_recv()
            );
        });
        assert_eq!(
            metrics.unwrap(),
            (false, 3),
            "phase={offset} metrics_ms={metrics_ms}"
        );
        assert_eq!(
            committed.unwrap().commit_seq,
            4,
            "phase={offset} elapsed_ms={elapsed_ms}"
        );
        assert!(
            matches!(original, Err(Error::Backpressure { ref code, .. }) if code == "ENCRYPTED_INDEX_REENCRYPT_STALE"),
            "phase={offset}: {original:?}"
        );
        assert_eq!(f.runtime.heads().unwrap(), (4, 4, 4));
        let after = f
            .runtime
            .active_index_for_test(&IndexId::parse("claim-fulltext").unwrap())
            .unwrap()
            .unwrap();
        assert!(Arc::ptr_eq(&before, &after));
        assert_eq!(after.watermark().delta_seq, CommitSeq(4));
        assert_eq!(
            f.runtime
                .metrics_snapshot()
                .unwrap()
                .transaction_memory
                .used,
            0
        );
        assert_eq!(quarantine_count(f.directory.path()), 1);
    }
}

#[test]
fn rebind_each_final_artifact_key_denial_refunds_preserves_old_handle_and_exact_retry() {
    for offset in 1..=actual_phases() {
        let f = reencryption_runtime_fixture();
        let id = IndexId::parse("claim-fulltext").unwrap();
        let original = f.runtime.active_index_for_test(&id).unwrap().unwrap();
        let provider = f.provider.clone();
        let result =
            f.runtime
                .reencrypt_index_generation_with_owner_hook(&id, Generation(2), move || {
                    let count = AtomicUsize::new(0);
                    provider.set_decrypt_hook(Arc::new(move |context| {
                        if artifact_context(context)
                            && count.fetch_add(1, Ordering::SeqCst) + 1 == offset
                        {
                            return Err(KeyProviderError::AccessDenied);
                        }
                        Ok(())
                    }));
                });
        assert!(result.is_err(), "phase={offset}: {result:?}");
        assert_eq!(f.runtime.heads().unwrap(), (3, 3, 3));
        assert_eq!(
            f.runtime
                .metrics_snapshot()
                .unwrap()
                .transaction_memory
                .used,
            0
        );
        assert!(Arc::ptr_eq(
            &original,
            &f.runtime.active_index_for_test(&id).unwrap().unwrap()
        ));
        assert_eq!(quarantine_count(f.directory.path()), 1);
        f.provider.set_decrypt_hook(Arc::new(|_| Ok(())));
        assert!(
            f.runtime
                .reencrypt_index_generation_once(&id, Generation(2))
                .unwrap()
                .migrated
        );
        assert_eq!(f.runtime.heads().unwrap(), (4, 4, 4));
    }
}

#[test]
fn rebind_each_final_artifact_provider_unwind_releases_original_fee_without_engine_poison() {
    for offset in 1..=actual_phases() {
        let f = reencryption_runtime_fixture();
        let id = IndexId::parse("claim-fulltext").unwrap();
        let provider = f.provider.clone();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            f.runtime
                .reencrypt_index_generation_with_owner_hook(&id, Generation(2), move || {
                    let count = AtomicUsize::new(0);
                    provider.set_decrypt_hook(Arc::new(move |context| {
                        assert!(
                            !(artifact_context(context)
                                && count.fetch_add(1, Ordering::SeqCst) + 1 == offset),
                            "final artifact provider unwind phase={offset}"
                        );
                        Ok(())
                    }));
                })
        }));
        assert!(result.is_err(), "phase={offset}");
        assert_eq!(f.runtime.heads().unwrap(), (3, 3, 3));
        assert_eq!(
            f.runtime
                .metrics_snapshot()
                .unwrap()
                .transaction_memory
                .used,
            0
        );
        assert_eq!(quarantine_count(f.directory.path()), 1);
        f.provider.set_decrypt_hook(Arc::new(|_| Ok(())));
        assert!(
            f.runtime
                .reencrypt_index_generation_once(&id, Generation(2))
                .unwrap()
                .migrated
        );
        assert_eq!(f.runtime.heads().unwrap(), (4, 4, 4));
    }
}

#[test]
fn rebind_actual_coordinator_rejects_missing_active_preparation_before_wal() {
    let f = reencryption_runtime_fixture();
    let id = IndexId::parse("claim-fulltext").unwrap();
    let result = f
        .runtime
        .reencrypt_index_generation_without_active_preparation_for_test(&id, Generation(2));
    assert!(
        matches!(result, Err(Error::Conflict(ref message)) if message == "prepared encrypted rebinding differs from original active authority"),
        "{result:?}"
    );
    assert_eq!(f.runtime.heads().unwrap(), (3, 3, 3));
    assert_eq!(
        f.runtime
            .metrics_snapshot()
            .unwrap()
            .transaction_memory
            .used,
        0
    );
    assert_eq!(quarantine_count(f.directory.path()), 1);
    assert!(
        f.runtime
            .reencrypt_index_generation_once(&id, Generation(2))
            .unwrap()
            .migrated
    );
}
