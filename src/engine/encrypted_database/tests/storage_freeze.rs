//! Public ingest crossing the actual automatic encrypted Delta freeze.
use super::claim_transition_hook_tests::{DATABASE_ID, KEY_ID, Provider, SECURITY_DOMAIN};
use super::*;
use crate::engine::test_tempdir as tempfile;
use cognivium_envelope_crypto::{
    GeneratedDataKey, KMS_CONTEXT_BYTES, KeyProvider, KeyProviderError, ObjectKind,
};
use std::sync::{
    Condvar, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
    mpsc,
};
use std::time::Duration;
use zeroize::Zeroizing;
#[path = "storage_freeze/phases.rs"]
mod phases;
#[path = "storage_freeze/pressure.rs"]
mod pressure;

#[derive(Default)]
struct Pause {
    entered: bool,
    released: bool,
}

#[derive(Default)]
struct FreezeProvider {
    inner: Provider,
    armed: AtomicBool,
    delta_generates: AtomicUsize,
    gate: Mutex<Pause>,
    changed: Condvar,
}

impl FreezeProvider {
    fn wait(&self) -> bool {
        let (gate, timed) = self
            .changed
            .wait_timeout_while(self.gate.lock().unwrap(), Duration::from_secs(10), |g| {
                !g.entered
            })
            .unwrap();
        !timed.timed_out() || gate.entered
    }

    fn release(&self) {
        self.gate.lock().unwrap().released = true;
        self.changed.notify_all();
    }
}

impl KeyProvider for FreezeProvider {
    fn generate_data_key(
        &self,
        key: &str,
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
        if context[KMS_CONTEXT_BYTES - 1] == ObjectKind::Delta as u8 {
            self.delta_generates.fetch_add(1, Ordering::SeqCst);
            if self.armed.swap(false, Ordering::SeqCst) {
                let mut gate = self.gate.lock().unwrap();
                gate.entered = true;
                self.changed.notify_all();
                while !gate.released {
                    gate = self.changed.wait(gate).unwrap();
                }
            }
        }
        self.inner.generate_data_key(key, context)
    }

    fn decrypt_data_key(
        &self,
        key: &str,
        wrapped: &[u8],
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        self.inner.decrypt_data_key(key, wrapped, context)
    }
}

#[test]
fn public_ingest_automatic_delta_freeze_releases_engine_and_storage_while_provider_is_paused() {
    let root = super::rotation_test_support::RetainedFailureRoot::new(tempfile::tempdir().unwrap());
    let provider = Arc::new(FreezeProvider::default());
    let resources = DatabaseRuntime::default()
        .with_encryption_key_provider(provider.clone())
        .unwrap();
    let mut config = DatabaseConfig::new(root.path()).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    // A new directed fixture activates the real soft threshold. Existing caps,
    // WAL thresholds and all original named gates keep their values.
    config.storage.freeze_rows = 1;
    let db = Arc::new(EncryptedDatabase::open(config, resources).unwrap());
    provider.armed.store(true, Ordering::SeqCst);
    let writing = db.clone();
    let first = std::thread::spawn(move || {
        writing.ingest(
            "tenant-freeze",
            "original-freeze",
            crate::engine::tests::input(),
        )
    });
    if !provider.wait() {
        provider.release();
        panic!(
            "actual automatic Delta generate was not reached: {:?}",
            first.join()
        );
    }
    let (send, receive) = mpsc::channel();
    let (task_send, task_receive) = mpsc::channel();
    let independent = db.clone();
    let writer = std::thread::spawn(move || {
        let _ = task_send.send(std::fs::read_link("/proc/thread-self"));
        let started = std::time::Instant::now();
        let metrics = independent.metrics().map(|m| {
            (
                m.ready,
                m.wal_head,
                m.storage_head,
                m.state_head,
                m.storage.prepared_write_pending,
            )
        });
        let metrics_us = started.elapsed().as_micros();
        let advanced = independent.ingest(
            "tenant-independent",
            "during-automatic-freeze",
            crate::engine::tests::input(),
        );
        let _ = send.send((metrics, advanced, metrics_us, started.elapsed().as_micros()));
    });
    let concurrent = receive.recv_timeout(Duration::from_secs(5));
    let native = concurrent.is_err().then(|| {
        task_receive
            .try_recv()
            .ok()
            .and_then(|task| task.ok())
            .map(|task| crate::engine::test_native_wait::native_task_wait(&task))
    });
    // Unblock and join every actual worker before any success assertion.
    provider.release();
    writer.join().unwrap();
    let original = first.join().unwrap();
    let late = receive.try_recv();
    eprintln!(
        "automatic-Delta real_generate_count={} concurrent={concurrent:?} late={late:?} original={original:?} native={native:?}",
        provider.delta_generates.load(Ordering::SeqCst)
    );
    let (metrics, independent, _, _) = concurrent.expect(
        "automatic encrypted Storage freeze retained Engine or Storage during actual provider work",
    );
    let (ready, wal, storage, state, pending) = metrics.unwrap();
    assert!(ready && !pending);
    assert_eq!((wal, storage), (state, state));
    let independent = independent.unwrap();
    assert_eq!(independent.commit_seq, state + 1);
    match original {
        Ok(response) => assert_eq!(response.commit_seq, 1),
        Err(Error::Backpressure { .. }) => assert_eq!(state, 0),
        other => panic!(
            "freeze must preserve the actual durable result or original pre-WAL rejection: {other:?}"
        ),
    }
    let original = db
        .ingest(
            "tenant-freeze",
            "original-freeze",
            crate::engine::tests::input(),
        )
        .unwrap();
    let mut committed = [original.commit_seq, independent.commit_seq];
    committed.sort_unstable();
    assert_eq!(committed, [1, 2]);
    let metrics = db.metrics().unwrap();
    assert_eq!(
        (metrics.wal_head, metrics.storage_head, metrics.state_head),
        (2, 2, 2)
    );
    assert!(metrics.ready && !metrics.storage.prepared_write_pending);
    assert_eq!(metrics.transaction_memory.used, 0);
    assert!(metrics.storage.freezes_total > 0);
}
