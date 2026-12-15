//! Pause both real Control generates, then capture independent new State readers.
use super::*;
use std::sync::{Condvar, Mutex, atomic::AtomicUsize, mpsc};
use std::time::Duration;

use cognivium_common::Deadline;

#[cfg(unix)]
mod process;

#[derive(Default)]
struct Gate {
    remaining: usize,
    entered: bool,
    released: bool,
}

struct Provider {
    inner: TestProvider,
    generates: AtomicUsize,
    decrypts: AtomicUsize,
    gate: Mutex<Gate>,
    changed: Condvar,
}

impl Provider {
    fn new() -> Self {
        Self {
            inner: TestProvider::new(),
            generates: AtomicUsize::new(0),
            decrypts: AtomicUsize::new(0),
            gate: Mutex::new(Gate::default()),
            changed: Condvar::new(),
        }
    }

    fn arm(&self, offset: usize) {
        *self.gate.lock().unwrap() = Gate {
            remaining: offset,
            ..Gate::default()
        };
    }

    fn wait(&self) -> bool {
        let (gate, _) = self
            .changed
            .wait_timeout_while(self.gate.lock().unwrap(), Duration::from_secs(10), |g| {
                !g.entered
            })
            .unwrap();
        gate.entered
    }

    fn release(&self) {
        self.gate.lock().unwrap().released = true;
        self.changed.notify_all();
    }

    fn counts(&self) -> (usize, usize) {
        (
            self.generates.load(Ordering::SeqCst),
            self.decrypts.load(Ordering::SeqCst),
        )
    }
}

impl KeyProvider for Provider {
    fn generate_data_key(
        &self,
        key: &str,
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
        if context[KMS_CONTEXT_BYTES - 1] == ObjectKind::Control as u8 {
            self.generates.fetch_add(1, Ordering::SeqCst);
            let mut gate = self.gate.lock().unwrap();
            if gate.remaining > 0 {
                gate.remaining -= 1;
                if gate.remaining == 0 {
                    gate.entered = true;
                    self.changed.notify_all();
                    while !gate.released {
                        gate = self.changed.wait(gate).unwrap();
                    }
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
        if context[KMS_CONTEXT_BYTES - 1] == ObjectKind::Control as u8 {
            self.decrypts.fetch_add(1, Ordering::SeqCst);
        }
        self.inner.decrypt_data_key(key, wrapped, context)
    }
}

struct FailureRoot {
    root: Option<tempfile::TempDir>,
    failed: bool,
}

impl FailureRoot {
    fn new() -> Self {
        Self {
            root: Some(tempfile::tempdir().unwrap()),
            failed: false,
        }
    }

    fn path(&self) -> &Path {
        self.root.as_ref().unwrap().path()
    }
}

impl Drop for FailureRoot {
    fn drop(&mut self) {
        if (self.failed || std::thread::panicking())
            && let Some(root) = self.root.take()
        {
            eprintln!(
                "retained_control_state_failure_root={}",
                root.keep().display()
            );
        }
    }
}

fn seed(storage: &LocalStorage) -> MutationBatch {
    let batch = MutationBatch {
        mutations: vec![Mutation {
            resource_id: ResourceId::parse("control-state-reader").unwrap(),
            type_url: "control.state.reader".into(),
            schema_version: 1,
            operation: MutationOperation::Put,
            payload: b"original-reader".to_vec(),
        }],
    };
    let prepared = storage.prepare(&batch).unwrap();
    storage
        .publish_encrypted_commit_deferred(
            prepared,
            CommitReceipt {
                commit_seq: CommitSeq(1),
                durable_lsn: 1,
            },
        )
        .unwrap();
    batch
}

/// Each observer starts independently. They share one five-second observation
/// endpoint; a blocked metrics reader cannot prevent the snapshot from starting.
fn observe(
    storage: Arc<LocalStorage>,
    provider: Arc<Provider>,
    offset: usize,
    head: CommitSeq,
    operation: impl FnOnce(Arc<LocalStorage>) -> Result<()> + Send + 'static,
) -> bool {
    let before = provider.counts();
    provider.arm(offset);
    let writing = storage.clone();
    let writer = std::thread::spawn(move || operation(writing));
    let entered = provider.wait();
    let (metric_send, metric_receive) = mpsc::channel();
    let reading = storage.clone();
    let metrics = std::thread::spawn(move || {
        let _ = metric_send.send(reading.encrypted_operational_snapshot());
    });
    let (snapshot_send, snapshot_receive) = mpsc::channel();
    let reading = storage.clone();
    let snapshots = std::thread::spawn(move || {
        let _ = snapshot_send.send(reading.snapshot(head));
    });
    let endpoint = Deadline::after(Duration::from_secs(5));
    let metric_result = metric_receive.recv_timeout(endpoint.remaining());
    let snapshot_result = snapshot_receive.recv_timeout(endpoint.remaining());
    let during = provider.counts();
    // Always release and join every worker before assertions or root retention.
    provider.release();
    let written = writer.join();
    let metrics_joined = metrics.join();
    let snapshots_joined = snapshots.join();
    let timely = entered && metric_result.is_ok() && snapshot_result.is_ok();
    eprintln!(
        "real-Control offset={offset} entered={entered} metrics_timely={} snapshot_timely={} before={before:?} during={during:?} after={:?} written={written:?}",
        metric_result.is_ok(),
        snapshot_result.is_ok(),
        provider.counts()
    );
    assert!(entered, "actual Control generate was not reached");
    written.unwrap().unwrap();
    metrics_joined.unwrap();
    snapshots_joined.unwrap();
    assert_eq!(during, (before.0 + offset, before.1));
    assert_eq!(provider.counts(), (before.0 + 2, before.1));
    if let Ok(metrics) = metric_result {
        let metrics = metrics.unwrap();
        assert_eq!(metrics.logical_head, head);
        assert!(!metrics.publication.recovery_required);
    }
    if let Ok(snapshot) = snapshot_result {
        drop(snapshot.unwrap());
    }
    assert!(!storage.publication_status().recovery_required);
    timely
}

#[test]
fn explicit_freeze_keeps_new_state_readers_live_during_both_actual_control_key_calls() {
    let mut results = Vec::new();
    for offset in 1..=2 {
        let mut root = FailureRoot::new();
        let provider = Arc::new(Provider::new());
        let storage = super::health::storage(
            root.path(),
            StorageResources::isolated(&LocalStorageConfig::default()).unwrap(),
            provider.clone(),
        );
        let batch = seed(&storage);
        let old = storage.snapshot(CommitSeq(1)).unwrap();
        let timely = observe(
            storage.clone(),
            provider.clone(),
            offset,
            CommitSeq(1),
            |s| s.flush_delta().map(|changed| assert!(changed)),
        );
        root.failed = !timely;
        let installed = storage.encrypted_operational_snapshot().unwrap();
        assert_eq!(installed.durable_delta_watermark, CommitSeq(1));
        assert_eq!(installed.freezes_total, 1);
        assert_eq!(
            old.get(&batch.mutations[0].resource_id).unwrap(),
            Some(b"original-reader".to_vec())
        );
        drop((old, storage));
        let reopened = super::history::readonly(root.path(), provider.as_ref());
        assert_eq!(reopened.head().unwrap(), CommitSeq(1));
        assert_eq!(
            reopened
                .snapshot(CommitSeq(1))
                .unwrap()
                .get(&batch.mutations[0].resource_id)
                .unwrap(),
            Some(b"original-reader".to_vec())
        );
        results.push(timely);
    }
    assert!(
        results.iter().all(|result| *result),
        "new State readers waited for explicit Control KMS: {results:?}"
    );
}

#[test]
fn pending_history_keeps_new_state_readers_live_during_both_actual_control_key_calls() {
    let mut results = Vec::new();
    for offset in 1..=2 {
        let mut root = FailureRoot::new();
        let provider = Arc::new(Provider::new());
        let storage = Arc::new(super::history::fixture(root.path(), provider.clone()));
        let old = storage.snapshot(CommitSeq(1)).unwrap();
        let timely = observe(
            storage.clone(),
            provider.clone(),
            offset,
            CommitSeq(3),
            |s| {
                super::history::reconcile(&s, super::history::history()).map(|c| {
                    assert_eq!(c.commit_seq, CommitSeq(3));
                })
            },
        );
        root.failed = !timely;
        assert_eq!(
            super::history::get(old.as_ref(), "review:a"),
            Some(b"encrypted-history-reconstruction-marker".to_vec())
        );
        assert_eq!(
            storage
                .prepare(&MutationBatch {
                    mutations: Vec::new()
                })
                .unwrap_err()
                .code,
            "STORAGE_RECOVERY_PENDING"
        );
        drop((old, storage));
        let reopened = super::history::readonly(root.path(), provider.as_ref());
        assert_eq!(reopened.head().unwrap(), CommitSeq(3));
        let snapshot = reopened.snapshot(CommitSeq(3)).unwrap();
        assert_eq!(
            super::history::get(snapshot.as_ref(), "meta:coverage"),
            Some(b"complete".to_vec())
        );
        assert_eq!(
            super::history::get(snapshot.as_ref(), "unrelated"),
            Some(b"preserved".to_vec())
        );
        assert_eq!(super::history::get(snapshot.as_ref(), "review:a"), None);
        assert_eq!(super::history::get(snapshot.as_ref(), "review:b"), None);
        results.push(timely);
    }
    assert!(
        results.iter().all(|result| *result),
        "new State readers waited for pending-history Control KMS: {results:?}"
    );
}

#[test]
fn pending_history_original_deadline_stops_before_the_second_control_key() {
    let root = FailureRoot::new();
    let provider = Arc::new(Provider::new());
    let storage = Arc::new(super::history::fixture(root.path(), provider.clone()));
    let previous = fs::read(root.path().join("base/MANIFEST.head")).unwrap();
    let before = provider.counts();
    provider.arm(1);
    let deadline = Deadline::after(Duration::from_secs(5));
    let writing = storage.clone();
    let worker = std::thread::spawn(move || {
        writing.reconcile_encrypted_history_pending_with_deadline(
            CommitSeq(3),
            super::history::history(),
            "review:",
            "review-locator",
            deadline,
        )
    });
    let entered = provider.wait();
    let before_expiry = deadline.check().is_ok();
    if entered {
        std::thread::sleep(deadline.remaining());
        while deadline.check().is_ok() {
            std::thread::yield_now();
        }
    }
    provider.release();
    let result = worker.join();
    eprintln!(
        "history-original-deadline entered={entered} before_expiry={before_expiry} before={before:?} after={:?} result={result:?}",
        provider.counts()
    );
    assert!(
        entered && before_expiry,
        "actual Control not reached before original expiry"
    );
    assert_eq!(result.unwrap().unwrap_err().code, "DEADLINE_EXCEEDED");
    assert_eq!(
        fs::read(root.path().join("base/MANIFEST.head")).unwrap(),
        previous
    );
    let counts = provider.counts();
    let status = storage.encrypted_operational_snapshot().unwrap();
    assert_eq!(status.logical_head, CommitSeq(3));
    assert!(status.publication.recovery_required && !status.prepared_write_pending);
    drop(storage);
    let reopened = super::history::readonly(root.path(), provider.as_ref());
    assert_eq!(reopened.head().unwrap(), CommitSeq(2));
    assert_eq!(
        super::history::get(
            reopened.snapshot(CommitSeq(2)).unwrap().as_ref(),
            "meta:coverage"
        ),
        None
    );
    assert_eq!(
        counts,
        (before.0 + 1, before.1),
        "expired original history operation reached another Control key"
    );
}
