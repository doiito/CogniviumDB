//! Real backup KMS pause: new readers and an ordinary writer must advance.
use super::*;
use crate::engine::test_tempdir as tempfile;

#[cfg(feature = "fault-injection")]
#[path = "online_wal_append.rs"]
mod wal_append;

#[derive(Default)]
struct ControlProvider {
    inner: Provider,
    armed: AtomicBool,
    gate: Mutex<(bool, bool)>,
    changed: Condvar,
    control_decrypts: AtomicUsize,
}

impl ControlProvider {
    fn wait(&self) -> bool {
        let (state, _) = self
            .changed
            .wait_timeout_while(self.gate.lock().unwrap(), Duration::from_secs(10), |s| !s.0)
            .unwrap();
        state.0
    }

    fn release(&self) {
        self.armed.store(false, Ordering::SeqCst);
        self.gate.lock().unwrap().1 = true;
        self.changed.notify_all();
    }
}

impl KeyProvider for ControlProvider {
    fn generate_data_key(
        &self,
        key: &str,
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
        self.inner.generate_data_key(key, context)
    }

    fn decrypt_data_key(
        &self,
        key: &str,
        wrapped: &[u8],
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        if context[KMS_CONTEXT_BYTES - 1] == ObjectKind::Control as u8 {
            self.control_decrypts.fetch_add(1, Ordering::SeqCst);
            if self.armed.swap(false, Ordering::SeqCst) {
                let mut state = self.gate.lock().unwrap();
                state.0 = true;
                self.changed.notify_all();
                while !state.1 {
                    state = self.changed.wait(state).unwrap();
                }
            }
        }
        self.inner.decrypt_data_key(key, wrapped, context)
    }
}

struct Release(Arc<ControlProvider>);
impl Drop for Release {
    fn drop(&mut self) {
        self.0.release();
    }
}

struct FailureRoot(Option<tempfile::TempDir>);
impl FailureRoot {
    fn new() -> Self {
        Self(Some(tempfile::tempdir().unwrap()))
    }
    fn path(&self) -> &Path {
        self.0.as_ref().unwrap().path()
    }
}
impl Drop for FailureRoot {
    fn drop(&mut self) {
        if thread::panicking() {
            eprintln!(
                "retained_online_backup_failure_root={}",
                self.0.take().unwrap().keep().display()
            );
        }
    }
}

fn runtime(provider: &Arc<ControlProvider>) -> DatabaseRuntime {
    DatabaseRuntime::default()
        .with_encryption_key_provider(provider.clone())
        .unwrap()
}

#[test]
fn real_backup_control_decrypt_keeps_new_readers_and_independent_commit_live_at_one_snapshot() {
    let root = FailureRoot::new();
    let source = root.path().join("database");
    let backup = root.path().join("backup");
    let config = DatabaseConfig::new(&source).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    let provider = Arc::new(ControlProvider::default());
    let database = Arc::new(EncryptedDatabase::open(config.clone(), runtime(&provider)).unwrap());
    assert_eq!(
        database
            .ingest(
                "tenant-online-backup",
                "seed",
                input("checkpoint:online-backup-seed")
            )
            .unwrap()
            .commit_seq,
        1
    );
    database.runtime.enable_retrieve_diagnostics_for_test();
    let before = provider.control_decrypts.load(Ordering::SeqCst);
    provider.armed.store(true, Ordering::SeqCst);
    let observed = thread::scope(|scope| {
        // Closure-local release drops before scope joins if any assertion or
        // worker fails. No paused provider can strand scope unwinding.
        let release = Release(provider.clone());
        let db = database.clone();
        let output = backup.clone();
        let backing = scope.spawn(move || db.backup(&output));
        if !provider.wait() {
            drop(release);
            panic!("real Control decrypt not reached: {:?}", backing.join());
        }
        let (started_tx, started_rx) = mpsc::channel();
        let (metrics_tx, metrics_rx) = mpsc::channel();
        let (query_tx, query_rx) = mpsc::channel();
        let (write_tx, write_rx) = mpsc::channel();
        let db = database.clone();
        let started = started_tx.clone();
        let metrics = scope.spawn(move || {
            started.send(()).unwrap();
            metrics_tx
                .send(
                    db.metrics()
                        .map(|m| (m.ready, m.wal_head, m.storage_head, m.state_head)),
                )
                .unwrap();
        });
        let db = database.clone();
        let started = started_tx.clone();
        let query = scope.spawn(move || {
            started.send(()).unwrap();
            let request = RetrievalRequest {
                query: "checkpoint".into(),
                ..Default::default()
            };
            let started = Instant::now();
            let result = db.retrieve("tenant-online-backup", &request).map(|_| ());
            eprintln!(
                "online_query_probe stage=returned elapsed_us={} result={result:?} io={:?}",
                started.elapsed().as_micros(),
                db.resources.resource_governor.device_io().snapshot()
            );
            query_tx.send(result).unwrap();
        });
        let db = database.clone();
        let writer = scope.spawn(move || {
            started_tx.send(()).unwrap();
            write_tx
                .send(db.ingest(
                    "tenant-online-backup",
                    "independent",
                    input("checkpoint:online-backup-independent"),
                ))
                .unwrap();
        });
        let startup_end = Instant::now() + Duration::from_secs(10);
        for _ in 0..3 {
            started_rx
                .recv_timeout(startup_end.saturating_duration_since(Instant::now()))
                .unwrap();
        }
        // One original five-second observation endpoint for all three workers.
        let end = Instant::now() + Duration::from_secs(5);
        let early_metrics = metrics_rx
            .recv_timeout(end.saturating_duration_since(Instant::now()))
            .ok();
        let early_query = query_rx
            .recv_timeout(end.saturating_duration_since(Instant::now()))
            .ok();
        let early_write = write_rx
            .recv_timeout(end.saturating_duration_since(Instant::now()))
            .ok();
        drop(release);
        metrics.join().unwrap();
        query.join().unwrap();
        writer.join().unwrap();
        let manifest = backing.join().unwrap().unwrap();
        eprintln!(
            "online_backup real_Control_decrypts={} early_metrics={early_metrics:?} early_query={early_query:?} early_write={early_write:?} late_metrics={:?} late_query={:?} late_write={:?}",
            provider.control_decrypts.load(Ordering::SeqCst) - before,
            metrics_rx.try_recv(),
            query_rx.try_recv(),
            write_rx.try_recv()
        );
        (early_metrics, early_query, early_write, manifest)
    });
    assert_eq!(observed.3.commit_seq, 1);
    assert_eq!(database.commit_seq().unwrap(), 2);
    let current = database.metrics().unwrap();
    assert!(current.ready);
    assert_eq!(
        (current.wal_head, current.storage_head, current.state_head),
        (2, 2, 2)
    );
    assert_eq!(
        cognivium_backup_local::verify(&backup, &Default::default())
            .unwrap()
            .commit_seq,
        1
    );
    let mut restored_config = config;
    restored_config.data_dir = root.path().join("restored");
    assert_eq!(
        EncryptedDatabase::restore(&backup, restored_config.clone(), runtime(&provider)).unwrap(),
        observed.3
    );
    let restored = EncryptedDatabase::open(restored_config, runtime(&provider)).unwrap();
    assert_eq!(restored.commit_seq().unwrap(), 1);
    let seed = restored
        .ingest(
            "tenant-online-backup",
            "seed",
            input("checkpoint:online-backup-seed"),
        )
        .unwrap();
    assert!(seed.idempotent_replay && seed.commit_seq == 1);
    let independent = restored
        .ingest(
            "tenant-online-backup",
            "independent",
            input("checkpoint:online-backup-independent"),
        )
        .unwrap();
    assert!(!independent.idempotent_replay && independent.commit_seq == 2);
    // Physical snapshot/recovery and every worker finish before diagnosing
    // the lock boundary; a blocked observer cannot hide partial durability.
    let metrics = observed
        .0
        .expect("backup Control KMS retained Engine and blocked new metrics")
        .unwrap();
    assert!(metrics.0 && metrics.1 == metrics.2 && metrics.2 == metrics.3);
    observed
        .1
        .expect("backup Control KMS blocked a fresh retrieval")
        .unwrap();
    assert_eq!(
        observed
            .2
            .expect("backup Control KMS blocked independent ordinary commit")
            .unwrap()
            .commit_seq,
        2
    );
}
