//! Original live Storage account and actual Delta provider for all Index tails.
use super::rebinding_open::Gate;
use super::*;
use crate::engine::test_tempdir as tempfile;
use std::{
    fmt::Debug,
    ops::Deref,
    sync::{atomic::AtomicBool, mpsc},
};

pub(super) type Runtime =
    crate::engine::initialization::encrypted_bootstrap::index_runtime::EncryptedDatabaseRuntime;

pub(super) struct RetainedFixture(Option<ReencryptionRuntimeFixture>);
impl RetainedFixture {
    pub(super) fn new(f: ReencryptionRuntimeFixture) -> Self {
        Self(Some(f))
    }
    pub(super) fn reopen(mut self) -> Reopened {
        let f = self.0.take().expect("Index fixture still owns its runtime");
        let ReencryptionRuntimeFixture {
            runtime,
            directory,
            provider,
            ..
        } = f;
        drop(runtime);
        let directory = DirectoryOwner(Some(directory));
        let config = super::rebinding_commit::reopen_config(directory.path());
        let db = crate::engine::EncryptedDatabase::open(
            config,
            crate::engine::DatabaseRuntime::default()
                .with_encryption_key_provider(provider)
                .unwrap(),
        )
        .unwrap();
        Reopened {
            db,
            _directory: directory,
        }
    }
}
impl Deref for RetainedFixture {
    type Target = ReencryptionRuntimeFixture;
    fn deref(&self) -> &Self::Target {
        self.0.as_ref().expect("Index fixture owner remains live")
    }
}
impl Drop for RetainedFixture {
    fn drop(&mut self) {
        if std::thread::panicking()
            && let Some(f) = self.0.take()
        {
            let ReencryptionRuntimeFixture { directory, .. } = f;
            eprintln!(
                "Index pressure retained_failure_root={:?}",
                directory.keep()
            );
        }
    }
}

pub(super) struct Reopened {
    pub db: crate::engine::EncryptedDatabase,
    _directory: DirectoryOwner,
}
struct DirectoryOwner(Option<tempfile::TempDir>);
impl DirectoryOwner {
    fn path(&self) -> &std::path::Path {
        self.0
            .as_ref()
            .expect("Index directory remains owned")
            .path()
    }
}
impl Drop for DirectoryOwner {
    fn drop(&mut self) {
        if std::thread::panicking()
            && let Some(directory) = self.0.take()
        {
            eprintln!(
                "Index pressure reopen retained_failure_root={:?}",
                directory.keep()
            );
        }
    }
}

pub(super) fn run<T: Debug + Send + 'static>(
    f: &ReencryptionRuntimeFixture,
    operation: impl FnOnce(Arc<Runtime>) -> crate::engine::Result<T> + Send + 'static,
) -> T {
    let mut seed = crate::engine::tests::input();
    seed.text = "Index pressure original prefix ".repeat(256);
    f.runtime.ingest("pressure-prefix", "prefix", seed).unwrap();
    let head = f.runtime.heads().unwrap().0;
    let account = f.runtime.test_storage_pressure_account().unwrap();
    let usage = account.usage();
    let metrics = f.runtime.metrics_snapshot().unwrap();
    assert_eq!(
        (usage.used, usage.limit),
        (
            metrics.storage.memtable_retained_bytes,
            metrics.storage.memtable_retained_limit_bytes
        )
    );
    let defaults = LocalStorageConfig::default();
    assert!(
        metrics.storage.memtable_rows > 0 && metrics.storage.memtable_rows < defaults.freeze_rows
    );
    assert!(metrics.storage.memtable_bytes < defaults.freeze_bytes);
    let original_freezes = metrics.storage.freezes_total;
    let pressure = account.reserve(usage.limit - usage.used - 1).unwrap();
    let gate = Arc::new(Gate::default());
    let entered = gate.clone();
    let once = AtomicBool::new(true);
    f.provider.set_generate_hook(Arc::new(move |context| {
        if context[KMS_CONTEXT_BYTES - 1] == ObjectKind::Delta as u8
            && once.swap(false, Ordering::SeqCst)
        {
            entered.enter();
        }
        Ok(())
    }));
    let runtime = f.runtime.clone();
    let worker = std::thread::spawn(move || operation(runtime));
    if !gate.wait() {
        gate.release();
        panic!(
            "Index original pressure did not reach Delta generate: {:?}",
            worker.join()
        );
    }
    let (send, receive) = mpsc::channel();
    let runtime = f.runtime.clone();
    let observer = std::thread::spawn(move || {
        let start = std::time::Instant::now();
        let metrics = runtime.metrics_snapshot().map(|m| {
            (
                m.ready,
                m.wal_head,
                m.storage_head,
                m.state_head,
                m.storage.prepared_write_pending,
            )
        });
        let metrics_us = start.elapsed().as_micros();
        let independent = runtime.ingest(
            "index-pressure-independent",
            "busy",
            crate::engine::tests::input(),
        );
        let _ = send.send((
            metrics,
            independent,
            metrics_us,
            start.elapsed().as_micros(),
        ));
    });
    let early = receive.recv_timeout(Duration::from_secs(5));
    gate.release();
    observer.join().unwrap();
    let result = worker.join().unwrap();
    let late = receive.try_recv();
    eprintln!(
        "Index-real-pressure head={head} before={usage:?} held={:?} early={early:?} late={late:?} original={result:?}",
        account.usage()
    );
    let (metrics, independent, _, _) =
        early.expect("Index pressure retained Engine or Storage during real KMS");
    assert_eq!(metrics.unwrap(), (true, head, head, head, false));
    assert!(
        matches!(independent,Err(Error::Backpressure { ref code,.. }) if code=="STORAGE_MAINTENANCE_BUSY"),
        "{independent:?}"
    );
    let result = result.unwrap();
    assert_eq!(f.runtime.heads().unwrap(), (head + 1, head + 1, head + 1));
    let final_metrics = f.runtime.metrics_snapshot().unwrap();
    assert!(final_metrics.ready && !final_metrics.storage.prepared_write_pending);
    assert_eq!(final_metrics.storage.freezes_total, original_freezes + 1);
    assert_eq!(final_metrics.transaction_memory.used, 0);
    drop(pressure);
    result
}
