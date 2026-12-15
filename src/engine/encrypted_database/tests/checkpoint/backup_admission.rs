//! Actual online backup concurrency and same-thread provider admission.
use super::*;
use crate::engine::test_tempdir as tempfile;

#[path = "backup_admission/provider.rs"]
mod provider;
use provider::{CancelOnDrop, ParallelProvider, ReentryProbe, ReentryProvider, Release};

fn config(path: &Path) -> DatabaseConfig {
    DatabaseConfig::new(path).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    )
}

fn runtime(provider: Arc<dyn KeyProvider>) -> DatabaseRuntime {
    DatabaseRuntime::default()
        .with_encryption_key_provider(provider)
        .unwrap()
}

fn unbounded_checkpoint(database: &EncryptedDatabase) -> Result<EncryptedHistoryCheckpointReport> {
    database.checkpoint(
        EncryptedCheckpointOptions {
            mode: EncryptedCheckpointMode::Advance,
            deadline: Deadline::unbounded(),
        },
        &AtomicBool::new(false),
    )
}

fn require_wait_without_keys(
    database: &EncryptedDatabase,
    provider: &ParallelProvider,
    path: &Path,
) {
    let before = provider.inner.generate_count();
    let error = database
        .checkpoint(
            checkpoint_options(EncryptedCheckpointMode::Advance, Duration::from_millis(40)),
            &AtomicBool::new(false),
        )
        .unwrap_err();
    assert!(matches!(error, Error::DeadlineExceeded), "{error:?}");
    assert_eq!(provider.inner.generate_count(), before);
    assert!(!path.join("recovery-encrypted").exists());
    // The disabled public facade is a no-op. Exercise the original runtime
    // consumer, as the existing checkpoint maintenance-lease test does.
    let error = database
        .runtime
        .run_background_maintenance()
        .err()
        .expect("maintenance entered during backup");
    assert!(
        matches!(error, Error::Backpressure { ref code, .. } if code == "ENCRYPTED_MAINTENANCE_BUSY")
    );
}

#[test]
fn parallel_real_backups_keep_maintenance_waiting_until_last_release_with_fresh_query_and_writer() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("database");
    let first_path = root.path().join("first-backup");
    let second_path = root.path().join("second-backup");
    let provider = Arc::new(ParallelProvider::default());
    let database =
        Arc::new(EncryptedDatabase::open(config(&path), runtime(provider.clone())).unwrap());
    database
        .ingest("tenant-parallel", "seed", input("checkpoint:parallel-seed"))
        .unwrap();
    provider.armed.store(true, Ordering::Release);
    let manifests = thread::scope(|scope| {
        let _release = Release(provider.clone());
        let db = database.clone();
        let output = first_path.clone();
        let first = scope.spawn(move || db.backup(&output));
        assert!(
            provider.wait(0),
            "first actual backup Control decrypt not reached"
        );
        let db = database.clone();
        let output = second_path.clone();
        let second = scope.spawn(move || db.backup(&output));
        assert!(
            provider.wait(1),
            "parallel backup did not reach its own Control provider"
        );
        require_wait_without_keys(&database, &provider, &path);

        let (query_tx, query_rx) = mpsc::channel();
        let (write_tx, write_rx) = mpsc::channel();
        let db = database.clone();
        let query = scope.spawn(move || {
            query_tx
                .send(
                    db.retrieve(
                        "tenant-parallel",
                        &RetrievalRequest {
                            query: "checkpoint".into(),
                            ..Default::default()
                        },
                    )
                    .map(|_| ()),
                )
                .unwrap();
        });
        let db = database.clone();
        let writer = scope.spawn(move || {
            write_tx
                .send(db.ingest(
                    "tenant-parallel",
                    "independent",
                    input("checkpoint:parallel-independent"),
                ))
                .unwrap();
        });
        let end = Instant::now() + Duration::from_secs(5);
        let early_query = query_rx.recv_timeout(end.saturating_duration_since(Instant::now()));
        let early_write = write_rx.recv_timeout(end.saturating_duration_since(Instant::now()));
        // Fail-safe release precedes implicit scoped joins on every panic.
        early_query
            .expect("both paused backups blocked a fresh default query")
            .unwrap();
        assert_eq!(
            early_write
                .expect("both paused backups blocked ordinary writer")
                .unwrap()
                .commit_seq,
            2
        );
        query.join().unwrap();
        writer.join().unwrap();
        assert_eq!(database.commit_seq().unwrap(), 2);

        provider.release(0);
        let first = first.join().unwrap().unwrap();
        assert_eq!(first.commit_seq, 1);
        require_wait_without_keys(&database, &provider, &path);
        database
            .retrieve(
                "tenant-parallel",
                &RetrievalRequest {
                    query: "checkpoint".into(),
                    ..Default::default()
                },
            )
            .unwrap();
        provider.release(1);
        let second = second.join().unwrap().unwrap();
        assert_eq!(second.commit_seq, 1);
        (first, second)
    });
    assert_eq!(manifests.0.commit_seq, manifests.1.commit_seq);
    let checkpoint = unbounded_checkpoint(&database).unwrap();
    assert_eq!(checkpoint.checkpoint_seq, Some(2));
    assert_eq!(
        checkpoint.disposition,
        EncryptedCheckpointDisposition::Advanced
    );
    assert!(database.metrics().unwrap().ready);
    for output in [&first_path, &second_path] {
        let verified = cognivium_backup_local::verify(output, &Default::default()).unwrap();
        assert!(verified.valid && verified.commit_seq == 1);
    }
}

#[test]
fn actual_backup_provider_checkpoint_reentry_rejects_same_database_and_allows_independent_database()
{
    let root = tempfile::tempdir().unwrap();
    let provider = Arc::new(ReentryProvider::default());
    let database = Arc::new(
        EncryptedDatabase::open(
            config(&root.path().join("source")),
            runtime(provider.clone()),
        )
        .unwrap(),
    );
    let other = Arc::new(
        EncryptedDatabase::open(
            config(&root.path().join("other")),
            runtime(provider.clone()),
        )
        .unwrap(),
    );
    database
        .ingest("tenant-reentry", "seed", input("checkpoint:reentry-seed"))
        .unwrap();
    let cancel = Arc::new(AtomicBool::new(false));
    let (result, receiver) = mpsc::channel();
    *provider.probe.lock().unwrap() = Some(ReentryProbe {
        source: Arc::downgrade(&database),
        other: Arc::downgrade(&other),
        cancel: cancel.clone(),
        result,
    });
    let output = root.path().join("backup");
    let (early, backup) = thread::scope(|scope| {
        let _cancel = CancelOnDrop(cancel.clone());
        let db = database.clone();
        let backup = scope.spawn(move || db.backup(&output));
        let early = receiver.recv_timeout(Duration::from_secs(10));
        // An implementation regression remains cancellable before scope joins.
        cancel.store(true, Ordering::Release);
        (early, backup.join().unwrap())
    });
    let (same, independent) =
        early.expect("unbounded same-thread provider checkpoint did not terminate");
    let error = same.unwrap_err();
    assert!(
        matches!(error, Error::Backpressure { ref code, .. } if code == "ENCRYPTED_CHECKPOINT_REENTRANT_MAINTENANCE"),
        "{error:?}"
    );
    assert_eq!(independent.unwrap(), EncryptedCheckpointDisposition::NoOp);
    assert_eq!(backup.unwrap().commit_seq, 1);
    assert_eq!(other.commit_seq().unwrap(), 0);
    assert_eq!(
        unbounded_checkpoint(&database).unwrap().checkpoint_seq,
        Some(1)
    );
}

#[test]
fn actual_backup_provider_unwind_releases_admission_and_allows_checkpoint_and_backup_retry() {
    let root = tempfile::tempdir().unwrap();
    let provider = Arc::new(ParallelProvider::default());
    let database = EncryptedDatabase::open(
        config(&root.path().join("database")),
        runtime(provider.clone()),
    )
    .unwrap();
    database
        .ingest("tenant-unwind", "seed", input("checkpoint:unwind-seed"))
        .unwrap();
    provider.panic_next.store(true, Ordering::Release);
    let unwind = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        database.backup(&root.path().join("interrupted-backup"))
    }));
    assert!(unwind.is_err());
    assert!(database.metrics().unwrap().ready);
    assert_eq!(
        unbounded_checkpoint(&database).unwrap().checkpoint_seq,
        Some(1)
    );
    let output = root.path().join("retry-backup");
    assert_eq!(database.backup(&output).unwrap().commit_seq, 1);
    let verified = cognivium_backup_local::verify(&output, &Default::default()).unwrap();
    assert!(verified.valid && verified.commit_seq == 1);
}
