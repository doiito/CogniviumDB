//! Public operational snapshots must not initiate physical work.
use super::*;
use cogniviumdb::{EncryptedCheckpointMode, EncryptedCheckpointOptions};
use std::sync::atomic::AtomicBool;

fn assert_copy_only_metrics(
    database: &EncryptedDatabase,
    provider: &ExternalProvider,
    expected_head: u64,
    phase: &str,
) {
    let keys = (
        provider.generates.load(Ordering::SeqCst),
        provider.decrypts.load(Ordering::SeqCst),
    );
    let first = database.metrics().unwrap();
    let second = database.metrics().unwrap();
    let admitted = |m: &cogniviumdb::EncryptedDatabaseMetricsSnapshot| {
        m.device_io
            .classes
            .values()
            .map(|class| class.admitted_total)
            .sum::<u64>()
    };
    let completed = |m: &cogniviumdb::EncryptedDatabaseMetricsSnapshot| {
        m.device_io
            .classes
            .values()
            .map(|class| class.completed_total)
            .sum::<u64>()
    };
    eprintln!(
        "public metrics phase={phase} own_io_admitted={} own_io_completed={} key_activity_before={keys:?} key_activity_after={:?}",
        admitted(&second) - admitted(&first),
        completed(&second) - completed(&first),
        (
            provider.generates.load(Ordering::SeqCst),
            provider.decrypts.load(Ordering::SeqCst)
        )
    );
    for snapshot in [&first, &second] {
        assert!(snapshot.ready, "{phase}");
        assert_eq!(
            (
                snapshot.wal_head,
                snapshot.storage_head,
                snapshot.state_head
            ),
            (expected_head, expected_head, expected_head),
            "{phase}"
        );
        assert!(!snapshot.storage.prepared_write_pending, "{phase}");
        assert!(snapshot.storage.active_bytes > 0, "{phase}");
        assert!(
            snapshot.storage.managed_bytes >= snapshot.storage.active_bytes,
            "{phase}"
        );
    }
    assert_eq!(
        (
            provider.generates.load(Ordering::SeqCst),
            provider.decrypts.load(Ordering::SeqCst)
        ),
        keys,
        "{phase}: even the first snapshot must not call the key provider"
    );
    // The default public runtime owns this fixture's original registry; no
    // background worker or other database is running in that domain. Compare
    // all classes, including metadata, completion, failure and byte receipts.
    assert_eq!(
        second.device_io.classes, first.device_io.classes,
        "{phase}: the public metrics call itself must perform no device I/O"
    );
    assert_eq!(second.storage, first.storage, "{phase}");
}

#[test]
fn public_metrics_are_copy_only_on_empty_committed_checkpointed_and_reopened_database() {
    let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let target = parent.path().join("database");
    let config = DatabaseConfig::new(&target).with_encryption(profile(DATABASE_ID, KEY_ID));
    let provider = Arc::new(ExternalProvider::default());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider.clone())
        .unwrap();
    {
        let database = Database::open_encrypted(config.clone(), runtime.clone()).unwrap();
        assert_copy_only_metrics(&database, &provider, 0, "empty");
        database
            .ingest("tenant-metrics", "metrics-commit", input("entity:metrics"))
            .unwrap();
        assert_copy_only_metrics(&database, &provider, 1, "committed");
        database
            .checkpoint(
                EncryptedCheckpointOptions {
                    mode: EncryptedCheckpointMode::Advance,
                    deadline: cognivium_common::Deadline::after(std::time::Duration::from_secs(30)),
                },
                &AtomicBool::new(false),
            )
            .unwrap();
        assert_copy_only_metrics(&database, &provider, 1, "checkpointed");
    }
    let database = Database::open_encrypted(config, runtime).unwrap();
    assert_copy_only_metrics(&database, &provider, 1, "reopened");
}
