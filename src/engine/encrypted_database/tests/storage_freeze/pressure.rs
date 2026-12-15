//! Real original Delta-account exhaustion, with all product defaults intact.
use super::super::rotation_test_support::RetainedFailureRoot;
use super::*;
use crate::engine::test_tempdir as tempfile;

#[test]
fn public_ingest_real_delta_pressure_releases_engine_during_actual_freeze_provider() {
    let root = RetainedFailureRoot::new(tempfile::tempdir().unwrap());
    let provider = Arc::new(FreezeProvider::default());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider.clone())
        .unwrap();
    let config = DatabaseConfig::new(root.path()).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    let db = Arc::new(EncryptedDatabase::open(config.clone(), runtime).unwrap());
    // The captured prefix must free more than the next fresh candidate's
    // peak, including tree metadata. A tiny seed can exhaust that peak even
    // after correct freezing, which would not exercise successful resumption.
    let mut seed_input = crate::engine::tests::input();
    seed_input.text = "pressure seed with retained text ".repeat(256);
    let seed = db.ingest("tenant-pressure", "seed", seed_input).unwrap();
    assert_eq!(seed.commit_seq, 1);
    let before = db.metrics().unwrap();
    assert_eq!(
        (before.wal_head, before.storage_head, before.state_head),
        (1, 1, 1)
    );
    assert_eq!(before.storage.freezes_total, 0);
    assert!(
        before.storage.memtable_rows > 0
            && before.storage.memtable_rows < config.storage.freeze_rows
    );
    assert!(before.storage.memtable_bytes < config.storage.freeze_bytes);
    // This is the exact live account supplied to LocalStorage, not an
    // equivalent pool, artificial provider error, or reduced product cap.
    let account = db.resources.storage_retained_memory.clone();
    let used = account.usage();
    assert_eq!(
        (used.used, used.limit),
        (
            before.storage.memtable_retained_bytes,
            before.storage.memtable_retained_limit_bytes
        )
    );
    let pressure = account
        .reserve(used.limit.checked_sub(used.used + 1).unwrap())
        .unwrap();
    assert_eq!(account.usage().used, used.limit - 1);
    provider.armed.store(true, Ordering::SeqCst);
    let original_db = db.clone();
    let original = std::thread::spawn(move || {
        original_db.ingest("tenant-pressure", "original", crate::engine::tests::input())
    });
    let entered = provider.wait();
    if !entered {
        provider.release();
        let outcome = original.join().unwrap();
        drop(pressure);
        panic!("real pressure freeze did not reach Delta generate: {outcome:?}");
    }
    let (send, receive) = mpsc::channel();
    let observing_db = db.clone();
    let observer = std::thread::spawn(move || {
        let start = std::time::Instant::now();
        let metrics = observing_db.metrics().map(|m| {
            (
                m.ready,
                m.wal_head,
                m.storage_head,
                m.state_head,
                m.storage.prepared_write_pending,
            )
        });
        let metrics_us = start.elapsed().as_micros();
        let independent = observing_db.ingest(
            "tenant-independent-pressure",
            "during-pressure",
            crate::engine::tests::input(),
        );
        let _ = send.send((
            metrics,
            independent,
            metrics_us,
            start.elapsed().as_micros(),
        ));
    });
    let concurrent = receive.recv_timeout(Duration::from_secs(5));
    // Keep original pressure until both real requests settle. Release the
    // provider and join every worker before asserting or retaining the root.
    provider.release();
    observer.join().unwrap();
    let original = original.join().unwrap();
    let late = receive.try_recv();
    let held = account.usage();
    drop(pressure);
    eprintln!(
        "real-Delta-pressure original_account_before={used:?} held_after={held:?} entered={entered} delta_generates={} concurrent={concurrent:?} late={late:?} original={original:?}",
        provider.delta_generates.load(Ordering::SeqCst)
    );
    let (metrics, independent, _, _) = concurrent
        .expect("real encrypted prepare backpressure retained Engine during Delta provider work");
    let (ready, wal, storage, state, pending) = metrics.unwrap();
    assert!(ready && !pending);
    assert_eq!((wal, storage, state), (1, 1, 1));
    // The original Delta account is still exhausted. A competing original
    // request may legitimately refuse on the busy physical owner; it must
    // reach that contract rather than fail on an Engine lock held by KMS.
    match independent {
        Err(Error::Backpressure { code, .. }) => assert_eq!(code, "STORAGE_MAINTENANCE_BUSY"),
        other => {
            panic!("competing real-pressure request lost bounded Storage admission: {other:?}")
        }
    }
    assert_eq!(original.unwrap().commit_seq, 2);
    let metrics = db.metrics().unwrap();
    assert_eq!(
        (metrics.wal_head, metrics.storage_head, metrics.state_head),
        (2, 2, 2)
    );
    assert!(metrics.ready && !metrics.storage.prepared_write_pending);
    assert_eq!(metrics.transaction_memory.used, 0);
    assert!(metrics.storage.freezes_total > 0);
    drop(db);
    assert_eq!(account.usage().used, 0);
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider)
        .unwrap();
    let reopened = EncryptedDatabase::open(config, runtime).unwrap();
    let cached = reopened
        .ingest("tenant-pressure", "original", crate::engine::tests::input())
        .unwrap();
    assert!(cached.idempotent_replay);
    assert_eq!(cached.commit_seq, 2);
    let metrics = reopened.metrics().unwrap();
    assert_eq!(
        (metrics.wal_head, metrics.storage_head, metrics.state_head),
        (2, 2, 2)
    );
}
