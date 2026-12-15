//! Every actual physical provider phase under the original retained account.
use super::*;
use crate::engine::encrypted_database::rotation_test_support::RetainedFailureRoot;
use crate::engine::test_tempdir as tempfile;

#[path = "coalescing.rs"]
mod coalescing;

fn open() -> (
    RetainedFailureRoot,
    Arc<EncryptedDatabase>,
    Arc<PhaseProvider>,
    DatabaseConfig,
) {
    let root = RetainedFailureRoot::new(tempfile::tempdir().unwrap());
    let provider = Arc::new(PhaseProvider::default());
    let config = DatabaseConfig::new(root.path()).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    let db = Arc::new(
        EncryptedDatabase::open(
            config.clone(),
            DatabaseRuntime::default()
                .with_encryption_key_provider(provider.clone())
                .unwrap(),
        )
        .unwrap(),
    );
    let mut seed = crate::engine::tests::input();
    seed.text = "physical phase pressure original prefix ".repeat(256);
    db.ingest("tenant-seed", "seed", seed).unwrap();
    (root, db, provider, config)
}

fn write(db: &EncryptedDatabase) -> Result<IngestResponse> {
    db.ingest(
        "tenant-pressure",
        "phase-pressure",
        crate::engine::tests::input(),
    )
}

#[test]
fn real_pressure_releases_engine_and_storage_at_every_actual_physical_provider_phase() {
    for ordinal in 1..=INVENTORY.len() {
        let (_root, db, provider, config) = open();
        let account = db.resources.storage_retained_memory.clone();
        let usage = account.usage();
        let pressure = account.reserve(usage.limit - usage.used - 1).unwrap();
        provider.arm(ordinal, PAUSE);
        let writing = db.clone();
        let worker = std::thread::spawn(move || write(&writing));
        let entered = provider.wait();
        if !entered {
            provider.release();
            panic!(
                "actual pressure provider phase {ordinal} not reached: {:?}",
                worker.join()
            );
        }
        let (send, receive) = mpsc::channel();
        let observing = db.clone();
        let observer = std::thread::spawn(move || {
            let start = std::time::Instant::now();
            let metrics = observing.metrics().map(|m| {
                (
                    m.ready,
                    m.wal_head,
                    m.storage_head,
                    m.state_head,
                    m.storage.prepared_write_pending,
                )
            });
            let metrics_us = start.elapsed().as_micros();
            let independent = observing.ingest(
                "tenant-independent-pressure",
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
        provider.release();
        observer.join().unwrap();
        let original = worker.join().unwrap();
        let late = receive.try_recv();
        eprintln!(
            "physical-real-pressure ordinal={ordinal} event={:?} early={early:?} late={late:?} original={original:?}",
            INVENTORY[ordinal - 1]
        );
        let (metrics, independent, _, _) =
            early.expect("pressure provider retained Engine or Storage");
        assert_eq!(metrics.unwrap(), (true, 1, 1, 1, false));
        assert!(
            matches!(independent,Err(Error::Backpressure { ref code,.. }) if code=="STORAGE_MAINTENANCE_BUSY"),
            "{independent:?}"
        );
        assert_eq!(original.unwrap().commit_seq, 2);
        assert_eq!(*provider.events.lock().unwrap(), INVENTORY);
        drop(pressure);
        assert_heads(&db, 2, true);
        drop(db);
        assert_eq!(account.usage().used, 0);
        provider.arm(0, 0);
        let reopened = EncryptedDatabase::open(
            config,
            DatabaseRuntime::default()
                .with_encryption_key_provider(provider)
                .unwrap(),
        )
        .unwrap();
        let replay = write(&reopened).unwrap();
        assert!(replay.idempotent_replay && replay.commit_seq == 2);
        assert_heads(&reopened, 2, true);
    }
}

#[test]
fn real_pressure_provider_errors_and_unwind_refund_original_plan_and_recover_without_wal_commit() {
    for ordinal in 1..=INVENTORY.len() {
        for action in [DENY, PANIC] {
            let (_root, db, provider, config) = open();
            let account = db.resources.storage_retained_memory.clone();
            let usage = account.usage();
            let pressure = account.reserve(usage.limit - usage.used - 1).unwrap();
            provider.arm(ordinal, action);
            let writing = db.clone();
            let result = std::thread::spawn(move || write(&writing)).join();
            eprintln!(
                "physical-real-pressure failure ordinal={ordinal} action={action} result={result:?}"
            );
            match action {
                DENY => assert!(result.unwrap().is_err()),
                PANIC => assert!(result.is_err()),
                _ => unreachable!(),
            }
            assert_eq!(provider.events.lock().unwrap().len(), ordinal);
            let metrics = db.metrics().unwrap();
            assert_eq!(
                (metrics.wal_head, metrics.storage_head, metrics.state_head),
                (1, 1, 1)
            );
            assert!(!metrics.storage.prepared_write_pending);
            assert_eq!(metrics.transaction_memory.used, 0);
            drop(pressure);
            drop(db);
            assert_eq!(account.usage().used, 0);
            provider.arm(0, 0);
            let recovered = EncryptedDatabase::open(
                config,
                DatabaseRuntime::default()
                    .with_encryption_key_provider(provider)
                    .unwrap(),
            )
            .unwrap();
            assert_heads(&recovered, 1, true);
            let retry = write(&recovered).unwrap();
            assert_eq!(retry.commit_seq, 2);
            assert!(!retry.idempotent_replay);
            assert!(write(&recovered).unwrap().idempotent_replay);
            assert_heads(&recovered, 2, true);
        }
    }
}
