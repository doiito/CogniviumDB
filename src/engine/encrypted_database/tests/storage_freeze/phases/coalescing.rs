//! An ordinary Engine request must retain its original pressure plan across KMS.
use super::*;

fn database(config: DatabaseConfig, provider: &Arc<PhaseProvider>) -> EncryptedDatabase {
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider.clone())
        .unwrap();
    EncryptedDatabase::open(config, runtime).unwrap()
}

fn ingest(db: &EncryptedDatabase, number: u64) -> Result<IngestResponse> {
    let mut input = crate::engine::tests::input();
    if number == 9 {
        input.text = "overlapping source pressure original committed suffix ".repeat(1024);
    }
    db.ingest("tenant-coalescing", &format!("coalescing-{number}"), input)
}

fn assert_layout(db: &EncryptedDatabase, head: u64) {
    assert_heads(db, head, true);
    let storage = db.runtime.test_storage_owner().unwrap();
    let metrics = storage.maintenance_snapshot().unwrap();
    assert_eq!(metrics.durable_delta_watermark.0, 8);
    assert_eq!(
        (
            metrics.range_sources.peak,
            metrics.range_sources.nonempty_runs
        ),
        (8, 8)
    );
    assert_eq!(metrics.memtable_rows > 0, head == 9);
}

struct ReleaseOnDrop<'a>(&'a PhaseProvider);
impl Drop for ReleaseOnDrop<'_> {
    fn drop(&mut self) {
        self.0.release();
    }
}

#[test]
fn real_pressure_merges_eight_sources_then_freezes_the_same_wal_suffix() {
    for ordinal in 1..=INVENTORY.len() {
        let root = RetainedFailureRoot::new(tempfile::tempdir().unwrap());
        let config = DatabaseConfig::new(root.path()).with_encryption(
            DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
        );
        let provider = Arc::new(PhaseProvider::default());
        let mut seed = config.clone();
        seed.storage.freeze_rows = 1;
        seed.storage.max_compaction_bytes = 1;
        let db = database(seed, &provider);
        let mut originals = Vec::new();
        for number in 1..=8 {
            let response = ingest(&db, number).unwrap();
            assert_eq!(response.commit_seq, number);
            originals.push(response);
        }
        assert_layout(&db, 8);
        drop(db);
        let mut suffix = config.clone();
        suffix.storage.max_compaction_bytes = 1;
        let db = database(suffix, &provider);
        originals.push(ingest(&db, 9).unwrap());
        assert_layout(&db, 9);
        drop(db);

        let db = database(config.clone(), &provider);
        assert_layout(&db, 9);
        let account = db.resources.storage_retained_memory.clone();
        let snapshot = db
            .runtime
            .test_storage_owner()
            .unwrap()
            .capture_encrypted_backup_snapshot()
            .unwrap();
        assert_eq!(
            (snapshot.logical_head().0, snapshot.durable_head().0),
            (9, 8)
        );
        let used = account.usage();
        let pressure = account.reserve(used.limit - used.used - 1).unwrap();
        provider.arm(ordinal, PAUSE);
        let response = std::thread::scope(|scope| {
            let worker = scope.spawn(|| ingest(&db, 10));
            let release = ReleaseOnDrop(&provider);
            assert!(
                provider.wait(),
                "merge provider phase {ordinal} was not reached"
            );
            assert_eq!(*provider.events.lock().unwrap(), INVENTORY[..ordinal]);
            let (tx, rx) = mpsc::channel();
            let observer_db = &db;
            scope.spawn(move || {
                let metrics = observer_db.metrics().unwrap();
                let independent = ingest(observer_db, 77);
                tx.send((metrics, independent)).unwrap();
            });
            let early = rx.recv_timeout(Duration::from_secs(5));
            drop(release);
            let response = worker.join().unwrap().unwrap();
            let (metrics, independent) = early.expect("original merge provider retained Engine");
            assert!(metrics.ready && !metrics.storage.prepared_write_pending);
            assert_eq!(
                (metrics.wal_head, metrics.storage_head, metrics.state_head),
                (9, 9, 9)
            );
            assert_eq!(metrics.storage.compactions_total, 0);
            assert_eq!(metrics.storage.durable_delta_watermark, 8);
            assert!(
                matches!(independent, Err(Error::Backpressure { ref code, .. }) if code == "STORAGE_MAINTENANCE_BUSY"),
                "{independent:?}"
            );
            response
        });
        assert_eq!(response.commit_seq, 10);
        assert!(!response.idempotent_replay);
        originals.push(response);
        assert!(
            provider
                .events
                .lock()
                .unwrap()
                .starts_with(&INVENTORY.repeat(2))
        );
        provider.enabled.store(false, Ordering::SeqCst);
        assert_heads(&db, 10, true);
        let storage = db.runtime.test_storage_owner().unwrap();
        let metrics = storage.maintenance_snapshot().unwrap();
        assert_eq!(metrics.durable_delta_watermark.0, 9);
        assert_eq!(metrics.freezes_total, 1);
        assert!(metrics.compactions_total >= 1 && metrics.range_sources.peak <= 8);
        drop(pressure);
        let old = snapshot.authenticate().unwrap();
        assert_eq!(old.durable_head().0, 8);
        for file in old.files() {
            let mut hash = blake3::Hasher::new();
            let mut buffer = [0_u8; 8192];
            let mut offset = 0;
            while offset < file.bytes() {
                let n = (file.bytes() - offset).min(buffer.len() as u64) as usize;
                let count = file
                    .pinned_source()
                    .read_at(&mut buffer[..n], offset)
                    .unwrap();
                assert!(count > 0 && count <= n);
                hash.update(&buffer[..count]);
                offset += count as u64;
            }
            assert_eq!(*hash.finalize().as_bytes(), file.digest());
        }
        drop(old);
        drop(storage);
        drop(db);
        assert_eq!(account.usage().used, 0);
        let reopened = database(config, &provider);
        for original in originals {
            let replay = ingest(&reopened, original.commit_seq).unwrap();
            assert!(replay.idempotent_replay);
            assert_eq!(replay.commit_seq, original.commit_seq);
            assert_eq!(
                replay.external_observation_id,
                original.external_observation_id
            );
            assert_eq!(replay.claim_ids, original.claim_ids);
            assert_eq!(replay.trace_id, original.trace_id);
        }
        assert_heads(&reopened, 10, true);
    }
}
