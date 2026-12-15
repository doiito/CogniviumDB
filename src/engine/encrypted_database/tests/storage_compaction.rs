//! Ordinary Engine ingest must drive automatic compaction without explicit work.
use super::claim_transition_hook_tests::{DATABASE_ID, KEY_ID, Provider, SECURITY_DOMAIN};
use super::rotation_test_support::RetainedFailureRoot;
use super::*;
use crate::engine::test_tempdir as tempfile;

fn config(path: &Path) -> DatabaseConfig {
    let mut config = DatabaseConfig::new(path).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    config.storage.freeze_rows = 1;
    config
}

fn runtime() -> DatabaseRuntime {
    DatabaseRuntime::default()
        .with_encryption_key_provider(Arc::new(Provider::default()))
        .unwrap()
}

fn assert_storage_health(db: &EncryptedDatabase, source_limit: usize) {
    let storage = db.runtime.test_storage_owner().unwrap();
    assert!(storage.is_write_healthy());
    let metrics = storage.maintenance_snapshot().unwrap();
    assert_eq!(metrics.last_error_code, None);
    assert!(metrics.range_sources.peak <= source_limit);
}

fn assert_replays(db: &EncryptedDatabase, responses: &[IngestResponse]) {
    for (offset, original) in responses.iter().enumerate() {
        let replay = db
            .ingest(
                "tenant-automatic-compaction",
                &format!("ordinary-{}", offset + 1),
                crate::engine::tests::input(),
            )
            .unwrap();
        assert!(replay.idempotent_replay);
        assert_eq!(replay.commit_seq, original.commit_seq);
        assert_eq!(
            replay.external_observation_id,
            original.external_observation_id
        );
        assert_eq!(replay.claim_ids, original.claim_ids);
        assert_eq!(replay.trace_id, original.trace_id);
        assert_eq!(replay.status, original.status);
    }
}

#[test]
fn ordinary_ingest_automatically_compacts_and_preserves_all_replays_backup_restore_and_reopen() {
    let root = RetainedFailureRoot::new(tempfile::tempdir().unwrap());
    let configured = config(&root.path().join("database"));
    assert_eq!(configured.storage.compaction_fan_in, 4);
    assert_eq!(configured.storage.range_source_hard_limit, 8);
    assert_eq!(configured.storage.l0_hard_runs, 16);
    let database = EncryptedDatabase::open(configured.clone(), runtime()).unwrap();
    let mut responses = Vec::new();
    for value in 1..=32_u64 {
        let response = database
            .ingest(
                "tenant-automatic-compaction",
                &format!("ordinary-{value}"),
                crate::engine::tests::input(),
            )
            .unwrap();
        assert_eq!(response.commit_seq, value);
        assert_eq!(response.status, ObservationStatus::Committed);
        assert!(!response.idempotent_replay);
        responses.push(response);
        let metrics = database.metrics().unwrap();
        assert_eq!(
            (metrics.wal_head, metrics.storage_head, metrics.state_head),
            (value, value, value)
        );
        assert!(metrics.ready && !metrics.storage.prepared_write_pending);
        assert_eq!(metrics.transaction_memory.used, 0);
        assert_eq!(metrics.storage.durable_delta_watermark, value);
        assert_eq!(metrics.storage.memtable_rows, 0);
        assert_eq!(metrics.storage.freezes_total, value);
        assert_storage_health(&database, configured.storage.range_source_hard_limit);
        if value >= 4 {
            assert!(
                metrics.storage.compactions_total > 0,
                "ordinary Engine ingest did not drive the original compaction policy: {metrics:?}"
            );
        }
    }
    let before = database.metrics().unwrap().storage;
    let head = database.commit_seq().unwrap();
    assert_replays(&database, &responses);
    let after = database.metrics().unwrap().storage;
    assert_eq!(database.commit_seq().unwrap(), head);
    assert_eq!(after.freezes_total, before.freezes_total);
    assert_eq!(after.compactions_total, before.compactions_total);
    let backup = root.path().join("backup");
    let manifest = database.backup(&backup).unwrap();
    assert_eq!(manifest.commit_seq, 32);
    let restored_config = config(&root.path().join("restored"));
    assert_eq!(
        EncryptedDatabase::restore(&backup, restored_config.clone(), runtime())
            .unwrap()
            .commit_seq,
        32
    );
    assert_eq!(
        EncryptedDatabase::finalize_restore(&backup, restored_config.clone(), runtime())
            .unwrap()
            .commit_seq,
        32
    );
    let restored = EncryptedDatabase::open(restored_config, runtime()).unwrap();
    assert_replays(&restored, &responses);
    assert_eq!(restored.commit_seq().unwrap(), 32);
    drop(restored);
    drop(database);
    let source_limit = configured.storage.range_source_hard_limit;
    let reopened = EncryptedDatabase::open(configured, runtime()).unwrap();
    assert_replays(&reopened, &responses);
    let next = reopened
        .ingest(
            "tenant-automatic-compaction",
            "ordinary-33",
            crate::engine::tests::input(),
        )
        .unwrap();
    assert_eq!(next.commit_seq, 33);
    let metrics = reopened.metrics().unwrap();
    assert_eq!(
        (metrics.wal_head, metrics.storage_head, metrics.state_head),
        (33, 33, 33)
    );
    assert!(metrics.ready && !metrics.storage.prepared_write_pending);
    assert_storage_health(&reopened, source_limit);
    assert_eq!(metrics.storage.durable_delta_watermark, 33);
}

#[test]
fn ordinary_ingest_keeps_progress_when_configured_active_limit_contains_mixed_levels() {
    let root = RetainedFailureRoot::new(tempfile::tempdir().unwrap());
    let mut configured = config(&root.path().join("database"));
    configured.storage.max_active_runs = 4;
    configured.storage.l0_hard_runs = 4;
    assert_eq!(configured.storage.compaction_fan_in, 4);
    assert_eq!(configured.storage.range_source_hard_limit, 8);
    let database = EncryptedDatabase::open(configured.clone(), runtime()).unwrap();
    let mut responses = Vec::new();
    for value in 1..=32_u64 {
        let response = database
            .ingest(
                "tenant-automatic-compaction",
                &format!("ordinary-{value}"),
                crate::engine::tests::input(),
            )
            .unwrap();
        assert_eq!(response.commit_seq, value);
        assert_eq!(response.status, ObservationStatus::Committed);
        responses.push(response);
        let metrics = database.metrics().unwrap();
        assert_eq!(
            (metrics.wal_head, metrics.storage_head, metrics.state_head),
            (value, value, value)
        );
        assert!(metrics.ready && !metrics.storage.prepared_write_pending);
        assert_eq!(metrics.transaction_memory.used, 0);
        assert_eq!(metrics.storage.durable_delta_watermark, value);
        assert_eq!(metrics.storage.memtable_rows, 0);
        assert_eq!(metrics.storage.freezes_total, value);
        let storage = database.runtime.test_storage_owner().unwrap();
        let physical = storage.maintenance_snapshot().unwrap();
        assert!(
            physical
                .levels
                .iter()
                .map(|level| level.runs)
                .sum::<usize>()
                <= 4
        );
        assert!(
            physical
                .levels
                .iter()
                .filter(|level| level.level == 0)
                .map(|level| level.runs)
                .sum::<usize>()
                <= 4
        );
        assert_eq!(physical.last_error_code, None);
        assert!(physical.range_sources.peak <= configured.storage.range_source_hard_limit);
        assert!(storage.is_write_healthy());
        if value >= 4 {
            assert!(physical.compactions_total > 0);
        }
    }
    assert_replays(&database, &responses);
    assert_eq!(
        database
            .backup(&root.path().join("backup"))
            .unwrap()
            .commit_seq,
        32
    );
    drop(database);
    let reopened = EncryptedDatabase::open(configured, runtime()).unwrap();
    assert_replays(&reopened, &responses);
    assert_eq!(reopened.commit_seq().unwrap(), 32);
    reopened.ready().unwrap();
}

fn run_digests(path: &Path) -> std::collections::BTreeMap<[u8; 32], u64> {
    // A quarantine rename preserves the digest. Count physical unlinks only.
    std::fs::read_dir(path.join("base"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| {
            p.file_name()
                .unwrap()
                .to_str()
                .unwrap()
                .ends_with(".cvdelta.enc")
        })
        .map(|p| {
            let bytes = std::fs::read(p).unwrap();
            (*blake3::hash(&bytes).as_bytes(), bytes.len() as u64)
        })
        .collect()
}

#[test]
fn ordinary_ingest_reclaims_in_batches_and_wal_restores_the_unfrozen_suffix() {
    for restart_before_reclaim in [false, true] {
        reclaim_with_wal_suffix(restart_before_reclaim);
    }
}

fn reclaim_with_wal_suffix(restart_before_reclaim: bool) {
    let root = RetainedFailureRoot::new(tempfile::tempdir().unwrap());
    let path = root.path().join("database");
    let mut configured = config(&path);
    configured.storage.max_purge_files = 2;
    let ingest = |db: &EncryptedDatabase, seq: u64| {
        let response = db
            .ingest(
                "tenant-automatic-compaction",
                &format!("ordinary-{seq}"),
                crate::engine::tests::input(),
            )
            .unwrap();
        assert_eq!(response.commit_seq, seq);
        assert_eq!(response.status, ObservationStatus::Committed);
        assert!(!response.idempotent_replay);
        response
    };
    let database = EncryptedDatabase::open(configured.clone(), runtime()).unwrap();
    let mut responses: Vec<_> = (1..=4).map(|seq| ingest(&database, seq)).collect();
    let physical = database.metrics().unwrap().storage;
    assert_eq!(
        (
            physical.compactions_total,
            physical.retired_pending,
            physical.durable_delta_watermark
        ),
        (1, 4, 4)
    );
    let initial_files = run_digests(&path);
    assert_eq!(initial_files.len(), 5);
    let defaults = DatabaseConfig::new(&path);
    let database = if restart_before_reclaim {
        drop(database);
        configured.storage.freeze_rows = defaults.storage.freeze_rows;
        let opened = EncryptedDatabase::open(configured.clone(), runtime()).unwrap();
        let surviving = run_digests(&path);
        let removed: Vec<_> = initial_files
            .iter()
            .filter(|(digest, _)| !surviving.contains_key(*digest))
            .collect();
        assert_eq!(removed.len(), 2);
        let m = opened.metrics().unwrap().storage;
        assert_eq!(
            (
                m.retired_pending,
                m.quarantined_files_total,
                m.purged_files_total
            ),
            (4, 0, 2)
        );
        assert_eq!(
            m.purged_bytes_total,
            removed.into_iter().map(|(_, bytes)| bytes).sum::<u64>()
        );
        opened
    } else {
        database
    };
    for seq in [5, 6] {
        responses.push(ingest(&database, seq));
        let m = database.metrics().unwrap();
        assert_eq!((m.wal_head, m.storage_head, m.state_head), (seq, seq, seq));
        let remaining = if seq == 5 && !restart_before_reclaim {
            2
        } else {
            0
        };
        assert_eq!(m.storage.retired_pending, remaining);
        let surviving = run_digests(&path);
        let removed: Vec<_> = initial_files
            .iter()
            .filter(|(digest, _)| !surviving.contains_key(*digest))
            .collect();
        assert_eq!(initial_files.len() - removed.len(), 1 + remaining);
        assert_eq!(m.storage.purged_files_total, removed.len() as u64);
        assert_eq!(
            m.storage.purged_bytes_total,
            removed.into_iter().map(|(_, bytes)| bytes).sum::<u64>()
        );
        assert_eq!(
            m.storage.quarantined_files_total,
            if restart_before_reclaim { 2 } else { 4 }
        );
        let watermark = if restart_before_reclaim { 4 } else { seq };
        assert_eq!(m.storage.durable_delta_watermark, watermark);
        assert!(m.ready && !m.storage.prepared_write_pending);
        assert_storage_health(&database, configured.storage.range_source_hard_limit);
    }
    let watermark = database.metrics().unwrap().storage.durable_delta_watermark;
    drop(database);
    configured.storage.freeze_rows = defaults.storage.freeze_rows;
    let database = EncryptedDatabase::open(configured.clone(), runtime()).unwrap();
    responses.push(ingest(&database, 7));
    let m = database.metrics().unwrap();
    assert_eq!(m.storage.durable_delta_watermark, watermark);
    assert!(m.storage.memtable_rows > 0);
    let backup = root.path().join("backup");
    assert_eq!(database.backup(&backup).unwrap().commit_seq, 7);
    drop(database);
    let reopened = EncryptedDatabase::open(configured.clone(), runtime()).unwrap();
    assert_replays(&reopened, &responses);
    let m = reopened.metrics().unwrap();
    assert_eq!(
        (
            m.wal_head,
            m.storage_head,
            m.state_head,
            m.storage.durable_delta_watermark,
            m.storage.retired_pending
        ),
        (7, 7, 7, watermark, 0)
    );

    let restored = DatabaseConfig::new(root.path().join("restored")).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    assert_eq!(
        EncryptedDatabase::restore(&backup, restored.clone(), runtime())
            .unwrap()
            .commit_seq,
        7
    );
    assert_eq!(
        EncryptedDatabase::finalize_restore(&backup, restored.clone(), runtime())
            .unwrap()
            .commit_seq,
        7
    );
    let restored = EncryptedDatabase::open(restored, runtime()).unwrap();
    assert_replays(&restored, &responses);
    let m = restored.metrics().unwrap();
    assert_eq!((m.wal_head, m.storage_head, m.state_head), (7, 7, 7));
    assert!(m.ready);
    ingest(&restored, 8);
}
