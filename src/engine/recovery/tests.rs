use super::proof_memory::CANONICAL_BUFFER_BYTES;
use super::*;
use cognivium_storage_api::{SnapshotBatchVisitor, SnapshotReader, SnapshotRow};
use std::io::Write;

fn request(seq: u64) -> ResourceWriteRequest {
    serde_json::from_value(serde_json::json!({"id":format!("r-{seq}"),
        "payload":{"kind":"resource","iri":format!("urn:{seq}"),"scope":"recovery-test"}}))
    .unwrap()
}

fn records(count: u64) -> Vec<DurableRecord> {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    for seq in 1..=count {
        db.upsert_resource("t", &format!("k-{seq}"), &request(seq))
            .unwrap();
    }
    drop(db);
    wal::verify_database(directory.path()).unwrap()
}

fn proof(records: &[DurableRecord]) -> RecoveryProof {
    let mut proof = RecoveryProof::new(&RecoveryConfig::default()).unwrap();
    for record in records {
        proof.append(record.clone()).unwrap();
    }
    proof
}

fn row(record: &DurableRecord) -> SnapshotRow {
    SnapshotRow {
        resource_id: ResourceId::parse(format!("system:wal-record:{}", record.commit_seq()))
            .unwrap(),
        commit_seq: CommitSeq(record.commit_seq()),
        type_url: "cognivium.durable_record".into(),
        schema_version: 1,
        payload: serde_json::to_vec_pretty(record).unwrap(),
    }
}

struct ScanOnly(Vec<SnapshotRow>);
impl SnapshotReader for ScanOnly {
    fn get_row(&self, _: &ResourceId) -> cognivium_common::Result<Option<SnapshotRow>> {
        panic!("recovery must not perform per-record point reads")
    }
    fn scan_type_batches(
        &self,
        type_url: &str,
        batch_rows: usize,
        visitor: &mut SnapshotBatchVisitor<'_>,
    ) -> cognivium_common::Result<()> {
        assert_eq!(type_url, "cognivium.durable_record");
        assert_eq!(batch_rows, 1);
        for row in &self.0 {
            if !visitor(std::slice::from_ref(row))? {
                break;
            }
        }
        Ok(())
    }
}

#[test]
fn checkpoint_proof_is_order_independent_canonical_and_checks_exact_coverage() {
    let records = records(21);
    let mut rows: Vec<_> = records.iter().map(row).collect();
    rows.sort_by(|a, b| a.resource_id.as_str().cmp(b.resource_id.as_str()));
    assert_eq!(rows[1].commit_seq.0, 10);
    proof(&records)
        .checkpoint(&ScanOnly(rows.clone()), 21)
        .unwrap();
    rows.reverse();
    proof(&records)
        .checkpoint(&ScanOnly(rows.clone()), 21)
        .unwrap();
    assert!(
        proof(&records)
            .checkpoint(&ScanOnly(rows.clone()), 20)
            .is_err()
    );
    assert!(
        proof(&records)
            .checkpoint(&ScanOnly(rows.clone()), 22)
            .is_err()
    );
    rows.pop();
    assert!(
        proof(&records)
            .checkpoint(&ScanOnly(rows.clone()), 21)
            .is_err()
    );
    rows.push(rows[0].clone());
    assert!(proof(&records).checkpoint(&ScanOnly(rows), 21).is_err());
    proof(&[]).checkpoint(&ScanOnly(vec![]), 0).unwrap();
    assert!(
        proof(&records)
            .checkpoint(&ScanOnly(vec![row(&records[0])]), 0)
            .is_err()
    );
}

#[test]
fn checkpoint_proof_rejects_wrong_physical_identity_schema_or_payload() {
    let records = records(1);
    for case in 0..7 {
        let mut row = row(&records[0]);
        match case {
            0 => row.resource_id = ResourceId::parse("system:wal-record:01").unwrap(),
            1 => row.commit_seq = CommitSeq(2),
            2 => row.type_url = "another.type".into(),
            3 => row.schema_version = 2,
            4 => row.payload = b"invalid".to_vec(),
            5 | 6 => {
                let mut value = serde_json::to_value(&records[0]).unwrap();
                value[if case == 5 { "tenant_id" } else { "commit_seq" }] =
                    if case == 5 { "other".into() } else { 0.into() };
                row.payload = serde_json::to_vec(&value).unwrap();
            }
            _ => unreachable!(),
        }
        assert!(
            proof(&records).checkpoint(&ScanOnly(vec![row]), 1).is_err(),
            "case {case}"
        );
    }
}

#[test]
fn recovery_stream_replays_multisegment_checkpoint_and_tail_with_idempotency() {
    for adaptive in [false, true] {
        for checkpoint in [0, 12, 21] {
            let directory = tempfile::tempdir().unwrap();
            let mut config = DatabaseConfig::new(directory.path());
            config.wal.segment_bytes = 4096;
            config.storage.columnar.max_cached_row_group_bytes = 1;
            if adaptive {
                config.storage.columnar.payload_compression =
                    cognivium_storage_columnar::PayloadCompression::AdaptiveZstdLevel1;
            }
            let db = Database::open(config.clone()).unwrap();
            for seq in 1..=21 {
                db.upsert_resource("t", &format!("k-{seq}"), &request(seq))
                    .unwrap();
                if seq == checkpoint {
                    db.checkpoint().unwrap();
                }
            }
            drop(db);
            let db = Database::open(config).unwrap();
            let stats = &db.recovery_stats;
            assert_eq!(
                (
                    stats.wal_records,
                    stats.checkpoint_records,
                    stats.wal_scan_passes
                ),
                (21, checkpoint, 2)
            );
            assert!(stats.proof_capacity_bytes <= stats.proof_budget_bytes);
            assert!(stats.canonical_bytes_hashed > 0);
            assert!(stats.recovery_pack_codec.invariants_hold());
            assert_eq!(
                stats.recovery_pack_codec.encoded_crc_calls,
                stats.recovery_pack_pages.saturating_mul(2)
            );
            assert_eq!(
                stats.recovery_pack_codec.record_crc_calls,
                stats.recovery_pack_records.saturating_mul(2)
            );
            for seq in 1..=21 {
                assert_eq!(
                    db.resource("t", &format!("r-{seq}"), Some(seq))
                        .unwrap()
                        .system_from,
                    seq
                );
                db.upsert_resource("t", &format!("k-{seq}"), &request(seq))
                    .unwrap();
            }
            assert_eq!(db.verify().unwrap().transaction_count, 21);
        }
    }
}

#[test]
fn repeated_full_checkpoints_reanchor_pack_plus_tail_without_losing_history() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = DatabaseConfig::new(directory.path());
    config.wal.segment_bytes = 4096;
    let db = Database::open(config.clone()).unwrap();
    for seq in 1..=12 {
        db.upsert_resource("t", &format!("k-{seq}"), &request(seq))
            .unwrap();
    }
    let first = db.checkpoint().unwrap();
    assert_eq!(first.retention_anchor, 12);
    assert_eq!(first.retired_wal_segments_pending, 0);
    for seq in 13..=21 {
        db.upsert_resource("t", &format!("k-{seq}"), &request(seq))
            .unwrap();
    }
    drop(db);

    let db = Database::open(config.clone()).unwrap();
    assert_eq!(db.recovery_stats.recovery_pack_records, 12);
    assert_eq!(db.recovery_stats.retained_wal_records, 9);
    assert_eq!(db.recovery_stats.wal_records, 21);
    assert_eq!(db.verify().unwrap().commit_seq, 21);
    let second = db.checkpoint().unwrap();
    assert_eq!(second.retention_anchor, 21);
    assert_eq!(second.retired_wal_segments_pending, 0);
    let metrics = db.metrics().unwrap();
    assert!(metrics.wal_reclaimed_segments_total > 0);
    assert_eq!(metrics.recovery_pack_reclaimed_files_total, 1);
    assert_eq!(metrics.wal_reclaim_pending, 0);
    assert_eq!(metrics.recovery_pack_reclaim_pending, 0);
    drop(db);

    let db = Database::open(config).unwrap();
    assert_eq!(db.recovery_stats.recovery_pack_records, 21);
    assert_eq!(db.recovery_stats.retained_wal_records, 0);
    assert_eq!(db.recovery_stats.checkpoint_records, 21);
    for seq in 1..=21 {
        assert_eq!(
            db.resource("t", &format!("r-{seq}"), Some(seq))
                .unwrap()
                .system_from,
            seq
        );
    }
}

#[test]
fn anchored_startup_reconciles_only_canonical_unreferenced_artifacts() {
    let directory = tempfile::tempdir().unwrap();
    let config = DatabaseConfig::new(directory.path());
    let db = Database::open(config.clone()).unwrap();
    db.upsert_resource("t", "k-1", &request(1)).unwrap();
    db.checkpoint().unwrap();
    drop(db);

    let orphan_pack = cognivium_recovery_pack_local::publish(
        &recovery_pack::directory(directory.path()),
        &config.recovery.pack,
        1,
        |sink| sink(1, b"orphan"),
    )
    .unwrap();
    let orphan_wal = directory.path().join("wal/WAL-999999.log");
    fs::write(&orphan_wal, b"orphan").unwrap();
    let db = Database::open(config).unwrap();
    assert!(!orphan_pack.path.exists());
    assert!(!orphan_wal.exists());
    let metrics = db.metrics().unwrap();
    assert_eq!(metrics.recovery_pack_reclaimed_files_total, 1);
    assert_eq!(metrics.wal_reclaimed_segments_total, 1);
    assert_eq!(db.verify().unwrap().commit_seq, 1);
}

#[test]
fn anchored_open_requires_the_exact_recovery_pack() {
    let directory = tempfile::tempdir().unwrap();
    let config = DatabaseConfig::new(directory.path());
    let db = Database::open(config.clone()).unwrap();
    db.upsert_resource("t", "k-1", &request(1)).unwrap();
    db.checkpoint().unwrap();
    let descriptor = recovery_pack::descriptor_from_anchor(
        db.wal
            .lock()
            .unwrap()
            .snapshot()
            .retention_anchor
            .as_ref()
            .unwrap(),
    )
    .unwrap();
    drop(db);
    let path = recovery_pack::directory(directory.path()).join(descriptor.file_name);
    let mut bytes = fs::read(&path).unwrap();
    let index = bytes.len() - 1;
    bytes[index] ^= 1;
    fs::write(path, bytes).unwrap();
    assert!(matches!(
        Database::open(config),
        Err(Error::RecoveryRequired { .. })
    ));
}

#[test]
fn recovery_budget_failure_does_not_truncate_wal_and_retry_recovers() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = DatabaseConfig::new(directory.path());
    let db = Database::open(config.clone()).unwrap();
    for seq in 1..=2 {
        db.upsert_resource("t", &format!("k-{seq}"), &request(seq))
            .unwrap();
    }
    let current = db
        .wal
        .lock()
        .unwrap()
        .backup_files()
        .unwrap()
        .pop()
        .unwrap();
    drop(db);
    OpenOptions::new()
        .append(true)
        .open(&current)
        .unwrap()
        .write_all(b"tail")
        .unwrap();
    let before = fs::read(&current).unwrap();
    config.recovery.proof_budget_bytes = 64;
    let error = Database::open(config.clone()).unwrap_err();
    assert!(
        matches!(error, Error::RecoveryRequired { ref code, .. } if code == "RECOVERY_PROOF_BUDGET")
    );
    assert_eq!(fs::read(&current).unwrap(), before);
    config.recovery = RecoveryConfig::default();
    let db = Database::open(config).unwrap();
    assert_eq!(db.verify().unwrap().commit_seq, 2);
    assert_eq!(
        fs::metadata(current).unwrap().len() + 4,
        before.len() as u64
    );
}

#[test]
fn live_verifier_rejects_truncated_head_and_incomplete_tail() {
    for truncate in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
        db.upsert_resource("t", "k-1", &request(1)).unwrap();
        let current = db
            .wal
            .lock()
            .unwrap()
            .backup_files()
            .unwrap()
            .pop()
            .unwrap();
        if truncate {
            OpenOptions::new()
                .write(true)
                .open(&current)
                .unwrap()
                .set_len(0)
                .unwrap();
        } else {
            OpenOptions::new()
                .append(true)
                .open(&current)
                .unwrap()
                .write_all(b"tail")
                .unwrap();
        }
        assert!(db.verify().is_err());
    }
}

#[test]
fn recovery_config_rejected_before_directory_creation() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("db");
    for budget in [0, 63, 1024 * 1024 * 1024 + 1] {
        let mut config = DatabaseConfig::new(&path);
        config.recovery.proof_budget_bytes = budget;
        assert!(matches!(
            Database::open(config),
            Err(Error::InvalidInput(_))
        ));
        assert!(!path.exists());
    }
}

#[test]
fn proof_memory_competes_with_parent_retries_and_releases_every_owner() {
    use cognivium_common::SharedMemoryBudget;

    let config = RecoveryConfig::default();
    let limit = RecoveryProofMemory::required_limit(&config).unwrap();
    let parent = SharedMemoryBudget::new(limit);
    let memory = RecoveryProofMemory::from_budget(parent.child(limit), &config).unwrap();
    let mut proof = RecoveryProof::new_with_resources(
        &config,
        PageCodecRuntime::isolated_with_builtins(),
        memory.clone(),
    )
    .unwrap();
    let after_scratch = memory.snapshot().memory.used;
    assert!(after_scratch >= CANONICAL_BUFFER_BYTES);
    assert_eq!(parent.usage().used, after_scratch);

    let competitor = parent.reserve(limit - parent.usage().used).unwrap();
    let record = records(1).remove(0);
    let error = proof.append(record.clone()).unwrap_err();
    assert!(matches!(
        error,
        Error::Backpressure { ref code, .. } if code == "MEMORY_BUDGET_EXCEEDED"
    ));
    assert_eq!(memory.snapshot().memory.used, after_scratch);
    assert_eq!(memory.snapshot().rejections_total, 1);
    drop(competitor);

    proof.append(record).unwrap();
    proof.complete_verification();
    let active = memory.snapshot();
    assert_eq!((active.attempts_total, active.completions_total), (1, 1));
    assert!(active.allocation_admissions_total >= 3);
    assert!(active.memory.used > after_scratch);
    assert_eq!(active.allocation_failures_total, 0);
    drop(proof);
    assert_eq!(memory.snapshot().memory.used, 0);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn database_reuses_one_proof_memory_capability_for_open_and_checkpoint() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    db.upsert_resource("t", "k", &request(1)).unwrap();
    let opened = db.metrics().unwrap().recovery_proof_memory;
    assert_eq!(opened.memory.used, 0);
    assert_eq!((opened.attempts_total, opened.completions_total), (1, 1));
    assert!(opened.memory.peak >= CANONICAL_BUFFER_BYTES);
    db.checkpoint().unwrap();
    let checkpoint = db.metrics().unwrap().recovery_proof_memory;
    assert_eq!(checkpoint.memory.used, 0);
    assert_eq!(
        (checkpoint.attempts_total, checkpoint.completions_total),
        (2, 2)
    );
    assert!(checkpoint.allocation_admissions_total > opened.allocation_admissions_total);
    assert!(checkpoint.memory.peak >= opened.memory.peak);
}

#[test]
fn replay_rejects_changed_records_before_storage_publication() {
    let original = records(1);
    let target = tempfile::tempdir().unwrap();
    let config = DatabaseConfig::new(target.path());
    let db = Database::open(config.clone()).unwrap();
    db.upsert_resource("another-tenant", "other-key", &request(1))
        .unwrap();
    drop(db);
    let storage = LocalStorage::open(target.path()).unwrap();
    assert_eq!(storage.head().unwrap().0, 0);
    let (wal, _) = Wal::open(target.path()).unwrap();
    let parent =
        cognivium_common::SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let replay_memory =
        memory_consolidation_memory::MemoryConsolidationMemory::new_replay(parent.clone());
    assert!(
        proof(&original)
            .restore(&config, &wal, &storage, None, &replay_memory, &parent)
            .is_err()
    );
    assert_eq!(
        storage.head().unwrap().0,
        0,
        "unproven payload must not publish"
    );
}

#[test]
fn buffered_canonical_digest_matches_whole_record_at_chunk_and_escape_boundaries() {
    let seed = records(1).remove(0);
    for len in [0, 8191, 8192, 8193, 65537] {
        let mut record = seed.clone();
        let DurableRecord::Integration(integration) = &mut record else {
            panic!("expected integration")
        };
        let IntegrationOperation::UpsertResource { object } = &mut integration.operation else {
            panic!("expected resource")
        };
        object.attributes.insert(
            "data".into(),
            serde_json::Value::String("λ\"\\".repeat(len)),
        );
        let canonical = serde_json::to_vec(&record).unwrap();
        let mut proof = proof(&[]);
        let digest = proof.fingerprint(&record).unwrap();
        assert_eq!(
            Digest::blake3(&canonical).value,
            digest
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect::<String>()
        );
        assert_eq!(proof.canonical_bytes, canonical.len() as u64);
    }
}
