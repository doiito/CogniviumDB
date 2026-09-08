use std::fs;

use cognivium_storage_api::{Mutation, MutationBatch};
use cognivium_types::ResourceId;

use super::*;

fn maintenance_config(freeze_rows: usize) -> LocalStorageConfig {
    LocalStorageConfig {
        max_batch_rows: 2,
        max_batch_bytes: 1_024,
        memtable_hard_rows: freeze_rows + 4,
        memtable_hard_bytes: 8_192,
        freeze_rows,
        freeze_bytes: 2_048,
        max_active_runs: 16,
        max_active_run_bytes: 2_000_000,
        l0_hard_runs: 4,
        compaction_fan_in: 2,
        max_run_level: 4,
        max_compaction_bytes: 2_000_000,
        max_manifest_bytes: 1_000_000,
        ..LocalStorageConfig::default()
    }
}

fn publish(
    storage: &LocalStorage,
    seq: u64,
    id: &ResourceId,
    type_url: &str,
    operation: MutationOperation,
    payload: &[u8],
) {
    let batch = MutationBatch {
        mutations: vec![Mutation {
            resource_id: id.clone(),
            type_url: type_url.into(),
            schema_version: 1,
            operation,
            payload: payload.to_vec(),
        }],
    };
    let prepared = storage.prepare(&batch).unwrap();
    storage
        .publish(
            prepared,
            CommitReceipt {
                commit_seq: CommitSeq(seq),
                durable_lsn: seq,
            },
        )
        .unwrap();
}

#[test]
fn contract_preserves_snapshots_delete_batch_scan_and_columnar_reopen() {
    let directory = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open(directory.path()).unwrap();
    let id = ResourceId::parse("resource-1").unwrap();
    publish(
        &storage,
        1,
        &id,
        "cognivium.test",
        MutationOperation::Put,
        b"v1",
    );
    publish(
        &storage,
        2,
        &id,
        "cognivium.test",
        MutationOperation::Put,
        b"v2",
    );
    let pinned = storage.snapshot(CommitSeq(2)).unwrap();
    publish(
        &storage,
        3,
        &id,
        "cognivium.test",
        MutationOperation::Delete,
        b"",
    );
    assert_eq!(
        storage.snapshot(CommitSeq(1)).unwrap().get(&id).unwrap(),
        Some(b"v1".to_vec())
    );
    assert_eq!(pinned.get(&id).unwrap(), Some(b"v2".to_vec()));
    assert_eq!(
        storage.snapshot(CommitSeq(3)).unwrap().get(&id).unwrap(),
        None
    );
    storage.checkpoint(CommitSeq(3)).unwrap();
    assert_eq!(pinned.get(&id).unwrap(), Some(b"v2".to_vec()));
    let manifest: serde_json::Value =
        serde_json::from_slice(&fs::read(directory.path().join("base/MANIFEST.json")).unwrap())
            .unwrap();
    assert_eq!(manifest["format_version"], 3);
    assert!(
        manifest["base"]["name"]
            .as_str()
            .unwrap()
            .ends_with(".cvseg")
    );
    drop(storage);

    let reopened = LocalStorage::open(directory.path()).unwrap();
    assert_eq!(reopened.head().unwrap(), CommitSeq(3));
    assert_eq!(
        reopened.snapshot(CommitSeq(1)).unwrap().get(&id).unwrap(),
        Some(b"v1".to_vec())
    );
    assert!(
        reopened
            .snapshot(CommitSeq(3))
            .unwrap()
            .scan_type("cognivium.test")
            .unwrap()
            .is_empty()
    );
}

#[test]
fn post_checkpoint_delta_merges_and_early_batch_stop_is_honored() {
    let directory = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open(directory.path()).unwrap();
    for seq in 1..=4 {
        let id = ResourceId::parse(format!("resource-{seq}")).unwrap();
        publish(
            &storage,
            seq,
            &id,
            "cognivium.test",
            MutationOperation::Put,
            format!("v{seq}").as_bytes(),
        );
    }
    storage.checkpoint(CommitSeq(3)).unwrap();
    let snapshot = storage.snapshot(CommitSeq(4)).unwrap();
    assert_eq!(snapshot.scan_type("cognivium.test").unwrap().len(), 4);
    let mut batches = 0;
    snapshot
        .scan_type_batches("cognivium.test", 1, &mut |batch| {
            batches += 1;
            assert_eq!(batch.len(), 1);
            Ok(false)
        })
        .unwrap();
    assert_eq!(batches, 1);
    assert!(
        snapshot
            .scan_type_batches("cognivium.test", 0, &mut |_| Ok(true))
            .is_err()
    );
}

#[test]
fn invalid_batch_sequence_and_manifest_corruption_fail_closed() {
    let directory = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open(directory.path()).unwrap();
    let id = ResourceId::parse("same").unwrap();
    let duplicate = MutationBatch {
        mutations: vec![
            Mutation {
                resource_id: id.clone(),
                type_url: "test".into(),
                schema_version: 1,
                operation: MutationOperation::Put,
                payload: vec![1],
            },
            Mutation {
                resource_id: id.clone(),
                type_url: "test".into(),
                schema_version: 1,
                operation: MutationOperation::Put,
                payload: vec![2],
            },
        ],
    };
    assert!(storage.prepare(&duplicate).is_err());
    let empty = storage.prepare(&MutationBatch::default()).unwrap();
    assert_eq!(
        storage
            .publish(
                empty,
                CommitReceipt {
                    commit_seq: CommitSeq(2),
                    durable_lsn: 2,
                },
            )
            .unwrap_err()
            .code,
        "COMMIT_SEQUENCE_GAP"
    );
    publish(&storage, 1, &id, "test", MutationOperation::Put, b"value");
    storage.checkpoint(CommitSeq(1)).unwrap();
    let files = storage.backup_files().unwrap();
    let segment = files
        .iter()
        .find(|path| path.extension().is_some_and(|value| value == "cvseg"))
        .unwrap();
    let mut bytes = fs::read(segment).unwrap();
    bytes[64] ^= 1;
    fs::write(segment, bytes).unwrap();
    drop(storage);
    assert_eq!(
        LocalStorage::open(directory.path()).unwrap_err().code,
        "STORAGE_CORRUPT"
    );
}

#[test]
fn legacy_json_checkpoint_opens_and_next_checkpoint_migrates_to_v3() {
    let directory = tempfile::tempdir().unwrap();
    let base = directory.path().join("base");
    fs::create_dir(&base).unwrap();
    let legacy = serde_json::to_vec(&serde_json::json!({
        "magic": "COGNIVIUM-BASE-1",
        "commit_seq": 2,
        "versions": {
            "legacy-resource": [
                {
                    "commit_seq": 1,
                    "type_url": "legacy.type",
                    "schema_version": 1,
                    "operation": "put",
                    "payload": [108, 101, 103, 97, 99, 121]
                },
                {
                    "commit_seq": 2,
                    "type_url": "legacy.type",
                    "schema_version": 1,
                    "operation": "delete",
                    "payload": [105, 103, 110, 111, 114, 101, 100]
                }
            ]
        }
    }))
    .unwrap();
    let segment_name = "CHECKPOINT-000001.segment";
    fs::write(base.join(segment_name), &legacy).unwrap();
    let legacy_manifest = serde_json::to_vec_pretty(&serde_json::json!({
        "format_version": 1,
        "generation": 1,
        "commit_seq": 2,
        "segment": segment_name,
        "bytes": legacy.len(),
        "digest": cognivium_common::Digest::blake3(&legacy),
        "crc32": crc32fast::hash(&legacy),
        "row_count": 0
    }))
    .unwrap();
    fs::write(base.join("MANIFEST.json"), legacy_manifest).unwrap();

    let storage = LocalStorage::open(directory.path()).unwrap();
    let id = ResourceId::parse("legacy-resource").unwrap();
    assert_eq!(
        storage.snapshot(CommitSeq(1)).unwrap().get(&id).unwrap(),
        Some(b"legacy".to_vec())
    );
    assert_eq!(
        storage.snapshot(CommitSeq(2)).unwrap().get(&id).unwrap(),
        None
    );
    storage.checkpoint(CommitSeq(2)).unwrap();
    drop(storage);
    let migrated: serde_json::Value =
        serde_json::from_slice(&fs::read(base.join("MANIFEST.json")).unwrap()).unwrap();
    assert_eq!(migrated["format_version"], 3);
    assert_eq!(
        LocalStorage::open(directory.path())
            .unwrap()
            .head()
            .unwrap(),
        CommitSeq(2)
    );
}

#[test]
fn flat_v2_columnar_manifest_opens_and_migrates_without_rewrite() {
    let directory = tempfile::tempdir().unwrap();
    let base = directory.path().join("base");
    fs::create_dir(&base).unwrap();
    let rows = [1, 2]
        .into_iter()
        .map(|seq| PhysicalRow {
            resource_id: ResourceId::parse(format!("v2-{seq}")).unwrap(),
            commit_seq: CommitSeq(seq),
            type_url: "v2.type".into(),
            schema_version: 1,
            operation: RowOperation::Put,
            payload: format!("value-{seq}").into_bytes(),
        })
        .collect::<Vec<_>>();
    let (bytes, _) = SegmentReader::build(rows, LocalStorageConfig::default().columnar).unwrap();
    let segment = "BASE-00000000000000000001.cvseg";
    fs::write(base.join(segment), &bytes).unwrap();
    fs::write(
        base.join("MANIFEST.json"),
        serde_json::to_vec_pretty(&serde_json::json!({
            "format_version": 2,
            "generation": 1,
            "commit_seq": 2,
            "segment": segment,
            "bytes": bytes.len(),
            "digest": cognivium_common::Digest::blake3(&bytes),
            "crc32": crc32fast::hash(&bytes),
            "row_count": 2
        }))
        .unwrap(),
    )
    .unwrap();

    let storage = LocalStorage::open(directory.path()).unwrap();
    assert_eq!(storage.head().unwrap(), CommitSeq(2));
    assert_eq!(
        storage
            .snapshot(CommitSeq(2))
            .unwrap()
            .scan_type("v2.type")
            .unwrap()
            .len(),
        2
    );
    storage.checkpoint(CommitSeq(2)).unwrap();
    drop(storage);
    let migrated: serde_json::Value =
        serde_json::from_slice(&fs::read(base.join("MANIFEST.json")).unwrap()).unwrap();
    assert_eq!(migrated["format_version"], 3);
    assert_eq!(
        LocalStorage::open(directory.path())
            .unwrap()
            .head()
            .unwrap(),
        CommitSeq(2)
    );
}

#[test]
fn automatic_freeze_cascades_compaction_and_reopens_without_wal_tail() {
    let directory = tempfile::tempdir().unwrap();
    let config = maintenance_config(2);
    let storage = LocalStorage::open_with_config(directory.path(), config.clone()).unwrap();
    let mut pinned = None;
    for seq in 1..=8 {
        let id = ResourceId::parse(format!("auto-{seq}")).unwrap();
        publish(
            &storage,
            seq,
            &id,
            "auto.type",
            MutationOperation::Put,
            format!("value-{seq}").as_bytes(),
        );
        if seq == 4 {
            pinned = Some(storage.snapshot(CommitSeq(4)).unwrap());
        }
    }
    let metrics = storage.maintenance_snapshot().unwrap();
    assert_eq!(metrics.logical_head, CommitSeq(8));
    assert_eq!(metrics.durable_delta_watermark, CommitSeq(8));
    assert_eq!(metrics.memtable_rows, 0);
    assert_eq!(metrics.freezes_total, 4);
    assert_eq!(metrics.compactions_total, 3);
    assert_eq!(
        metrics.levels,
        vec![RunLevelMetrics {
            level: 2,
            runs: 1,
            bytes: metrics.levels[0].bytes,
        }]
    );
    assert_eq!(pinned.unwrap().scan_type("auto.type").unwrap().len(), 4);
    assert_eq!(storage.backup_files().unwrap().len(), 2);
    drop(storage);

    let reopened = LocalStorage::open_with_config(directory.path(), config).unwrap();
    assert_eq!(reopened.head().unwrap(), CommitSeq(8));
    assert_eq!(
        reopened
            .snapshot(CommitSeq(8))
            .unwrap()
            .scan_type("auto.type")
            .unwrap()
            .len(),
        8
    );
    assert_eq!(reopened.maintenance_snapshot().unwrap().levels[0].level, 2);
}

#[test]
fn checkpoint_inside_run_splits_coverage_and_preserves_memtable_tail() {
    let directory = tempfile::tempdir().unwrap();
    let config = maintenance_config(2);
    let storage = LocalStorage::open_with_config(directory.path(), config.clone()).unwrap();
    for seq in 1..=6 {
        let id = ResourceId::parse(format!("split-{seq}")).unwrap();
        publish(
            &storage,
            seq,
            &id,
            "split.type",
            MutationOperation::Put,
            format!("value-{seq}").as_bytes(),
        );
    }
    assert_eq!(storage.maintenance_snapshot().unwrap().levels.len(), 2);
    let pinned = storage.snapshot(CommitSeq(6)).unwrap();
    storage.checkpoint(CommitSeq(3)).unwrap();
    let metrics = storage.maintenance_snapshot().unwrap();
    assert_eq!(metrics.logical_head, CommitSeq(6));
    assert_eq!(metrics.base_watermark, CommitSeq(3));
    assert_eq!(metrics.durable_delta_watermark, CommitSeq(6));
    assert_eq!(metrics.memtable_rows, 0);
    assert_eq!(pinned.scan_type("split.type").unwrap().len(), 6);
    let manifest: serde_json::Value =
        serde_json::from_slice(&fs::read(directory.path().join("base/MANIFEST.json")).unwrap())
            .unwrap();
    assert_eq!(manifest["base_watermark"], 3);
    assert_eq!(manifest["durable_delta_watermark"], 6);
    assert_eq!(manifest["runs"][0]["coverage_start"], 4);
    assert_eq!(manifest["runs"][0]["coverage_end"], 4);
    assert_eq!(manifest["runs"][1]["coverage_start"], 5);
    assert_eq!(manifest["runs"][1]["coverage_end"], 6);
    drop(storage);

    let reopened = LocalStorage::open_with_config(directory.path(), config).unwrap();
    assert_eq!(reopened.head().unwrap(), CommitSeq(6));
    assert_eq!(
        reopened
            .snapshot(CommitSeq(6))
            .unwrap()
            .scan_type("split.type")
            .unwrap()
            .len(),
        6
    );
}

#[test]
fn checkpoint_ahead_of_durable_preserves_uncheckpointed_tail_for_wal_replay() {
    let directory = tempfile::tempdir().unwrap();
    let config = maintenance_config(4);
    let storage = LocalStorage::open_with_config(directory.path(), config.clone()).unwrap();
    for seq in 1..=6 {
        let id = ResourceId::parse(format!("ahead-{seq}")).unwrap();
        publish(
            &storage,
            seq,
            &id,
            "ahead.type",
            MutationOperation::Put,
            format!("value-{seq}").as_bytes(),
        );
    }
    let before = storage.maintenance_snapshot().unwrap();
    assert_eq!(before.durable_delta_watermark, CommitSeq(4));
    assert_eq!(before.memtable_rows, 2);
    storage.checkpoint(CommitSeq(5)).unwrap();
    let after = storage.maintenance_snapshot().unwrap();
    assert_eq!(after.base_watermark, CommitSeq(5));
    assert_eq!(after.durable_delta_watermark, CommitSeq(5));
    assert_eq!(after.memtable_rows, 1);
    assert_eq!(
        storage
            .snapshot(CommitSeq(6))
            .unwrap()
            .scan_type("ahead.type")
            .unwrap()
            .len(),
        6
    );
    drop(storage);

    let reopened = LocalStorage::open_with_config(directory.path(), config).unwrap();
    assert_eq!(reopened.head().unwrap(), CommitSeq(5));
    assert_eq!(
        reopened
            .snapshot(CommitSeq(5))
            .unwrap()
            .scan_type("ahead.type")
            .unwrap()
            .len(),
        5
    );
}

#[test]
fn hard_run_limit_keeps_committed_rows_in_memory_then_backpressures_atomically() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = maintenance_config(2);
    config.memtable_hard_rows = 4;
    config.max_active_runs = 2;
    config.l0_hard_runs = 2;
    config.max_run_level = 1;
    let storage = LocalStorage::open_with_config(directory.path(), config).unwrap();
    for seq in 1..=10 {
        let id = ResourceId::parse(format!("pressure-{seq}")).unwrap();
        publish(
            &storage,
            seq,
            &id,
            "pressure.type",
            MutationOperation::Put,
            b"value",
        );
    }
    let metrics = storage.maintenance_snapshot().unwrap();
    assert_eq!(metrics.logical_head, CommitSeq(10));
    assert_eq!(metrics.durable_delta_watermark, CommitSeq(6));
    assert_eq!(metrics.memtable_rows, 4);
    assert_eq!(
        metrics.last_error_code.as_deref(),
        Some("STORAGE_BACKPRESSURE")
    );
    assert_eq!(
        storage
            .snapshot(CommitSeq(10))
            .unwrap()
            .scan_type("pressure.type")
            .unwrap()
            .len(),
        10
    );

    let id = ResourceId::parse("pressure-11").unwrap();
    let batch = MutationBatch {
        mutations: vec![Mutation {
            resource_id: id,
            type_url: "pressure.type".into(),
            schema_version: 1,
            operation: MutationOperation::Put,
            payload: b"value".to_vec(),
        }],
    };
    let prepared = storage.prepare(&batch).unwrap();
    let error = storage
        .publish(
            prepared,
            CommitReceipt {
                commit_seq: CommitSeq(11),
                durable_lsn: 11,
            },
        )
        .unwrap_err();
    assert_eq!(error.code, "STORAGE_BACKPRESSURE");
    assert!(error.retryable);
    assert_eq!(storage.head().unwrap(), CommitSeq(10));
}

#[test]
fn v3_manifest_rejects_broken_coverage_and_invalid_config_fails_fast() {
    let directory = tempfile::tempdir().unwrap();
    let config = maintenance_config(2);
    let storage = LocalStorage::open_with_config(directory.path(), config.clone()).unwrap();
    for seq in 1..=2 {
        publish(
            &storage,
            seq,
            &ResourceId::parse(format!("corrupt-{seq}")).unwrap(),
            "corrupt.type",
            MutationOperation::Put,
            b"value",
        );
    }
    drop(storage);
    let path = directory.path().join("base/MANIFEST.json");
    let mut value: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    value["runs"][0]["coverage_start"] = serde_json::json!(2);
    fs::write(&path, serde_json::to_vec_pretty(&value).unwrap()).unwrap();
    assert_eq!(
        LocalStorage::open_with_config(directory.path(), config)
            .unwrap_err()
            .code,
        "STORAGE_CORRUPT"
    );

    let mut invalid = maintenance_config(2);
    invalid.memtable_hard_rows = invalid.freeze_rows;
    assert_eq!(
        LocalStorage::open_with_config(tempfile::tempdir().unwrap().path(), invalid)
            .unwrap_err()
            .code,
        "INVALID_STORAGE_CONFIG"
    );
}
