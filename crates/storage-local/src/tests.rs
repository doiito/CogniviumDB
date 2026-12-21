use std::fs;

use cognivium_storage_api::{Mutation, MutationBatch};
use cognivium_types::ResourceId;

use super::*;

mod base_rewrite;
mod bounded_point;
mod deferred_open;
mod failure_root;
mod governed_range;
mod history;
mod id_range;
mod inventory;
mod point;
mod point_batch;
mod publication;
mod range_checkpoint;
mod range_coverage;
mod range_sources;
mod retained;
mod type_delivery;
mod typed_manifest;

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

fn open_with_device_io(
    database_dir: &Path,
    config: LocalStorageConfig,
) -> (LocalStorage, cognivium_resource_governor::DeviceIoGovernor) {
    let isolated = StorageResources::isolated(&config).unwrap();
    let device_io = cognivium_resource_governor::DeviceIoGovernor::new(Default::default()).unwrap();
    let resources = StorageResources::new_with_memory_domains(
        isolated.retained_memory().clone(),
        isolated.columnar_read_memory().clone(),
        isolated.metadata_memory().clone(),
        isolated.column_codecs().clone(),
        device_io.clone(),
    );
    (
        LocalStorage::open_with_resources(database_dir, config, resources).unwrap(),
        device_io,
    )
}

#[test]
fn storage_root_metadata_admission_rejects_before_directory_creation_and_retries() {
    use cognivium_resource_governor::{IoContext, IoGovernorConfig, IoRequest, WorkloadId};

    let parent = tempfile::tempdir().unwrap();
    let database = parent.path().join("not-created");
    let config = LocalStorageConfig::default();
    let isolated = StorageResources::isolated(&config).unwrap();
    let device_io = cognivium_resource_governor::DeviceIoGovernor::new(IoGovernorConfig {
        max_inflight_operations: 1,
        max_inflight_bytes: 1,
        max_request_bytes: 1,
        max_queued_operations: 1,
        default_wait_millis: 1,
        ..IoGovernorConfig::default()
    })
    .unwrap();
    let resources = StorageResources::new_with_memory_domains(
        isolated.retained_memory().clone(),
        isolated.columnar_read_memory().clone(),
        isolated.metadata_memory().clone(),
        isolated.column_codecs().clone(),
        device_io.clone(),
    );
    let context = IoContext::commit_recovery();
    let held = device_io
        .acquire_default(IoRequest::metadata(context.class, WorkloadId(99)))
        .unwrap();
    let error = LocalStorage::open_with_resources(&database, config.clone(), resources.clone())
        .unwrap_err();
    assert_eq!(error.code, "IO_ADMISSION_TIMEOUT");
    assert!(error.retryable);
    assert!(!database.exists());
    drop(held);

    let storage = LocalStorage::open_with_resources(&database, config, resources).unwrap();
    assert!(database.join("base/quarantine").is_dir());
    drop(storage);
    let snapshot = device_io.snapshot().unwrap();
    assert_eq!(snapshot.inflight_operations, 0);
    assert_eq!(snapshot.inflight_bytes, 0);
}

#[test]
fn maintenance_snapshot_metadata_is_not_misclassified_as_interactive() {
    let directory = tempfile::tempdir().unwrap();
    let (storage, device_io) = open_with_device_io(directory.path(), LocalStorageConfig::default());
    let before = device_io.snapshot().unwrap();
    assert!(
        before.classes[&cognivium_resource_governor::IoClass::CommitRecovery]
            .metadata_admitted_total
            > 0
    );
    assert_eq!(
        before.classes[&cognivium_resource_governor::IoClass::Interactive].admitted_total,
        0
    );
    let maintenance = storage.maintenance_snapshot().unwrap();
    assert_eq!(maintenance.metadata_scan_memory.used, 0);
    assert!(maintenance.metadata_scan_memory.peak > 0);
    assert_eq!(
        maintenance.metadata_scan_memory.limit,
        LocalStorageConfig::default().metadata_scan_memory_hard_bytes
    );
    assert_eq!(maintenance.metadata_scan_memory_rejections, 0);
    let after = device_io.snapshot().unwrap();
    let before_maintenance = &before.classes[&cognivium_resource_governor::IoClass::Maintenance];
    let after_maintenance = &after.classes[&cognivium_resource_governor::IoClass::Maintenance];
    assert!(after_maintenance.metadata_admitted_total > before_maintenance.metadata_admitted_total);
    assert_eq!(
        after.classes[&cognivium_resource_governor::IoClass::Interactive].admitted_total,
        before.classes[&cognivium_resource_governor::IoClass::Interactive].admitted_total
    );
    assert_eq!(after.inflight_operations, 0);
    assert_eq!(after.inflight_bytes, 0);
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
    assert_eq!(manifest["format_version"], 6);
    assert!(
        manifest["bases"][0]["file"]["name"]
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
fn empty_logical_checkpoint_uses_an_empty_v6_base_directory() {
    let directory = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open(directory.path()).unwrap();
    let prepared = storage.prepare(&MutationBatch::default()).unwrap();
    storage
        .publish(
            prepared,
            CommitReceipt {
                commit_seq: CommitSeq(1),
                durable_lsn: 1,
            },
        )
        .unwrap();
    storage.checkpoint(CommitSeq(1)).unwrap();
    let manifest: serde_json::Value =
        serde_json::from_slice(&fs::read(directory.path().join("base/MANIFEST.json")).unwrap())
            .unwrap();
    assert_eq!(manifest["format_version"], 6);
    assert!(manifest["bases"].as_array().unwrap().is_empty());
    assert_eq!(storage.maintenance_snapshot().unwrap().base_segments, 0);
    drop(storage);
    assert_eq!(
        LocalStorage::open(directory.path())
            .unwrap()
            .head()
            .unwrap(),
        CommitSeq(1)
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
fn multi_base_checkpoint_routes_points_streams_scans_and_reclaims_each_segment() {
    let directory = tempfile::tempdir().unwrap();
    let config = LocalStorageConfig {
        base_segment_target_rows: 2,
        base_segment_target_bytes: 1_000_000,
        max_base_segments: 8,
        columnar: cognivium_storage_columnar::ColumnarLimits {
            max_cached_row_groups: 2,
            ..cognivium_storage_columnar::ColumnarLimits::default()
        },
        ..LocalStorageConfig::default()
    };
    let storage = LocalStorage::open_with_config(directory.path(), config.clone()).unwrap();
    for (seq, id) in [(1, "a"), (2, "a"), (3, "b"), (4, "c"), (5, "c"), (6, "d")] {
        publish(
            &storage,
            seq,
            &ResourceId::parse(id).unwrap(),
            "multi.type",
            MutationOperation::Put,
            format!("{id}-{seq}").as_bytes(),
        );
    }
    storage.checkpoint(CommitSeq(6)).unwrap();
    let manifest_bytes = fs::read(directory.path().join("base/MANIFEST.json")).unwrap();
    assert_eq!(
        cognivium_common::Digest::blake3(&manifest_bytes).value,
        "0343705d73b6994bfa8beb3de463be4c1a3484a47ad1baa8b73799e2785d1c9d"
    );
    let manifest: serde_json::Value = serde_json::from_slice(&manifest_bytes).unwrap();
    assert_eq!(manifest["format_version"], 6);
    assert_eq!(manifest["bases"].as_array().unwrap().len(), 3);
    assert_eq!(manifest["bases"][0]["min_resource_id"], "a");
    assert_eq!(manifest["bases"][0]["max_resource_id"], "a");
    assert_eq!(manifest["bases"][1]["min_resource_id"], "b");
    assert_eq!(manifest["bases"][1]["max_resource_id"], "c");
    assert_eq!(manifest["bases"][2]["min_resource_id"], "d");
    assert_eq!(manifest["bases"][2]["max_resource_id"], "d");

    let pinned = storage.snapshot(CommitSeq(6)).unwrap();
    for id in ["a", "b", "c", "d", "bb"] {
        let result = pinned.get(&ResourceId::parse(id).unwrap()).unwrap();
        assert_eq!(result.is_some(), id != "bb");
    }
    for id in ["0", "z"] {
        assert_eq!(pinned.get(&ResourceId::parse(id).unwrap()).unwrap(), None);
    }
    let metrics = storage.maintenance_snapshot().unwrap();
    assert_eq!(metrics.base_segments, 3);
    assert_eq!(metrics.base_rows, 6);
    assert_eq!(metrics.base_min_segment_rows, 1);
    assert_eq!(metrics.base_max_segment_rows, 3);
    assert_eq!(metrics.last_checkpoint_input_rows, 6);
    assert_eq!(metrics.last_checkpoint_output_segments, 3);
    assert!(metrics.last_checkpoint_max_buffered_rows <= 3);
    assert_eq!(metrics.point_gets_total, 7);
    assert_eq!(metrics.point_base_readers_touched_total, 5);
    assert!(metrics.row_group_cache_groups <= config.columnar.max_cached_row_groups);
    assert!(metrics.row_group_cache_estimated_bytes <= config.columnar.max_cached_row_group_bytes);
    assert_eq!(metrics.row_group_cache_insertions, 0);
    assert_eq!(metrics.row_group_cache_evictions, 0);
    assert_eq!(metrics.row_group_cache_hits, 0);
    assert_eq!(metrics.source_file_readers, 3);
    assert_eq!(metrics.source_memory_readers, 0);
    assert_eq!(metrics.source_other_readers, 0);
    assert!(metrics.source_read_calls > 0);
    assert!(metrics.source_read_bytes > metrics.base_bytes);
    assert_eq!(metrics.source_read_errors, 0);
    assert_eq!(pinned.scan_type("multi.type").unwrap().len(), 4);

    publish(
        &storage,
        7,
        &ResourceId::parse("d").unwrap(),
        "multi.type",
        MutationOperation::Put,
        b"d-7",
    );
    storage.checkpoint(CommitSeq(7)).unwrap();
    assert_eq!(storage.maintenance_snapshot().unwrap().retired_pending, 3);
    assert_eq!(
        pinned.get(&ResourceId::parse("d").unwrap()).unwrap(),
        Some(b"d-6".to_vec())
    );
    drop(pinned);
    storage.reclaim_storage().unwrap();
    assert_eq!(storage.maintenance_snapshot().unwrap().retired_pending, 0);
    drop(storage);

    let reopened = LocalStorage::open_with_config(directory.path(), config).unwrap();
    assert_eq!(
        reopened
            .snapshot(CommitSeq(7))
            .unwrap()
            .scan_type("multi.type")
            .unwrap()
            .len(),
        4
    );
}

#[test]
fn multi_base_range_corruption_and_one_id_hard_limit_fail_closed() {
    let directory = tempfile::tempdir().unwrap();
    let config = LocalStorageConfig {
        base_segment_target_rows: 1,
        base_segment_target_bytes: 1_000_000,
        max_base_segments: 8,
        ..LocalStorageConfig::default()
    };
    let storage = LocalStorage::open_with_config(directory.path(), config.clone()).unwrap();
    for (seq, id) in [(1, "a"), (2, "b"), (3, "c")] {
        publish(
            &storage,
            seq,
            &ResourceId::parse(id).unwrap(),
            "range.type",
            MutationOperation::Put,
            b"value",
        );
    }
    storage.checkpoint(CommitSeq(3)).unwrap();
    drop(storage);
    let path = directory.path().join("base/MANIFEST.json");
    let mut manifest: serde_json::Value =
        serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    manifest["bases"][1]["min_resource_id"] = serde_json::json!("a");
    fs::write(&path, serde_json::to_vec_pretty(&manifest).unwrap()).unwrap();
    assert_eq!(
        LocalStorage::open_with_config(directory.path(), config)
            .unwrap_err()
            .code,
        "STORAGE_CORRUPT"
    );

    let hard_directory = tempfile::tempdir().unwrap();
    let hard_config = LocalStorageConfig {
        base_segment_target_rows: 1,
        max_base_segment_rows: 2,
        max_active_base_rows: 10,
        ..LocalStorageConfig::default()
    };
    let hard = LocalStorage::open_with_config(hard_directory.path(), hard_config).unwrap();
    let id = ResourceId::parse("skewed").unwrap();
    for seq in 1..=3 {
        publish(
            &hard,
            seq,
            &id,
            "range.type",
            MutationOperation::Put,
            format!("v{seq}").as_bytes(),
        );
    }
    assert_eq!(
        hard.checkpoint(CommitSeq(3)).unwrap_err().code,
        "STORAGE_LIMIT"
    );
    assert_eq!(
        hard.maintenance_snapshot().unwrap().base_watermark,
        CommitSeq(0)
    );
    assert_eq!(
        hard.snapshot(CommitSeq(3)).unwrap().get(&id).unwrap(),
        Some(b"v3".to_vec())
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
fn legacy_json_checkpoint_opens_and_next_checkpoint_migrates_to_v6() {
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
        "crc32": cognivium_common::checksum::hash(&legacy),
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
    assert_eq!(migrated["format_version"], 6);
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
            "crc32": cognivium_common::checksum::hash(&bytes),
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
    assert_eq!(migrated["format_version"], 6);
    assert_eq!(
        LocalStorage::open(directory.path())
            .unwrap()
            .head()
            .unwrap(),
        CommitSeq(2)
    );
}

#[test]
fn v3_manifest_opens_and_next_checkpoint_migrates_to_v6() {
    let directory = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open(directory.path()).unwrap();
    let id = ResourceId::parse("v3-resource").unwrap();
    publish(
        &storage,
        1,
        &id,
        "v3.type",
        MutationOperation::Put,
        b"value",
    );
    storage.checkpoint(CommitSeq(1)).unwrap();
    drop(storage);

    let path = directory.path().join("base/MANIFEST.json");
    let v4: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    let v3 = serde_json::json!({
        "format_version": 3,
        "generation": v4["generation"],
        "base_watermark": v4["base_watermark"],
        "durable_delta_watermark": v4["durable_delta_watermark"],
        "base": v4["bases"][0]["file"],
        "runs": v4["runs"],
    });
    fs::write(&path, serde_json::to_vec_pretty(&v3).unwrap()).unwrap();

    let migrated = LocalStorage::open(directory.path()).unwrap();
    assert_eq!(
        migrated.snapshot(CommitSeq(1)).unwrap().get(&id).unwrap(),
        Some(b"value".to_vec())
    );
    migrated.checkpoint(CommitSeq(1)).unwrap();
    drop(migrated);
    let value: serde_json::Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
    assert_eq!(value["format_version"], 6);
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
    assert_eq!(metrics.output_inventory_scans_total, 7);
    assert_eq!(metrics.output_inventory_admissions_total, 14);
    assert_eq!(metrics.output_inventory_reused_admissions_total, 7);
    assert_eq!(metrics.source_file_readers, 1);
    assert_eq!(metrics.source_memory_readers, 0);
    assert!(metrics.source_read_bytes > 0);
    assert_eq!(metrics.source_read_errors, 0);
    assert_eq!(metrics.last_compaction_input_rows, 8);
    assert_eq!(metrics.last_compaction_output_rows, 8);
    assert_eq!(metrics.compaction_max_input_rows, 8);
    assert!(metrics.last_compaction_input_bytes >= metrics.last_compaction_output_bytes);
    assert!(metrics.last_compaction_max_buffered_rows <= config.columnar.row_group_rows);
    assert!(metrics.compaction_max_buffered_rows <= config.columnar.row_group_rows);
    assert!(metrics.compaction_max_buffered_bytes > 0);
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
    let directory = failure_root::RetainedRoot::new();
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
    let error = storage.prepare(&batch).unwrap_err();
    assert_eq!(error.code, "STORAGE_BACKPRESSURE");
    assert!(error.retryable);
    assert_eq!(storage.head().unwrap(), CommitSeq(10));
}

#[test]
fn run_reclamation_waits_for_pinned_snapshot_and_then_purges() {
    let directory = tempfile::tempdir().unwrap();
    let config = maintenance_config(2);
    let storage = LocalStorage::open_with_config(directory.path(), config).unwrap();
    for seq in 1..=2 {
        publish(
            &storage,
            seq,
            &ResourceId::parse(format!("leased-{seq}")).unwrap(),
            "lease.type",
            MutationOperation::Put,
            b"value",
        );
    }
    let first_manifest: serde_json::Value =
        serde_json::from_slice(&fs::read(directory.path().join("base/MANIFEST.json")).unwrap())
            .unwrap();
    let first_run = first_manifest["runs"][0]["file"]["name"]
        .as_str()
        .unwrap()
        .to_owned();
    let pinned = storage.snapshot(CommitSeq(2)).unwrap();

    for seq in 3..=4 {
        publish(
            &storage,
            seq,
            &ResourceId::parse(format!("leased-{seq}")).unwrap(),
            "lease.type",
            MutationOperation::Put,
            b"value",
        );
    }
    let before = storage.maintenance_snapshot().unwrap();
    assert_eq!(before.retired_pending, 1);
    assert!(before.lease_skips_total >= 1);
    assert!(directory.path().join("base").join(&first_run).exists());
    assert_eq!(pinned.scan_type("lease.type").unwrap().len(), 2);

    drop(pinned);
    let reclaimed = storage.reclaim_storage().unwrap();
    assert_eq!(reclaimed.retired_pending, 0);
    assert_eq!(reclaimed.quarantined_files, 1);
    assert_eq!(reclaimed.purged_files, 1);
    assert!(!directory.path().join("base").join(first_run).exists());
    let after = storage.maintenance_snapshot().unwrap();
    assert_eq!(after.managed_bytes, after.active_bytes);
    assert_eq!(after.physical_amplification_millis, 1_000);
}

#[test]
fn base_reclamation_waits_for_pinned_snapshot() {
    let directory = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open(directory.path()).unwrap();
    publish(
        &storage,
        1,
        &ResourceId::parse("base-lease-1").unwrap(),
        "lease.type",
        MutationOperation::Put,
        b"one",
    );
    storage.checkpoint(CommitSeq(1)).unwrap();
    let old_base = storage
        .backup_files()
        .unwrap()
        .into_iter()
        .find(|path| path.extension().is_some_and(|value| value == "cvseg"))
        .unwrap();
    let pinned = storage.snapshot(CommitSeq(1)).unwrap();
    publish(
        &storage,
        2,
        &ResourceId::parse("base-lease-2").unwrap(),
        "lease.type",
        MutationOperation::Put,
        b"two",
    );
    storage.checkpoint(CommitSeq(2)).unwrap();
    assert!(old_base.exists());
    assert_eq!(storage.maintenance_snapshot().unwrap().retired_pending, 1);
    assert_eq!(pinned.scan_type("lease.type").unwrap().len(), 1);
    drop(pinned);
    storage.reclaim_storage().unwrap();
    assert!(!old_base.exists());
    assert_eq!(storage.maintenance_snapshot().unwrap().retired_pending, 0);
}

#[test]
fn startup_reconciles_managed_orphan_with_bounded_purge() {
    let directory = tempfile::tempdir().unwrap();
    let base = directory.path().join("base");
    fs::create_dir(&base).unwrap();
    fs::write(base.join("BASE-00000000000000000001.cvseg"), b"orphan-one").unwrap();
    fs::write(
        base.join("RUN-00000000000000000002-0000.cvdelta"),
        b"orphan-two",
    )
    .unwrap();
    let config = LocalStorageConfig {
        max_purge_files: 1,
        ..LocalStorageConfig::default()
    };

    let storage = LocalStorage::open_with_config(directory.path(), config).unwrap();
    let opened = storage.maintenance_snapshot().unwrap();
    assert_eq!(opened.orphan_reconciled_total, 2);
    assert_eq!(opened.quarantined_files_total, 2);
    assert_eq!(opened.purged_files_total, 1);
    assert_eq!(
        fs::read_dir(base.join("quarantine"))
            .unwrap()
            .collect::<std::io::Result<Vec<_>>>()
            .unwrap()
            .len(),
        1
    );
    let next = storage.reclaim_storage().unwrap();
    assert_eq!(next.purged_files, 1);
    assert!(
        fs::read_dir(base.join("quarantine"))
            .unwrap()
            .next()
            .is_none()
    );
}

#[test]
fn startup_rejects_unmanaged_files_and_symbolic_links() {
    let unknown = tempfile::tempdir().unwrap();
    fs::create_dir(unknown.path().join("base")).unwrap();
    fs::write(unknown.path().join("base/notes.txt"), b"do not delete").unwrap();
    assert_eq!(
        LocalStorage::open(unknown.path()).unwrap_err().code,
        "STORAGE_CORRUPT"
    );
    assert_eq!(
        fs::read(unknown.path().join("base/notes.txt")).unwrap(),
        b"do not delete"
    );

    #[cfg(unix)]
    {
        use std::ffi::OsString;
        use std::os::unix::ffi::OsStringExt;
        use std::os::unix::fs::symlink;

        let linked = tempfile::tempdir().unwrap();
        fs::create_dir(linked.path().join("base")).unwrap();
        let target = linked.path().join("outside");
        fs::write(&target, b"outside").unwrap();
        symlink(
            &target,
            linked.path().join("base/BASE-00000000000000000001.cvseg"),
        )
        .unwrap();
        assert_eq!(
            LocalStorage::open(linked.path()).unwrap_err().code,
            "STORAGE_CORRUPT"
        );
        assert_eq!(fs::read(target).unwrap(), b"outside");

        let linked_base = tempfile::tempdir().unwrap();
        let external = tempfile::tempdir().unwrap();
        symlink(external.path(), linked_base.path().join("base")).unwrap();
        assert_eq!(
            LocalStorage::open(linked_base.path()).unwrap_err().code,
            "STORAGE_CORRUPT"
        );
        assert!(fs::read_dir(external.path()).unwrap().next().is_none());

        let non_utf = tempfile::tempdir().unwrap();
        fs::create_dir(non_utf.path().join("base")).unwrap();
        fs::write(
            non_utf
                .path()
                .join("base")
                .join(OsString::from_vec(vec![0xff])),
            b"unknown",
        )
        .unwrap();
        assert_eq!(
            LocalStorage::open(non_utf.path()).unwrap_err().code,
            "STORAGE_CORRUPT"
        );
    }
}

#[test]
fn storage_space_admission_preserves_view_and_recovers_after_lease_release() {
    let directory = tempfile::tempdir().unwrap();
    let mut columnar = LocalStorageConfig::default().columnar;
    columnar.max_payload_bytes = 500_000;
    columnar.max_total_payload_bytes = 1_500_000;
    columnar.max_segment_bytes = 2_000_000;
    columnar.max_cached_row_group_bytes = 1_000_000;
    columnar.max_row_group_bytes = 1_000_000;
    let config = LocalStorageConfig {
        columnar,
        max_batch_rows: 2,
        max_batch_bytes: 500_000,
        freeze_rows: 10,
        freeze_bytes: 1_000_000,
        memtable_hard_rows: 20,
        memtable_hard_bytes: 2_000_000,
        base_segment_target_bytes: 1_000_000,
        max_base_segment_bytes: 2_000_000,
        max_manifest_bytes: 50_000,
        max_storage_directory_bytes: 2_650_000,
        max_purge_bytes: 2_000_000,
        ..LocalStorageConfig::default()
    };
    let storage = LocalStorage::open_with_config(directory.path(), config).unwrap();
    publish(
        &storage,
        1,
        &ResourceId::parse("large-base").unwrap(),
        "space.type",
        MutationOperation::Put,
        &vec![7; 400_000],
    );
    storage.checkpoint(CommitSeq(1)).unwrap();
    let pinned = storage.snapshot(CommitSeq(1)).unwrap();
    publish(
        &storage,
        2,
        &ResourceId::parse("small-2").unwrap(),
        "space.type",
        MutationOperation::Put,
        b"two",
    );
    storage.checkpoint(CommitSeq(2)).unwrap();
    publish(
        &storage,
        3,
        &ResourceId::parse("small-3").unwrap(),
        "space.type",
        MutationOperation::Put,
        b"three",
    );
    let before = storage.backup_files().unwrap();
    let error = storage.checkpoint(CommitSeq(3)).unwrap_err();
    assert_eq!(error.code, "STORAGE_BACKPRESSURE");
    assert!(error.retryable);
    assert_eq!(storage.backup_files().unwrap(), before);
    assert_eq!(
        storage.maintenance_snapshot().unwrap().base_watermark,
        CommitSeq(2)
    );
    assert_eq!(
        storage
            .snapshot(CommitSeq(3))
            .unwrap()
            .scan_type("space.type")
            .unwrap()
            .len(),
        3
    );

    drop(pinned);
    storage.reclaim_storage().unwrap();
    storage.checkpoint(CommitSeq(3)).unwrap();
    assert_eq!(
        storage.maintenance_snapshot().unwrap().base_watermark,
        CommitSeq(3)
    );
}

#[test]
fn backup_view_holds_the_maintenance_lease() {
    let directory = tempfile::tempdir().unwrap();
    let (storage, device_io) = open_with_device_io(directory.path(), LocalStorageConfig::default());
    let before = device_io.snapshot().unwrap();
    let backup = storage.backup_view().unwrap();
    let after = device_io.snapshot().unwrap();
    assert!(storage.maintenance.try_lock().is_err());
    assert!(backup.files().is_empty());
    assert!(
        after.classes[&cognivium_resource_governor::IoClass::Bulk].metadata_admitted_total
            > before.classes[&cognivium_resource_governor::IoClass::Bulk].metadata_admitted_total
    );
    assert_eq!(
        after.classes[&cognivium_resource_governor::IoClass::Interactive].admitted_total,
        before.classes[&cognivium_resource_governor::IoClass::Interactive].admitted_total
    );
    assert_eq!(after.inflight_operations, 0);
    assert_eq!(after.inflight_bytes, 0);
    drop(backup);
    assert!(storage.maintenance.try_lock().is_ok());
}

#[test]
fn restart_preserves_active_view_and_removes_completed_orphan() {
    let directory = tempfile::tempdir().unwrap();
    let config = maintenance_config(2);
    let storage = LocalStorage::open_with_config(directory.path(), config.clone()).unwrap();
    for seq in 1..=2 {
        publish(
            &storage,
            seq,
            &ResourceId::parse(format!("restart-{seq}")).unwrap(),
            "restart.type",
            MutationOperation::Put,
            b"value",
        );
    }
    let active_run = storage
        .backup_files()
        .unwrap()
        .into_iter()
        .find(|path| path.extension().is_some_and(|value| value == "cvdelta"))
        .unwrap();
    let orphan = directory
        .path()
        .join("base/RUN-99999999999999999999-0000.cvdelta");
    fs::copy(active_run, &orphan).unwrap();
    drop(storage);

    let reopened = LocalStorage::open_with_config(directory.path(), config).unwrap();
    assert!(!orphan.exists());
    let metrics = reopened.maintenance_snapshot().unwrap();
    assert_eq!(metrics.orphan_reconciled_total, 1);
    assert_eq!(metrics.purged_files_total, 1);
    assert_eq!(metrics.managed_bytes, metrics.active_bytes);
    assert_eq!(
        reopened
            .snapshot(CommitSeq(2))
            .unwrap()
            .scan_type("restart.type")
            .unwrap()
            .len(),
        2
    );
}

#[test]
fn quarantine_grace_and_byte_budget_are_enforced() {
    let grace_directory = tempfile::tempdir().unwrap();
    let grace_base = grace_directory.path().join("base");
    fs::create_dir(&grace_base).unwrap();
    fs::write(
        grace_base.join("BASE-00000000000000000001.cvseg"),
        b"retained",
    )
    .unwrap();
    let grace_config = LocalStorageConfig {
        quarantine_grace_seconds: 3_600,
        ..LocalStorageConfig::default()
    };
    let grace_storage =
        LocalStorage::open_with_config(grace_directory.path(), grace_config).unwrap();
    assert_eq!(
        grace_storage
            .maintenance_snapshot()
            .unwrap()
            .purged_files_total,
        0
    );
    assert_eq!(grace_storage.reclaim_storage().unwrap().purged_files, 0);
    assert_eq!(
        fs::read_dir(grace_base.join("quarantine")).unwrap().count(),
        1
    );

    let budget_directory = tempfile::tempdir().unwrap();
    let budget_base = budget_directory.path().join("base");
    fs::create_dir(&budget_base).unwrap();
    fs::write(
        budget_base.join("BASE-00000000000000000001.cvseg"),
        b"larger-than-budget",
    )
    .unwrap();
    let budget_config = LocalStorageConfig {
        max_purge_bytes: 4,
        ..LocalStorageConfig::default()
    };
    let budget_storage =
        LocalStorage::open_with_config(budget_directory.path(), budget_config).unwrap();
    assert_eq!(
        budget_storage
            .maintenance_snapshot()
            .unwrap()
            .purged_files_total,
        0
    );
    assert_eq!(budget_storage.reclaim_storage().unwrap().purged_files, 0);
    assert_eq!(
        fs::read_dir(budget_base.join("quarantine"))
            .unwrap()
            .count(),
        1
    );
}

#[test]
fn startup_enforces_total_entry_limit() {
    let directory = tempfile::tempdir().unwrap();
    let base = directory.path().join("base");
    fs::create_dir(&base).unwrap();
    for ordinal in 0..70 {
        fs::write(base.join(format!("BASE-{ordinal:020}.cvseg")), b"orphan").unwrap();
    }
    let config = LocalStorageConfig {
        max_directory_entries: 70,
        max_purge_files: 70,
        max_base_segments: 1,
        max_active_runs: 63,
        ..LocalStorageConfig::default()
    };
    assert_eq!(
        LocalStorage::open_with_config(directory.path(), config)
            .unwrap_err()
            .code,
        "STORAGE_LIMIT"
    );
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
