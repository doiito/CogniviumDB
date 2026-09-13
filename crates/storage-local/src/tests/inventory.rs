use cognivium_storage_api::StorageEngine;
use cognivium_types::CommitSeq;

use super::*;

#[test]
fn multi_base_checkpoint_builds_one_inventory_and_reuses_every_admission() {
    let directory = tempfile::tempdir().unwrap();
    let config = LocalStorageConfig {
        base_segment_target_rows: 1,
        base_segment_target_bytes: 1_000_000,
        max_base_segment_rows: 64,
        max_base_segment_bytes: 1_000_000,
        max_active_base_rows: 1_000,
        max_active_base_bytes: 16_000_000,
        ..LocalStorageConfig::default()
    };
    let storage = LocalStorage::open_with_config(directory.path(), config).unwrap();
    for sequence in 1..=6 {
        publish(
            &storage,
            sequence,
            &ResourceId::parse(format!("inventory-{sequence:02}")).unwrap(),
            "inventory.test",
            MutationOperation::Put,
            b"value",
        );
    }
    let before = storage.maintenance_snapshot().unwrap();
    storage.checkpoint(CommitSeq(6)).unwrap();
    let after = storage.maintenance_snapshot().unwrap();

    assert!(after.base_segments >= 4);
    assert_eq!(
        after.output_inventory_scans_total - before.output_inventory_scans_total,
        1
    );
    let admissions =
        after.output_inventory_admissions_total - before.output_inventory_admissions_total;
    let reused = after.output_inventory_reused_admissions_total
        - before.output_inventory_reused_admissions_total;
    assert_eq!(admissions, after.base_segments as u64 + 1);
    assert_eq!(reused + 1, admissions);
    assert_eq!(
        after.output_capacity_manifest_admissions_total
            - before.output_capacity_manifest_admissions_total,
        1
    );
    assert_eq!(
        after.output_capacity_file_admissions_total - before.output_capacity_file_admissions_total,
        after.base_segments as u64
    );
}

#[test]
fn checkpoint_capacity_rejects_before_namespace_change_and_retries() {
    let directory = tempfile::tempdir().unwrap();
    let config = LocalStorageConfig {
        storage_capacity_emergency_reserve_bytes: 1,
        ..maintenance_config(64)
    };
    let (storage, device_io) = open_with_device_io(directory.path(), config);
    publish(
        &storage,
        1,
        &ResourceId::parse("capacity-checkpoint").unwrap(),
        "inventory.test",
        MutationOperation::Put,
        b"value",
    );
    let before = storage.maintenance_snapshot().unwrap();
    let mut names_before = fs::read_dir(directory.path().join("base"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect::<Vec<_>>();
    names_before.sort();

    let held = device_io
        .reserve_capacity(u64::MAX, u64::MAX - 1, 0)
        .unwrap();
    let error = storage.checkpoint(CommitSeq(1)).unwrap_err();
    assert_eq!(error.code, "DEVICE_CAPACITY");
    assert!(error.retryable);
    let rejected = storage.maintenance_snapshot().unwrap();
    assert_eq!(rejected.logical_head, before.logical_head);
    assert_eq!(rejected.base_watermark, before.base_watermark);
    assert_eq!(
        rejected.durable_delta_watermark,
        before.durable_delta_watermark
    );
    assert_eq!(rejected.base_segments, before.base_segments);
    assert_eq!(rejected.output_capacity_rejections_total, 1);
    let mut names_after = fs::read_dir(directory.path().join("base"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect::<Vec<_>>();
    names_after.sort();
    assert_eq!(names_after, names_before);

    drop(held);
    storage.checkpoint(CommitSeq(1)).unwrap();
    let completed = storage.maintenance_snapshot().unwrap();
    assert_eq!(completed.base_watermark, CommitSeq(1));
    assert_eq!(completed.output_capacity_manifest_admissions_total, 1);
    assert!(completed.output_capacity_file_admissions_total >= 1);
    assert_eq!(device_io.snapshot().unwrap().capacity.reserved_bytes, 0);
}

#[test]
fn committed_write_survives_optional_freeze_capacity_rejection() {
    let directory = tempfile::tempdir().unwrap();
    let config = LocalStorageConfig {
        storage_capacity_emergency_reserve_bytes: 1,
        ..maintenance_config(1)
    };
    let (storage, device_io) = open_with_device_io(directory.path(), config);
    let batch = MutationBatch {
        mutations: vec![Mutation {
            resource_id: ResourceId::parse("capacity-auto-freeze").unwrap(),
            type_url: "inventory.test".into(),
            schema_version: 1,
            operation: MutationOperation::Put,
            payload: b"committed".to_vec(),
        }],
    };
    let prepared = storage.prepare(&batch).unwrap();
    let held = device_io
        .reserve_capacity(u64::MAX, u64::MAX - 1, 0)
        .unwrap();
    storage
        .publish(
            prepared,
            CommitReceipt {
                commit_seq: CommitSeq(1),
                durable_lsn: 1,
            },
        )
        .unwrap();
    let rejected = storage.maintenance_snapshot().unwrap();
    assert_eq!(rejected.logical_head, CommitSeq(1));
    assert_eq!(rejected.durable_delta_watermark, CommitSeq(0));
    assert_eq!(rejected.last_error_code.as_deref(), Some("DEVICE_CAPACITY"));
    assert_eq!(rejected.output_capacity_rejections_total, 1);
    assert_eq!(
        storage
            .snapshot(CommitSeq(1))
            .unwrap()
            .get(&ResourceId::parse("capacity-auto-freeze").unwrap())
            .unwrap(),
        Some(b"committed".to_vec())
    );

    drop(held);
    storage.flush_delta().unwrap();
    let completed = storage.maintenance_snapshot().unwrap();
    assert_eq!(completed.durable_delta_watermark, CommitSeq(1));
    assert_eq!(completed.last_error_code, None);
    assert_eq!(device_io.snapshot().unwrap().capacity.reserved_bytes, 0);
}
