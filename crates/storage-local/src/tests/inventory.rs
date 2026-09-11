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
}
