use super::*;
use cognivium_storage_api::HistoryMutation;

mod reconciliation;

fn entry(id: &str, seq: u64, value: &[u8]) -> Result<HistoryMutation> {
    Ok(HistoryMutation {
        commit_seq: CommitSeq(seq),
        mutation: Mutation {
            resource_id: ResourceId::parse(id).unwrap(),
            type_url: "history".into(),
            schema_version: 1,
            operation: MutationOperation::Put,
            payload: value.to_vec(),
        },
    })
}

#[test]
fn expired_history_deadline_while_old_rows_remain_never_switches_the_manifest() {
    let directory = tempfile::tempdir().unwrap();
    let config = LocalStorageConfig {
        base_segment_target_rows: 1,
        ..Default::default()
    };
    let storage = LocalStorage::open_with_config(directory.path(), config).unwrap();
    let id = ResourceId::parse("z").unwrap();
    publish(&storage, 1, &id, "history", MutationOperation::Put, b"old");
    storage.checkpoint(CommitSeq(1)).unwrap();
    let manifest = directory.path().join("base/MANIFEST.json");
    let original = fs::read(&manifest).unwrap();
    let deadline = cognivium_common::Deadline::after(std::time::Duration::from_millis(200));
    let mut stage = 0;
    let history = std::iter::from_fn(|| {
        stage += 1;
        match stage {
            1 => Some(entry("a", 1, b"added")),
            _ => {
                std::thread::sleep(std::time::Duration::from_millis(250));
                None
            }
        }
    });
    let error = storage
        .augment_history_with_deadline(CommitSeq(1), history, deadline)
        .unwrap_err();
    assert_eq!(error.code, "DEADLINE_EXCEEDED");
    assert_eq!(fs::read(&manifest).unwrap(), original);
    assert!(
        storage
            .snapshot(CommitSeq(1))
            .unwrap()
            .get(&ResourceId::parse("a").unwrap())
            .unwrap()
            .is_none()
    );
    assert_eq!(
        storage.snapshot(CommitSeq(1)).unwrap().get(&id).unwrap(),
        Some(b"old".to_vec())
    );
    drop(storage);
    let reopened = LocalStorage::open(directory.path()).unwrap();
    assert_eq!(reopened.head().unwrap(), CommitSeq(1));
    assert_eq!(fs::read(manifest).unwrap(), original);
}

#[test]
fn history_publication_is_classified_as_maintenance_io() {
    let directory = tempfile::tempdir().unwrap();
    let (storage, device_io) = open_with_device_io(directory.path(), LocalStorageConfig::default());
    let id = ResourceId::parse("history-io").unwrap();
    publish(
        &storage,
        1,
        &id,
        "history",
        MutationOperation::Put,
        b"value",
    );
    let before_inventory = storage.maintenance_snapshot().unwrap();
    let before = device_io.snapshot().unwrap();
    storage.augment_history(CommitSeq(1), []).unwrap();
    let after_inventory = storage.maintenance_snapshot().unwrap();
    let after = device_io.snapshot().unwrap();
    let before_maintenance = &before.classes[&cognivium_resource_governor::IoClass::Maintenance];
    let after_maintenance = &after.classes[&cognivium_resource_governor::IoClass::Maintenance];
    assert!(after_maintenance.data_admitted_total > before_maintenance.data_admitted_total);
    assert!(after_maintenance.metadata_admitted_total > before_maintenance.metadata_admitted_total);
    assert_eq!(
        after.classes[&cognivium_resource_governor::IoClass::Interactive].admitted_total,
        before.classes[&cognivium_resource_governor::IoClass::Interactive].admitted_total
    );
    assert_eq!(after.inflight_operations, 0);
    assert_eq!(after.inflight_bytes, 0);
    assert_eq!(
        after_inventory.output_inventory_scans_total
            - before_inventory.output_inventory_scans_total,
        1
    );
    assert_eq!(
        after_inventory.output_inventory_admissions_total
            - before_inventory.output_inventory_admissions_total,
        2
    );
    assert_eq!(
        after_inventory.output_inventory_reused_admissions_total
            - before_inventory.output_inventory_reused_admissions_total,
        1
    );
    assert_eq!(
        storage.snapshot(CommitSeq(1)).unwrap().get(&id).unwrap(),
        Some(b"value".to_vec())
    );
}

#[test]
fn augmentation_preserves_old_and_new_history_pins_backup_and_reopen() {
    let directory = tempfile::tempdir().unwrap();
    let config = LocalStorageConfig {
        base_segment_target_rows: 2,
        columnar: cognivium_storage_columnar::ColumnarLimits {
            row_group_rows: 2,
            max_cached_row_group_bytes: 1,
            ..Default::default()
        },
        ..Default::default()
    };
    let storage = LocalStorage::open_with_config(directory.path(), config.clone()).unwrap();
    let id = ResourceId::parse("original").unwrap();
    publish(
        &storage,
        1,
        &id,
        "history",
        MutationOperation::Put,
        b"first",
    );
    storage.checkpoint(CommitSeq(1)).unwrap();
    publish(
        &storage,
        2,
        &id,
        "history",
        MutationOperation::Put,
        b"second",
    );
    storage.flush_delta().unwrap();
    publish(&storage, 3, &id, "history", MutationOperation::Delete, b"");
    let pinned = storage.snapshot(CommitSeq(2)).unwrap();
    let additions = || {
        vec![
            entry("a", 1, b"a1"),
            entry("a", 3, b"a3"),
            entry("b", 2, b"b2"),
            entry("original", 2, b"second"),
        ]
    };
    storage.augment_history(CommitSeq(3), additions()).unwrap();
    let rows = storage.maintenance_snapshot().unwrap().base_rows;
    assert_eq!(rows, 6);
    assert!(storage.maintenance_snapshot().unwrap().base_segments >= 2);
    storage.augment_history(CommitSeq(3), additions()).unwrap();
    assert_eq!(storage.maintenance_snapshot().unwrap().base_rows, rows);
    storage.reclaim_storage().unwrap();
    assert_eq!(pinned.get(&id).unwrap(), Some(b"second".to_vec()));
    assert!(
        pinned
            .get(&ResourceId::parse("a").unwrap())
            .unwrap()
            .is_none()
    );
    assert!(storage.backup_view().unwrap().files().len() >= 3);
    drop(pinned);
    drop(storage);
    let reopened = LocalStorage::open_with_config(directory.path(), config).unwrap();
    for seq in 0..=3 {
        let snapshot = reopened.snapshot(CommitSeq(seq)).unwrap();
        assert_eq!(
            snapshot.get(&id).unwrap(),
            match seq {
                1 => Some(b"first".to_vec()),
                2 => Some(b"second".to_vec()),
                _ => None,
            }
        );
        assert_eq!(
            snapshot.get(&ResourceId::parse("a").unwrap()).unwrap(),
            match seq {
                1 | 2 => Some(b"a1".to_vec()),
                3 => Some(b"a3".to_vec()),
                _ => None,
            }
        );
    }
}

#[test]
fn invalid_or_failed_history_never_publishes_a_partial_manifest() {
    let directory = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open(directory.path()).unwrap();
    let id = ResourceId::parse("original").unwrap();
    publish(
        &storage,
        1,
        &id,
        "history",
        MutationOperation::Put,
        b"original",
    );
    storage.checkpoint(CommitSeq(1)).unwrap();
    let manifest_path = directory.path().join("base/MANIFEST.json");
    let original = fs::read(&manifest_path).unwrap();
    let cases = vec![
        vec![entry("original", 1, b"conflict")],
        vec![entry("a", 0, b"zero")],
        vec![entry("a", 2, b"future")],
        vec![entry("b", 1, b"b"), entry("a", 1, b"a")],
        vec![entry("a", 1, b"a"), entry("a", 1, b"a")],
        vec![
            entry("a", 1, b"a"),
            Err(StableError::new("INJECTED", "input failed")),
        ],
    ];
    for case in cases {
        assert!(storage.augment_history(CommitSeq(1), case).is_err());
        assert_eq!(fs::read(&manifest_path).unwrap(), original);
        assert_eq!(storage.head().unwrap(), CommitSeq(1));
        assert_eq!(
            storage.snapshot(CommitSeq(1)).unwrap().get(&id).unwrap(),
            Some(b"original".to_vec())
        );
        assert!(
            storage
                .snapshot(CommitSeq(1))
                .unwrap()
                .get(&ResourceId::parse("a").unwrap())
                .unwrap()
                .is_none()
        );
    }
    assert!(storage.augment_history(CommitSeq(0), Vec::new()).is_err());
    drop(storage);
    let reopened = LocalStorage::open(directory.path()).unwrap();
    assert_eq!(reopened.head().unwrap(), CommitSeq(1));
    assert_eq!(fs::read(&manifest_path).unwrap(), original);
}

#[test]
fn history_failure_after_published_segments_keeps_active_data_recoverable() {
    let directory = tempfile::tempdir().unwrap();
    let config = LocalStorageConfig {
        base_segment_target_rows: 1,
        ..Default::default()
    };
    let storage = LocalStorage::open_with_config(directory.path(), config).unwrap();
    let id = ResourceId::parse("z").unwrap();
    publish(&storage, 1, &id, "history", MutationOperation::Put, b"z");
    storage.checkpoint(CommitSeq(1)).unwrap();
    let original = fs::read(directory.path().join("base/MANIFEST.json")).unwrap();
    let input = (0..8).map(|n| {
        if n == 7 {
            Err(StableError::new("INJECTED", "late failure"))
        } else {
            entry(&format!("a{n}"), 1, &[n])
        }
    });
    assert!(storage.augment_history(CommitSeq(1), input).is_err());
    assert_eq!(
        fs::read(directory.path().join("base/MANIFEST.json")).unwrap(),
        original
    );
    assert_eq!(
        storage.snapshot(CommitSeq(1)).unwrap().get(&id).unwrap(),
        Some(b"z".to_vec())
    );
    drop(storage);
    let reopened = LocalStorage::open(directory.path()).unwrap();
    assert_eq!(
        reopened
            .snapshot(CommitSeq(1))
            .unwrap()
            .scan_type("history")
            .unwrap()
            .len(),
        1
    );
    assert!(
        reopened
            .maintenance_snapshot()
            .unwrap()
            .orphan_reconciled_total
            > 0
    );
}

#[test]
fn history_storage_limit_does_not_change_manifest() {
    let directory = tempfile::tempdir().unwrap();
    let config = LocalStorageConfig {
        base_segment_target_rows: 1,
        max_base_segments: 1,
        ..Default::default()
    };
    let storage = LocalStorage::open_with_config(directory.path(), config).unwrap();
    publish(
        &storage,
        1,
        &ResourceId::parse("a").unwrap(),
        "history",
        MutationOperation::Put,
        b"a",
    );
    storage.checkpoint(CommitSeq(1)).unwrap();
    let original = fs::read(directory.path().join("base/MANIFEST.json")).unwrap();
    assert!(
        storage
            .augment_history(CommitSeq(1), vec![entry("b", 1, b"b")])
            .is_err()
    );
    assert_eq!(
        fs::read(directory.path().join("base/MANIFEST.json")).unwrap(),
        original
    );
}
