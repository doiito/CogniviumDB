use super::*;
use cognivium_storage_api::Mutation;
use cognivium_types::ResourceId;

fn batch(seq: u64) -> MutationBatch {
    MutationBatch {
        mutations: vec![Mutation {
            resource_id: ResourceId::parse(format!("test:read-only:{seq}")).unwrap(),
            type_url: "test.read.only".into(),
            schema_version: 1,
            operation: MutationOperation::Put,
            payload: vec![seq as u8; 32],
        }],
    }
}

fn receipt(seq: u64) -> CommitReceipt {
    CommitReceipt {
        commit_seq: CommitSeq(seq),
        durable_lsn: seq,
    }
}

#[test]
fn immutable_open_replays_across_freeze_threshold_without_creating_base() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let config = LocalStorageConfig {
        freeze_rows: 1,
        ..LocalStorageConfig::default()
    };
    let storage = LocalStorage::open_existing_read_only_with_resources(
        root.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
    )
    .unwrap();
    assert!(!root.path().join("base").exists());
    assert_eq!(
        storage.prepare(&batch(1)).unwrap_err().code,
        "STORAGE_READ_ONLY"
    );
    assert_eq!(storage.flush_delta().unwrap_err().code, "STORAGE_READ_ONLY");
    assert_eq!(
        storage.compact_delta().unwrap_err().code,
        "STORAGE_READ_ONLY"
    );
    assert_eq!(
        storage.reclaim_storage().unwrap_err().code,
        "STORAGE_READ_ONLY"
    );
    assert_eq!(
        storage.checkpoint(CommitSeq(0)).unwrap_err().code,
        "STORAGE_READ_ONLY"
    );
    for seq in 1..=3 {
        storage
            .replay_read_only_verified(&batch(seq), receipt(seq))
            .unwrap();
    }
    assert_eq!(storage.head().unwrap(), CommitSeq(3));
    assert_eq!(storage.maintenance_snapshot().unwrap().managed_bytes, 0);
    assert!(storage.backup_files().unwrap().is_empty());
    assert_eq!(
        storage
            .snapshot(CommitSeq(3))
            .unwrap()
            .scan_type("test.read.only")
            .unwrap()
            .len(),
        3
    );
    assert!(!root.path().join("base").exists());
}

#[test]
fn immutable_replay_rejects_unproven_receipts_and_memory_pressure_without_files() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let config = LocalStorageConfig {
        max_batch_rows: 1,
        memtable_hard_rows: 2,
        freeze_rows: 1,
        ..LocalStorageConfig::default()
    };
    let storage = LocalStorage::open_existing_read_only_with_resources(
        root.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
    )
    .unwrap();
    let wrong = CommitReceipt {
        durable_lsn: 2,
        ..receipt(1)
    };
    assert_eq!(
        storage
            .replay_read_only_verified(&batch(1), wrong)
            .unwrap_err()
            .code,
        "STORAGE_CORRUPT"
    );
    assert_eq!(storage.head().unwrap(), CommitSeq(0));
    storage
        .replay_read_only_verified(&batch(1), receipt(1))
        .unwrap();
    storage
        .replay_read_only_verified(&batch(2), receipt(2))
        .unwrap();
    assert_eq!(
        storage
            .replay_read_only_verified(&batch(3), receipt(3))
            .unwrap_err()
            .code,
        "STORAGE_BACKPRESSURE"
    );
    assert_eq!(storage.head().unwrap(), CommitSeq(2));
    assert!(!root.path().join("base").exists());
}

#[test]
fn immutable_open_rejects_orphan_members_without_cleanup() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let config = LocalStorageConfig::default();
    drop(
        LocalStorage::open_with_resources(
            root.path(),
            config.clone(),
            StorageResources::isolated(&config).unwrap(),
        )
        .unwrap(),
    );
    let orphan = root.path().join("base/unmanaged-file");
    std::fs::write(&orphan, b"leave untouched").unwrap();
    assert!(
        LocalStorage::open_existing_read_only_with_resources(
            root.path(),
            config.clone(),
            StorageResources::isolated(&config).unwrap(),
        )
        .is_err()
    );
    assert_eq!(std::fs::read(orphan).unwrap(), b"leave untouched");
}

#[test]
fn immutable_open_rejects_nonempty_quarantine_without_cleanup() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let config = LocalStorageConfig::default();
    drop(
        LocalStorage::open_with_resources(
            root.path(),
            config.clone(),
            StorageResources::isolated(&config).unwrap(),
        )
        .unwrap(),
    );
    let quarantined = root.path().join("base/quarantine/old-run");
    std::fs::write(&quarantined, b"preserved").unwrap();
    assert!(
        LocalStorage::open_existing_read_only_with_resources(
            root.path(),
            config.clone(),
            StorageResources::isolated(&config).unwrap(),
        )
        .is_err()
    );
    assert_eq!(std::fs::read(quarantined).unwrap(), b"preserved");
}

#[cfg(unix)]
#[test]
fn immutable_open_rejects_symlinked_base_without_following_it() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let target = root.path().join("target");
    std::fs::create_dir(&target).unwrap();
    std::os::unix::fs::symlink(&target, root.path().join("base")).unwrap();
    let config = LocalStorageConfig::default();
    assert!(
        LocalStorage::open_existing_read_only_with_resources(
            root.path(),
            config.clone(),
            StorageResources::isolated(&config).unwrap(),
        )
        .is_err()
    );
    assert_eq!(std::fs::read_dir(target).unwrap().count(), 0);
}
