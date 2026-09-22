use super::*;
use std::io::Write;

fn namespace_bytes(root: &std::path::Path) -> std::collections::BTreeMap<String, Option<Vec<u8>>> {
    fn visit(
        root: &std::path::Path,
        path: &std::path::Path,
        files: &mut std::collections::BTreeMap<String, Option<Vec<u8>>>,
    ) {
        for entry in std::fs::read_dir(path).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            let relative = path
                .strip_prefix(root)
                .unwrap()
                .to_str()
                .unwrap()
                .to_owned();
            let kind = entry.file_type().unwrap();
            assert!(!kind.is_symlink());
            if kind.is_dir() {
                files.insert(relative, None);
                visit(root, &path, files);
            } else {
                assert!(kind.is_file());
                files.insert(relative, Some(std::fs::read(path).unwrap()));
            }
        }
    }
    let mut files = std::collections::BTreeMap::new();
    visit(root, root, &mut files);
    files
}

fn assert_read_only(error: Error) {
    assert!(matches!(
        error,
        Error::CodedConflict { ref code, ref message }
            if code == "READ_ONLY_REPLICA" && message.contains("read-only replica")
    ));
}

#[test]
fn replica_mode_rejects_an_empty_root_without_creating_files() {
    let root = tempfile::tempdir().unwrap();
    let mut config = DatabaseConfig::new(root.path());
    config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    assert!(matches!(
        Database::open(config),
        Err(Error::InvalidInput(_))
    ));
    assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
}

#[test]
fn replica_mode_reads_verifies_and_backs_up_but_never_advances_authority() {
    let source = tempfile::tempdir().unwrap();
    let backup_parent = tempfile::tempdir().unwrap();
    let backup = backup_parent.path().join("replica-backup");
    let primary = Database::open(DatabaseConfig::new(source.path())).unwrap();
    primary.ingest("tenant-a", "seed", tests::input()).unwrap();
    drop(primary);

    let mut config = DatabaseConfig::new(source.path());
    config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    let replica = Database::open(config).unwrap();
    let before = replica.metrics().unwrap();
    let before_wal = replica.wal.lock().unwrap().snapshot();

    assert_eq!(before.access_mode, DatabaseAccessMode::ReadOnlyReplica);
    assert!(!before.writable);
    assert!(replica.is_ready());
    assert!(!replica.is_writable());
    assert_eq!(
        replica
            .current_claims("tenant-a", 1, None, 10)
            .unwrap()
            .len(),
        1
    );
    assert_eq!(replica.verify().unwrap().commit_seq, 1);
    assert_eq!(replica.backup(&backup).unwrap().commit_seq, 1);

    assert_read_only(
        replica
            .ingest("tenant-a", "must-not-commit", tests::input())
            .unwrap_err(),
    );
    assert_read_only(replica.checkpoint().unwrap_err());
    assert_read_only(replica.run_index_maintenance("system").unwrap_err());

    let after = replica.metrics().unwrap();
    let after_wal = replica.wal.lock().unwrap().snapshot();
    assert_eq!(after.commit_seq, before.commit_seq);
    assert_eq!(after.claims, before.claims);
    assert_eq!(after_wal.head, before_wal.head);
    assert_eq!(after_wal.current_bytes, before_wal.current_bytes);
    assert_eq!(after_wal.current_segment_id, before_wal.current_segment_id);
}

#[test]
fn replica_open_rejects_torn_wal_tail_without_repairing_it() {
    let source = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let primary = Database::open(DatabaseConfig::new(source.path())).unwrap();
    primary.ingest("tenant-a", "seed", tests::input()).unwrap();
    let current = primary
        .wal
        .lock()
        .unwrap()
        .backup_files()
        .unwrap()
        .pop()
        .unwrap();
    drop(primary);

    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(&current)
        .unwrap();
    file.write_all(b"incomplete frame").unwrap();
    file.sync_all().unwrap();
    drop(file);
    let before = std::fs::read(&current).unwrap();

    let mut config = DatabaseConfig::new(source.path());
    config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    assert!(Database::open(config).is_err());
    assert_eq!(std::fs::read(&current).unwrap(), before);

    drop(Database::open(DatabaseConfig::new(source.path())).unwrap());
    assert!(std::fs::metadata(&current).unwrap().len() < before.len() as u64);
}

#[test]
fn replica_open_does_not_reclaim_an_unreferenced_wal_segment() {
    let source = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let primary = Database::open(DatabaseConfig::new(source.path())).unwrap();
    primary.ingest("tenant-a", "seed", tests::input()).unwrap();
    drop(primary);

    let orphan = source.path().join("wal/WAL-999999.log");
    std::fs::write(&orphan, b"unreferenced segment").unwrap();
    let mut config = DatabaseConfig::new(source.path());
    config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    let replica = Database::open(config).unwrap();
    assert_eq!(replica.verify().unwrap().commit_seq, 1);
    drop(replica);
    assert_eq!(std::fs::read(orphan).unwrap(), b"unreferenced segment");
}

#[test]
fn replica_open_does_not_create_projection_scratch() {
    let source = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let primary = Database::open(DatabaseConfig::new(source.path())).unwrap();
    primary.ingest("tenant-a", "seed", tests::input()).unwrap();
    drop(primary);

    let scratch = source.path().join("projection-scratch");
    std::fs::remove_dir(&scratch).unwrap();
    let mut config = DatabaseConfig::new(source.path());
    config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    let replica = Database::open(config).unwrap();
    assert_eq!(replica.verify().unwrap().commit_seq, 1);
    assert_eq!(
        replica.metrics().unwrap().projection_migration_memory.used,
        0
    );
    drop(replica);
    assert!(!scratch.exists());
}

#[test]
fn replica_replays_wal_tail_in_memory_without_changing_candidate_tree() {
    let source = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let primary = Database::open(DatabaseConfig::new(source.path())).unwrap();
    primary.ingest("tenant-a", "seed", tests::input()).unwrap();
    drop(primary);
    let before = namespace_bytes(source.path());

    let mut config = DatabaseConfig::new(source.path());
    config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    config.storage.freeze_rows = 1;
    let replica = Database::open(config).unwrap();
    assert_eq!(replica.verify().unwrap().commit_seq, 1);
    assert_eq!(
        replica
            .current_claims("tenant-a", 1, None, 10)
            .unwrap()
            .len(),
        1
    );
    drop(replica);
    assert_eq!(namespace_bytes(source.path()), before);
}

#[test]
fn verified_artifact_with_exhausted_delta_overlay_degrades_without_replica_writes() {
    let source = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let primary = Database::open(DatabaseConfig::new(source.path())).unwrap();
    primary
        .ingest("tenant-a", "overlay-base", tests::input())
        .unwrap();
    primary
        .build_index_generation(
            "system",
            "overlay-build",
            &IndexBuildRequest {
                index_id: "claim-fulltext".into(),
                provider: "builtin.bm25".into(),
                config: serde_json::json!({"max_overlay_documents": 1}),
            },
        )
        .unwrap();
    primary
        .activate_index_generation(
            "system",
            "claim-fulltext",
            "overlay-activate",
            &IndexActivationRequest {
                generation: 2,
                expected_active_generation: None,
            },
        )
        .unwrap();
    for number in 0..2 {
        let mut input = tests::input();
        input.subject = format!("entity:overlay-{number}");
        input.text = format!("overlay delta {number}");
        primary
            .ingest("tenant-a", &format!("overlay-delta-{number}"), input)
            .unwrap();
    }
    drop(primary);
    let before = namespace_bytes(source.path());

    let mut config = DatabaseConfig::new(source.path());
    config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    let parent_memory = cognivium_common::SharedMemoryBudget::new(
        config.resources.retained_memory_hard_bytes
            + cognivium_resource_governor::OPERATION_OBSERVER_MEMORY_BYTES,
    );
    let (replica, observer) = Database::open_read_only_observed(
        config,
        DatabaseRuntime::default(),
        &parent_memory,
        cognivium_resource_governor::DeviceIoOperationLimits {
            maximum_admitted_data_bytes: 1024 * 1024 * 1024,
            maximum_metadata_operations: 1_000_000,
        },
        Deadline::after(Duration::from_secs(30)),
    )
    .unwrap();
    let health = replica
        .index_health("system")
        .unwrap()
        .into_iter()
        .find(|record| record.index_id == "claim-fulltext")
        .unwrap();
    assert_eq!(health.status, IndexHealthStatus::RebuildPending);
    assert_eq!(health.reason_code.as_deref(), Some("INDEX_DELTA_LIMIT"));
    assert_eq!(
        replica.metrics().unwrap().index_artifact_quarantines_total,
        0
    );
    assert_eq!(
        replica
            .current_claims("tenant-a", 1, None, 20)
            .unwrap()
            .len(),
        3
    );
    drop(replica);
    let receipt = observer.seal().unwrap();
    assert!(receipt.completed_read_bytes > 0);
    assert_eq!(receipt.completed_write_bytes, 0);
    assert_eq!(receipt.completed_unclassified_bytes, 0);
    drop(observer);
    assert_eq!(namespace_bytes(source.path()), before);
}

#[test]
fn empty_replica_does_not_recreate_absent_storage_base() {
    let source = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    drop(Database::open(DatabaseConfig::new(source.path())).unwrap());
    let base = source.path().join("base");
    std::fs::remove_dir(base.join("quarantine")).unwrap();
    std::fs::remove_dir(&base).unwrap();
    let before = namespace_bytes(source.path());

    let mut config = DatabaseConfig::new(source.path());
    config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    let replica = Database::open(config).unwrap();
    assert_eq!(replica.verify().unwrap().commit_seq, 0);
    assert_eq!(replica.metrics().unwrap().commit_seq, 0);
    drop(replica);
    assert_eq!(namespace_bytes(source.path()), before);
}
