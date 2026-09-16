use super::*;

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
