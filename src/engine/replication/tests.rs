use std::time::Duration;

use super::*;

fn persistent_directory() -> tempfile::TempDir {
    tempfile::tempdir_in(std::env::current_dir().expect("current directory"))
        .expect("persistent test directory")
}

fn enable_request(backup_directory: PathBuf) -> ReplicationSourceEnableRequest {
    ReplicationSourceEnableRequest {
        backup_directory,
        lineage_id: LineageId::parse("lineage-a").unwrap(),
        source_id: SourceId::parse("source-a").unwrap(),
        term: 1,
    }
}

fn export_through(last_commit_seq: Option<u64>) -> ReplicationExportRequest {
    ReplicationExportRequest {
        last_commit_seq,
        target_page_bytes: 16 * 1024,
        maximum_pages: 32,
        maximum_payload_bytes: 1024 * 1024,
    }
}

fn deadline() -> Deadline {
    Deadline::after(Duration::from_secs(30))
}

#[test]
fn source_exports_contiguous_packages_and_resumes_after_restart() {
    let root = persistent_directory();
    let backup_parent = persistent_directory();
    let backup = backup_parent.path().join("seed-backup");
    let database = Database::open(DatabaseConfig::new(root.path())).unwrap();
    database
        .ingest("tenant-a", "seed", super::super::tests::input())
        .unwrap();
    database.backup(&backup).unwrap();

    let initial = database
        .enable_replication_source(enable_request(backup.clone()))
        .unwrap();
    assert_eq!(initial.seed_base_commit_seq, 1);
    assert_eq!(initial.exported_head, 1);
    database
        .ingest("tenant-a", "next-2", super::super::tests::input())
        .unwrap();
    database
        .ingest("tenant-a", "next-3", super::super::tests::input())
        .unwrap();

    let first = database
        .export_replication_package(export_through(Some(2)), deadline())
        .unwrap()
        .unwrap();
    assert_eq!((first.first_commit_seq, first.last_commit_seq), (2, 2));
    let second = database
        .export_replication_package(export_through(None), deadline())
        .unwrap()
        .unwrap();
    assert_eq!((second.first_commit_seq, second.last_commit_seq), (3, 3));
    assert_eq!(second.previous_package_digest, first.package_digest);
    assert!(
        database
            .export_replication_package(export_through(None), deadline())
            .unwrap()
            .is_none()
    );
    assert_eq!(
        database.replication_source_status().unwrap().exported_head,
        3
    );

    drop(database);
    let reopened = Database::open(DatabaseConfig::new(root.path())).unwrap();
    let reopened_status = reopened.replication_source_status().unwrap();
    assert_eq!(reopened_status.exported_head, 3);
    assert_eq!(reopened_status.last_package_digest, second.package_digest);
    reopened
        .ingest("tenant-a", "next-4", super::super::tests::input())
        .unwrap();
    let third = reopened
        .export_replication_package(export_through(None), deadline())
        .unwrap()
        .unwrap();
    assert_eq!((third.first_commit_seq, third.last_commit_seq), (4, 4));
    assert_eq!(third.previous_package_digest, second.package_digest);

    // Repeating enable with the identical seed is safe after the source has
    // advanced; it must not reset durable progress to the backup head.
    let repeated = reopened
        .enable_replication_source(enable_request(backup))
        .unwrap();
    assert_eq!(repeated.exported_head, 4);
    assert_eq!(repeated.last_package_digest, third.package_digest);

    let restore_parent = persistent_directory();
    let restore = restore_parent.path().join("source-backup");
    reopened.backup(&restore).unwrap();
    assert!(
        restore
            .join(REPLICATION_DIRECTORY)
            .join(SOURCE_FILE)
            .is_file()
    );
    let anchor = restore
        .join(REPLICATION_DIRECTORY)
        .join("packages")
        .join(format!("p-{}", third.package_digest.value));
    assert!(anchor.join("MANIFEST.json").is_file());
    assert!(anchor.join("PAYLOAD.bin").is_file());
    drop(reopened);

    let restored = Database::open(DatabaseConfig::new(&restore)).unwrap();
    assert_eq!(restored.replication_source_status().unwrap(), repeated);
    restored
        .ingest("tenant-a", "next-5", super::super::tests::input())
        .unwrap();
    let after_restore = restored
        .export_replication_package(export_through(None), deadline())
        .unwrap()
        .unwrap();
    assert_eq!(
        (
            after_restore.first_commit_seq,
            after_restore.last_commit_seq
        ),
        (5, 5)
    );
    assert_eq!(after_restore.previous_package_digest, third.package_digest);
}

#[test]
fn source_enable_requires_a_backup_at_the_current_head() {
    let root = persistent_directory();
    let backup_parent = persistent_directory();
    let backup = backup_parent.path().join("stale-backup");
    let database = Database::open(DatabaseConfig::new(root.path())).unwrap();
    database
        .ingest("tenant-a", "seed", super::super::tests::input())
        .unwrap();
    database.backup(&backup).unwrap();
    database
        .ingest("tenant-a", "after-backup", super::super::tests::input())
        .unwrap();

    let error = database
        .enable_replication_source(enable_request(backup))
        .unwrap_err();
    assert!(matches!(
        error,
        Error::CodedConflict { ref code, .. } if code == "REPLICATION_SEED_HEAD"
    ));
    assert!(!root.path().join(REPLICATION_DIRECTORY).exists());
}

#[test]
fn read_only_replica_cannot_enable_or_export_source_packages() {
    let root = persistent_directory();
    let backup_parent = persistent_directory();
    let backup = backup_parent.path().join("seed-backup");
    let database = Database::open(DatabaseConfig::new(root.path())).unwrap();
    database
        .ingest("tenant-a", "seed", super::super::tests::input())
        .unwrap();
    database.backup(&backup).unwrap();
    database
        .enable_replication_source(enable_request(backup.clone()))
        .unwrap();
    drop(database);

    let mut config = DatabaseConfig::new(root.path());
    config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    let replica = Database::open(config).unwrap();
    for error in [
        replica
            .enable_replication_source(enable_request(backup))
            .unwrap_err(),
        replica
            .export_replication_package(export_through(None), deadline())
            .unwrap_err(),
    ] {
        assert!(matches!(
            error,
            Error::CodedConflict { ref code, .. } if code == "READ_ONLY_REPLICA"
        ));
    }
}
