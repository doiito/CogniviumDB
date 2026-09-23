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
        encoding: ReplicationExportEncoding::raw(),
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
    assert_eq!(initial.seed_digest, initial.last_package_digest);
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
    assert_eq!(reopened_status.seed_digest, first.seed_digest);
    assert_eq!(reopened_status.last_package_digest, second.package_digest);
    let mut compressible = super::super::tests::input();
    compressible.text = "source-backup-compressed-anchor-".repeat(1024);
    reopened.ingest("tenant-a", "next-4", compressible).unwrap();
    let mut compressed_request = export_through(None);
    compressed_request.encoding = ReplicationExportEncoding::adaptive_zstd_level1();
    let third = reopened
        .export_replication_package(compressed_request, deadline())
        .unwrap()
        .unwrap();
    assert_eq!((third.first_commit_seq, third.last_commit_seq), (4, 4));
    assert_eq!(third.previous_package_digest, second.package_digest);
    assert!(third.pages.iter().any(|page| {
        page.codec == cognivium_replication_api::ReplicationCodec::AdaptiveZstdLevel1
    }));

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
fn governed_transfer_returns_exact_manifest_and_page_until_last_owner_drops() {
    let root = persistent_directory();
    let backup_parent = persistent_directory();
    let backup = backup_parent.path().join("transfer-seed");
    let database = Database::open(DatabaseConfig::new(root.path())).unwrap();
    database
        .ingest("tenant-a", "seed", super::super::tests::input())
        .unwrap();
    database.backup(&backup).unwrap();
    let initial = database
        .enable_replication_source(enable_request(backup))
        .unwrap();
    database
        .ingest("tenant-a", "next", super::super::tests::input())
        .unwrap();
    let batch = database
        .export_replication_package(export_through(None), deadline())
        .unwrap()
        .unwrap();

    let manifest = database
        .replication_next_package_transfer(initial.exported_head)
        .unwrap()
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<ReplicationBatch>(&manifest.bytes).unwrap(),
        batch
    );
    assert_eq!(manifest.package_digest, batch.package_digest);
    let manifest_clone = manifest.bytes.clone();
    assert!(database.replication_transfer_memory_usage().used > 0);
    assert_eq!(database.replication_transfer_active_requests(), 1);
    drop(manifest);
    assert!(database.replication_transfer_memory_usage().used > 0);
    drop(manifest_clone);
    assert_eq!(database.replication_transfer_memory_usage().used, 0);
    assert_eq!(database.replication_transfer_active_requests(), 0);

    let page = database
        .replication_page_transfer(batch.package_digest.clone(), 0)
        .unwrap();
    let descriptor = &batch.pages[0];
    let payload = std::fs::read(
        root.path()
            .join(REPLICATION_DIRECTORY)
            .join("packages")
            .join(format!("p-{}", batch.package_digest.value))
            .join("PAYLOAD.bin"),
    )
    .unwrap();
    let start = descriptor.encoded_offset as usize;
    let end = start + descriptor.encoded_bytes as usize;
    assert_eq!(page.bytes.as_ref(), &payload[start..end]);
    let page_clone = page.bytes.clone();
    drop(page);
    assert!(database.replication_transfer_memory_usage().used > 0);
    drop(page_clone);
    assert_eq!(database.replication_transfer_memory_usage().used, 0);
    assert_eq!(database.replication_transfer_active_requests(), 0);
}

#[test]
fn transfer_concurrency_is_held_by_body_owner_and_retries_after_drop() {
    let root = persistent_directory();
    let backup_parent = persistent_directory();
    let backup = backup_parent.path().join("transfer-concurrency-seed");
    let mut config = DatabaseConfig::new(root.path());
    config.replication_transfer_max_concurrent_requests = 1;
    let database = Database::open(config).unwrap();
    database
        .ingest("tenant-a", "seed", super::super::tests::input())
        .unwrap();
    database.backup(&backup).unwrap();
    let initial = database
        .enable_replication_source(enable_request(backup))
        .unwrap();
    database
        .ingest("tenant-a", "next", super::super::tests::input())
        .unwrap();
    database
        .export_replication_package(export_through(None), deadline())
        .unwrap()
        .unwrap();
    let held = database
        .replication_next_package_transfer(initial.exported_head)
        .unwrap()
        .unwrap();
    assert!(matches!(
        database.replication_next_package_transfer(initial.exported_head),
        Err(Error::Backpressure { ref code, .. })
            if code == "REPLICATION_TRANSFER_CONCURRENCY"
    ));
    drop(held);
    assert!(
        database
            .replication_next_package_transfer(initial.exported_head)
            .unwrap()
            .is_some()
    );
}

#[test]
fn repair_extent_stream_reserves_memory_and_shared_transfer_concurrency() {
    let root = persistent_directory();
    let mut config = DatabaseConfig::new(root.path());
    config.replication_transfer_max_concurrent_requests = 1;
    let database = Database::open(config).unwrap();
    let held = database.admit_repair_extent_transfer().unwrap();
    assert!(database.replication_transfer_memory_usage().used >= 4 * 64 * 1024);
    assert_eq!(database.replication_transfer_active_requests(), 1);
    assert!(matches!(
        database.admit_repair_extent_transfer(),
        Err(Error::Backpressure { ref code, .. })
            if code == "REPLICATION_TRANSFER_CONCURRENCY"
    ));
    drop(held);
    assert_eq!(database.replication_transfer_memory_usage().used, 0);
    assert_eq!(database.replication_transfer_active_requests(), 0);
}

#[test]
fn repair_manifest_body_holds_shared_transfer_memory_and_concurrency() {
    let source_root = persistent_directory();
    let backup_parent = persistent_directory();
    let backup = backup_parent.path().join("repair-manifest-transfer-seed");
    let source = Database::open(DatabaseConfig::new(source_root.path())).unwrap();
    source
        .ingest("tenant-a", "seed", super::super::tests::input())
        .unwrap();
    source.backup(&backup).unwrap();
    drop(source);

    let replica_parent = persistent_directory();
    let replica_root = replica_parent
        .path()
        .join("repair-manifest-transfer-replica");
    let mut config = DatabaseConfig::new(&replica_root);
    config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    config.replication_transfer_max_concurrent_requests = 1;
    Database::initialize_managed_replica(
        config.clone(),
        ManagedReplicaSeedRequest {
            backup_directory: backup,
            lineage_id: LineageId::parse("repair-manifest-transfer-lineage").unwrap(),
            source_id: SourceId::parse("repair-manifest-transfer-source").unwrap(),
            term: 1,
        },
    )
    .unwrap();
    let database = Database::open_managed_replica(config).unwrap();
    let transfer = database.current_repair_manifest_transfer().unwrap();
    let manifest: cognivium_replication_local::ReplicaGenerationManifest =
        serde_json::from_slice(&transfer.bytes).unwrap();
    assert_eq!(manifest.generation_digest, transfer.generation_digest);
    assert_eq!(Digest::blake3(&transfer.bytes), transfer.body_digest);
    assert!(database.replication_transfer_memory_usage().used > 0);
    assert_eq!(database.replication_transfer_active_requests(), 1);
    assert!(matches!(
        database.admit_repair_extent_transfer(),
        Err(Error::Backpressure { ref code, .. })
            if code == "REPLICATION_TRANSFER_CONCURRENCY"
    ));
    drop(transfer);
    assert_eq!(database.replication_transfer_memory_usage().used, 0);
    assert_eq!(database.replication_transfer_active_requests(), 0);
}

#[test]
fn transfer_memory_one_byte_short_is_rejected_before_directory_mutation() {
    let parent = persistent_directory();
    let root = parent.path().join("transfer-memory-rejected");
    let mut config = DatabaseConfig::new(&root);
    let required = minimum_transfer_memory_bytes(config.replication).unwrap();
    config.replication_transfer_memory_hard_bytes = required - 1;
    assert!(matches!(
        Database::open(config),
        Err(Error::InvalidInput(_))
    ));
    assert!(!root.exists());
}

#[test]
fn required_replica_acknowledgements_bound_reclamation_across_restart_and_restore() {
    let root = persistent_directory();
    let backup_parent = persistent_directory();
    let seed_backup = backup_parent.path().join("retention-seed");
    let database = Database::open(DatabaseConfig::new(root.path())).unwrap();
    database
        .ingest("tenant-a", "seed", super::super::tests::input())
        .unwrap();
    database.backup(&seed_backup).unwrap();
    database
        .enable_replication_source(enable_request(seed_backup))
        .unwrap();
    database
        .ingest("tenant-a", "commit-2", super::super::tests::input())
        .unwrap();
    database
        .ingest("tenant-a", "commit-3", super::super::tests::input())
        .unwrap();
    let first = database
        .export_replication_package(export_through(Some(2)), deadline())
        .unwrap()
        .unwrap();
    let second = database
        .export_replication_package(export_through(Some(3)), deadline())
        .unwrap()
        .unwrap();
    let replica_a = ReplicaId::parse("replica-a").unwrap();
    let replica_b = ReplicaId::parse("replica-b").unwrap();
    database
        .register_replication_replica(replica_a.clone())
        .unwrap();
    let registered = database
        .register_replication_replica(replica_b.clone())
        .unwrap();
    assert_eq!(registered.required_replicas, 2);
    database
        .acknowledge_replication_replica(package_ack(&second, replica_a, 3))
        .unwrap();
    assert!(matches!(
        database.reclaim_replication_packages(),
        Err(Error::CodedConflict { ref code, .. }) if code == "REPLICATION_ACK_INCOMPLETE"
    ));
    let ready = database
        .acknowledge_replication_replica(package_ack(&first, replica_b, 2))
        .unwrap();
    assert_eq!(ready.reclamation_floor, Some(2));
    let reclaimed = database.reclaim_replication_packages().unwrap();
    assert_eq!(reclaimed.floor, 2);
    assert_eq!(reclaimed.packages, 1);
    let packages = root.path().join(REPLICATION_DIRECTORY).join("packages");
    assert!(
        !packages
            .join(format!("p-{}", first.package_digest.value))
            .exists()
    );
    assert!(
        packages
            .join(format!("p-{}", second.package_digest.value))
            .exists()
    );

    drop(database);
    let reopened = Database::open(DatabaseConfig::new(root.path())).unwrap();
    let status = reopened.replication_retention_status().unwrap();
    assert_eq!(status.required_replicas, 2);
    assert_eq!(status.acknowledged_replicas, 2);
    assert_eq!(status.reclamation_floor, Some(2));
    let restore_parent = persistent_directory();
    let restore = restore_parent.path().join("retained-source-backup");
    reopened.backup(&restore).unwrap();
    assert!(
        restore
            .join(REPLICATION_DIRECTORY)
            .join("RETENTION.json")
            .is_file()
    );
    assert!(
        restore
            .join(REPLICATION_DIRECTORY)
            .join("packages")
            .join(format!("p-{}", second.package_digest.value))
            .is_dir()
    );
    drop(reopened);
    let restored = Database::open(DatabaseConfig::new(&restore)).unwrap();
    assert_eq!(
        restored
            .replication_retention_status()
            .unwrap()
            .reclamation_floor,
        Some(2)
    );
    restored
        .ingest("tenant-a", "commit-4", super::super::tests::input())
        .unwrap();
    let third = restored
        .export_replication_package(export_through(None), deadline())
        .unwrap()
        .unwrap();
    assert_eq!(third.previous_package_digest, second.package_digest);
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

fn package_ack(
    batch: &ReplicationBatch,
    replica_id: ReplicaId,
    receiver_revision: u64,
) -> ReplicationAcknowledgement {
    ReplicationAcknowledgement {
        replica_id,
        lineage_id: batch.lineage_id.clone(),
        source_id: batch.source_id.clone(),
        term: batch.term,
        seed_digest: batch.seed_digest.clone(),
        installed_head: batch.last_commit_seq,
        last_package_digest: batch.package_digest.clone(),
        receiver_revision,
    }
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

#[test]
fn managed_replica_seed_is_verified_immutable_reopenable_and_idempotent() {
    let source_root = persistent_directory();
    let backup_parent = persistent_directory();
    let backup = backup_parent.path().join("managed-seed-backup");
    let source = Database::open(DatabaseConfig::new(source_root.path())).unwrap();
    source
        .ingest("tenant-a", "seed", super::super::tests::input())
        .unwrap();
    source.backup(&backup).unwrap();
    drop(source);

    let replica_parent = persistent_directory();
    let replica_root = replica_parent.path().join("managed-replica");
    let mut config = DatabaseConfig::new(&replica_root);
    config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    let request = ManagedReplicaSeedRequest {
        backup_directory: backup.clone(),
        lineage_id: LineageId::parse("managed-lineage").unwrap(),
        source_id: SourceId::parse("managed-source").unwrap(),
        term: 1,
    };
    let receipt = Database::initialize_managed_replica(config.clone(), request.clone()).unwrap();
    assert_eq!(receipt.installed_head, 1);

    let governor =
        DeviceIoGovernor::new(cognivium_resource_governor::IoGovernorConfig::default()).unwrap();
    let store = cognivium_replication_local::LocalGenerationStore::open(
        &replica_root,
        governor,
        config.replication,
    )
    .unwrap();
    let installed = store.current().unwrap().unwrap();
    assert_eq!(
        installed.manifest.generation_digest,
        receipt.generation_digest
    );
    assert_eq!(
        installed.manifest.receiver_state_digest,
        receipt.receiver_state_digest
    );
    assert_eq!(
        installed.manifest.generation_name().unwrap(),
        receipt.generation_name
    );
    let database_path = installed.path.join("database");
    let lock_before = std::fs::read(database_path.join("LOCK")).unwrap();
    drop(store);

    let replica = Database::open_managed_replica(config.clone()).unwrap();
    assert!(matches!(
        Database::open_managed_replica(config.clone()),
        Err(Error::AlreadyOpen(_))
    ));
    assert_eq!(replica.verify().unwrap().commit_seq, 1);
    assert_eq!(
        replica
            .current_claims("tenant-a", 1, None, 10)
            .unwrap()
            .len(),
        1
    );
    drop(replica);
    assert_eq!(
        std::fs::read(database_path.join("LOCK")).unwrap(),
        lock_before
    );

    let governor =
        DeviceIoGovernor::new(cognivium_resource_governor::IoGovernorConfig::default()).unwrap();
    let verified_after_service = cognivium_replication_local::LocalGenerationStore::open(
        &replica_root,
        governor,
        config.replication,
    )
    .unwrap();
    assert_eq!(
        verified_after_service
            .current()
            .unwrap()
            .unwrap()
            .manifest
            .generation_digest,
        receipt.generation_digest
    );
    drop(verified_after_service);

    assert_eq!(
        Database::initialize_managed_replica(config.clone(), request).unwrap(),
        receipt
    );
    let conflict = Database::initialize_managed_replica(
        config,
        ManagedReplicaSeedRequest {
            backup_directory: backup,
            lineage_id: LineageId::parse("another-lineage").unwrap(),
            source_id: SourceId::parse("managed-source").unwrap(),
            term: 1,
        },
    )
    .unwrap_err();
    assert!(matches!(
        conflict,
        Error::CodedConflict { ref code, .. } if code == "REPLICA_SEED_CONFLICT"
    ));
}

#[test]
fn managed_replica_seed_rejects_mode_and_corruption_before_root_mutation() {
    let source_root = persistent_directory();
    let backup_parent = persistent_directory();
    let backup = backup_parent.path().join("managed-invalid-backup");
    let source = Database::open(DatabaseConfig::new(source_root.path())).unwrap();
    source
        .ingest("tenant-a", "seed", super::super::tests::input())
        .unwrap();
    source.backup(&backup).unwrap();
    drop(source);

    let replica_parent = persistent_directory();
    let replica_root = replica_parent.path().join("managed-invalid-replica");
    let request = ManagedReplicaSeedRequest {
        backup_directory: backup.clone(),
        lineage_id: LineageId::parse("managed-invalid-lineage").unwrap(),
        source_id: SourceId::parse("managed-invalid-source").unwrap(),
        term: 1,
    };
    assert!(matches!(
        Database::initialize_managed_replica(DatabaseConfig::new(&replica_root), request.clone()),
        Err(Error::InvalidInput(_))
    ));
    assert!(!replica_root.exists());

    std::fs::write(backup.join("FORMAT"), b"corrupt-format").unwrap();
    let mut config = DatabaseConfig::new(&replica_root);
    config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    assert!(matches!(
        Database::initialize_managed_replica(config, request),
        Err(Error::Corruption { .. })
    ));
    assert!(!replica_root.exists());
}

#[test]
fn managed_replica_online_refresh_pins_old_queries_while_installer_advances_current() {
    let source_root = persistent_directory();
    let backup_parent = persistent_directory();
    let backup = backup_parent.path().join("online-seed");
    let source = Database::open(DatabaseConfig::new(source_root.path())).unwrap();
    source
        .ingest("tenant-online", "seed", super::super::tests::input())
        .unwrap();
    source.backup(&backup).unwrap();
    source
        .enable_replication_source(ReplicationSourceEnableRequest {
            backup_directory: backup.clone(),
            lineage_id: LineageId::parse("online-lineage").unwrap(),
            source_id: SourceId::parse("online-source").unwrap(),
            term: 1,
        })
        .unwrap();
    source
        .ingest("tenant-online", "next", super::super::tests::input())
        .unwrap();
    source
        .export_replication_package(export_through(None), deadline())
        .unwrap()
        .unwrap();

    let replica_parent = persistent_directory();
    let replica_root = replica_parent.path().join("online-replica");
    let mut config = DatabaseConfig::new(&replica_root);
    config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    Database::initialize_managed_replica(
        config.clone(),
        ManagedReplicaSeedRequest {
            backup_directory: backup,
            lineage_id: LineageId::parse("online-lineage").unwrap(),
            source_id: SourceId::parse("online-source").unwrap(),
            term: 1,
        },
    )
    .unwrap();

    let service = ManagedReplicaService::open(config.clone()).unwrap();
    let scrub_status = service.scrub_status().unwrap();
    assert!(!scrub_status.enabled);
    assert!(scrub_status.healthy);
    assert!(matches!(
        service.run_scrub_batch(),
        Err(Error::CodedConflict { ref code, .. }) if code == "REPLICA_SCRUB_DISABLED"
    ));
    let old_lease = service.acquire().unwrap();
    assert_eq!(old_lease.installed_head(), 1);
    let old_manifest: cognivium_replication_local::ReplicaGenerationManifest =
        serde_json::from_slice(&old_lease.current_repair_manifest_transfer().unwrap().bytes)
            .unwrap();
    assert_eq!(old_manifest.receiver.installed_head, 1);
    assert_eq!(
        old_manifest.generation_digest,
        *old_lease.generation_digest()
    );
    assert!(matches!(
        ManagedReplicaService::open(config.clone()),
        Err(Error::AlreadyOpen(_))
    ));
    source
        .ingest("tenant-online", "third", super::super::tests::input())
        .unwrap();
    source
        .export_replication_package(export_through(None), deadline())
        .unwrap()
        .unwrap();

    let package_io =
        DeviceIoGovernor::new(cognivium_resource_governor::IoGovernorConfig::default()).unwrap();
    let packages = cognivium_replication_local::LocalPackageStore::open(
        source_root.path().join(REPLICATION_DIRECTORY),
        package_io,
        config.replication,
    )
    .unwrap();
    let installed = Database::install_managed_replica(
        config.clone(),
        ManagedReplicaInstallRequest {
            source: &packages,
            target_head: 2,
            deadline: deadline(),
        },
    )
    .unwrap();
    assert_eq!(installed.installed_head, 2);
    let installed = Database::install_managed_replica(
        config.clone(),
        ManagedReplicaInstallRequest {
            source: &packages,
            target_head: 3,
            deadline: deadline(),
        },
    )
    .unwrap();
    assert_eq!(installed.installed_head, 3);
    assert_eq!(service.acquire().unwrap().installed_head(), 1);
    let still_old: cognivium_replication_local::ReplicaGenerationManifest =
        serde_json::from_slice(&old_lease.current_repair_manifest_transfer().unwrap().bytes)
            .unwrap();
    assert_eq!(still_old, old_manifest);

    let refresh = service.refresh().unwrap();
    assert!(refresh.switched);
    assert_eq!((refresh.previous_head, refresh.active_head), (1, 3));
    let new_lease = service.acquire().unwrap();
    assert_eq!(new_lease.installed_head(), 3);
    let new_manifest: cognivium_replication_local::ReplicaGenerationManifest =
        serde_json::from_slice(&new_lease.current_repair_manifest_transfer().unwrap().bytes)
            .unwrap();
    assert_eq!(new_manifest.receiver.installed_head, 3);
    assert_eq!(
        new_manifest.generation_digest,
        *new_lease.generation_digest()
    );
    assert_ne!(
        new_manifest.generation_digest,
        old_manifest.generation_digest
    );
    assert_eq!(old_lease.verify().unwrap().commit_seq, 1);
    assert_eq!(new_lease.verify().unwrap().commit_seq, 3);
    assert_eq!(
        old_lease
            .current_claims("tenant-online", 1, None, 10)
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        new_lease
            .current_claims("tenant-online", 3, None, 10)
            .unwrap()
            .len(),
        3
    );
    assert!(!service.refresh().unwrap().switched);
    let reclaimed = service.reclaim_retired(8).unwrap();
    assert_eq!(reclaimed.retired_candidates, 2);
    assert_eq!(reclaimed.reclaimed_generations, 1);
    assert_eq!(reclaimed.lease_skips, 1);

    drop(new_lease);
    drop(service);
    assert!(matches!(
        ManagedReplicaService::open(config.clone()),
        Err(Error::AlreadyOpen(_))
    ));
    drop(old_lease);
    let reopened = ManagedReplicaService::open(config).unwrap();
    assert_eq!(reopened.acquire().unwrap().installed_head(), 3);
    let reclaimed = reopened.reclaim_retired(8).unwrap();
    assert_eq!(reclaimed.reclaimed_generations, 1);
    assert_eq!(reclaimed.lease_skips, 0);
}

#[test]
fn managed_replica_installs_packages_as_one_verified_generation_and_is_idempotent() {
    let source_root = persistent_directory();
    let backup_parent = persistent_directory();
    let backup = backup_parent.path().join("managed-install-seed");
    let source = Database::open(DatabaseConfig::new(source_root.path())).unwrap();
    source
        .ingest("tenant-install", "seed", super::super::tests::input())
        .unwrap();
    source.backup(&backup).unwrap();
    let source_request = ReplicationSourceEnableRequest {
        backup_directory: backup.clone(),
        lineage_id: LineageId::parse("managed-install-lineage").unwrap(),
        source_id: SourceId::parse("managed-install-source").unwrap(),
        term: 1,
    };
    source.enable_replication_source(source_request).unwrap();
    let mut compressible = super::super::tests::input();
    compressible.text = "replication-compressible-payload-".repeat(1024);
    source
        .ingest("tenant-install", "next-2", compressible.clone())
        .unwrap();
    let mut lz4 = export_through(Some(2));
    lz4.encoding = ReplicationExportEncoding::adaptive_lz4_fast();
    let lz4_package = source
        .export_replication_package(lz4, deadline())
        .unwrap()
        .unwrap();
    assert!(lz4_package.pages.iter().any(|page| {
        page.codec == cognivium_replication_api::ReplicationCodec::AdaptiveLz4Fast
    }));
    source
        .ingest("tenant-install", "next-3", compressible)
        .unwrap();
    let mut zstd = export_through(None);
    zstd.encoding = ReplicationExportEncoding::adaptive_zstd_level1();
    let zstd_package = source
        .export_replication_package(zstd, deadline())
        .unwrap()
        .unwrap();
    assert!(zstd_package.pages.iter().any(|page| {
        page.codec == cognivium_replication_api::ReplicationCodec::AdaptiveZstdLevel1
    }));
    source
        .ingest("tenant-install", "next-4", super::super::tests::input())
        .unwrap();
    source
        .export_replication_package(export_through(None), deadline())
        .unwrap()
        .unwrap();

    let replica_parent = persistent_directory();
    let replica_root = replica_parent.path().join("managed-install-replica");
    let mut replica_config = DatabaseConfig::new(&replica_root);
    replica_config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    let seed = Database::initialize_managed_replica(
        replica_config.clone(),
        ManagedReplicaSeedRequest {
            backup_directory: backup,
            lineage_id: LineageId::parse("managed-install-lineage").unwrap(),
            source_id: SourceId::parse("managed-install-source").unwrap(),
            term: 1,
        },
    )
    .unwrap();
    let package_io =
        DeviceIoGovernor::new(cognivium_resource_governor::IoGovernorConfig::default()).unwrap();
    let packages = cognivium_replication_local::LocalPackageStore::open(
        source_root.path().join(REPLICATION_DIRECTORY),
        package_io,
        replica_config.replication,
    )
    .unwrap();

    let mut insufficient = replica_config.clone();
    insufficient
        .replication_install
        .generation_growth_reserve_bytes = 1;
    assert!(matches!(
        Database::install_managed_replica(
            insufficient,
            ManagedReplicaInstallRequest {
                source: &packages,
                target_head: 3,
                deadline: deadline(),
            },
        ),
        Err(Error::Backpressure { ref code, .. }) if code == "REPLICA_GENERATION_GROWTH"
    ));
    assert_eq!(
        std::fs::read_dir(replica_root.join("staging"))
            .unwrap()
            .count(),
        0
    );

    #[cfg(feature = "fault-injection")]
    for point in [
        cognivium_wal::FaultPoint::HeaderPartial,
        cognivium_wal::FaultPoint::FrameWritten,
        cognivium_wal::FaultPoint::BeforeDataSync,
        cognivium_wal::FaultPoint::Installed,
    ] {
        let controller = cognivium_wal::FaultController::default();
        controller
            .arm(point, 1, cognivium_wal::FaultAction::Error)
            .unwrap();
        let mut faulted = replica_config.clone();
        faulted.wal_faults = Some(controller.clone());
        assert!(
            Database::install_managed_replica(
                faulted,
                ManagedReplicaInstallRequest {
                    source: &packages,
                    target_head: 3,
                    deadline: deadline(),
                },
            )
            .is_err(),
            "fault point {point:?} must abort the private generation"
        );
        assert!(controller.was_triggered(), "fault point {point:?}");
        assert_eq!(
            std::fs::read_dir(replica_root.join("staging"))
                .unwrap()
                .count(),
            0
        );
        let unchanged = Database::open_managed_replica(replica_config.clone()).unwrap();
        assert_eq!(unchanged.verify().unwrap().commit_seq, 1);
        drop(unchanged);
    }

    #[cfg(feature = "fault-injection")]
    {
        let controller = cognivium_wal::FaultController::default();
        controller
            .arm(
                cognivium_wal::FaultPoint::PayloadPartial,
                1,
                cognivium_wal::FaultAction::Panic,
            )
            .unwrap();
        let mut faulted = replica_config.clone();
        faulted.wal_faults = Some(controller.clone());
        let unwind = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            Database::install_managed_replica(
                faulted,
                ManagedReplicaInstallRequest {
                    source: &packages,
                    target_head: 3,
                    deadline: deadline(),
                },
            )
        }));
        assert!(unwind.is_err());
        assert!(controller.was_triggered());
        assert_eq!(
            std::fs::read_dir(replica_root.join("staging"))
                .unwrap()
                .count(),
            0
        );
        let unchanged = Database::open_managed_replica(replica_config.clone()).unwrap();
        assert_eq!(unchanged.verify().unwrap().commit_seq, 1);
        drop(unchanged);
    }

    let installed = Database::install_managed_replica(
        replica_config.clone(),
        ManagedReplicaInstallRequest {
            source: &packages,
            target_head: 3,
            deadline: deadline(),
        },
    )
    .unwrap();
    assert_eq!(installed.previous_head, 1);
    assert_eq!(installed.installed_head, 3);
    assert_eq!(installed.packages, 2);
    assert_eq!(installed.records, 2);
    assert!(installed.cloned_files > 0);
    assert!(installed.cloned_bytes > 0);
    assert_ne!(installed.generation_digest, seed.generation_digest);

    let replica = Database::open_managed_replica(replica_config.clone()).unwrap();
    assert_eq!(replica.verify().unwrap().commit_seq, 3);
    assert_eq!(
        replica
            .current_claims("tenant-install", 3, None, 10)
            .unwrap()
            .len(),
        3
    );
    let online_idempotent = Database::install_managed_replica(
        replica_config.clone(),
        ManagedReplicaInstallRequest {
            source: &packages,
            target_head: 3,
            deadline: deadline(),
        },
    )
    .unwrap();
    assert_eq!(online_idempotent.packages, 0);
    drop(replica);

    let resumed = Database::install_managed_replica(
        replica_config.clone(),
        ManagedReplicaInstallRequest {
            source: &packages,
            target_head: 4,
            deadline: deadline(),
        },
    )
    .unwrap();
    assert_eq!(resumed.previous_head, 3);
    assert_eq!(resumed.installed_head, 4);
    assert_eq!(resumed.packages, 1);
    assert_eq!(resumed.records, 1);
    assert_ne!(resumed.generation_digest, installed.generation_digest);

    let replica = Database::open_managed_replica(replica_config.clone()).unwrap();
    assert_eq!(replica.verify().unwrap().commit_seq, 4);
    assert_eq!(
        replica
            .current_claims("tenant-install", 4, None, 10)
            .unwrap()
            .len(),
        4
    );
    let restored_parent = persistent_directory();
    let restored_path = restored_parent.path().join("installed-replica-backup");
    replica.backup(&restored_path).unwrap();
    drop(replica);
    let mut restored_config = DatabaseConfig::new(&restored_path);
    restored_config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    let restored = Database::open(restored_config).unwrap();
    assert_eq!(restored.verify().unwrap().commit_seq, 4);
    assert_eq!(
        restored
            .current_claims("tenant-install", 4, None, 10)
            .unwrap()
            .len(),
        4
    );
    drop(restored);

    let repeated = Database::install_managed_replica(
        replica_config,
        ManagedReplicaInstallRequest {
            source: &packages,
            target_head: 4,
            deadline: deadline(),
        },
    )
    .unwrap();
    assert_eq!(repeated.generation_digest, resumed.generation_digest);
    assert_eq!(repeated.generation_name, resumed.generation_name);
    assert_eq!(repeated.packages, 0);
    assert_eq!(repeated.cloned_files, 0);
    drop(source);
}
