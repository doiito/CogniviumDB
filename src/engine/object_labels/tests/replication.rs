use super::*;
use cognivium_replication_api::{LineageId, SourceId};

#[test]
fn managed_replica_seed_and_label_tail_preserve_authenticated_root_and_revoke_metadata() {
    let root = tempfile::tempdir().unwrap();
    let source = Database::open(test_config::bounded_database_fixture(
        &root.path().join("source"),
    ))
    .unwrap();
    policy(&source, 1, None, true);
    resource(&source, None);
    source
        .update_object_labels(&admin(), "first-label", &request(1, 2, None, false))
        .unwrap();
    let backup = root.path().join("backup");
    source.backup(&backup).unwrap();
    let lineage = LineageId::parse("trusted-label-lineage").unwrap();
    let source_id = SourceId::parse("trusted-label-source").unwrap();
    source
        .enable_replication_source(ReplicationSourceEnableRequest {
            backup_directory: backup.clone(),
            lineage_id: lineage.clone(),
            source_id: source_id.clone(),
            term: 1,
        })
        .unwrap();
    let mut config = test_config::bounded_database_fixture(&root.path().join("replica"));
    config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    let seed = Database::initialize_managed_replica(
        config.clone(),
        ManagedReplicaSeedRequest {
            backup_directory: backup,
            lineage_id: lineage,
            source_id,
            term: 1,
        },
    )
    .unwrap();
    assert_eq!(seed.installed_head, 3);
    let replica = Database::open_managed_replica(config.clone()).unwrap();
    let target = request(1, 2, None, false).target;
    let old = replica
        .current_object_labels(&admin(), &target, 30_000)
        .unwrap();
    assert_eq!(old.labels(&replica).unwrap().revision, 1);
    assert!(!old.labels(&replica).unwrap().metadata.denied);
    assert_eq!(replica.verify().unwrap().security_labels_checked, 1);
    drop(old);
    drop(replica);
    let changed = request(1, 2, Some(1), true);
    source
        .update_object_labels(&admin(), "revoke", &changed)
        .unwrap();
    let expected = source
        .current_object_labels(&admin(), &target, 30_000)
        .unwrap()
        .security_state(&source)
        .unwrap();
    let batch = source
        .export_replication_package(
            ReplicationExportRequest {
                last_commit_seq: None,
                target_page_bytes: 16 * 1024,
                maximum_pages: 32,
                maximum_payload_bytes: 1024 * 1024,
                encoding: ReplicationExportEncoding::raw(),
            },
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap()
        .unwrap();
    assert_eq!((batch.first_commit_seq, batch.last_commit_seq), (4, 4));
    let io = cognivium_resource_governor::DeviceIoGovernor::new(
        cognivium_resource_governor::IoGovernorConfig::default(),
    )
    .unwrap();
    let packages = cognivium_replication_local::LocalPackageStore::open(
        root.path().join("source/replication"),
        io,
        config.replication,
    )
    .unwrap();
    let installed = Database::install_managed_replica(
        config.clone(),
        ManagedReplicaInstallRequest {
            source: &packages,
            target_head: 4,
            deadline: Deadline::after(Duration::from_secs(30)),
        },
    )
    .unwrap();
    assert_eq!(
        (
            installed.previous_head,
            installed.installed_head,
            installed.packages,
            installed.records
        ),
        (3, 4, 1, 1)
    );
    let replica = Database::open_managed_replica(config.clone()).unwrap();
    let labels = replica
        .current_object_labels(&admin(), &target, 30_000)
        .unwrap();
    assert_eq!(labels.security_state(&replica).unwrap(), expected);
    assert_eq!(labels.labels(&replica).unwrap().revision, 2);
    assert!(labels.labels(&replica).unwrap().metadata.denied);
    assert_eq!(replica.verify().unwrap().security_labels_checked, 1);
    assert!(
        matches!(replica.update_object_labels(&admin(),"revoke",&changed),Err(Error::CodedConflict{code,..}) if code=="READ_ONLY_REPLICA")
    );
    drop(labels);
    drop(replica);
    let retry = Database::install_managed_replica(
        config,
        ManagedReplicaInstallRequest {
            source: &packages,
            target_head: 4,
            deadline: Deadline::after(Duration::from_secs(30)),
        },
    )
    .unwrap();
    assert_eq!(
        (retry.installed_head, retry.packages, retry.records),
        (4, 0, 0)
    );
}
