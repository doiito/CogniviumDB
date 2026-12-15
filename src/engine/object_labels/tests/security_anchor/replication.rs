use super::*;
use cognivium_replication_api::{LineageId, SourceId};

#[test]
fn registration_and_linked_policy_install_from_real_seed_and_canonical_tail_packages() {
    for binding_in_seed in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let source = Database::open(test_config::bounded_database_fixture(
            &root.path().join("source"),
        ))
        .unwrap();
        seed(&source);
        if binding_in_seed {
            source
                .bind_object_security_anchor(&operator(), &authority(), "bind", 30_000)
                .unwrap();
        }
        let head = if binding_in_seed { 4 } else { 3 };
        let backup = root.path().join("backup");
        source.backup(&backup).unwrap();
        let lineage = LineageId::parse("anchor-lineage").unwrap();
        let source_id = SourceId::parse("anchor-source").unwrap();
        source
            .enable_replication_source(ReplicationSourceEnableRequest {
                backup_directory: backup.clone(),
                lineage_id: lineage.clone(),
                source_id: source_id.clone(),
                term: 1,
            })
            .unwrap();
        if !binding_in_seed {
            source
                .bind_object_security_anchor(&operator(), &authority(), "bind", 30_000)
                .unwrap();
        }
        policy(&source, 2, Some(1), true);
        let expected = security(&source);
        let anchor = source
            .state
            .read()
            .unwrap()
            .object_policies
            .anchor_authority("tenant-a")
            .unwrap();
        assert!(anchor.is_some());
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
        assert_eq!(
            (batch.first_commit_seq, batch.last_commit_seq),
            (head + 1, 5)
        );
        let mut config = test_config::bounded_database_fixture(&root.path().join("replica"));
        config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
        let initialized = Database::initialize_managed_replica(
            config.clone(),
            ManagedReplicaSeedRequest {
                backup_directory: backup,
                lineage_id: lineage,
                source_id,
                term: 1,
            },
        )
        .unwrap();
        assert_eq!(initialized.installed_head, head);
        let initial = Database::open_managed_replica(config.clone()).unwrap();
        assert_eq!(
            initial
                .state
                .read()
                .unwrap()
                .object_policies
                .anchor_authority("tenant-a")
                .unwrap()
                .is_some(),
            binding_in_seed
        );
        assert_eq!(initial.verify().unwrap().security_labels_checked, 1);
        drop(initial);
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
                target_head: 5,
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
            (head, 5, 1, 5 - head)
        );
        let replica = Database::open_managed_replica(config.clone()).unwrap();
        assert_eq!(security(&replica), expected);
        assert_eq!(
            replica
                .state
                .read()
                .unwrap()
                .object_policies
                .anchor_authority("tenant-a")
                .unwrap(),
            anchor
        );
        assert_eq!(replica.verify().unwrap().security_labels_checked, 1);
        assert!(
            matches!(replica.bind_object_security_anchor(&operator(),&authority(),"bind",30_000),Err(Error::CodedConflict{code,..}) if code=="READ_ONLY_REPLICA")
        );
        drop(replica);
        let retry = Database::install_managed_replica(
            config,
            ManagedReplicaInstallRequest {
                source: &packages,
                target_head: 5,
                deadline: Deadline::after(Duration::from_secs(30)),
            },
        )
        .unwrap();
        assert_eq!(
            (retry.installed_head, retry.packages, retry.records),
            (5, 0, 0)
        );
    }
}
