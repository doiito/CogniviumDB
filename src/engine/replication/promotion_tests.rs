use std::{path::PathBuf, time::Duration};

use cognivium_common::{Deadline, Digest, StableError};
use cognivium_replication_api::{
    LineageId, PromotionAuthority, PromotionAuthorityId, PromotionDecisionId,
    ReplicationPromotionAuthorization, ReplicationPromotionChallenge, SourceId,
};
use cognivium_replication_local::{LocalPackageStore, PROMOTION_FILE};
use cognivium_resource_governor::{DeviceIoGovernor, IoGovernorConfig};

use super::*;

fn persistent_directory() -> tempfile::TempDir {
    tempfile::tempdir_in(std::env::current_dir().expect("current directory"))
        .expect("persistent test directory")
}

fn deadline() -> Deadline {
    Deadline::after(Duration::from_secs(30))
}

fn export_request() -> ReplicationExportRequest {
    ReplicationExportRequest {
        last_commit_seq: None,
        target_page_bytes: 16 * 1024,
        maximum_pages: 32,
        maximum_payload_bytes: 1024 * 1024,
        encoding: ReplicationExportEncoding::raw(),
    }
}

#[derive(Debug)]
struct TestPromotionAuthority {
    reject: bool,
    authorized_at_millis: i64,
}

impl PromotionAuthority for TestPromotionAuthority {
    fn authorize(
        &self,
        challenge: &ReplicationPromotionChallenge,
    ) -> cognivium_common::Result<ReplicationPromotionAuthorization> {
        if self.reject {
            return Err(StableError::new(
                "PROMOTION_FENCE_REJECTED",
                "old primary isolation was not proven",
            ));
        }
        Ok(ReplicationPromotionAuthorization {
            format_version: 1,
            challenge_digest: challenge.canonical_digest(),
            authority_id: PromotionAuthorityId::parse("test-authority")?,
            decision_id: PromotionDecisionId::parse("test-decision-0001")?,
            fence_token: 41,
            authorized_at_millis: self.authorized_at_millis,
            expires_at_millis: self.authorized_at_millis.saturating_add(60_000),
            evidence_digest: Digest::blake3(b"test-old-primary-fence-evidence"),
        })
    }
}

struct ReplicaFixture {
    source_root: tempfile::TempDir,
    _source_backup_parent: tempfile::TempDir,
    _replica_parent: tempfile::TempDir,
    replica_root: PathBuf,
    config: DatabaseConfig,
}

fn replica_at_head_three() -> ReplicaFixture {
    let source_root = persistent_directory();
    let source_backup_parent = persistent_directory();
    let source_backup = source_backup_parent.path().join("promotion-old-seed");
    let source = Database::open(DatabaseConfig::new(source_root.path())).unwrap();
    source
        .ingest("tenant-promotion", "seed", super::super::tests::input())
        .unwrap();
    source.backup(&source_backup).unwrap();
    source
        .enable_replication_source(ReplicationSourceEnableRequest {
            backup_directory: source_backup.clone(),
            lineage_id: LineageId::parse("promotion-old-lineage").unwrap(),
            source_id: SourceId::parse("promotion-old-source").unwrap(),
            term: 1,
        })
        .unwrap();
    for key in ["next-2", "next-3"] {
        source
            .ingest("tenant-promotion", key, super::super::tests::input())
            .unwrap();
    }
    source
        .export_replication_package(export_request(), deadline())
        .unwrap()
        .unwrap();

    let replica_parent = persistent_directory();
    let replica_root = replica_parent.path().join("promotion-replica");
    let mut config = DatabaseConfig::new(&replica_root);
    config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    Database::initialize_managed_replica(
        config.clone(),
        ManagedReplicaSeedRequest {
            backup_directory: source_backup,
            lineage_id: LineageId::parse("promotion-old-lineage").unwrap(),
            source_id: SourceId::parse("promotion-old-source").unwrap(),
            term: 1,
        },
    )
    .unwrap();
    let packages = LocalPackageStore::open(
        source_root.path().join(REPLICATION_DIRECTORY),
        DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
        config.replication,
    )
    .unwrap();
    Database::install_managed_replica(
        config.clone(),
        ManagedReplicaInstallRequest {
            source: &packages,
            target_head: 3,
            deadline: deadline(),
        },
    )
    .unwrap();
    drop(packages);
    source
        .ingest(
            "tenant-promotion",
            "old-primary-divergent-4",
            super::super::tests::input(),
        )
        .unwrap();
    source
        .export_replication_package(export_request(), deadline())
        .unwrap()
        .unwrap();
    drop(source);
    ReplicaFixture {
        source_root,
        _source_backup_parent: source_backup_parent,
        _replica_parent: replica_parent,
        replica_root,
        config,
    }
}

#[test]
fn managed_replica_promotion_reseeds_writable_source_and_new_replica() {
    let fixture = replica_at_head_three();
    let old_package_root = fixture.source_root.path().join(REPLICATION_DIRECTORY);
    let promotion_parent = persistent_directory();
    let new_seed = promotion_parent.path().join("promotion-new-seed");
    let promoted_root = promotion_parent.path().join("promotion-new-primary");
    let authority = TestPromotionAuthority {
        reject: false,
        authorized_at_millis: crate::engine::now_millis(),
    };
    let receipt = Database::promote_managed_replica(
        fixture.config.clone(),
        ManagedReplicaPromotionRequest {
            seed_backup_directory: new_seed.clone(),
            target_database_directory: promoted_root.clone(),
            next_lineage_id: LineageId::parse("promotion-new-lineage").unwrap(),
            next_source_id: SourceId::parse("promotion-new-source").unwrap(),
            authority: &authority,
        },
    )
    .unwrap();
    assert_eq!(receipt.promoted_head, 3);
    assert_eq!(receipt.next_term, 1);
    assert!(!receipt.seed_reused);
    assert_eq!(receipt.fence_token, 41);
    assert!(new_seed.join("BACKUP-MANIFEST.json").is_file());
    assert!(
        promoted_root
            .join(REPLICATION_DIRECTORY)
            .join(PROMOTION_FILE)
            .is_file()
    );
    let repeated = Database::promote_managed_replica(
        fixture.config.clone(),
        ManagedReplicaPromotionRequest {
            seed_backup_directory: new_seed.clone(),
            target_database_directory: promoted_root.clone(),
            next_lineage_id: LineageId::parse("promotion-new-lineage").unwrap(),
            next_source_id: SourceId::parse("promotion-new-source").unwrap(),
            authority: &authority,
        },
    )
    .unwrap();
    assert!(repeated.seed_reused);
    assert_eq!(
        repeated.promotion_record_digest,
        receipt.promotion_record_digest
    );

    let promoted = Database::open(DatabaseConfig::new(&promoted_root)).unwrap();
    let status = promoted.replication_source_status().unwrap();
    assert_eq!(status.exported_head, 3);
    assert_eq!(status.lineage_id.as_str(), "promotion-new-lineage");
    assert_eq!(status.source_id.as_str(), "promotion-new-source");
    assert_eq!(status.seed_digest, status.last_package_digest);
    promoted
        .ingest(
            "tenant-promotion",
            "after-failover",
            super::super::tests::input(),
        )
        .unwrap();
    drop(promoted);
    let repeated_after_write = Database::promote_managed_replica(
        fixture.config.clone(),
        ManagedReplicaPromotionRequest {
            seed_backup_directory: new_seed.clone(),
            target_database_directory: promoted_root.clone(),
            next_lineage_id: LineageId::parse("promotion-new-lineage").unwrap(),
            next_source_id: SourceId::parse("promotion-new-source").unwrap(),
            authority: &authority,
        },
    )
    .unwrap();
    assert!(repeated_after_write.seed_reused);
    assert_eq!(
        repeated_after_write.promotion_record_digest,
        receipt.promotion_record_digest
    );
    let promoted = Database::open(DatabaseConfig::new(&promoted_root)).unwrap();
    let first_new_package = promoted
        .export_replication_package(export_request(), deadline())
        .unwrap()
        .unwrap();
    assert_eq!(
        (
            first_new_package.first_commit_seq,
            first_new_package.last_commit_seq
        ),
        (4, 4)
    );
    assert_eq!(
        first_new_package.previous_package_digest,
        status.seed_digest
    );

    let promoted_backup_parent = persistent_directory();
    let promoted_backup = promoted_backup_parent.path().join("promoted-backup");
    promoted.backup(&promoted_backup).unwrap();
    assert!(
        promoted_backup
            .join(REPLICATION_DIRECTORY)
            .join(PROMOTION_FILE)
            .is_file()
    );
    let restored = Database::open(DatabaseConfig::new(&promoted_backup)).unwrap();
    assert_eq!(restored.verify().unwrap().commit_seq, 4);
    assert_eq!(
        restored
            .replication_promotion_record()
            .unwrap()
            .record_digest,
        receipt.promotion_record_digest
    );
    assert_eq!(
        restored
            .replication_source_status()
            .unwrap()
            .lineage_id
            .as_str(),
        "promotion-new-lineage"
    );
    drop(restored);

    let new_replica_parent = persistent_directory();
    let new_replica_root = new_replica_parent.path().join("new-lineage-replica");
    let mut new_replica_config = DatabaseConfig::new(&new_replica_root);
    new_replica_config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    Database::initialize_managed_replica(
        new_replica_config.clone(),
        ManagedReplicaSeedRequest {
            backup_directory: new_seed,
            lineage_id: LineageId::parse("promotion-new-lineage").unwrap(),
            source_id: SourceId::parse("promotion-new-source").unwrap(),
            term: 1,
        },
    )
    .unwrap();
    let old_packages = LocalPackageStore::open(
        old_package_root,
        DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
        new_replica_config.replication,
    )
    .unwrap();
    let stale = Database::install_managed_replica(
        new_replica_config.clone(),
        ManagedReplicaInstallRequest {
            source: &old_packages,
            target_head: 4,
            deadline: deadline(),
        },
    )
    .unwrap_err();
    assert!(matches!(
        stale,
        Error::CodedConflict { ref code, .. } if code == "REPLICA_SOURCE_MISMATCH"
    ));
    let new_packages = LocalPackageStore::open(
        promoted_root.join(REPLICATION_DIRECTORY),
        DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
        new_replica_config.replication,
    )
    .unwrap();
    Database::install_managed_replica(
        new_replica_config.clone(),
        ManagedReplicaInstallRequest {
            source: &new_packages,
            target_head: 4,
            deadline: deadline(),
        },
    )
    .unwrap();
    let replica = Database::open_managed_replica(new_replica_config).unwrap();
    assert_eq!(replica.verify().unwrap().commit_seq, 4);
    assert_eq!(
        replica
            .current_claims("tenant-promotion", 4, None, 10)
            .unwrap()
            .len(),
        4
    );
}

#[test]
fn managed_replica_promotion_rejects_unfenced_or_overlapping_target_before_publication() {
    let fixture = replica_at_head_three();
    let output_parent = persistent_directory();
    let seed = output_parent.path().join("rejected-seed");
    let target = output_parent.path().join("rejected-target");
    let rejected = Database::promote_managed_replica(
        fixture.config.clone(),
        ManagedReplicaPromotionRequest {
            seed_backup_directory: seed.clone(),
            target_database_directory: target.clone(),
            next_lineage_id: LineageId::parse("promotion-reject-new").unwrap(),
            next_source_id: SourceId::parse("promotion-reject-new-source").unwrap(),
            authority: &TestPromotionAuthority {
                reject: true,
                authorized_at_millis: crate::engine::now_millis(),
            },
        },
    )
    .unwrap_err();
    assert!(matches!(rejected, Error::InvalidInput(_)));
    assert!(
        seed.is_dir(),
        "verified seed remains retryable after denial"
    );
    assert!(!target.exists());

    let conflicting_target = output_parent.path().join("conflicting-target");
    std::fs::create_dir(&conflicting_target).unwrap();
    let conflict = Database::promote_managed_replica(
        fixture.config.clone(),
        ManagedReplicaPromotionRequest {
            seed_backup_directory: seed.clone(),
            target_database_directory: conflicting_target,
            next_lineage_id: LineageId::parse("promotion-retry-new").unwrap(),
            next_source_id: SourceId::parse("promotion-retry-source").unwrap(),
            authority: &TestPromotionAuthority {
                reject: false,
                authorized_at_millis: crate::engine::now_millis(),
            },
        },
    )
    .unwrap_err();
    assert!(matches!(
        conflict,
        Error::CodedConflict { ref code, .. }
            if code == "REPLICATION_PROMOTION_TARGET_EXISTS"
    ));

    std::fs::OpenOptions::new()
        .append(true)
        .open(seed.join("FORMAT"))
        .and_then(|mut file| std::io::Write::write_all(&mut file, b"corrupt"))
        .unwrap();
    let corrupt_target = output_parent.path().join("corrupt-seed-target");
    let corrupt = Database::promote_managed_replica(
        fixture.config.clone(),
        ManagedReplicaPromotionRequest {
            seed_backup_directory: seed,
            target_database_directory: corrupt_target.clone(),
            next_lineage_id: LineageId::parse("promotion-corrupt-new").unwrap(),
            next_source_id: SourceId::parse("promotion-corrupt-source").unwrap(),
            authority: &TestPromotionAuthority {
                reject: false,
                authorized_at_millis: crate::engine::now_millis(),
            },
        },
    )
    .unwrap_err();
    assert!(matches!(corrupt, Error::Corruption { .. }));
    assert!(!corrupt_target.exists());

    let overlap = Database::promote_managed_replica(
        fixture.config,
        ManagedReplicaPromotionRequest {
            seed_backup_directory: fixture.replica_root.join("nested-seed"),
            target_database_directory: output_parent.path().join("never-created"),
            next_lineage_id: LineageId::parse("promotion-overlap-new").unwrap(),
            next_source_id: SourceId::parse("promotion-overlap-source").unwrap(),
            authority: &TestPromotionAuthority {
                reject: false,
                authorized_at_millis: crate::engine::now_millis(),
            },
        },
    )
    .unwrap_err();
    assert!(matches!(overlap, Error::InvalidInput(_)));
    assert!(!output_parent.path().join("never-created").exists());
}
