use std::{path::PathBuf, sync::Arc, time::Duration};

use cognivium_common::{Deadline, StableError};
use cognivium_integrity_tree::{
    AlgorithmKey, FIRST_EXTENSION_ALGORITHM_ID, IntegrityTreeAlgorithm, IntegrityTreeRegistry,
    MINIMUM_LEAF_BYTES,
};
use cognivium_replication_local::{
    GENERATION_FORMAT_V2, GenerationIntegrityPolicy, LocalPackageStore,
};
use cognivium_resource_governor::DeviceIoGovernor;

use super::*;

const TEST_EXTENSION_KEY: AlgorithmKey = AlgorithmKey::new(FIRST_EXTENSION_ALGORITHM_ID, 7);

#[derive(Debug)]
struct TestExtensionAlgorithm;

impl IntegrityTreeAlgorithm for TestExtensionAlgorithm {
    fn key(&self) -> AlgorithmKey {
        TEST_EXTENSION_KEY
    }

    fn name(&self) -> &'static str {
        "engine-test-extension"
    }

    fn session_memory_bound(
        &self,
        _leaf_bytes: usize,
        config: &[u8],
    ) -> cognivium_common::Result<usize> {
        self.validate_config(config)?;
        Ok(std::mem::size_of::<blake3::Hasher>())
    }

    fn validate_config(&self, config: &[u8]) -> cognivium_common::Result<()> {
        if config == [7] {
            Ok(())
        } else {
            Err(StableError::new(
                "INVALID_INTEGRITY_TREE",
                "test extension configuration is invalid",
            ))
        }
    }

    fn hash_leaf(&self, config_digest: &[u8; 32], ordinal: u64, payload: &[u8]) -> [u8; 32] {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"cognivium-engine-test-leaf-v1\0");
        hasher.update(config_digest);
        hasher.update(&ordinal.to_be_bytes());
        hasher.update(&(payload.len() as u64).to_be_bytes());
        hasher.update(payload);
        *hasher.finalize().as_bytes()
    }

    fn hash_parent(
        &self,
        config_digest: &[u8; 32],
        level: u32,
        ordinal: u64,
        left: &[u8; 32],
        right: Option<&[u8; 32]>,
    ) -> [u8; 32] {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"cognivium-engine-test-parent-v1\0");
        hasher.update(config_digest);
        hasher.update(&level.to_be_bytes());
        hasher.update(&ordinal.to_be_bytes());
        hasher.update(left);
        hasher.update(right.unwrap_or(left));
        *hasher.finalize().as_bytes()
    }
}

fn persistent_directory() -> tempfile::TempDir {
    tempfile::tempdir_in(std::env::current_dir().expect("current directory"))
        .expect("persistent test directory")
}

fn v2_merkle_config(root: PathBuf) -> DatabaseConfig {
    let mut config = DatabaseConfig::new(root);
    config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    config.replication_generation = ReplicationGenerationConfig {
        format: ReplicationGenerationFormat::V2(
            GenerationIntegrityPolicy::merkle_v1(
                AlgorithmKey::blake3_binary_v1(),
                MINIMUM_LEAF_BYTES,
                Vec::new(),
                1,
                64 * 1024 * 1024,
            )
            .unwrap(),
        ),
        ..ReplicationGenerationConfig::default()
    };
    config
}

fn seed_request(backup_directory: PathBuf) -> ManagedReplicaSeedRequest {
    ManagedReplicaSeedRequest {
        backup_directory,
        lineage_id: LineageId::parse("generation-v2-lineage").unwrap(),
        source_id: SourceId::parse("generation-v2-source").unwrap(),
        term: 1,
    }
}

#[test]
fn managed_replica_v2_merkle_seed_advance_and_serve_are_end_to_end() {
    let source_root = persistent_directory();
    let backup_parent = persistent_directory();
    let backup = backup_parent.path().join("generation-v2-backup");
    let source = Database::open(DatabaseConfig::new(source_root.path())).unwrap();
    source
        .ingest("tenant-v2", "seed", super::super::tests::input())
        .unwrap();
    source.backup(&backup).unwrap();
    source
        .enable_replication_source(ReplicationSourceEnableRequest {
            backup_directory: backup.clone(),
            lineage_id: LineageId::parse("generation-v2-lineage").unwrap(),
            source_id: SourceId::parse("generation-v2-source").unwrap(),
            term: 1,
        })
        .unwrap();
    source
        .ingest("tenant-v2", "advance", super::super::tests::input())
        .unwrap();
    source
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

    let replica_parent = persistent_directory();
    let replica_root = replica_parent.path().join("generation-v2-replica");
    let mut config = v2_merkle_config(replica_root.clone());
    config.replication_scrub.enabled = true;
    config.replication_scrub.maximum_payload_bytes_per_batch = u64::from(MINIMUM_LEAF_BYTES);
    config.replication_scrub.maximum_leaves_per_batch = 1;
    let seeded =
        Database::initialize_managed_replica(config.clone(), seed_request(backup.clone())).unwrap();
    assert_eq!(seeded.generation.format_version, GENERATION_FORMAT_V2);
    assert!(seeded.generation.integrity_file_count > 0);
    assert!(seeded.generation.integrity_total_bytes > 0);
    assert!(seeded.generation.maximum_resident_bytes > 0);
    assert!(seeded.generation.maximum_scratch_bytes > 0);
    assert!(seeded.generation.reserved_capacity_bytes > 0);
    assert!(
        replica_root
            .join("generations")
            .join(&seeded.generation_name)
            .join("integrity")
            .is_dir()
    );

    let seeded_again =
        Database::initialize_managed_replica(config.clone(), seed_request(backup)).unwrap();
    assert_eq!(seeded_again.generation_digest, seeded.generation_digest);
    assert_eq!(seeded_again.generation.format_version, GENERATION_FORMAT_V2);
    assert_eq!(seeded_again.generation.maximum_resident_bytes, 0);
    assert_eq!(seeded_again.generation.maximum_scratch_bytes, 0);
    assert_eq!(seeded_again.generation.reserved_capacity_bytes, 0);

    let mut missing_integrity_runtime = config.clone();
    missing_integrity_runtime.replication_generation = ReplicationGenerationConfig::default();
    assert!(Database::open_managed_replica(missing_integrity_runtime).is_err());

    let service = ManagedReplicaService::open(config.clone()).unwrap();
    assert!(service.scrub_config().enabled);
    assert!(service.scrub_status().unwrap().healthy);
    let seeded_scrub = service.run_scrub_batch().unwrap();
    assert_eq!(seeded_scrub.generation_digest, seeded.generation_digest);
    let scrub_status = service.scrub_status().unwrap();
    assert!(scrub_status.healthy);
    assert_eq!(scrub_status.consecutive_failures, 0);
    assert_eq!(
        scrub_status
            .last_receipt
            .as_ref()
            .unwrap()
            .generation_digest,
        seeded.generation_digest
    );
    let database_resources = service
        .acquire()
        .unwrap()
        .database()
        .metrics()
        .unwrap()
        .resource_governor;
    assert_eq!(service.resource_snapshot().unwrap(), database_resources);
    let old_lease = service.acquire().unwrap();
    assert_eq!(old_lease.installed_head(), 1);

    let package_io = DeviceIoGovernor::new(config.resources.io.clone()).unwrap();
    let packages = LocalPackageStore::open(
        source_root.path().join(REPLICATION_DIRECTORY),
        package_io,
        config.replication,
    )
    .unwrap();
    let advanced = Database::install_managed_replica(
        config.clone(),
        ManagedReplicaInstallRequest {
            source: &packages,
            target_head: 2,
            deadline: Deadline::after(Duration::from_secs(30)),
        },
    )
    .unwrap();
    assert_eq!(advanced.installed_head, 2);
    assert_eq!(advanced.generation.format_version, GENERATION_FORMAT_V2);
    assert!(advanced.generation.integrity_file_count > 0);
    assert!(advanced.generation.maximum_resident_bytes > 0);
    assert_eq!(service.acquire().unwrap().installed_head(), 1);

    let refreshed = service.refresh().unwrap();
    assert!(refreshed.switched);
    assert_eq!((refreshed.previous_head, refreshed.active_head), (1, 2));
    let lease = service.acquire().unwrap();
    assert_eq!(lease.installed_head(), 2);
    assert_eq!(old_lease.verify().unwrap().commit_seq, 1);
    assert_eq!(lease.verify().unwrap().commit_seq, 2);
    assert_eq!(
        lease
            .current_claims("tenant-v2", 2, None, 10)
            .unwrap()
            .len(),
        2
    );
    drop(lease);
    drop(old_lease);

    // The scrub session remains bound to the previously active generation
    // until the next batch, independently of query leases.
    let held = service.reclaim_retired(8).unwrap();
    assert_eq!(held.retired_candidates, 1);
    assert_eq!(held.reclaimed_generations, 0);
    assert_eq!(held.lease_skips, 1);

    let active_scrub = service.run_scrub_batch().unwrap();
    assert_eq!(active_scrub.generation_digest, advanced.generation_digest);
    let reclaimed = service.reclaim_retired(8).unwrap();
    assert_eq!(reclaimed.reclaimed_generations, 1);
    assert_eq!(reclaimed.lease_skips, 0);
}

#[test]
fn managed_replica_allows_v1_to_flat_v2_and_rejects_v2_to_v1_publication() {
    let source_root = persistent_directory();
    let backup_parent = persistent_directory();
    let backup = backup_parent.path().join("generation-upgrade-backup");
    let source = Database::open(DatabaseConfig::new(source_root.path())).unwrap();
    source
        .ingest("tenant-upgrade", "seed", super::super::tests::input())
        .unwrap();
    source.backup(&backup).unwrap();
    source
        .enable_replication_source(ReplicationSourceEnableRequest {
            backup_directory: backup.clone(),
            lineage_id: LineageId::parse("generation-v2-lineage").unwrap(),
            source_id: SourceId::parse("generation-v2-source").unwrap(),
            term: 1,
        })
        .unwrap();
    for id in ["second", "third"] {
        source
            .ingest("tenant-upgrade", id, super::super::tests::input())
            .unwrap();
        source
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
    }

    let replica_parent = persistent_directory();
    let replica_root = replica_parent.path().join("generation-upgrade-replica");
    let mut v1 = DatabaseConfig::new(&replica_root);
    v1.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    let seeded = Database::initialize_managed_replica(v1.clone(), seed_request(backup)).unwrap();
    assert_eq!(seeded.generation.format_version, 1);

    let package_io = DeviceIoGovernor::new(v1.resources.io.clone()).unwrap();
    let packages = LocalPackageStore::open(
        source_root.path().join(REPLICATION_DIRECTORY),
        package_io,
        v1.replication,
    )
    .unwrap();
    let mut v2 = v1.clone();
    v2.replication_generation.format =
        ReplicationGenerationFormat::V2(GenerationIntegrityPolicy::flat_v2());
    let upgraded = Database::install_managed_replica(
        v2.clone(),
        ManagedReplicaInstallRequest {
            source: &packages,
            target_head: 2,
            deadline: Deadline::after(Duration::from_secs(30)),
        },
    )
    .unwrap();
    assert_eq!(upgraded.generation.format_version, GENERATION_FORMAT_V2);
    assert_eq!(upgraded.generation.integrity_file_count, 0);
    assert_eq!(upgraded.generation.integrity_total_bytes, 0);

    assert!(
        Database::install_managed_replica(
            v1,
            ManagedReplicaInstallRequest {
                source: &packages,
                target_head: 3,
                deadline: Deadline::after(Duration::from_secs(30)),
            },
        )
        .is_err()
    );
    let current = ManagedReplicaService::open(v2).unwrap();
    assert_eq!(current.acquire().unwrap().installed_head(), 2);
}

#[test]
fn unavailable_v2_algorithm_is_rejected_before_target_mutation() {
    let source_root = persistent_directory();
    let backup_parent = persistent_directory();
    let backup = backup_parent.path().join("generation-extension-backup");
    let source = Database::open(DatabaseConfig::new(source_root.path())).unwrap();
    source
        .ingest("tenant-extension", "seed", super::super::tests::input())
        .unwrap();
    source.backup(&backup).unwrap();
    drop(source);

    let replica_parent = persistent_directory();
    let replica_root = replica_parent.path().join("generation-extension-replica");
    let mut config = DatabaseConfig::new(&replica_root);
    config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    config.replication_generation.format = ReplicationGenerationFormat::V2(
        GenerationIntegrityPolicy::merkle_v1(
            AlgorithmKey::new(FIRST_EXTENSION_ALGORITHM_ID, 1),
            MINIMUM_LEAF_BYTES,
            Vec::new(),
            1,
            64 * 1024 * 1024,
        )
        .unwrap(),
    );

    let error = Database::initialize_managed_replica(config, seed_request(backup)).unwrap_err();
    assert!(matches!(
        error,
        Error::InvalidInput(ref message)
            if message.contains("INTEGRITY_TREE_ALGORITHM_UNAVAILABLE")
    ));
    assert!(!replica_root.exists());
}

#[test]
fn registered_extension_algorithm_builds_and_reopens_through_engine_runtime() {
    let source_root = persistent_directory();
    let backup_parent = persistent_directory();
    let backup = backup_parent
        .path()
        .join("generation-registered-extension-backup");
    let source = Database::open(DatabaseConfig::new(source_root.path())).unwrap();
    source
        .ingest("tenant-extension", "seed", super::super::tests::input())
        .unwrap();
    source.backup(&backup).unwrap();
    drop(source);

    let replica_parent = persistent_directory();
    let replica_root = replica_parent
        .path()
        .join("generation-registered-extension-replica");
    let mut config = DatabaseConfig::new(&replica_root);
    config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    config.replication_generation.format = ReplicationGenerationFormat::V2(
        GenerationIntegrityPolicy::merkle_v1(
            TEST_EXTENSION_KEY,
            MINIMUM_LEAF_BYTES,
            vec![7],
            1,
            64 * 1024 * 1024,
        )
        .unwrap(),
    );
    let mut registry = IntegrityTreeRegistry::with_builtins();
    registry.register(Arc::new(TestExtensionAlgorithm)).unwrap();
    let runtime = DatabaseRuntime::default()
        .with_integrity_tree_registry(Arc::new(registry))
        .unwrap();

    let seeded = Database::initialize_managed_replica_with_runtime(
        config.clone(),
        seed_request(backup),
        runtime.clone(),
    )
    .unwrap();
    assert_eq!(seeded.generation.format_version, GENERATION_FORMAT_V2);
    assert!(seeded.generation.integrity_file_count > 0);

    let replica = Database::open_managed_replica_with_runtime(config, runtime).unwrap();
    assert_eq!(replica.verify().unwrap().commit_seq, 1);
}
