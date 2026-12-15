use crate::engine::test_tempdir as tempfile;
use std::fs;
use std::os::unix::process::ExitStatusExt;
use std::process::Command;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering},
};
use std::time::Duration;

use cognivium_common::{Deadline, Digest, SharedMemoryBudget};
use cognivium_envelope_crypto::{
    GeneratedDataKey, KMS_CONTEXT_BYTES, KeyProvider, KeyProviderError,
};
use cognivium_hook_ir::{HookTrustSnapshotV2, TrustLineage, TrustedKeys};
use cognivium_replication_api::{
    LineageId, MAX_REPLICATION_RECORD_BYTES, ReplicaId, ReplicationAcknowledgement,
    ReplicationBatch, ReplicationSeed, SourceId,
};
use cognivium_replication_encrypted_local::{
    EncryptedPackageStore, EncryptedReplicationConfig, EncryptedReplicationExportRequest,
    EncryptedSourceControl,
};
use cognivium_replication_local::{ReplicationExportEncoding, visit_verified_package};
use cognivium_resource_governor::{
    DeviceIoGovernor, DeviceIoOperationLimits, DeviceIoOperationObserver, IoGovernorConfig,
};
use zeroize::Zeroizing;

use super::*;

const DATABASE_ID: [u8; 16] = [121; 16];
const SECURITY_DOMAIN: [u8; 16] = [122; 16];
const KEY_ID: &str = "kms://encrypted-engine-replication";
const OPERATION_DATA_BYTES: u64 = 1024 * 1024 * 1024;
const OPERATION_METADATA: u64 = 100_000;
const TEST_EXPORT_MEMORY_BYTES: usize = 384 * 1024 * 1024;
const RESTORE_FAULT_CHILD_BACKUP_ENV: &str = "COGNIVIUM_REPLICATION_RESTORE_CHILD_BACKUP";
const RESTORE_FAULT_CHILD_TARGET_ENV: &str = "COGNIVIUM_REPLICATION_RESTORE_CHILD_TARGET";

#[path = "replication_export/owned_backup.rs"]
mod owned_backup;

#[derive(Default)]
struct Provider {
    next: AtomicU8,
    generates: AtomicUsize,
}

impl KeyProvider for Provider {
    fn generate_data_key(
        &self,
        expected_key_id: &str,
        _context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
        if expected_key_id != KEY_ID {
            return Err(KeyProviderError::AccessDenied);
        }
        self.generates.fetch_add(1, Ordering::SeqCst);
        let value = self.next.fetch_add(1, Ordering::SeqCst).wrapping_add(1);
        GeneratedDataKey::new(KEY_ID.into(), vec![value], Zeroizing::new([value; 32]))
    }

    fn decrypt_data_key(
        &self,
        expected_key_id: &str,
        wrapped_key: &[u8],
        _context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        if expected_key_id != KEY_ID || wrapped_key.len() != 1 {
            return Err(KeyProviderError::AccessDenied);
        }
        Ok(Zeroizing::new([wrapped_key[0]; 32]))
    }
}

fn deadline() -> Deadline {
    Deadline::after(Duration::from_secs(30))
}

fn open_database(
    with_hook_snapshot: bool,
) -> (
    tempfile::TempDir,
    Arc<Provider>,
    EncryptedDatabase,
    Option<Digest>,
) {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let snapshot =
        HookTrustSnapshotV2::new(TrustedKeys::default(), std::iter::empty::<TrustLineage>())
            .unwrap();
    let digest = snapshot.canonical_digest().unwrap();
    let mut config = DatabaseConfig::new(root.path()).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    if with_hook_snapshot {
        config.hook_trust_snapshot = Some(snapshot);
    }
    let provider = Arc::new(Provider::default());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider.clone())
        .unwrap();
    let database = EncryptedDatabase::open(config, runtime).unwrap();
    (
        root,
        provider,
        database,
        with_hook_snapshot.then_some(digest),
    )
}

fn observed_io(database: &EncryptedDatabase) -> (DeviceIoGovernor, DeviceIoOperationObserver) {
    let observer_memory = SharedMemoryBudget::new(1024 * 1024);
    database
        .resources
        .resource_governor
        .device_io()
        .observe_operation(
            &observer_memory,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: OPERATION_DATA_BYTES,
                maximum_metadata_operations: OPERATION_METADATA,
            },
            deadline(),
        )
        .unwrap()
}

fn source_control(
    database: &EncryptedDatabase,
    provider: Arc<Provider>,
    hook_digest: Digest,
) -> EncryptedSourceControl {
    source_control_with_seed(
        database,
        provider,
        hook_digest,
        ReplicationSeed {
            lineage_id: LineageId::parse("encrypted-engine-lineage").unwrap(),
            source_id: SourceId::parse("encrypted-engine-source").unwrap(),
            term: 1,
            base_commit_seq: 0,
            backup_manifest_digest: Digest::blake3(b"encrypted-engine-replication-seed"),
        },
    )
}

fn source_control_with_seed(
    database: &EncryptedDatabase,
    provider: Arc<Provider>,
    hook_digest: Digest,
    seed: ReplicationSeed,
) -> EncryptedSourceControl {
    let (initialization_io, _) = observed_io(database);
    let store = EncryptedPackageStore::open(
        database.config.data_dir.join("replication-encrypted"),
        initialization_io,
        EncryptedReplicationConfig {
            capacity_emergency_reserve_bytes: 0,
            ..EncryptedReplicationConfig::default()
        },
        provider,
        DATABASE_ID,
        SECURITY_DOMAIN,
        KEY_ID.into(),
        SharedMemoryBudget::new(256 * 1024 * 1024),
        deadline(),
    )
    .unwrap();
    EncryptedSourceControl::initialize(store, vec![KEY_ID.into()], hook_digest, seed, deadline())
        .unwrap()
}

fn request(encoding: ReplicationExportEncoding) -> EncryptedReplicationExportRequest {
    EncryptedReplicationExportRequest {
        last_commit_seq: None,
        target_page_bytes: 16 * 1024,
        maximum_pages: 64,
        maximum_payload_bytes: 16 * 1024 * 1024,
        encoding,
    }
}

fn package_count(source: &EncryptedSourceControl) -> usize {
    fs::read_dir(source.root().join("packages"))
        .unwrap()
        .count()
}

fn owned_config(
    root: &std::path::Path,
    with_hook_snapshot: bool,
) -> (DatabaseConfig, Option<Digest>) {
    let snapshot =
        HookTrustSnapshotV2::new(TrustedKeys::default(), std::iter::empty::<TrustLineage>())
            .unwrap();
    let digest = snapshot.canonical_digest().unwrap();
    let mut config = DatabaseConfig::new(root).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    config
        .encrypted_replication
        .storage
        .capacity_emergency_reserve_bytes = 0;
    config.encrypted_replication.operation_io_limits = DeviceIoOperationLimits {
        maximum_admitted_data_bytes: OPERATION_DATA_BYTES,
        maximum_metadata_operations: OPERATION_METADATA,
    };
    config.encrypted_replication.export_memory_hard_bytes = TEST_EXPORT_MEMORY_BYTES;
    if with_hook_snapshot {
        config.hook_trust_snapshot = Some(snapshot);
    }
    (config, with_hook_snapshot.then_some(digest))
}

fn open_owned_database(config: DatabaseConfig, provider: Arc<Provider>) -> EncryptedDatabase {
    EncryptedDatabase::open(
        config,
        DatabaseRuntime::default()
            .with_encryption_key_provider(provider)
            .unwrap(),
    )
    .unwrap()
}

fn run_restore_fault_child_if_requested() -> bool {
    let Some(backup) = std::env::var_os(RESTORE_FAULT_CHILD_BACKUP_ENV) else {
        return false;
    };
    let target = std::env::var_os(RESTORE_FAULT_CHILD_TARGET_ENV)
        .expect("restore fault child target must accompany its backup");
    let provider = Arc::new(Provider::default());
    let (config, _) = owned_config(std::path::Path::new(&target), true);
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider)
        .unwrap();
    let result = EncryptedDatabase::restore(std::path::Path::new(&backup), config, runtime);
    if std::env::var("COGNIVIUM_ENCRYPTED_RESTORE_PROCESS_ACTION").as_deref() == Ok("error") {
        assert!(matches!(
            result,
            Err(Error::RecoveryRequired { ref code, .. })
                if code == "ENCRYPTED_RESTORE_INJECTED"
        ));
        std::process::exit(85);
    }
    panic!("encrypted restore process fault did not interrupt the child: {result:?}");
}

fn open_owned_database_error(
    config: DatabaseConfig,
    provider: Arc<Provider>,
    expectation: &str,
) -> Error {
    match EncryptedDatabase::open(
        config,
        DatabaseRuntime::default()
            .with_encryption_key_provider(provider)
            .unwrap(),
    ) {
        Ok(_) => panic!("{expectation}"),
        Err(error) => error,
    }
}

fn public_request(encoding: ReplicationExportEncoding) -> ReplicationExportRequest {
    ReplicationExportRequest {
        last_commit_seq: None,
        target_page_bytes: 16 * 1024,
        maximum_pages: 64,
        maximum_payload_bytes: 16 * 1024 * 1024,
        encoding,
    }
}

fn source_enable_request(backup_directory: std::path::PathBuf) -> ReplicationSourceEnableRequest {
    ReplicationSourceEnableRequest {
        backup_directory,
        lineage_id: LineageId::parse("encrypted-public-lineage").unwrap(),
        source_id: SourceId::parse("encrypted-public-source").unwrap(),
        term: 1,
    }
}

fn acknowledgement(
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

fn standalone_operation_io() -> DeviceIoGovernor {
    let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
    governor
        .observe_operation(
            &SharedMemoryBudget::new(1024 * 1024),
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: OPERATION_DATA_BYTES,
                maximum_metadata_operations: OPERATION_METADATA,
            },
            deadline(),
        )
        .unwrap()
        .0
}

#[test]
fn public_source_lifecycle_exports_reopens_backs_up_and_gates_checkpoint_on_export_head() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup_parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup_path = backup_parent.path().join("seed");
    let rejected_backup = backup_parent.path().join("source-enabled-backup");
    let provider = Arc::new(Provider::default());
    let (config, hook_digest) = owned_config(root.path(), true);
    let hook_digest = hook_digest.unwrap();
    let database = open_owned_database(config.clone(), provider.clone());

    assert_eq!(
        database
            .ingest(
                "tenant-public-replication",
                "seed-head",
                crate::engine::tests::input(),
            )
            .unwrap()
            .commit_seq,
        1
    );
    let seed_manifest = database.backup(&backup_path).unwrap();
    assert_eq!(seed_manifest.commit_seq, 1);
    let enable = source_enable_request(backup_path.clone());
    let initial = database.enable_replication_source(enable.clone()).unwrap();
    assert_eq!(initial.seed_base_commit_seq, 1);
    assert_eq!(initial.exported_head, 1);
    assert_eq!(database.replication_source_status().unwrap(), initial);
    assert_eq!(
        database.enable_replication_source(enable.clone()).unwrap(),
        initial
    );

    let conflicting = ReplicationSourceEnableRequest {
        source_id: SourceId::parse("encrypted-public-conflict").unwrap(),
        ..enable
    };
    assert!(matches!(
        database.enable_replication_source(conflicting),
        Err(Error::CodedConflict { ref code, .. }) if code == "REPLICATION_SOURCE_CONFLICT"
    ));
    assert_eq!(database.replication_source_status().unwrap(), initial);

    let mut batches = Vec::new();
    for (ordinal, encoding) in [
        ReplicationExportEncoding::raw(),
        ReplicationExportEncoding::adaptive_lz4_fast(),
        ReplicationExportEncoding::adaptive_zstd_level1(),
    ]
    .into_iter()
    .enumerate()
    {
        let sequence = u64::try_from(ordinal).unwrap() + 2;
        let mut input = crate::engine::tests::input();
        input.subject = format!("entity:public-replication-{sequence}");
        assert_eq!(
            database
                .ingest(
                    "tenant-public-replication",
                    &format!("public-replication-{sequence}"),
                    input,
                )
                .unwrap()
                .commit_seq,
            sequence
        );
        if sequence == 2 {
            let anchor_before = database
                .runtime
                .encrypted_checkpoint_anchor_for_test()
                .unwrap();
            assert!(matches!(
                database.checkpoint(
                    EncryptedCheckpointOptions {
                        mode: EncryptedCheckpointMode::Advance,
                        deadline: deadline(),
                    },
                    &AtomicBool::new(false),
                ),
                Err(Error::CodedConflict { ref code, .. })
                    if code == "ENCRYPTED_REPLICATION_EXPORT_REQUIRED"
            ));
            assert_eq!(
                database
                    .runtime
                    .encrypted_checkpoint_anchor_for_test()
                    .unwrap(),
                anchor_before
            );
        }
        let batch = database
            .export_replication_package(public_request(encoding), deadline())
            .unwrap()
            .unwrap();
        assert_eq!(batch.first_commit_seq, sequence);
        assert_eq!(batch.last_commit_seq, sequence);
        assert_eq!(batch.record_count, 1);
        batches.push(batch);
    }
    assert!(
        database
            .export_replication_package(
                public_request(ReplicationExportEncoding::raw()),
                deadline(),
            )
            .unwrap()
            .is_none()
    );
    let before_reopen = database.replication_source_status().unwrap();
    assert_eq!(before_reopen.exported_head, 4);

    let checkpoint = database
        .checkpoint(
            EncryptedCheckpointOptions {
                mode: EncryptedCheckpointMode::Advance,
                deadline: deadline(),
            },
            &AtomicBool::new(false),
        )
        .unwrap();
    assert_eq!(checkpoint.checkpoint_seq, Some(4));
    let source_backup = database.backup(&rejected_backup).unwrap();
    assert_eq!(source_backup.commit_seq, 4);
    let replication = source_backup.encrypted_replication.as_ref().unwrap();
    assert_eq!(
        replication.mode(),
        cognivium_backup_local::EncryptedReplicationBackupMode::RetainedInventory
    );
    assert_eq!(replication.available_after(), 1);
    assert_eq!(
        source_backup
            .files
            .keys()
            .filter(|name| name.starts_with("replication-encrypted/"))
            .count(),
        14
    );
    drop(database);

    let database = open_owned_database(config.clone(), provider.clone());
    assert_eq!(database.replication_source_status().unwrap(), before_reopen);
    assert!(
        database
            .export_replication_package(
                public_request(ReplicationExportEncoding::raw()),
                deadline(),
            )
            .unwrap()
            .is_none()
    );
    let mut input = crate::engine::tests::input();
    input.subject = "entity:public-replication-after-reopen".into();
    assert_eq!(
        database
            .ingest(
                "tenant-public-replication",
                "public-replication-after-reopen",
                input,
            )
            .unwrap()
            .commit_seq,
        5
    );
    let after_reopen = database
        .export_replication_package(public_request(ReplicationExportEncoding::raw()), deadline())
        .unwrap()
        .unwrap();
    assert_eq!(after_reopen.first_commit_seq, 5);
    batches.push(after_reopen);
    assert_eq!(
        database.replication_source_status().unwrap().exported_head,
        5
    );
    drop(database);

    let physical_memory = SharedMemoryBudget::new(256 * 1024 * 1024);
    let store = EncryptedPackageStore::open(
        root.path().join("replication-encrypted"),
        standalone_operation_io(),
        config.encrypted_replication.storage,
        provider,
        DATABASE_ID,
        SECURITY_DOMAIN,
        KEY_ID.into(),
        physical_memory.clone(),
        deadline(),
    )
    .unwrap();
    let source =
        EncryptedSourceControl::open(store.clone(), vec![KEY_ID.into()], hook_digest, deadline())
            .unwrap();
    let package_source = source.package_source(deadline()).unwrap();
    let decode_memory = SharedMemoryBudget::new(16 * 1024 * 1024);
    for batch in &batches {
        let mut count = 0_u64;
        visit_verified_package(
            &package_source,
            batch,
            &decode_memory,
            deadline(),
            |sequence, payload| {
                let record: crate::model::DurableRecord =
                    serde_json::from_slice(payload).map_err(|error| {
                        cognivium_common::StableError::new(
                            "TEST_REPLICATION_RECORD",
                            error.to_string(),
                        )
                    })?;
                assert_eq!(sequence, record.commit_seq());
                assert_eq!(serde_json::to_vec(&record).unwrap(), payload);
                count += 1;
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(count, batch.record_count);
    }
    drop(package_source);
    drop(source);
    drop(store);
    assert_eq!(decode_memory.usage().used, 0);
    assert_eq!(physical_memory.usage().used, 0);
}

#[test]
fn public_retention_registers_acknowledges_and_reopens_without_trusting_request_digest() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup_parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let restore_parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let seed_backup = backup_parent.path().join("retention-seed");
    let retained_backup = backup_parent.path().join("retention-full");
    let reclaimed_backup = backup_parent.path().join("retention-reclaimed");
    let restored_root = restore_parent.path().join("retention-restored");
    let reclaimed_restored_root = restore_parent.path().join("retention-reclaimed-restored");
    let provider = Arc::new(Provider::default());
    let (config, _) = owned_config(root.path(), true);
    let database = open_owned_database(config.clone(), provider.clone());
    database
        .ingest(
            "tenant-retention",
            "retention-seed",
            crate::engine::tests::input(),
        )
        .unwrap();
    database.backup(&seed_backup).unwrap();
    database
        .enable_replication_source(source_enable_request(seed_backup))
        .unwrap();

    let mut batches = Vec::new();
    for sequence in 2..=3 {
        let mut input = crate::engine::tests::input();
        input.subject = format!("entity:retention-{sequence}");
        database
            .ingest("tenant-retention", &format!("retention-{sequence}"), input)
            .unwrap();
        batches.push(
            database
                .export_replication_package(
                    public_request(ReplicationExportEncoding::raw()),
                    deadline(),
                )
                .unwrap()
                .unwrap(),
        );
    }
    let replica_a = ReplicaId::parse("encrypted-replica-a").unwrap();
    let replica_b = ReplicaId::parse("encrypted-replica-b").unwrap();
    database
        .register_replication_replica(replica_a.clone())
        .unwrap();
    let registered = database
        .register_replication_replica(replica_b.clone())
        .unwrap();
    assert_eq!(
        (
            registered.required_replicas,
            registered.acknowledged_replicas
        ),
        (2, 0)
    );
    database
        .acknowledge_replication_replica(acknowledgement(&batches[1], replica_a, 1))
        .unwrap();
    let ready = database
        .acknowledge_replication_replica(acknowledgement(&batches[0], replica_b.clone(), 1))
        .unwrap();
    assert_eq!(ready.reclamation_floor, Some(2));
    let mut invented = acknowledgement(&batches[1], replica_b.clone(), 2);
    invented.last_package_digest = Digest::blake3(b"invented-request-digest");
    assert!(matches!(
        database.acknowledge_replication_replica(invented),
        Err(Error::CodedConflict { ref code, .. }) if code == "REPLICATION_ACK_PROOF"
    ));
    let retained_manifest = database.backup(&retained_backup).unwrap();
    assert!(
        retained_manifest
            .files
            .contains_key("replication-encrypted/RETENTION.head.enc")
    );
    assert_eq!(
        retained_manifest
            .files
            .keys()
            .filter(|name| name.starts_with("replication-encrypted/"))
            .count(),
        11
    );
    drop(database);

    let (restored_config, _) = owned_config(&restored_root, true);
    EncryptedDatabase::restore(
        &retained_backup,
        restored_config.clone(),
        DatabaseRuntime::default()
            .with_encryption_key_provider(provider.clone())
            .unwrap(),
    )
    .unwrap();
    let restored = open_owned_database(restored_config, provider.clone());
    let restored_retention = restored.replication_retention_status().unwrap();
    assert_eq!(
        (
            restored_retention.required_replicas,
            restored_retention.acknowledged_replicas,
            restored_retention.reclamation_floor,
        ),
        (2, 0, None)
    );
    drop(restored);

    let reopened = open_owned_database(config.clone(), provider.clone());
    assert_eq!(reopened.replication_retention_status().unwrap(), ready);
    let advanced = reopened
        .acknowledge_replication_replica(acknowledgement(&batches[1], replica_b, 2))
        .unwrap();
    assert_eq!(advanced.reclamation_floor, Some(3));
    let source_before_reclamation = reopened.replication_source_status().unwrap();
    let reclaimed = reopened.reclaim_replication_packages().unwrap();
    assert_eq!(
        (reclaimed.floor, reclaimed.packages, reclaimed.payload_bytes,),
        (2, 1, batches[0].payload_bytes)
    );
    assert_eq!(
        reopened.replication_source_status().unwrap(),
        source_before_reclamation
    );
    let reclaimed_manifest = reopened.backup(&reclaimed_backup).unwrap();
    assert_eq!(
        reclaimed_manifest
            .files
            .keys()
            .filter(|name| name.starts_with("replication-encrypted/"))
            .count(),
        7
    );
    let (reclaimed_restored_config, _) = owned_config(&reclaimed_restored_root, true);
    EncryptedDatabase::restore(
        &reclaimed_backup,
        reclaimed_restored_config.clone(),
        DatabaseRuntime::default()
            .with_encryption_key_provider(provider.clone())
            .unwrap(),
    )
    .unwrap();
    let reclaimed_restored = open_owned_database(reclaimed_restored_config, provider.clone());
    let reset = reclaimed_restored.replication_retention_status().unwrap();
    assert_eq!(
        (
            reset.required_replicas,
            reset.acknowledged_replicas,
            reset.reclamation_floor,
        ),
        (2, 0, None)
    );
    drop(reclaimed_restored);
    drop(reopened);

    let reopened = open_owned_database(config.clone(), provider.clone());
    assert_eq!(reopened.replication_retention_status().unwrap(), advanced);
    let dependencies = reopened.key_dependency_snapshot().unwrap();
    assert_eq!(dependencies.replication_source_head_historical_objects, 0);
    assert_eq!(
        dependencies.replication_retention_head_historical_objects,
        0
    );
    assert_eq!(dependencies.replication_catalog_historical_objects, 0);
    assert_eq!(
        dependencies.replication_package_manifest_historical_objects,
        0
    );
    assert_eq!(
        dependencies.replication_package_payload_historical_objects,
        0
    );
    assert!(dependencies.replication_retirement_ready);
    assert_eq!(
        reopened
            .checkpoint(
                EncryptedCheckpointOptions {
                    mode: EncryptedCheckpointMode::Advance,
                    deadline: deadline(),
                },
                &AtomicBool::new(false),
            )
            .unwrap()
            .checkpoint_seq,
        Some(3)
    );
    drop(reopened);
    let inspected = EncryptedDatabase::inspect_key_dependencies(
        config,
        DatabaseRuntime::default()
            .with_encryption_key_provider(provider)
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        (
            inspected.replication_source_head_historical_objects,
            inspected.replication_retention_head_historical_objects,
            inspected.replication_catalog_historical_objects,
            inspected.replication_package_manifest_historical_objects,
            inspected.replication_package_payload_historical_objects,
            inspected.replication_retirement_ready,
        ),
        (0, 0, 0, 0, 0, true)
    );
}

#[cfg(feature = "fault-injection")]
#[test]
fn key_dependency_double_capture_rejects_replication_authority_change_and_retries() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup_parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let seed_backup = backup_parent.path().join("seed");
    let provider = Arc::new(Provider::default());
    let (mut config, _) = owned_config(root.path(), true);
    let faults = EncryptedKeyDependencyAuditFaultController::default();
    config.key_dependency_audit_faults = Some(faults.clone());
    let database = Arc::new(open_owned_database(config, provider));
    database.backup(&seed_backup).unwrap();
    database
        .enable_replication_source(source_enable_request(seed_backup))
        .unwrap();

    let pause = faults
        .arm_pause(EncryptedKeyDependencyAuditFaultPoint::AfterIndexScan)
        .unwrap();
    let auditor = {
        let database = database.clone();
        std::thread::spawn(move || database.key_dependency_snapshot())
    };
    pause.wait_until_hit(Duration::from_secs(30)).unwrap();
    database
        .register_replication_replica(ReplicaId::parse("audit-race-replica").unwrap())
        .unwrap();
    pause.release().unwrap();
    assert!(matches!(
        auditor.join().unwrap(),
        Err(Error::Backpressure { ref code, .. })
            if code == "ENCRYPTION_DEPENDENCY_AUDIT_STALE"
    ));

    let retry = database.key_dependency_snapshot().unwrap();
    assert_eq!(retry.replication_retention_head_historical_objects, 0);
    assert!(retry.replication_retirement_ready);
}

#[cfg(feature = "fault-injection")]
#[test]
fn key_dependency_double_capture_rejects_last_control_snapshot_drop_at_same_head() {
    let root = tempfile::tempdir().unwrap();
    let backup_parent = tempfile::tempdir().unwrap();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let seed_backup = backup_parent.path().join("seed");
        let (mut config, _) = owned_config(root.path(), true);
        let faults = EncryptedKeyDependencyAuditFaultController::default();
        config.key_dependency_audit_faults = Some(faults.clone());
        let database = Arc::new(open_owned_database(config, Arc::new(Provider::default())));
        database.backup(&seed_backup).unwrap();
        database
            .enable_replication_source(source_enable_request(seed_backup))
            .unwrap();
        let snapshot = database
            .runtime
            .capture_replication_control_for_test(deadline())
            .unwrap();
        let before = database.key_dependency_snapshot().unwrap();
        assert_eq!(before.replication_historical_control_snapshot_owners, 0);
        let pause = faults
            .arm_pause(EncryptedKeyDependencyAuditFaultPoint::AfterIndexScan)
            .unwrap();
        let auditor = {
            let database = database.clone();
            std::thread::spawn(move || database.key_dependency_snapshot())
        };
        let hit = pause.wait_until_hit(Duration::from_secs(30));
        drop(snapshot);
        let released = pause.release();
        let audited = auditor.join().unwrap();
        hit.unwrap();
        released.unwrap();
        assert!(matches!(audited, Err(Error::Backpressure { ref code, .. })
            if code == "ENCRYPTION_DEPENDENCY_AUDIT_STALE"));
        assert_eq!(
            database.key_dependency_snapshot().unwrap(),
            before,
            "only the private last-drop epoch changed; head and all report facts stay equal"
        );
    }));
    if let Err(panic) = result {
        eprintln!("FAILED_CONTROL_SNAPSHOT_ROOT={}", root.keep().display());
        eprintln!(
            "FAILED_CONTROL_SNAPSHOT_ROOT={}",
            backup_parent.keep().display()
        );
        std::panic::resume_unwind(panic);
    }
}

#[cfg(feature = "fault-injection")]
#[test]
fn key_dependency_double_capture_rejects_catalog_range_last_drop_while_control_clone_lives() {
    let root = tempfile::tempdir().unwrap();
    let backups = tempfile::tempdir().unwrap();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let seed = backups.path().join("seed");
        let (mut config, _) = owned_config(root.path(), true);
        let faults = EncryptedKeyDependencyAuditFaultController::default();
        config.key_dependency_audit_faults = Some(faults.clone());
        let database = Arc::new(open_owned_database(config, Arc::new(Provider::default())));
        database.backup(&seed).unwrap();
        database
            .enable_replication_source(source_enable_request(seed))
            .unwrap();
        database
            .ingest("tenant-range-audit", "one", crate::engine::tests::input())
            .unwrap();
        database
            .export_replication_package(
                public_request(ReplicationExportEncoding::raw()),
                deadline(),
            )
            .unwrap()
            .unwrap();
        let owned = database
            .runtime
            .capture_replication_catalog_for_test(deadline())
            .unwrap();
        assert_eq!(owned.entry_count(), 1);
        let controls = owned.control_snapshot();
        let before = database.key_dependency_snapshot().unwrap();
        assert_eq!(before.replication_historical_catalog_snapshot_owners, 0);
        let pause = faults
            .arm_pause(EncryptedKeyDependencyAuditFaultPoint::AfterIndexScan)
            .unwrap();
        let auditor = {
            let database = database.clone();
            std::thread::spawn(move || database.key_dependency_snapshot())
        };
        let hit = pause.wait_until_hit(Duration::from_secs(30));
        drop(owned);
        let released = pause.release();
        let audited = auditor.join().unwrap();
        hit.unwrap();
        released.unwrap();
        assert!(
            matches!(audited,Err(Error::Backpressure{ref code,..}) if code=="ENCRYPTION_DEPENDENCY_AUDIT_STALE")
        );
        assert_eq!(
            database.key_dependency_snapshot().unwrap(),
            before,
            "same head/public facts and live original Control; only range ownership epoch changed"
        );
        drop(controls);
    }));
    if let Err(panic) = result {
        eprintln!("FAILED_ENCRYPTED_LOCAL_ROOT={}", root.keep().display());
        eprintln!("FAILED_ENCRYPTED_LOCAL_ROOT={}", backups.keep().display());
        std::panic::resume_unwind(panic);
    }
}

#[test]
fn configured_source_retained_backup_restores_full_inventory_and_continues_export() {
    if run_restore_fault_child_if_requested() {
        return;
    }
    let source_root = owned_backup::Root::new();
    let backup_parent = owned_backup::Root::new();
    let seed_backup = backup_parent.path().join("seed");
    let tail_backup = backup_parent.path().join("tail");
    let target_parent = owned_backup::Root::new();
    let target_root = target_parent.path().join("restored");
    let provider = Arc::new(Provider::default());
    let (source_config, _) = owned_config(source_root.path(), true);
    let source = open_owned_database(source_config.clone(), provider.clone());
    assert_eq!(
        source
            .ingest("tenant-tail-restore", "seed", crate::engine::tests::input(),)
            .unwrap()
            .commit_seq,
        1
    );
    source.backup(&seed_backup).unwrap();
    source
        .enable_replication_source(source_enable_request(seed_backup))
        .unwrap();
    for sequence in 2..=3 {
        let mut input = crate::engine::tests::input();
        input.subject = format!("entity:tail-restore-{sequence}");
        assert_eq!(
            source
                .ingest("tenant-tail-restore", &format!("export-{sequence}"), input,)
                .unwrap()
                .commit_seq,
            sequence
        );
        let batch = source
            .export_replication_package(
                public_request(ReplicationExportEncoding::raw()),
                deadline(),
            )
            .unwrap()
            .unwrap();
        assert_eq!(
            (batch.first_commit_seq, batch.last_commit_seq),
            (sequence, sequence)
        );
    }
    let expected_status = source.replication_source_status().unwrap();
    let manifest = source.backup(&tail_backup).unwrap();
    assert_eq!(manifest.commit_seq, 3);
    let metadata = manifest.encrypted_replication.as_ref().unwrap();
    assert_eq!(
        metadata.mode(),
        cognivium_backup_local::EncryptedReplicationBackupMode::RetainedInventory
    );
    assert_eq!(metadata.available_after(), 1);
    assert_eq!(
        manifest
            .files
            .keys()
            .filter(|name| name.starts_with("replication-encrypted/"))
            .count(),
        10
    );
    drop(source);

    let (target_config, _) = owned_config(&target_root, true);
    let manifest_path = tail_backup.join(cognivium_backup_local::MANIFEST);
    let manifest_bytes = fs::read(&manifest_path).unwrap();
    let mut mismatched_manifest: serde_json::Value =
        serde_json::from_slice(&manifest_bytes).unwrap();
    mismatched_manifest["encrypted_replication"]["available_after"] =
        serde_json::json!(metadata.available_after() + 1);
    fs::write(
        &manifest_path,
        serde_json::to_vec(&mismatched_manifest).unwrap(),
    )
    .unwrap();
    let rejected_runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider.clone())
        .unwrap();
    assert!(
        EncryptedDatabase::restore(&tail_backup, target_config.clone(), rejected_runtime,).is_err()
    );
    assert!(!target_root.exists());
    fs::write(&manifest_path, &manifest_bytes).unwrap();
    let mut mismatched_mode: serde_json::Value =
        serde_json::from_slice(&fs::read(&manifest_path).unwrap()).unwrap();
    mismatched_mode["encrypted_replication"]["mode"] = serde_json::json!("tail_only");
    fs::write(
        &manifest_path,
        serde_json::to_vec(&mismatched_mode).unwrap(),
    )
    .unwrap();
    let rejected_runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider.clone())
        .unwrap();
    assert!(
        EncryptedDatabase::restore(&tail_backup, target_config.clone(), rejected_runtime,).is_err()
    );
    assert!(!target_root.exists());
    fs::write(&manifest_path, &manifest_bytes).unwrap();

    const RESTORE_TEST_NAME: &str = concat!(
        "engine::encrypted_database::replication_export_tests::",
        "configured_source_retained_backup_restores_full_inventory_and_continues_export"
    );
    const RESTORE_ACTIONS: &[(&str, Option<i32>, Option<i32>)] = &[
        ("error", Some(85), None),
        ("panic", Some(101), None),
        ("term", None, Some(15)),
        ("kill", None, Some(9)),
    ];
    let fault_targets = owned_backup::Root::new();
    for phase in ["published_staging", "plain_staging", "writable_staging"] {
        for (action, expected_code, expected_signal) in RESTORE_ACTIONS {
            let fault_target = fault_targets.path().join(format!("{phase}-{action}"));
            let output = Command::new(std::env::current_exe().unwrap())
                .arg("--exact")
                .arg(RESTORE_TEST_NAME)
                .arg("--nocapture")
                .arg("--test-threads=1")
                .env(RESTORE_FAULT_CHILD_BACKUP_ENV, &tail_backup)
                .env(RESTORE_FAULT_CHILD_TARGET_ENV, &fault_target)
                .env("COGNIVIUM_ENCRYPTED_RESTORE_PROCESS_EXIT_AT", phase)
                .env("COGNIVIUM_ENCRYPTED_RESTORE_PROCESS_ACTION", action)
                .output()
                .unwrap();
            assert_eq!(
                output.status.code(),
                *expected_code,
                "phase={phase} action={action} stderr={}",
                String::from_utf8_lossy(&output.stderr)
            );
            assert_eq!(
                output.status.signal(),
                *expected_signal,
                "phase={phase} action={action} stderr={}",
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(!fault_target.exists(), "phase={phase} action={action}");
            let staging = fault_targets.path().join(format!(
                ".cognivium-restore-{}",
                blake3::hash(fault_target.file_name().unwrap().as_encoded_bytes())
            ));
            assert!(staging.is_dir(), "phase={phase} action={action}");
            assert_eq!(
                staging.join(cognivium_backup_local::MANIFEST).exists(),
                phase == "published_staging",
                "phase={phase} action={action}"
            );

            let (fault_config, _) = owned_config(&fault_target, true);
            let resume_runtime = DatabaseRuntime::default()
                .with_encryption_key_provider(provider.clone())
                .unwrap();
            assert_eq!(
                EncryptedDatabase::restore(&tail_backup, fault_config.clone(), resume_runtime,)
                    .unwrap(),
                manifest,
                "phase={phase} action={action}"
            );
            assert!(!staging.exists());
            let reopened = open_owned_database(fault_config, provider.clone());
            assert_eq!(
                reopened.replication_source_status().unwrap(),
                expected_status,
                "phase={phase} action={action}"
            );
            drop(reopened);
        }
    }

    let restore_runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider.clone())
        .unwrap();
    let restored_manifest =
        EncryptedDatabase::restore(&tail_backup, target_config.clone(), restore_runtime).unwrap();
    assert_eq!(restored_manifest, manifest);
    let finalize_runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider.clone())
        .unwrap();
    assert_eq!(
        EncryptedDatabase::finalize_restore(&tail_backup, target_config.clone(), finalize_runtime,)
            .unwrap(),
        manifest
    );
    assert_eq!(
        fs::read_dir(target_root.join("replication-encrypted/packages"))
            .unwrap()
            .count(),
        2
    );
    assert_eq!(
        fs::read_dir(target_root.join("replication-encrypted/catalog"))
            .unwrap()
            .count(),
        2
    );

    let restored = open_owned_database(target_config.clone(), provider.clone());
    assert_eq!(
        restored.replication_source_status().unwrap(),
        expected_status
    );
    assert!(
        restored
            .export_replication_package(
                public_request(ReplicationExportEncoding::raw()),
                deadline(),
            )
            .unwrap()
            .is_none()
    );
    let mut input = crate::engine::tests::input();
    input.subject = "entity:tail-restore-continued".into();
    assert_eq!(
        restored
            .ingest("tenant-tail-restore", "continued", input)
            .unwrap()
            .commit_seq,
        4
    );
    let continued = restored
        .export_replication_package(public_request(ReplicationExportEncoding::raw()), deadline())
        .unwrap()
        .unwrap();
    assert_eq!(
        (continued.first_commit_seq, continued.last_commit_seq),
        (4, 4)
    );
    let continued_status = restored.replication_source_status().unwrap();
    let second_backup = backup_parent.path().join("restored-tail");
    assert_eq!(
        restored
            .backup(&second_backup)
            .unwrap()
            .encrypted_replication
            .unwrap()
            .available_after(),
        1
    );
    drop(restored);

    let reopened = open_owned_database(target_config.clone(), provider.clone());
    assert_eq!(
        reopened.replication_source_status().unwrap(),
        continued_status
    );
    drop(reopened);

    let physical_memory = SharedMemoryBudget::new(256 * 1024 * 1024);
    let store = EncryptedPackageStore::open(
        target_root.join("replication-encrypted"),
        standalone_operation_io(),
        target_config.encrypted_replication.storage,
        provider,
        DATABASE_ID,
        SECURITY_DOMAIN,
        KEY_ID.into(),
        physical_memory.clone(),
        deadline(),
    )
    .unwrap();
    let hook = target_config
        .hook_trust_snapshot
        .as_ref()
        .unwrap()
        .canonical_digest()
        .unwrap();
    let control =
        EncryptedSourceControl::open(store.clone(), vec![KEY_ID.into()], hook, deadline()).unwrap();
    let packages = control.package_source(deadline()).unwrap();
    assert_eq!(packages.next_batch(1).unwrap().unwrap().first_commit_seq, 2);
    assert_eq!(packages.next_batch(2).unwrap().unwrap().first_commit_seq, 3);
    assert_eq!(packages.next_batch(3).unwrap(), Some(continued));
    drop(packages);
    drop(control);
    drop(store);
    assert_eq!(physical_memory.usage().used, 0);
}

#[test]
fn partial_store_reopens_without_authority_and_can_retry_public_enable() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup_parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let seed_backup = backup_parent.path().join("seed");
    let pending_backup = backup_parent.path().join("pending-backup");
    let provider = Arc::new(Provider::default());
    let (mut config, _) = owned_config(root.path(), true);
    config.encrypted_replication.control_memory_hard_bytes =
        minimum_encrypted_replication_control_memory_hard_bytes(
            config.encrypted_replication.storage,
        )
        .unwrap();
    let database = open_owned_database(config.clone(), provider.clone());
    database.backup(&seed_backup).unwrap();
    let (operation_io, _) = observed_io(&database);
    let memory = SharedMemoryBudget::new(config.encrypted_replication.control_memory_hard_bytes);
    let store = EncryptedPackageStore::open(
        root.path().join("replication-encrypted"),
        operation_io,
        config.encrypted_replication.storage,
        provider.clone(),
        DATABASE_ID,
        SECURITY_DOMAIN,
        KEY_ID.into(),
        memory.clone(),
        deadline(),
    )
    .unwrap();
    drop(store);
    assert_eq!(memory.usage().used, 0);
    drop(database);

    let database = open_owned_database(config, provider);
    assert!(matches!(
        database.replication_source_status(),
        Err(Error::CodedConflict { ref code, .. }) if code == "REPLICATION_NOT_CONFIGURED"
    ));
    assert_eq!(database.backup(&pending_backup).unwrap().commit_seq, 0);
    assert!(
        database
            .checkpoint(
                EncryptedCheckpointOptions {
                    mode: EncryptedCheckpointMode::Advance,
                    deadline: deadline(),
                },
                &AtomicBool::new(false),
            )
            .unwrap()
            .checkpoint_seq
            .is_none()
    );
    let status = database
        .enable_replication_source(source_enable_request(seed_backup))
        .unwrap();
    assert_eq!(status.seed_base_commit_seq, 0);
    assert_eq!(status.exported_head, 0);
}

#[test]
fn missing_snapshot_and_stale_seed_fail_before_source_root_creation() {
    let missing_root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let missing_backup_parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let missing_backup = missing_backup_parent.path().join("seed");
    let missing_provider = Arc::new(Provider::default());
    let (missing_config, _) = owned_config(missing_root.path(), false);
    let missing = open_owned_database(missing_config, missing_provider);
    missing.backup(&missing_backup).unwrap();
    assert!(matches!(
        missing.enable_replication_source(source_enable_request(missing_backup)),
        Err(Error::CodedConflict { ref code, .. }) if code == "HOOK_TRUST_SNAPSHOT_REQUIRED"
    ));
    assert!(!missing_root.path().join("replication-encrypted").exists());

    let stale_root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let stale_backup_parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let stale_backup = stale_backup_parent.path().join("seed");
    let stale_provider = Arc::new(Provider::default());
    let (stale_config, _) = owned_config(stale_root.path(), true);
    let stale = open_owned_database(stale_config, stale_provider);
    stale.backup(&stale_backup).unwrap();
    stale
        .ingest(
            "tenant-public-replication",
            "stale-seed-head",
            crate::engine::tests::input(),
        )
        .unwrap();
    assert!(matches!(
        stale.enable_replication_source(source_enable_request(stale_backup)),
        Err(Error::CodedConflict { ref code, .. }) if code == "REPLICATION_SEED_HEAD"
    ));
    assert!(!stale_root.path().join("replication-encrypted").exists());
}

#[test]
fn existing_partial_source_requires_snapshot_and_unknown_members_fail_reopen() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let provider = Arc::new(Provider::default());
    let (config, _) = owned_config(root.path(), true);
    let database = open_owned_database(config.clone(), provider.clone());
    let (operation_io, _) = observed_io(&database);
    let memory = SharedMemoryBudget::new(config.encrypted_replication.control_memory_hard_bytes);
    let store = EncryptedPackageStore::open(
        root.path().join("replication-encrypted"),
        operation_io,
        config.encrypted_replication.storage,
        provider.clone(),
        DATABASE_ID,
        SECURITY_DOMAIN,
        KEY_ID.into(),
        memory.clone(),
        deadline(),
    )
    .unwrap();
    drop(store);
    drop(database);
    assert_eq!(memory.usage().used, 0);

    let mut without_snapshot = config.clone();
    without_snapshot.hook_trust_snapshot = None;
    let error = open_owned_database_error(
        without_snapshot,
        provider.clone(),
        "partial encrypted source without Hook snapshot must fail reopen",
    );
    assert!(matches!(
        error,
        Error::CodedConflict { ref code, .. } if code == "HOOK_TRUST_SNAPSHOT_REQUIRED"
    ));
    let source_root = root.path().join("replication-encrypted");
    assert!(source_root.join("LOCK").is_file());
    assert!(source_root.join("packages").is_dir());
    assert!(!source_root.join("SOURCE.head.enc").exists());

    let unknown = source_root.join("UNKNOWN");
    fs::write(&unknown, b"untrusted-owner-member").unwrap();
    let error = open_owned_database_error(
        config,
        provider,
        "unknown encrypted source member must fail reopen",
    );
    assert!(matches!(error, Error::Corruption { .. }));
    assert!(unknown.is_file());
}

#[test]
fn foreign_backup_identity_fails_before_source_root_creation() {
    let target_root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let foreign_root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup_parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup = backup_parent.path().join("foreign-seed");
    let provider = Arc::new(Provider::default());
    let (target_config, _) = owned_config(target_root.path(), true);
    let target = open_owned_database(target_config, provider.clone());
    let (mut foreign_config, _) = owned_config(foreign_root.path(), true);
    foreign_config.encryption =
        Some(DatabaseEncryptionConfig::new([123; 16], SECURITY_DOMAIN, KEY_ID).unwrap());
    let foreign = open_owned_database(foreign_config, provider);
    foreign.backup(&backup).unwrap();

    assert!(
        target
            .enable_replication_source(source_enable_request(backup))
            .is_err()
    );
    assert!(!target_root.path().join("replication-encrypted").exists());
}

#[test]
fn authenticated_source_ahead_of_durable_head_fails_database_reopen() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let provider = Arc::new(Provider::default());
    let (config, hook_digest) = owned_config(root.path(), true);
    let database = open_owned_database(config.clone(), provider.clone());
    let source = source_control_with_seed(
        &database,
        provider.clone(),
        hook_digest.unwrap(),
        ReplicationSeed {
            lineage_id: LineageId::parse("encrypted-ahead-lineage").unwrap(),
            source_id: SourceId::parse("encrypted-ahead-source").unwrap(),
            term: 1,
            base_commit_seq: 1,
            backup_manifest_digest: Digest::blake3(b"encrypted-ahead-seed"),
        },
    );
    drop(source);
    drop(database);

    let error = open_owned_database_error(
        config,
        provider,
        "source ahead of the durable database head must fail reopen",
    );
    assert!(matches!(error, Error::Corruption { .. }));
}

#[test]
fn corrupted_durable_source_head_fails_database_reopen() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup_parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup = backup_parent.path().join("seed");
    let provider = Arc::new(Provider::default());
    let (config, _) = owned_config(root.path(), true);
    let database = open_owned_database(config.clone(), provider.clone());
    database.backup(&backup).unwrap();
    database
        .enable_replication_source(source_enable_request(backup))
        .unwrap();
    drop(database);

    let head = root
        .path()
        .join("replication-encrypted")
        .join("SOURCE.head.enc");
    let mut bytes = fs::read(&head).unwrap();
    bytes[0] ^= 0x80;
    fs::write(&head, bytes).unwrap();
    let error = open_owned_database_error(
        config,
        provider,
        "corrupted encrypted source head must fail reopen",
    );
    assert!(matches!(error, Error::Corruption { .. }));
}

#[test]
fn engine_exports_three_codecs_with_one_observed_wal_and_publication_account() {
    let (_root, provider, database, hook_digest) = open_database(true);
    let source = source_control(&database, provider.clone(), hook_digest.unwrap());
    let export_memory = SharedMemoryBudget::new(TEST_EXPORT_MEMORY_BYTES);

    for (ordinal, encoding) in [
        ReplicationExportEncoding::raw(),
        ReplicationExportEncoding::adaptive_lz4_fast(),
        ReplicationExportEncoding::adaptive_zstd_level1(),
    ]
    .into_iter()
    .enumerate()
    {
        let commit_seq = u64::try_from(ordinal).unwrap() + 1;
        let mut input = crate::engine::tests::input();
        input.subject = format!("entity:replication-{commit_seq}");
        assert_eq!(
            database
                .ingest(
                    "tenant-replication",
                    &format!("replication-{commit_seq}"),
                    input,
                )
                .unwrap()
                .commit_seq,
            commit_seq
        );

        let (operation_io, observer) = observed_io(&database);
        let receipt = database
            .runtime
            .export_encrypted_replication_package(
                &source,
                &export_memory,
                &operation_io,
                request(encoding),
                deadline(),
            )
            .unwrap()
            .unwrap();
        let io = observer.seal().unwrap();
        assert!(io.completed_read_bytes > 0);
        assert!(io.completed_write_bytes > 0);
        assert_eq!(receipt.batch().first_commit_seq, commit_seq);
        assert_eq!(receipt.batch().last_commit_seq, commit_seq);
        assert_eq!(receipt.batch().record_count, 1);

        let package_source = source.package_source(deadline()).unwrap();
        let decode_memory = SharedMemoryBudget::new(16 * 1024 * 1024);
        let mut records = Vec::new();
        visit_verified_package(
            &package_source,
            receipt.batch(),
            &decode_memory,
            deadline(),
            |sequence, payload| {
                let record: crate::model::DurableRecord =
                    serde_json::from_slice(payload).map_err(|error| {
                        cognivium_common::StableError::new(
                            "TEST_REPLICATION_RECORD",
                            error.to_string(),
                        )
                    })?;
                assert!(record.supported_format_pair());
                assert_eq!(sequence, record.commit_seq());
                assert_eq!(serde_json::to_vec(&record).unwrap(), payload);
                records.push(record);
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].commit_seq(), commit_seq);
        assert_eq!(source.state().unwrap().exported_head, commit_seq);
        assert_eq!(package_count(&source), ordinal + 1);
    }

    let (operation_io, observer) = observed_io(&database);
    assert!(
        database
            .runtime
            .export_encrypted_replication_package(
                &source,
                &export_memory,
                &operation_io,
                request(ReplicationExportEncoding::raw()),
                deadline(),
            )
            .unwrap()
            .is_none()
    );
    let io = observer.seal().unwrap();
    assert_eq!(io.completed_read_bytes, 0);
    assert_eq!(io.completed_write_bytes, 0);
    assert_eq!(package_count(&source), 3);
}

#[test]
fn canonical_memory_rejection_precedes_wal_io_kms_and_staging_and_allows_retry() {
    let (_root, provider, database, hook_digest) = open_database(true);
    let source = source_control(&database, provider.clone(), hook_digest.unwrap());
    assert_eq!(
        database
            .ingest(
                "tenant-replication",
                "memory-rejection",
                crate::engine::tests::input(),
            )
            .unwrap()
            .commit_seq,
        1
    );
    let kms_before = provider.generates.load(Ordering::SeqCst);
    let packages_before = package_count(&source);
    let tiny_memory = SharedMemoryBudget::new(MAX_REPLICATION_RECORD_BYTES as usize - 1);
    let (operation_io, observer) = observed_io(&database);
    let error = database
        .runtime
        .export_encrypted_replication_package(
            &source,
            &tiny_memory,
            &operation_io,
            request(ReplicationExportEncoding::raw()),
            deadline(),
        )
        .unwrap_err();
    assert!(matches!(
        error,
        Error::Backpressure { ref code, .. } if code == "MEMORY_BUDGET_EXCEEDED"
    ));
    let io = observer.seal().unwrap();
    assert_eq!(io.completed_read_bytes, 0);
    assert_eq!(io.completed_write_bytes, 0);
    assert_eq!(provider.generates.load(Ordering::SeqCst), kms_before);
    assert_eq!(package_count(&source), packages_before);
    assert_eq!(source.state().unwrap().exported_head, 0);

    let (operation_io, _) = observed_io(&database);
    let retry = database
        .runtime
        .export_encrypted_replication_package(
            &source,
            &SharedMemoryBudget::new(TEST_EXPORT_MEMORY_BYTES),
            &operation_io,
            request(ReplicationExportEncoding::raw()),
            deadline(),
        )
        .unwrap()
        .unwrap();
    assert_eq!(retry.batch().last_commit_seq, 1);
    assert_eq!(source.state().unwrap().exported_head, 1);
}

#[test]
fn owner_context_and_missing_hook_snapshot_fail_before_export_io_or_mutation() {
    let (_root, provider, database, hook_digest) = open_database(true);
    let wrong_source = source_control(
        &database,
        provider.clone(),
        Digest::blake3(b"wrong-hook-snapshot"),
    );
    database
        .ingest(
            "tenant-replication",
            "owner-mismatch",
            crate::engine::tests::input(),
        )
        .unwrap();
    let kms_before = provider.generates.load(Ordering::SeqCst);
    let (operation_io, observer) = observed_io(&database);
    assert!(matches!(
        database
            .runtime
            .export_encrypted_replication_package(
                &wrong_source,
                &SharedMemoryBudget::new(TEST_EXPORT_MEMORY_BYTES),
                &operation_io,
                request(ReplicationExportEncoding::raw()),
                deadline(),
            )
            .unwrap_err(),
        Error::Corruption { .. }
    ));
    let io = observer.seal().unwrap();
    assert_eq!(io.completed_read_bytes, 0);
    assert_eq!(io.completed_write_bytes, 0);
    assert_eq!(provider.generates.load(Ordering::SeqCst), kms_before);
    assert_eq!(package_count(&wrong_source), 0);
    assert_eq!(wrong_source.state().unwrap().exported_head, 0);
    assert!(hook_digest.is_some());
    drop(wrong_source);
    drop(database);

    let (_root, provider, database, hook_digest) = open_database(false);
    let source = source_control(
        &database,
        provider,
        Digest::blake3(b"unconfigured-hook-snapshot"),
    );
    assert!(hook_digest.is_none());
    let (operation_io, observer) = observed_io(&database);
    assert!(matches!(
        database
            .runtime
            .export_encrypted_replication_package(
                &source,
                &SharedMemoryBudget::new(TEST_EXPORT_MEMORY_BYTES),
                &operation_io,
                request(ReplicationExportEncoding::raw()),
                deadline(),
            )
            .unwrap_err(),
        Error::CodedConflict { ref code, .. } if code == "HOOK_TRUST_SNAPSHOT_REQUIRED"
    ));
    let io = observer.seal().unwrap();
    assert_eq!(io.completed_read_bytes, 0);
    assert_eq!(io.completed_write_bytes, 0);
    assert_eq!(package_count(&source), 0);
}

#[test]
fn retired_wal_requires_reseed_without_creating_a_package() {
    let (_root, provider, database, hook_digest) = open_database(true);
    database
        .ingest(
            "tenant-replication",
            "retired-wal",
            crate::engine::tests::input(),
        )
        .unwrap();
    let checkpoint = database
        .checkpoint(
            EncryptedCheckpointOptions {
                mode: EncryptedCheckpointMode::Advance,
                deadline: deadline(),
            },
            &AtomicBool::new(false),
        )
        .unwrap();
    assert_eq!(checkpoint.checkpoint_seq, Some(1));
    assert_eq!(
        checkpoint.wal.state,
        EncryptedCheckpointRetirementState::Complete
    );

    let source = source_control(&database, provider.clone(), hook_digest.unwrap());
    let kms_before = provider.generates.load(Ordering::SeqCst);
    let (operation_io, observer) = observed_io(&database);
    assert!(matches!(
        database
            .runtime
            .export_encrypted_replication_package(
                &source,
                &SharedMemoryBudget::new(TEST_EXPORT_MEMORY_BYTES),
                &operation_io,
                request(ReplicationExportEncoding::raw()),
                deadline(),
            )
            .unwrap_err(),
        Error::CodedConflict { ref code, .. } if code == "REPLICA_RESEED_REQUIRED"
    ));
    let io = observer.seal().unwrap();
    assert!(io.completed_read_bytes > 0);
    assert_eq!(io.completed_write_bytes, 0);
    assert_eq!(provider.generates.load(Ordering::SeqCst), kms_before);
    assert_eq!(package_count(&source), 0);
    assert_eq!(source.state().unwrap().exported_head, 0);
}
