use crate::engine::test_tempdir as tempfile;
use std::{
    fs::File,
    io::Read,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering},
    },
    time::Duration,
};
#[cfg(all(feature = "fault-injection", unix))]
use std::{os::unix::process::ExitStatusExt, process::Command};

use cognivium_common::Deadline;
use cognivium_envelope_crypto::{
    GeneratedDataKey, KMS_CONTEXT_BYTES, KeyProvider, KeyProviderError,
};
use cognivium_hook_ir::{HookTrustSnapshotV2, TrustHead, TrustLineage, TrustedKey, TrustedKeys};
use cognivium_replication_api::{LineageId, SourceId};
use cognivium_replication_local::{GenerationIntegrityPolicy, ReplicationExportEncoding};
use zeroize::Zeroizing;

use super::*;

const DATABASE_ID: [u8; 16] = [131; 16];
const SECURITY_DOMAIN: [u8; 16] = [132; 16];
const KEY_ID: &str = "kms://encrypted-managed-generation";
const HOOK_MARKER: &str = "hook:encrypted-managed-generation-sensitive-marker";
const RESOURCE_MARKER: &str = "urn:resource:encrypted-managed-generation-sensitive-marker";
const IDEMPOTENCY_MARKER: &str = "idempotency:encrypted-managed-generation-sensitive-marker";
const TEST_OPERATION_DEADLINE: Duration = Duration::from_secs(120);

#[derive(Default)]
struct Provider {
    next: AtomicU8,
    deny_decrypt: AtomicBool,
    decrypt_calls: AtomicUsize,
}

impl Provider {
    fn deny_decrypt(&self, denied: bool) {
        self.deny_decrypt.store(denied, Ordering::SeqCst);
    }

    fn generated_data_key_patterns(&self) -> Vec<Vec<u8>> {
        (1..=self.next.load(Ordering::SeqCst))
            .map(|value| vec![value; 32])
            .collect()
    }

    fn decrypt_calls(&self) -> usize {
        self.decrypt_calls.load(Ordering::SeqCst)
    }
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
        let value = self.next.fetch_add(1, Ordering::SeqCst).wrapping_add(1);
        GeneratedDataKey::new(KEY_ID.into(), vec![value], Zeroizing::new([value; 32]))
    }

    fn decrypt_data_key(
        &self,
        expected_key_id: &str,
        wrapped_key: &[u8],
        _context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        self.decrypt_calls.fetch_add(1, Ordering::SeqCst);
        if self.deny_decrypt.load(Ordering::SeqCst)
            || expected_key_id != KEY_ID
            || wrapped_key.len() != 1
        {
            return Err(KeyProviderError::AccessDenied);
        }
        Ok(Zeroizing::new([wrapped_key[0]; 32]))
    }
}

fn deadline() -> Deadline {
    Deadline::after(TEST_OPERATION_DEADLINE)
}

fn resource_deadline() -> Deadline {
    Deadline::after(Duration::from_secs(600))
}

fn runtime(provider: Arc<Provider>) -> DatabaseRuntime {
    DatabaseRuntime::default()
        .with_encryption_key_provider(provider)
        .unwrap()
}

fn snapshot() -> HookTrustSnapshotV2 {
    HookTrustSnapshotV2::new(TrustedKeys::default(), std::iter::empty::<TrustLineage>()).unwrap()
}

fn different_snapshot() -> HookTrustSnapshotV2 {
    const TENANT: &str = "tenant-encrypted-managed-different-snapshot";
    const KEY: &str = "encrypted-managed-different-snapshot-key";
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: TENANT.into(),
        key_id: KEY.into(),
        public_key: [0x53; 32],
    }])
    .unwrap();
    HookTrustSnapshotV2::new(
        roots.clone(),
        [TrustLineage::new(TENANT, KEY, vec![TrustHead::genesis(KEY)], &roots).unwrap()],
    )
    .unwrap()
}

fn config(root: &std::path::Path, access_mode: DatabaseAccessMode) -> DatabaseConfig {
    let mut config = DatabaseConfig::new(root).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    config.access_mode = access_mode;
    config.hook_trust_snapshot = Some(snapshot());
    config
        .encrypted_replication
        .storage
        .capacity_emergency_reserve_bytes = 0;
    config.encrypted_replication.export_memory_hard_bytes = 384 * 1024 * 1024;
    config.replication_install.generation_growth_reserve_bytes = 64 * 1024 * 1024;
    config.replication_generation.format =
        ReplicationGenerationFormat::V2(GenerationIntegrityPolicy::flat_v2());
    config
}

fn rotating_config(root: &std::path::Path, access_mode: DatabaseAccessMode) -> DatabaseConfig {
    let mut config = config(root, access_mode);
    config.wal.segment_bytes = 1024;
    config
}

fn seed_request(backup: std::path::PathBuf) -> ManagedReplicaSeedRequest {
    ManagedReplicaSeedRequest {
        backup_directory: backup,
        lineage_id: LineageId::parse("encrypted-managed-lineage").unwrap(),
        source_id: SourceId::parse("encrypted-managed-source").unwrap(),
        term: 1,
    }
}

fn enable_request(backup: std::path::PathBuf) -> ReplicationSourceEnableRequest {
    ReplicationSourceEnableRequest {
        backup_directory: backup,
        lineage_id: LineageId::parse("encrypted-managed-lineage").unwrap(),
        source_id: SourceId::parse("encrypted-managed-source").unwrap(),
        term: 1,
    }
}

fn export_request(encoding: ReplicationExportEncoding) -> ReplicationExportRequest {
    ReplicationExportRequest {
        last_commit_seq: None,
        target_page_bytes: 16 * 1024,
        maximum_pages: 64,
        maximum_payload_bytes: 16 * 1024 * 1024,
        encoding,
    }
}

fn named_files(root: &std::path::Path, name: &str) -> Vec<std::path::PathBuf> {
    fn visit(root: &std::path::Path, name: &str, files: &mut Vec<std::path::PathBuf>) {
        for entry in std::fs::read_dir(root).unwrap() {
            let entry = entry.unwrap();
            let file_type = entry.file_type().unwrap();
            assert!(!file_type.is_symlink());
            if file_type.is_dir() {
                visit(&entry.path(), name, files);
            } else if entry.file_name() == name {
                files.push(entry.path());
            }
        }
    }
    let mut files = Vec::new();
    visit(root, name, &mut files);
    files.sort();
    files
}

fn assert_tree_excludes(root: &std::path::Path, needles: &[Vec<u8>]) {
    const SCAN_BYTES: usize = 64 * 1024;
    const MAX_MARKER_BYTES: usize = 256;

    assert!(!needles.is_empty());
    assert!(
        needles
            .iter()
            .all(|needle| !needle.is_empty() && needle.len() <= MAX_MARKER_BYTES)
    );
    let overlap = needles.iter().map(Vec::len).max().unwrap() - 1;

    fn visit(root: &std::path::Path, needles: &[Vec<u8>], overlap: usize) {
        for entry in std::fs::read_dir(root).unwrap() {
            let entry = entry.unwrap();
            let file_type = entry.file_type().unwrap();
            assert!(!file_type.is_symlink());
            let name = entry.file_name();
            for needle in needles {
                assert!(
                    !name
                        .as_encoded_bytes()
                        .windows(needle.len())
                        .any(|window| window == needle),
                    "plaintext/key marker found in path {}",
                    entry.path().display()
                );
            }
            if file_type.is_dir() {
                visit(&entry.path(), needles, overlap);
                continue;
            }
            let mut file = File::open(entry.path()).unwrap();
            let mut buffer = [0_u8; SCAN_BYTES + MAX_MARKER_BYTES];
            let mut retained = 0;
            loop {
                let read = file
                    .read(&mut buffer[retained..retained + SCAN_BYTES])
                    .unwrap();
                if read == 0 {
                    break;
                }
                let available = retained + read;
                for needle in needles {
                    assert!(
                        !buffer[..available]
                            .windows(needle.len())
                            .any(|window| window == needle),
                        "plaintext/key marker found in {}",
                        entry.path().display()
                    );
                }
                retained = overlap.min(available);
                buffer.copy_within(available - retained..available, 0);
            }
        }
    }
    visit(root, needles, overlap);
}

fn current_bytes(root: &std::path::Path) -> Vec<u8> {
    std::fs::read(root.join("REPLICA-CURRENT")).unwrap()
}

fn seed_replica(
    root: &std::path::Path,
    backup: &std::path::Path,
    runtime: &DatabaseRuntime,
) -> DatabaseConfig {
    let replica = config(root, DatabaseAccessMode::ReadOnlyReplica);
    EncryptedDatabase::initialize_managed_replica_with_runtime(
        replica.clone(),
        seed_request(backup.to_path_buf()),
        runtime.clone(),
    )
    .unwrap();
    replica
}

#[test]
fn encrypted_managed_seed_and_incremental_install_publish_exact_generations() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let source_root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup_parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let replica_parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let seed_backup = backup_parent.path().join("seed");
    let replica_root = replica_parent.path().join("replica");
    let provider = Arc::new(Provider::default());
    let runtime = runtime(provider.clone());
    let source_config = rotating_config(source_root.path(), DatabaseAccessMode::ReadWrite);
    let source = EncryptedDatabase::open(source_config, runtime.clone()).unwrap();

    let mut seed_input = crate::engine::tests::input();
    seed_input.subject = format!("{RESOURCE_MARKER}-seed");
    seed_input.text = format!("{HOOK_MARKER}-seed-{}", "x".repeat(2048));
    assert_eq!(
        source
            .ingest(
                "tenant-generation",
                &format!("{IDEMPOTENCY_MARKER}-seed"),
                seed_input,
            )
            .unwrap()
            .commit_seq,
        1
    );
    let seed_manifest = source.backup(&seed_backup).unwrap();
    assert!(seed_manifest.encrypted_replication.is_none());
    let source_status = source
        .enable_replication_source(enable_request(seed_backup.clone()))
        .unwrap();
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
        let mut next = crate::engine::tests::input();
        next.subject = format!("{RESOURCE_MARKER}-{sequence}");
        next.text = format!("{HOOK_MARKER}-{sequence}-{}", "x".repeat(2048));
        assert_eq!(
            source
                .ingest(
                    "tenant-generation",
                    &format!("{IDEMPOTENCY_MARKER}-{sequence}"),
                    next,
                )
                .unwrap()
                .commit_seq,
            sequence
        );
        let batch = source
            .export_replication_package(export_request(encoding), deadline())
            .unwrap()
            .unwrap();
        assert_eq!(
            (batch.first_commit_seq, batch.last_commit_seq),
            (sequence, sequence)
        );
        batches.push(batch);
    }
    let packages = source.replication_package_source(deadline()).unwrap();

    let replica_config = rotating_config(&replica_root, DatabaseAccessMode::ReadOnlyReplica);
    let seeded = EncryptedDatabase::initialize_managed_replica_with_runtime(
        replica_config.clone(),
        seed_request(seed_backup.clone()),
        runtime.clone(),
    )
    .unwrap();
    assert_eq!(seeded.installed_head, 1);
    assert_eq!(seeded.seed_digest, source_status.seed_digest);
    assert_eq!(seeded.backup_manifest_digest.algorithm, "blake3");
    assert_eq!(seeded.generation.format_version, 4);
    assert_eq!(seeded.last_package_digest, seeded.seed_digest);

    let idempotent = EncryptedDatabase::initialize_managed_replica_with_runtime(
        replica_config.clone(),
        seed_request(seed_backup.clone()),
        runtime.clone(),
    )
    .unwrap();
    assert_eq!(idempotent.generation_digest, seeded.generation_digest);

    let payloads = named_files(
        &source_root.path().join("replication-encrypted/packages"),
        "PAYLOAD.enc",
    );
    assert_eq!(payloads.len(), 3);
    let damaged_payload = payloads[0].clone();
    let original_payload = std::fs::read(&damaged_payload).unwrap();
    let mut damaged = original_payload.clone();
    *damaged.last_mut().unwrap() ^= 0x40;
    std::fs::write(&damaged_payload, damaged).unwrap();
    let seed_current = std::fs::read(replica_root.join("REPLICA-CURRENT")).unwrap();
    assert!(
        EncryptedDatabase::install_managed_replica_with_runtime(
            replica_config.clone(),
            EncryptedManagedReplicaInstallRequest {
                source: &packages,
                target_head: 4,
                deadline: deadline(),
            },
            runtime.clone(),
        )
        .is_err()
    );
    assert_eq!(
        std::fs::read(replica_root.join("REPLICA-CURRENT")).unwrap(),
        seed_current
    );
    drop(packages);
    std::fs::write(&damaged_payload, original_payload).unwrap();
    let packages = source.replication_package_source(deadline()).unwrap();

    let original_payload = std::fs::read(&damaged_payload).unwrap();
    std::fs::write(
        &damaged_payload,
        &original_payload[..original_payload.len() - 1],
    )
    .unwrap();
    assert!(
        EncryptedDatabase::install_managed_replica_with_runtime(
            replica_config.clone(),
            EncryptedManagedReplicaInstallRequest {
                source: &packages,
                target_head: 4,
                deadline: deadline(),
            },
            runtime.clone(),
        )
        .is_err()
    );
    assert_eq!(
        std::fs::read(replica_root.join("REPLICA-CURRENT")).unwrap(),
        seed_current
    );
    drop(packages);
    std::fs::write(&damaged_payload, original_payload).unwrap();
    let packages = source.replication_package_source(deadline()).unwrap();

    let installed = EncryptedDatabase::install_managed_replica_with_runtime(
        replica_config.clone(),
        EncryptedManagedReplicaInstallRequest {
            source: &packages,
            target_head: 4,
            deadline: deadline(),
        },
        runtime.clone(),
    )
    .unwrap();
    assert_eq!((installed.previous_head, installed.installed_head), (1, 4));
    assert_eq!(installed.last_package_digest, batches[2].package_digest);
    assert_ne!(installed.generation_digest, seeded.generation_digest);
    assert_eq!((installed.packages, installed.records), (3, 3));
    assert_eq!(installed.generation.format_version, 4);
    let installed_wal = replica_root
        .join("generations")
        .join(&installed.generation_name)
        .join("database/wal");
    let mut encrypted_segments = 0;
    let mut encrypted_witnesses = 0;
    for entry in std::fs::read_dir(&installed_wal).unwrap() {
        let entry = entry.unwrap();
        assert!(entry.file_type().unwrap().is_file());
        let name = entry.file_name();
        let name = name.to_str().unwrap();
        encrypted_segments += usize::from(name.starts_with("WAL-") && name.ends_with(".enc"));
        encrypted_witnesses += usize::from(name.starts_with("WITNESS-") && name.ends_with(".enc"));
    }
    assert!(encrypted_segments >= 2);
    assert_eq!(encrypted_witnesses, encrypted_segments);

    let current_before = std::fs::read(replica_root.join("REPLICA-CURRENT")).unwrap();
    let mut wrong_context = replica_config.clone();
    wrong_context.encryption = Some(
        DatabaseEncryptionConfig::from_key_policy(
            DATABASE_ID,
            SECURITY_DOMAIN,
            KEY_ID,
            vec!["kms://encrypted-managed-historical".into()],
        )
        .unwrap(),
    );
    let error = EncryptedDatabase::install_managed_replica_with_runtime(
        wrong_context,
        EncryptedManagedReplicaInstallRequest {
            source: &packages,
            target_head: 4,
            deadline: deadline(),
        },
        runtime.clone(),
    )
    .unwrap_err();
    assert!(matches!(
        error,
        Error::CodedConflict { ref code, .. }
            if code == "ENCRYPTED_GENERATION_CONTEXT_MISMATCH"
    ));
    assert_eq!(
        std::fs::read(replica_root.join("REPLICA-CURRENT")).unwrap(),
        current_before
    );

    let no_work = EncryptedDatabase::install_managed_replica_with_runtime(
        replica_config,
        EncryptedManagedReplicaInstallRequest {
            source: &packages,
            target_head: 4,
            deadline: deadline(),
        },
        runtime,
    )
    .unwrap();
    assert_eq!(no_work.generation_digest, installed.generation_digest);
    assert_eq!((no_work.cloned_files, no_work.packages), (0, 0));

    let mut markers = [
        "tenant-generation",
        HOOK_MARKER,
        RESOURCE_MARKER,
        IDEMPOTENCY_MARKER,
    ]
    .into_iter()
    .map(|marker| marker.as_bytes().to_vec())
    .collect::<Vec<_>>();
    markers.extend(provider.generated_data_key_patterns());
    let package_root = source_root.path().join("replication-encrypted/packages");
    for root in [
        source_root.path(),
        seed_backup.as_path(),
        package_root.as_path(),
        replica_root.as_path(),
    ] {
        assert_tree_excludes(root, &markers);
    }
}

#[test]
fn encrypted_managed_seed_rejects_source_authority_before_replica_root_creation() {
    let source_root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup_parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let replica_parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let seed_backup = backup_parent.path().join("seed");
    let source_backup = backup_parent.path().join("source-owned");
    let replica_root = replica_parent.path().join("replica");
    let provider = Arc::new(Provider::default());
    let runtime = runtime(provider);
    let source = EncryptedDatabase::open(
        config(source_root.path(), DatabaseAccessMode::ReadWrite),
        runtime.clone(),
    )
    .unwrap();
    source.backup(&seed_backup).unwrap();
    source
        .enable_replication_source(enable_request(seed_backup))
        .unwrap();
    let manifest = source.backup(&source_backup).unwrap();
    assert!(manifest.encrypted_replication.is_some());

    let error = EncryptedDatabase::initialize_managed_replica_with_runtime(
        config(&replica_root, DatabaseAccessMode::ReadOnlyReplica),
        seed_request(source_backup),
        runtime,
    )
    .unwrap_err();
    assert!(matches!(
        error,
        Error::CodedConflict { ref code, .. }
            if code == "ENCRYPTED_REPLICA_SEED_SOURCE_OWNER"
    ));
    assert!(!replica_root.exists());
}

#[test]
fn encrypted_managed_seed_rejects_wrong_context_and_conflicting_root() {
    let source_root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup_parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let replica_parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let seed_backup = backup_parent.path().join("seed");
    let provider = Arc::new(Provider::default());
    let runtime = runtime(provider.clone());
    let source = EncryptedDatabase::open(
        config(source_root.path(), DatabaseAccessMode::ReadWrite),
        runtime.clone(),
    )
    .unwrap();
    source
        .ingest(
            "tenant-generation-seed-context",
            "seed-context",
            crate::engine::tests::input(),
        )
        .unwrap();
    source.backup(&seed_backup).unwrap();

    let snapshot_root = replica_parent.path().join("wrong-snapshot");
    let mut wrong_snapshot = config(&snapshot_root, DatabaseAccessMode::ReadOnlyReplica);
    wrong_snapshot.hook_trust_snapshot = Some(different_snapshot());

    let database_root = replica_parent.path().join("wrong-database");
    let mut wrong_database = config(&database_root, DatabaseAccessMode::ReadOnlyReplica);
    wrong_database.encryption =
        Some(DatabaseEncryptionConfig::new([0x85; 16], SECURITY_DOMAIN, KEY_ID).unwrap());

    let domain_root = replica_parent.path().join("wrong-domain");
    let mut wrong_domain = config(&domain_root, DatabaseAccessMode::ReadOnlyReplica);
    wrong_domain.encryption =
        Some(DatabaseEncryptionConfig::new(DATABASE_ID, [0x86; 16], KEY_ID).unwrap());

    let policy_root = replica_parent.path().join("wrong-key-policy");
    let mut wrong_policy = config(&policy_root, DatabaseAccessMode::ReadOnlyReplica);
    wrong_policy.encryption = Some(
        DatabaseEncryptionConfig::new(
            DATABASE_ID,
            SECURITY_DOMAIN,
            "kms://encrypted-managed-generation-wrong-active",
        )
        .unwrap(),
    );

    for (kind, candidate) in [
        ("snapshot", wrong_snapshot),
        ("database", wrong_database),
        ("domain", wrong_domain),
        ("key-policy", wrong_policy),
    ] {
        let decrypt_calls = provider.decrypt_calls();
        let error = EncryptedDatabase::initialize_managed_replica_with_runtime(
            candidate.clone(),
            seed_request(seed_backup.clone()),
            runtime.clone(),
        )
        .unwrap_err();
        if kind == "snapshot" {
            assert!(matches!(
                error,
                Error::CodedConflict { ref code, .. }
                    if code == "HOOK_TRUST_SNAPSHOT_MISMATCH"
            ));
        }
        if kind == "key-policy" {
            assert_eq!(provider.decrypt_calls(), decrypt_calls);
        }
        assert!(!candidate.data_dir.exists(), "kind={kind} error={error:?}");
    }

    let conflict_root = replica_parent.path().join("conflicting-root");
    let replica_config = config(&conflict_root, DatabaseAccessMode::ReadOnlyReplica);
    let seeded = EncryptedDatabase::initialize_managed_replica_with_runtime(
        replica_config.clone(),
        seed_request(seed_backup.clone()),
        runtime.clone(),
    )
    .unwrap();
    let before_current = current_bytes(&conflict_root);
    let before_generations = std::fs::read_dir(conflict_root.join("generations"))
        .unwrap()
        .count();
    let before_staging = std::fs::read_dir(conflict_root.join("staging"))
        .unwrap()
        .count();
    let mut conflicting_request = seed_request(seed_backup.clone());
    conflicting_request.term = 2;
    let error = EncryptedDatabase::initialize_managed_replica_with_runtime(
        replica_config.clone(),
        conflicting_request,
        runtime.clone(),
    )
    .unwrap_err();
    assert!(matches!(
        error,
        Error::CodedConflict { ref code, .. } if code == "ENCRYPTED_REPLICA_SEED_CONFLICT"
    ));
    assert_eq!(current_bytes(&conflict_root), before_current);
    assert_eq!(
        std::fs::read_dir(conflict_root.join("generations"))
            .unwrap()
            .count(),
        before_generations
    );
    assert_eq!(
        std::fs::read_dir(conflict_root.join("staging"))
            .unwrap()
            .count(),
        before_staging
    );
    let retried = EncryptedDatabase::initialize_managed_replica_with_runtime(
        replica_config,
        seed_request(seed_backup),
        runtime,
    )
    .unwrap();
    assert_eq!(retried.generation_digest, seeded.generation_digest);
}

#[test]
fn encrypted_managed_install_rejects_package_key_denial_without_current_mutation() {
    let source_root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup_parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let replica_parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let seed_backup = backup_parent.path().join("seed");
    let replica_root = replica_parent.path().join("replica");
    let source_provider = Arc::new(Provider::default());
    let source_runtime = runtime(source_provider.clone());
    let source = EncryptedDatabase::open(
        config(source_root.path(), DatabaseAccessMode::ReadWrite),
        source_runtime.clone(),
    )
    .unwrap();
    source
        .ingest(
            "tenant-generation-key",
            "seed",
            crate::engine::tests::input(),
        )
        .unwrap();
    source.backup(&seed_backup).unwrap();
    source
        .enable_replication_source(enable_request(seed_backup.clone()))
        .unwrap();
    source
        .ingest(
            "tenant-generation-key",
            "next",
            crate::engine::tests::input(),
        )
        .unwrap();
    source
        .export_replication_package(
            export_request(ReplicationExportEncoding::raw()),
            resource_deadline(),
        )
        .unwrap()
        .unwrap();
    let packages = source
        .replication_package_source(resource_deadline())
        .unwrap();

    let replica_runtime = runtime(Arc::new(Provider::default()));
    let replica_config = seed_replica(&replica_root, &seed_backup, &replica_runtime);
    let before = current_bytes(&replica_root);
    source_provider.deny_decrypt(true);
    assert!(
        EncryptedDatabase::install_managed_replica_with_runtime(
            replica_config.clone(),
            EncryptedManagedReplicaInstallRequest {
                source: &packages,
                target_head: 2,
                deadline: resource_deadline(),
            },
            replica_runtime.clone(),
        )
        .is_err()
    );
    assert_eq!(current_bytes(&replica_root), before);
    source_provider.deny_decrypt(false);
    assert_eq!(
        EncryptedDatabase::install_managed_replica_with_runtime(
            replica_config,
            EncryptedManagedReplicaInstallRequest {
                source: &packages,
                target_head: 2,
                deadline: resource_deadline(),
            },
            replica_runtime,
        )
        .unwrap()
        .installed_head,
        2
    );
}

#[test]
fn encrypted_offline_wal_owner_rejects_sequence_and_noncanonical_payloads() {
    let source_root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup_parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let restored_root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let seed_backup = backup_parent.path().join("seed");
    let restored_database = restored_root.path().join("database");
    let provider = Arc::new(Provider::default());
    let runtime = runtime(provider);
    let source = EncryptedDatabase::open(
        config(source_root.path(), DatabaseAccessMode::ReadWrite),
        runtime.clone(),
    )
    .unwrap();
    source
        .ingest(
            "tenant-generation-canonical",
            "seed",
            crate::engine::tests::input(),
        )
        .unwrap();
    source.backup(&seed_backup).unwrap();
    drop(source);

    let restored_config = config(&restored_database, DatabaseAccessMode::ReadWrite);
    EncryptedDatabase::restore(&seed_backup, restored_config.clone(), runtime.clone()).unwrap();
    let record = DurableRecord::Management(Box::new(ManagementRecord {
        format_version: 1,
        commit_seq: 2,
        committed_at: 2,
        tenant_id: "tenant-generation-canonical".into(),
        idempotency_key: "offline-canonical".into(),
        operation: ManagementOperation::ClaimTransition {
            claim_id: "claim:offline-canonical".into(),
            expected_system_from: 1,
            new_status: ClaimStatus::Verified,
            superseded_by: None,
            reason: "offline canonical validator".into(),
        },
        audit: AuditEvent {
            id: "audit:offline-canonical".into(),
            tenant_id: "tenant-generation-canonical".into(),
            action: "claim.transition".into(),
            subject: "test".into(),
            object_ids: vec!["claim:offline-canonical".into()],
            outcome: "verified".into(),
            timestamp: 2,
            commit_seq: 2,
            hook: None,
        },
        outbox: OutboxEvent {
            id: "outbox:offline-canonical".into(),
            tenant_id: "tenant-generation-canonical".into(),
            event_type: "claim.transitioned".into(),
            aggregate_id: "claim:offline-canonical".into(),
            commit_seq: 2,
            created_at: 2,
            hook: None,
        },
    }));
    let canonical = serde_json::to_vec(&record).unwrap();
    let mut comparison = vec![0_u8; canonical.len() + 64];
    let mut owner =
        EncryptedDatabase::open_offline_wal_append_owner(restored_config, runtime, 1).unwrap();
    assert!(
        owner
            .append_canonical_payload(3, &canonical, &mut comparison)
            .is_err()
    );
    assert_eq!(owner.head(), 1);
    let mut noncanonical = canonical.clone();
    noncanonical.push(b' ');
    assert!(
        owner
            .append_canonical_payload(2, &noncanonical, &mut comparison)
            .is_err()
    );
    assert_eq!(owner.head(), 1);
    owner
        .append_canonical_payload(2, &canonical, &mut comparison)
        .unwrap();
    assert_eq!(owner.head(), 2);
}

#[test]
fn encrypted_managed_install_enforces_exact_resource_boundaries() {
    let source_root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup_parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let replica_parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let seed_backup = backup_parent.path().join("seed");
    let provider = Arc::new(Provider::default());
    let runtime = runtime(provider);
    let source = EncryptedDatabase::open(
        config(source_root.path(), DatabaseAccessMode::ReadWrite),
        runtime.clone(),
    )
    .unwrap();
    source
        .ingest(
            "tenant-generation-bound",
            "seed",
            crate::engine::tests::input(),
        )
        .unwrap();
    source.backup(&seed_backup).unwrap();
    source
        .enable_replication_source(enable_request(seed_backup.clone()))
        .unwrap();
    let mut next = crate::engine::tests::input();
    next.text = "encrypted-managed-resource-boundary".repeat(1024);
    assert_eq!(
        source
            .ingest("tenant-generation-bound", "next", next)
            .unwrap()
            .commit_seq,
        2
    );
    source
        .export_replication_package(
            export_request(ReplicationExportEncoding::adaptive_zstd_level1()),
            resource_deadline(),
        )
        .unwrap()
        .unwrap();
    let packages = source
        .replication_package_source(resource_deadline())
        .unwrap();

    let baseline_root = replica_parent.path().join("baseline");
    let baseline = seed_replica(&baseline_root, &seed_backup, &runtime);
    let measured = EncryptedDatabase::install_managed_replica_with_runtime(
        baseline,
        EncryptedManagedReplicaInstallRequest {
            source: &packages,
            target_head: 2,
            deadline: resource_deadline(),
        },
        runtime.clone(),
    )
    .unwrap();
    assert!(measured.plan_memory_peak_bytes > 1);
    assert!(measured.apply_memory_peak_bytes > 1);
    let required_growth = measured.generation_growth_required_bytes;
    assert!(required_growth > 1);

    let plan_root = replica_parent.path().join("plan");
    let mut plan_short = seed_replica(&plan_root, &seed_backup, &runtime);
    let plan_current = current_bytes(&plan_root);
    plan_short.replication_install.plan_memory_hard_bytes = measured.plan_memory_peak_bytes - 1;
    assert!(matches!(
        EncryptedDatabase::install_managed_replica_with_runtime(
            plan_short.clone(),
            EncryptedManagedReplicaInstallRequest {
                source: &packages,
                target_head: 2,
                deadline: resource_deadline(),
            },
            runtime.clone(),
        ),
        Err(Error::Backpressure { ref code, .. }) if code == "MEMORY_BUDGET_EXCEEDED"
    ));
    assert_eq!(current_bytes(&plan_root), plan_current);
    plan_short.replication_install.plan_memory_hard_bytes = measured.plan_memory_peak_bytes;
    assert_eq!(
        EncryptedDatabase::install_managed_replica_with_runtime(
            plan_short,
            EncryptedManagedReplicaInstallRequest {
                source: &packages,
                target_head: 2,
                deadline: resource_deadline(),
            },
            runtime.clone(),
        )
        .unwrap()
        .installed_head,
        2
    );

    let apply_root = replica_parent.path().join("apply");
    let mut apply_short = seed_replica(&apply_root, &seed_backup, &runtime);
    let apply_current = current_bytes(&apply_root);
    apply_short.replication_install.apply_memory_hard_bytes = measured.apply_memory_peak_bytes - 1;
    assert!(matches!(
        EncryptedDatabase::install_managed_replica_with_runtime(
            apply_short.clone(),
            EncryptedManagedReplicaInstallRequest {
                source: &packages,
                target_head: 2,
                deadline: resource_deadline(),
            },
            runtime.clone(),
        ),
        Err(Error::Backpressure { ref code, .. }) if code == "MEMORY_BUDGET_EXCEEDED"
    ));
    assert_eq!(current_bytes(&apply_root), apply_current);
    apply_short.replication_install.apply_memory_hard_bytes = measured.apply_memory_peak_bytes;
    assert_eq!(
        EncryptedDatabase::install_managed_replica_with_runtime(
            apply_short,
            EncryptedManagedReplicaInstallRequest {
                source: &packages,
                target_head: 2,
                deadline: resource_deadline(),
            },
            runtime.clone(),
        )
        .unwrap()
        .installed_head,
        2
    );

    let growth_root = replica_parent.path().join("growth");
    let mut growth_short = seed_replica(&growth_root, &seed_backup, &runtime);
    let growth_current = current_bytes(&growth_root);
    growth_short
        .replication_install
        .generation_growth_reserve_bytes = required_growth - 1;
    assert!(matches!(
        EncryptedDatabase::install_managed_replica_with_runtime(
            growth_short.clone(),
            EncryptedManagedReplicaInstallRequest {
                source: &packages,
                target_head: 2,
                deadline: resource_deadline(),
            },
            runtime.clone(),
        ),
        Err(Error::Backpressure { ref code, .. }) if code == "REPLICA_GENERATION_GROWTH"
    ));
    assert_eq!(current_bytes(&growth_root), growth_current);
    growth_short
        .replication_install
        .generation_growth_reserve_bytes = required_growth;
    assert_eq!(
        EncryptedDatabase::install_managed_replica_with_runtime(
            growth_short,
            EncryptedManagedReplicaInstallRequest {
                source: &packages,
                target_head: 2,
                deadline: resource_deadline(),
            },
            runtime,
        )
        .unwrap()
        .installed_head,
        2
    );
}

#[cfg(all(feature = "fault-injection", unix))]
fn run_managed_generation_fault_child_if_requested() -> bool {
    const MODE_ENV: &str = "COGNIVIUM_ENCRYPTED_MANAGED_GENERATION_CHILD_MODE";
    const SOURCE_ENV: &str = "COGNIVIUM_ENCRYPTED_MANAGED_GENERATION_SOURCE";
    const BACKUP_ENV: &str = "COGNIVIUM_ENCRYPTED_MANAGED_GENERATION_BACKUP";
    const REPLICA_ENV: &str = "COGNIVIUM_ENCRYPTED_MANAGED_GENERATION_REPLICA";
    const POINT_ENV: &str = "COGNIVIUM_ENCRYPTED_MANAGED_GENERATION_FAULT_POINT";
    const ACTION_ENV: &str = "COGNIVIUM_ENCRYPTED_MANAGED_GENERATION_FAULT_ACTION";
    const MARKER_ENV: &str = "COGNIVIUM_ENCRYPTED_MANAGED_GENERATION_PAUSE_MARKER";

    let Some(mode) = std::env::var_os(MODE_ENV) else {
        return false;
    };
    let backup = std::path::PathBuf::from(
        std::env::var_os(BACKUP_ENV).expect("managed generation child backup is required"),
    );
    let replica = std::path::PathBuf::from(
        std::env::var_os(REPLICA_ENV).expect("managed generation child replica is required"),
    );
    let point = std::env::var(POINT_ENV).expect("managed generation child point is required");
    let action = std::env::var(ACTION_ENV).expect("managed generation child action is required");
    let started = std::time::Instant::now();
    let progress = |stage: &str| {
        eprintln!(
            "managed-generation child pid={} point={point} action={action} stage={stage} elapsed_ms={}",
            std::process::id(),
            started.elapsed().as_millis(),
        );
    };
    progress("runtime-start");
    let provider = Arc::new(Provider::default());
    let mut runtime = runtime(provider);
    let publication_point = match point.as_str() {
        "generation_renamed" => Some(cognivium_replication_local::FaultPoint::GenerationRenamed),
        "before_current_replace" => {
            Some(cognivium_replication_local::FaultPoint::BeforeCurrentReplace)
        }
        "current_replaced" => Some(cognivium_replication_local::FaultPoint::CurrentReplaced),
        _ => None,
    };
    if let Some(publication_point) = publication_point {
        let controller = cognivium_replication_local::FaultController::default();
        match action.as_str() {
            "error" => controller
                .arm(
                    publication_point,
                    1,
                    cognivium_replication_local::FaultAction::Error,
                )
                .unwrap(),
            "panic" => controller
                .arm(
                    publication_point,
                    1,
                    cognivium_replication_local::FaultAction::Panic,
                )
                .unwrap(),
            "term" | "kill" => controller
                .arm_pause(
                    publication_point,
                    1,
                    std::path::PathBuf::from(
                        std::env::var_os(MARKER_ENV)
                            .expect("managed generation pause marker is required"),
                    ),
                    point.as_bytes().to_vec(),
                )
                .unwrap(),
            _ => panic!("unknown managed generation child action"),
        }
        runtime = runtime
            .with_replication_generation_faults(controller)
            .unwrap();
    }

    progress("faults-armed");
    let result = if mode == "seed" {
        progress("seed-start");
        EncryptedDatabase::initialize_managed_replica_with_runtime(
            config(&replica, DatabaseAccessMode::ReadOnlyReplica),
            seed_request(backup),
            runtime,
        )
        .map(|receipt| receipt.installed_head)
    } else {
        let source_root = std::path::PathBuf::from(
            std::env::var_os(SOURCE_ENV).expect("managed generation child source is required"),
        );
        progress("source-open-start");
        let source = EncryptedDatabase::open(
            config(&source_root, DatabaseAccessMode::ReadWrite),
            runtime.clone(),
        )
        .unwrap();
        progress("source-open-complete");
        let packages = source
            .replication_package_source(resource_deadline())
            .unwrap();
        progress("install-start");
        EncryptedDatabase::install_managed_replica_with_runtime(
            config(&replica, DatabaseAccessMode::ReadOnlyReplica),
            EncryptedManagedReplicaInstallRequest {
                source: &packages,
                target_head: 2,
                deadline: resource_deadline(),
            },
            runtime,
        )
        .map(|receipt| receipt.installed_head)
    };
    progress("operation-returned");
    if action == "error" {
        assert!(
            result.is_err(),
            "fault point {point} did not return an error"
        );
        std::process::exit(85);
    }
    if action == "corrupt" {
        assert!(
            result.is_err(),
            "corruption fixture {point} did not return an error"
        );
        std::process::exit(87);
    }
    panic!("fault point {point} action {action} did not interrupt the child: {result:?}");
}

#[cfg(all(feature = "fault-injection", unix))]
#[test]
fn encrypted_managed_generation_process_fault_matrix_recovers_old_or_complete_new() {
    if run_managed_generation_fault_child_if_requested() {
        return;
    }
    const TEST_NAME: &str = concat!(
        "engine::encrypted_database::replication_generation_tests::",
        "encrypted_managed_generation_process_fault_matrix_recovers_old_or_complete_new"
    );
    const MODE_ENV: &str = "COGNIVIUM_ENCRYPTED_MANAGED_GENERATION_CHILD_MODE";
    const SOURCE_ENV: &str = "COGNIVIUM_ENCRYPTED_MANAGED_GENERATION_SOURCE";
    const BACKUP_ENV: &str = "COGNIVIUM_ENCRYPTED_MANAGED_GENERATION_BACKUP";
    const REPLICA_ENV: &str = "COGNIVIUM_ENCRYPTED_MANAGED_GENERATION_REPLICA";
    const POINT_ENV: &str = "COGNIVIUM_ENCRYPTED_MANAGED_GENERATION_FAULT_POINT";
    const ACTION_ENV: &str = "COGNIVIUM_ENCRYPTED_MANAGED_GENERATION_FAULT_ACTION";
    const MARKER_ENV: &str = "COGNIVIUM_ENCRYPTED_MANAGED_GENERATION_PAUSE_MARKER";

    let source_root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup_parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let replica_parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let marker_parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let marker_parent = marker_parent.path().canonicalize().unwrap();
    let seed_backup = backup_parent.path().join("seed");
    let provider = Arc::new(Provider::default());
    let parent_runtime = runtime(provider);
    let source = EncryptedDatabase::open(
        config(source_root.path(), DatabaseAccessMode::ReadWrite),
        parent_runtime.clone(),
    )
    .unwrap();
    source
        .ingest(
            "tenant-generation-fault",
            "seed",
            crate::engine::tests::input(),
        )
        .unwrap();
    source.backup(&seed_backup).unwrap();
    source
        .enable_replication_source(enable_request(seed_backup.clone()))
        .unwrap();
    let mut next = crate::engine::tests::input();
    next.subject = "entity:encrypted-managed-process-fault".into();
    source
        .ingest("tenant-generation-fault", "next", next)
        .unwrap();
    source
        .export_replication_package(
            export_request(ReplicationExportEncoding::adaptive_lz4_fast()),
            resource_deadline(),
        )
        .unwrap()
        .unwrap();
    drop(source);

    let actions = [
        ("error", Some(85), None),
        ("panic", Some(101), None),
        ("term", None, Some(15)),
        ("kill", None, Some(9)),
    ];
    let points = [
        ("seed", "seed_restored", false),
        ("install", "install_wal_applied", false),
        ("install", "install_recovered", false),
        ("install", "generation_renamed", true),
        ("install", "before_current_replace", true),
        ("install", "current_replaced", true),
    ];
    for (point_ordinal, (mode, point, publication_point)) in points.into_iter().enumerate() {
        for (action_ordinal, (action, expected_code, expected_signal)) in
            actions.into_iter().enumerate()
        {
            let case = point_ordinal * actions.len() + action_ordinal + 1;
            let started = std::time::Instant::now();
            let progress = |stage: &str| {
                eprintln!(
                    "managed-generation parent case={case}/24 mode={mode} point={point} action={action} stage={stage} elapsed_ms={}",
                    started.elapsed().as_millis(),
                );
            };
            progress("setup-start");
            let replica_root = replica_parent
                .path()
                .join(format!("{point_ordinal}-{point}-{action}"));
            if mode == "install" {
                seed_replica(&replica_root, &seed_backup, &parent_runtime);
            }
            let old_current = (mode == "install").then(|| current_bytes(&replica_root));
            let marker = marker_parent.join(format!("{point_ordinal}-{point}-{action}.ready"));
            let mut command = Command::new(std::env::current_exe().unwrap());
            command
                .arg("--exact")
                .arg(TEST_NAME)
                .arg("--nocapture")
                .arg("--test-threads=1")
                .env(MODE_ENV, mode)
                .env(SOURCE_ENV, source_root.path())
                .env(BACKUP_ENV, &seed_backup)
                .env(REPLICA_ENV, &replica_root)
                .env(POINT_ENV, point)
                .env(ACTION_ENV, action)
                .env(MARKER_ENV, &marker);
            progress("child-start");
            let status = if publication_point && matches!(action, "term" | "kill") {
                let mut child =
                    cognivium_testkit::process::ChildGuard::start(&mut command).unwrap();
                progress("pause-marker-wait");
                if let Err(error) =
                    cognivium_testkit::process::wait_for_pause_marker(&mut child, &marker)
                {
                    #[cfg(target_os = "linux")]
                    {
                        let mut channel = String::new();
                        if let Ok(file) = File::open(format!("/proc/{}/wchan", child.0.id())) {
                            let _ = file.take(128).read_to_string(&mut channel);
                        }
                        eprintln!("managed-generation child wait_channel={channel:?}");
                    }
                    let pid = child.0.id();
                    let status = child.0.try_wait();
                    panic!(
                        "managed-generation pause failed case={case}/24 mode={mode} point={point} action={action} pid={pid} status={status:?} elapsed_ms={} error={error}",
                        started.elapsed().as_millis(),
                    );
                }
                progress("pause-marker-ready");
                cognivium_testkit::process::signal_and_wait(
                    &mut child,
                    if action == "term" {
                        cognivium_testkit::process::ChildSignal::Terminate
                    } else {
                        cognivium_testkit::process::ChildSignal::Kill
                    },
                )
                .unwrap()
            } else {
                command.output().unwrap().status
            };
            progress("child-reaped");
            assert_eq!(
                status.code(),
                expected_code,
                "mode={mode} point={point} action={action} status={status}"
            );
            assert_eq!(
                status.signal(),
                expected_signal,
                "mode={mode} point={point} action={action} status={status}"
            );

            if mode == "seed" {
                let seeded = EncryptedDatabase::initialize_managed_replica_with_runtime(
                    config(&replica_root, DatabaseAccessMode::ReadOnlyReplica),
                    seed_request(seed_backup.clone()),
                    parent_runtime.clone(),
                )
                .unwrap();
                assert_eq!(seeded.installed_head, 1);
            } else {
                if point != "current_replaced" {
                    assert_eq!(current_bytes(&replica_root), old_current.unwrap());
                }
                let source = EncryptedDatabase::open(
                    config(source_root.path(), DatabaseAccessMode::ReadWrite),
                    parent_runtime.clone(),
                )
                .unwrap();
                let packages = source
                    .replication_package_source(resource_deadline())
                    .unwrap();
                let installed = EncryptedDatabase::install_managed_replica_with_runtime(
                    config(&replica_root, DatabaseAccessMode::ReadOnlyReplica),
                    EncryptedManagedReplicaInstallRequest {
                        source: &packages,
                        target_head: 2,
                        deadline: resource_deadline(),
                    },
                    parent_runtime.clone(),
                )
                .unwrap();
                assert_eq!(installed.installed_head, 2);
                assert_eq!(
                    std::fs::read_dir(replica_root.join("staging"))
                        .unwrap()
                        .count(),
                    0,
                    "mode={mode} point={point} action={action}"
                );
            }
            progress("recovery-verified");
        }
    }
}

#[cfg(all(feature = "fault-injection", unix))]
#[test]
fn encrypted_managed_generation_rejects_recovery_and_index_corruption() {
    if run_managed_generation_fault_child_if_requested() {
        return;
    }
    const TEST_NAME: &str = concat!(
        "engine::encrypted_database::replication_generation_tests::",
        "encrypted_managed_generation_rejects_recovery_and_index_corruption"
    );
    const MODE_ENV: &str = "COGNIVIUM_ENCRYPTED_MANAGED_GENERATION_CHILD_MODE";
    const SOURCE_ENV: &str = "COGNIVIUM_ENCRYPTED_MANAGED_GENERATION_SOURCE";
    const BACKUP_ENV: &str = "COGNIVIUM_ENCRYPTED_MANAGED_GENERATION_BACKUP";
    const REPLICA_ENV: &str = "COGNIVIUM_ENCRYPTED_MANAGED_GENERATION_REPLICA";
    const POINT_ENV: &str = "COGNIVIUM_ENCRYPTED_MANAGED_GENERATION_FAULT_POINT";
    const ACTION_ENV: &str = "COGNIVIUM_ENCRYPTED_MANAGED_GENERATION_FAULT_ACTION";
    const CORRUPTION_ENV: &str = "COGNIVIUM_ENCRYPTED_MANAGED_GENERATION_CORRUPTION";
    const CORRUPTION_MARKER_ENV: &str = "COGNIVIUM_ENCRYPTED_MANAGED_GENERATION_CORRUPTION_MARKER";

    let source_root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup_parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let replica_parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let marker_parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let seed_backup = backup_parent.path().join("seed");
    let provider = Arc::new(Provider::default());
    let parent_runtime = runtime(provider);
    let source = EncryptedDatabase::open(
        config(source_root.path(), DatabaseAccessMode::ReadWrite),
        parent_runtime.clone(),
    )
    .unwrap();
    source
        .ingest(
            "tenant-generation-corruption",
            "seed",
            crate::engine::tests::input(),
        )
        .unwrap();
    source.backup(&seed_backup).unwrap();
    source
        .enable_replication_source(enable_request(seed_backup.clone()))
        .unwrap();
    source
        .ingest(
            "tenant-generation-corruption",
            "next",
            crate::engine::tests::input(),
        )
        .unwrap();
    source
        .export_replication_package(
            export_request(ReplicationExportEncoding::raw()),
            resource_deadline(),
        )
        .unwrap()
        .unwrap();
    drop(source);

    for kind in ["wal_recovery", "index_format"] {
        let replica_root = replica_parent.path().join(kind);
        seed_replica(&replica_root, &seed_backup, &parent_runtime);
        let old_current = current_bytes(&replica_root);
        let marker = marker_parent.path().join(format!("{kind}.mutated"));
        let output = Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg(TEST_NAME)
            .arg("--nocapture")
            .arg("--test-threads=1")
            .env(MODE_ENV, "install")
            .env(SOURCE_ENV, source_root.path())
            .env(BACKUP_ENV, &seed_backup)
            .env(REPLICA_ENV, &replica_root)
            .env(POINT_ENV, "staging_corruption")
            .env(ACTION_ENV, "corrupt")
            .env(CORRUPTION_ENV, kind)
            .env(CORRUPTION_MARKER_ENV, &marker)
            .output()
            .unwrap();
        assert_eq!(
            output.status.code(),
            Some(87),
            "kind={kind} stderr={}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(marker.is_file(), "kind={kind}");
        let mutated = std::fs::read_to_string(&marker).unwrap();
        let mutated = std::path::Path::new(&mutated);
        match kind {
            "wal_recovery" => {
                let name = mutated.file_name().unwrap().to_string_lossy();
                assert!(name.starts_with("WAL-") && name.ends_with(".enc"));
                assert_eq!(mutated.parent().unwrap().file_name().unwrap(), "wal");
            }
            "index_format" => {
                assert_eq!(mutated.file_name().unwrap(), "FORMAT");
                assert_eq!(
                    mutated.parent().unwrap().file_name().unwrap(),
                    "index-artifacts"
                );
            }
            _ => unreachable!(),
        }
        assert_eq!(current_bytes(&replica_root), old_current, "kind={kind}");

        let source = EncryptedDatabase::open(
            config(source_root.path(), DatabaseAccessMode::ReadWrite),
            parent_runtime.clone(),
        )
        .unwrap();
        let packages = source
            .replication_package_source(resource_deadline())
            .unwrap();
        let installed = EncryptedDatabase::install_managed_replica_with_runtime(
            config(&replica_root, DatabaseAccessMode::ReadOnlyReplica),
            EncryptedManagedReplicaInstallRequest {
                source: &packages,
                target_head: 2,
                deadline: resource_deadline(),
            },
            parent_runtime.clone(),
        )
        .unwrap();
        assert_eq!(installed.installed_head, 2);
        assert_eq!(
            std::fs::read_dir(replica_root.join("staging"))
                .unwrap()
                .count(),
            0,
            "kind={kind}"
        );
    }
}
