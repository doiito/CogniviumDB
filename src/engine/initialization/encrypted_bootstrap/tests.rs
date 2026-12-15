use crate::engine::test_tempdir as tempfile;
use std::{
    process::Command,
    sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering},
};

use cognivium_common::SharedMemoryBudget;
use cognivium_envelope_crypto::{
    GeneratedDataKey, KMS_CONTEXT_BYTES, KeyProviderError, ObjectKind,
};
use cognivium_recovery_pack_local::{
    EncryptedPackReadContext, EncryptedPackReadExpectation, EncryptedPackWriteContext,
    RecoveryPackResources,
};
use cognivium_resource_governor::IoGovernorConfig;
use cognivium_storage_api::{
    CommitReceipt, Mutation, MutationBatch, MutationOperation, StorageEngine,
};
use cognivium_storage_columnar::ColumnCodecRegistry;
use cognivium_types::ResourceId;
use zeroize::Zeroizing;

use crate::engine::authority::AuthorityRepository;
use crate::engine::initialization::encrypted_history::EncryptedRecordSource;
use crate::model::{
    AuditEvent, ContextRecord, DurableRecord, ManagementOperation, ManagementRecord, OutboxEvent,
};

use super::*;

#[path = "tests/captured_storage_prefix.rs"]
mod captured_storage_prefix;
#[path = "tests/history_checkpoint.rs"]
mod history_checkpoint;
#[path = "tests/index_artifacts.rs"]
mod index_artifacts;
#[path = "tests/index_build.rs"]
mod index_build;
#[path = "tests/index_build_support.rs"]
mod index_build_support;
#[path = "tests/index_live.rs"]
mod index_live;
#[path = "tests/index_semantic.rs"]
mod index_semantic;
#[path = "tests/index_transactions.rs"]
mod index_transactions;
#[path = "tests/memory_consolidation.rs"]
mod memory_consolidation;
#[path = "tests/memory_feedback.rs"]
mod memory_feedback;
#[path = "tests/memory_feedback_adjudication.rs"]
mod memory_feedback_adjudication;
#[path = "tests/memory_query.rs"]
mod memory_query;
#[path = "tests/memory_ttl.rs"]
mod memory_ttl;
#[path = "tests/provenance_execution.rs"]
mod provenance_execution;
#[path = "tests/replay_records.rs"]
mod replay_records;
#[path = "tests/retention_restore.rs"]
mod retention_restore;
#[path = "tests/review_directory.rs"]
mod review_directory;
use replay_records::{
    context_registration_record, management_record, named_context_registration_record,
};
#[path = "tests/wal_owner.rs"]
mod wal_owner;

const DATABASE_ID: [u8; 16] = [51; 16];
const SECURITY_DOMAIN: [u8; 16] = [52; 16];
const KEY_ID: &str = "engine-encrypted-bootstrap-test";

#[derive(Default)]
pub(super) struct FakeProvider {
    next: AtomicU8,
    pub(super) generates: AtomicUsize,
    pub(super) decrypts: AtomicUsize,
    fail_wal_generation: AtomicU64,
    wal_generation_failure_observed: AtomicBool,
}

impl KeyProvider for FakeProvider {
    fn generate_data_key(
        &self,
        expected_key_id: &str,
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
        if expected_key_id != KEY_ID {
            return Err(KeyProviderError::AccessDenied);
        }
        self.generates.fetch_add(1, Ordering::SeqCst);
        let fail_generation = self.fail_wal_generation.load(Ordering::SeqCst);
        if fail_generation != 0
            && context[64] == ObjectKind::Wal as u8
            && u64::from_le_bytes(context[56..64].try_into().expect("fixed context"))
                == fail_generation
        {
            self.wal_generation_failure_observed
                .store(true, Ordering::SeqCst);
            return Err(KeyProviderError::Unavailable);
        }
        let ordinal = self.next.fetch_add(1, Ordering::SeqCst).wrapping_add(1);
        GeneratedDataKey::new(
            KEY_ID.to_owned(),
            vec![ordinal],
            Zeroizing::new([ordinal; 32]),
        )
    }

    fn decrypt_data_key(
        &self,
        expected_key_id: &str,
        wrapped_key: &[u8],
        _context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        self.decrypts.fetch_add(1, Ordering::SeqCst);
        if expected_key_id != KEY_ID || wrapped_key.len() != 1 {
            return Err(KeyProviderError::AccessDenied);
        }
        Ok(Zeroizing::new([wrapped_key[0]; 32]))
    }
}

pub(in crate::engine) fn resources(
    governor: DeviceIoGovernor,
    provider: Arc<dyn KeyProvider>,
    database_id: [u8; 16],
) -> EncryptedBootstrapResources {
    let wal_config = WalConfig::default();
    let storage_config = LocalStorageConfig::default();
    EncryptedBootstrapResources {
        wal_memory: WalRecoveryMemory::standalone(wal_config.recovery_memory_hard_bytes),
        wal_config,
        storage_resources: StorageResources::new_with_memory_domains(
            SharedMemoryBudget::new(storage_config.memtable_retained_hard_bytes),
            SharedMemoryBudget::new(2 * 1024 * 1024 * 1024),
            SharedMemoryBudget::new(storage_config.metadata_scan_memory_hard_bytes),
            Arc::new(ColumnCodecRegistry::with_builtins()),
            governor.clone(),
        ),
        storage_config,
        governor,
        provider,
        artifact_load_memory: ArtifactLoadMemory::isolated(64 * 1024 * 1024),
        artifact_encryption_memory: SharedMemoryBudget::new(64 * 1024 * 1024),
        encrypted_replication_control_memory: SharedMemoryBudget::new(
            crate::engine::encrypted_replication::DEFAULT_ENCRYPTED_REPLICATION_CONTROL_MEMORY_HARD_BYTES,
        ),
        encrypted_replication_export_memory: SharedMemoryBudget::new(
            crate::engine::encrypted_replication::DEFAULT_ENCRYPTED_REPLICATION_EXPORT_MEMORY_HARD_BYTES,
        ),
        encrypted_replication_backup_memory: SharedMemoryBudget::new(
            crate::engine::encrypted_replication::DEFAULT_ENCRYPTED_REPLICATION_BACKUP_MEMORY_HARD_BYTES,
        ),
        artifact_max_file_bytes: DEFAULT_MAX_ARTIFACT_FILE_BYTES,
        artifact_max_generation_bytes: DEFAULT_MAX_ARTIFACT_GENERATION_BYTES,
        artifact_capacity_emergency_reserve_bytes: DEFAULT_ARTIFACT_EMERGENCY_RESERVE_BYTES,
        root: EncryptedBootstrapRoot {
            database_id,
            security_domain: SECURITY_DOMAIN,
            active_key_id: KEY_ID.to_owned(),
            historical_key_ids: Vec::new(),
        },
    }
}

pub(super) fn governor() -> DeviceIoGovernor {
    DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap()
}

fn publish_storage_record(storage: &LocalStorage, record: &DurableRecord) {
    let seq = record.commit_seq();
    let previous = seq.checked_sub(1).unwrap();
    let authority = storage.capture_authority(previous, previous).unwrap();
    let batch =
        crate::engine::persistence::storage_record_batch(record, true, authority.as_ref()).unwrap();
    let prepared = storage.prepare(&batch).unwrap();
    storage
        .publish(
            prepared,
            CommitReceipt {
                commit_seq: CommitSeq(seq),
                durable_lsn: seq,
            },
        )
        .unwrap();
}

fn verify_prefix(wal: &EncryptedWalRuntime, storage: &LocalStorage) -> Result<u64> {
    let config = crate::engine::recovery::RecoveryConfig::default();
    let limit = crate::engine::recovery::RecoveryProofMemory::required_limit(&config)?;
    let memory = crate::engine::recovery::RecoveryProofMemory::from_budget(
        SharedMemoryBudget::new(limit),
        &config,
    )?;
    super::super::encrypted_replay::verify_storage_prefix(
        wal,
        storage,
        &config,
        cognivium_page_codec::PageCodecRuntime::isolated_with_builtins(),
        memory,
    )
}

pub(super) fn replay_resources<'a>(
    config: &DatabaseConfig,
    catalog_memory: &'a SharedMemoryBudget,
    replay_memory: &'a MemoryConsolidationMemory,
) -> EncryptedReplayResources<'a> {
    let limit = RecoveryProofMemory::required_limit(&config.recovery).unwrap();
    EncryptedReplayResources {
        page_codecs: PageCodecRuntime::isolated_with_builtins(),
        proof_memory: RecoveryProofMemory::from_budget(
            SharedMemoryBudget::new(limit),
            &config.recovery,
        )
        .unwrap(),
        catalog_memory,
        replay_memory,
        projection_memory: SharedMemoryBudget::new(config.projection_migration.memory_hard_bytes),
    }
}

#[test]
fn planned_checkpoint_candidate_proves_fixed_storage_snapshot() {
    let directory = captured_storage_prefix::Input::from(
        tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap(),
    );
    let config = DatabaseConfig::new(directory.path());
    let governor = governor();
    let provider = Arc::new(FakeProvider::default());
    let codecs = PageCodecRuntime::isolated_with_builtins();
    let pack_memory = SharedMemoryBudget::new(2 * 1024 * 1024);
    let mut owner = EncryptedBootstrap::open_empty(
        directory.path(),
        resources(governor.clone(), provider.clone(), DATABASE_ID),
    )
    .unwrap();

    let first = named_context_registration_record(1, "context-a");
    let first_bytes = serde_json::to_vec(&first).unwrap();
    assert_eq!(owner.wal.append(&first_bytes).unwrap(), 1);
    publish_storage_record(&owner.storage, &first);
    assert!(owner.storage.flush_delta().unwrap());

    let predecessor_epoch = owner.wal.next_retention_epoch().unwrap();
    let predecessor = cognivium_recovery_pack_local::publish_encrypted_with_resources(
        &directory.path().join("recovery-encrypted"),
        &config.recovery.pack,
        1,
        RecoveryPackResources::new(&governor, IoContext::maintenance(), &codecs),
        EncryptedPackWriteContext {
            provider: provider.as_ref(),
            active_key_id: KEY_ID,
            database_id: DATABASE_ID,
            security_domain: SECURITY_DOMAIN,
            generation: predecessor_epoch,
            memory: &pack_memory,
        },
        |sink| sink(1, &first_bytes),
    )
    .unwrap();
    let allowed = [KEY_ID];
    crate::engine::recovery_pack::encrypted_anchor::advance_verified_retention(
        &mut owner.wal,
        directory.path(),
        &predecessor.descriptor,
        &config.recovery.pack,
        RecoveryPackResources::new(&governor, IoContext::maintenance(), &codecs),
        EncryptedPackReadContext {
            provider: provider.as_ref(),
            expected: EncryptedPackReadExpectation {
                database_id: DATABASE_ID,
                security_domain: SECURITY_DOMAIN,
                generation: predecessor_epoch,
                allowed_key_ids: &allowed,
            },
            memory: &pack_memory,
        },
    )
    .unwrap();

    let second = named_context_registration_record(2, "context-b");
    assert_eq!(
        owner
            .wal
            .append(&serde_json::to_vec(&second).unwrap())
            .unwrap(),
        2
    );
    publish_storage_record(&owner.storage, &second);
    assert!(owner.storage.flush_delta().unwrap());
    drop(owner);

    let catalog_memory = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let replay_memory = MemoryConsolidationMemory::new_replay(catalog_memory.clone());
    let replayed = EncryptedBootstrap::open_nonempty_replayed(
        &config,
        resources(governor.clone(), provider.clone(), DATABASE_ID),
        replay_resources(&config, &catalog_memory, &replay_memory),
    )
    .unwrap();
    let predecessor_anchor = replayed.wal.access().unwrap().retention_anchor().cloned();
    let predecessor_epoch = replayed.wal.access().unwrap().retention_anchor_epoch();
    let plan = replayed
        .wal
        .access()
        .unwrap()
        .prepare_retention_plan_at_sealed_head(
            cognivium_wal::EncryptedWalRetentionPlanMode::Advance,
        )
        .unwrap();
    let history =
        crate::engine::recovery_pack::encrypted_anchor::history::EncryptedCheckpointHistory::new(
            plan,
            predecessor_anchor,
            predecessor_epoch,
        )
        .unwrap();
    assert_eq!(history.head(), 2);
    let storage_snapshot = crate::engine::recovery_pack::encrypted_anchor::checkpoint::EncryptedCheckpointStorageSnapshot::capture(
        replayed.storage.as_ref(),
        history.head(),
    )
    .unwrap();

    replayed
        .storage
        .finish_encrypted_writable_replay_verified(CommitSeq(2))
        .unwrap();
    let third = named_context_registration_record(3, "context-c");
    assert_eq!(
        replayed
            .wal
            .access()
            .unwrap()
            .append(&serde_json::to_vec(&third).unwrap())
            .unwrap(),
        3
    );
    publish_storage_record(replayed.storage.as_ref(), &third);
    assert_eq!(replayed.storage.head().unwrap(), CommitSeq(3));
    replayed
        .wal
        .access()
        .unwrap()
        .validate_retention_plan(history.plan())
        .unwrap();
    assert!(
        crate::engine::recovery_pack::encrypted_anchor::checkpoint::EncryptedCheckpointStorageSnapshot::capture(
            replayed.storage.as_ref(),
            history.head(),
        )
        .is_err()
    );

    let read = EncryptedPackReadContext {
        provider: provider.as_ref(),
        expected: EncryptedPackReadExpectation {
            database_id: DATABASE_ID,
            security_domain: SECURITY_DOMAIN,
            generation: history.retention_epoch(),
            allowed_key_ids: &allowed,
        },
        memory: &pack_memory,
    };
    let candidate =
        crate::engine::recovery_pack::encrypted_anchor::checkpoint::publish_verified_candidate(
            &history,
            directory.path(),
            &config.recovery.pack,
            RecoveryPackResources::new(&governor, IoContext::commit_recovery(), &codecs),
            RecoveryPackResources::new(&governor, IoContext::maintenance(), &codecs),
            read,
            EncryptedPackWriteContext {
                provider: provider.as_ref(),
                active_key_id: KEY_ID,
                database_id: DATABASE_ID,
                security_domain: SECURITY_DOMAIN,
                generation: history.retention_epoch(),
                memory: &pack_memory,
            },
        )
        .unwrap();
    let proof_limit = RecoveryProofMemory::required_limit(&config.recovery).unwrap();
    let proof_memory =
        RecoveryProofMemory::from_budget(SharedMemoryBudget::new(proof_limit), &config.recovery)
            .unwrap();
    let verified = crate::engine::recovery_pack::encrypted_anchor::checkpoint::prove_candidate(
        &history,
        candidate,
        directory.path(),
        &storage_snapshot,
        crate::engine::recovery_pack::encrypted_anchor::checkpoint::EncryptedCheckpointProofResources {
            recovery: &config.recovery,
            page_codecs: codecs.clone(),
            proof_memory,
            pack: RecoveryPackResources::new(
                &governor,
                IoContext::commit_recovery(),
                &codecs,
            ),
            read,
        },
    )
    .unwrap();
    assert_eq!(verified.head(), 2);
    assert_eq!(verified.retention_epoch(), history.retention_epoch());
    assert_eq!(verified.descriptor().logical.last_commit_seq, 2);
    assert_eq!(verified.descriptor().logical.record_count, 2);
    assert_eq!(verified.projection_source_digest().algorithm, "blake3");
}

struct DigestRecordSequence(Vec<DurableRecord>);

impl EncryptedRecordSource for DigestRecordSequence {
    fn head(&self) -> u64 {
        2
    }

    fn unresolved_commits(&self) -> &[cognivium_wal::EncryptedWalUnresolvedCommitRange] {
        &[]
    }

    fn visit_decoded(&self, mut visitor: impl FnMut(DurableRecord) -> Result<()>) -> Result<u64> {
        for record in &self.0 {
            visitor(record.clone())?;
        }
        Ok(self.head())
    }
}

#[test]
fn encrypted_restore_history_digest_binds_record_content_and_order() {
    let first = management_record(1);
    let second = management_record(2);
    let expected =
        super::backup_history_digest::authenticated_history_digest(&DigestRecordSequence(vec![
            first.clone(),
            second.clone(),
        ]))
        .unwrap();
    let mut changed = second.clone();
    let DurableRecord::Management(record) = &mut changed else {
        unreachable!()
    };
    record.audit.action = "different-action".into();
    assert_ne!(
        super::backup_history_digest::authenticated_history_digest(&DigestRecordSequence(vec![
            first.clone(),
            changed,
        ]))
        .unwrap(),
        expected
    );
    assert!(
        super::backup_history_digest::authenticated_history_digest(&DigestRecordSequence(vec![
            second, first,
        ]))
        .is_err()
    );
}

#[test]
fn retained_encrypted_history_replays_pack_prefix_and_wal_suffix_privately() {
    if let Some(target) = std::env::var_os("COGNIVIUM_ENCRYPTED_RESTORE_CHILD_TARGET") {
        let backup = std::path::PathBuf::from(
            std::env::var_os("COGNIVIUM_ENCRYPTED_RESTORE_CHILD_BACKUP").unwrap(),
        );
        let target = std::path::PathBuf::from(target);
        let config = DatabaseConfig::new(&target);
        let provider = Arc::new(FakeProvider::default());
        let governor = governor();
        let catalog = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
        let replay_memory = MemoryConsolidationMemory::new_replay(catalog.clone());
        let result = EncryptedBootstrap::restore_published_backup_privately(
            &backup,
            &config,
            &resources(governor.clone(), provider.clone(), DATABASE_ID),
            resources(governor, provider, DATABASE_ID),
            replay_resources(&config, &catalog, &replay_memory),
        );
        panic!("encrypted restore child reached test return: {result:?}");
    }
    let directory = captured_storage_prefix::Input::from(
        tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap(),
    );
    let config = DatabaseConfig::new(directory.path());
    let governor = governor();
    let provider = Arc::new(FakeProvider::default());
    let codecs = PageCodecRuntime::isolated_with_builtins();
    let pack_memory = SharedMemoryBudget::new(2 * 1024 * 1024);
    let mut first_owner = EncryptedBootstrap::open_empty(
        directory.path(),
        resources(governor.clone(), provider.clone(), DATABASE_ID),
    )
    .unwrap();
    let first = context_registration_record(1);
    let first_bytes = serde_json::to_vec(&first).unwrap();
    assert_eq!(first_owner.wal.append(&first_bytes).unwrap(), 1);
    let authority = first_owner.storage.capture_authority(0, 0).unwrap();
    let batch =
        crate::engine::persistence::storage_record_batch(&first, true, authority.as_ref()).unwrap();
    let prepared = first_owner.storage.prepare(&batch).unwrap();
    first_owner
        .storage
        .publish(
            prepared,
            CommitReceipt {
                commit_seq: CommitSeq(1),
                durable_lsn: 1,
            },
        )
        .unwrap();
    assert!(first_owner.storage.flush_delta().unwrap());

    let generation = first_owner.wal.next_retention_generation().unwrap();
    let pack = cognivium_recovery_pack_local::publish_encrypted_with_resources(
        &directory.path().join("recovery-encrypted"),
        &config.recovery.pack,
        1,
        RecoveryPackResources::new(&governor, IoContext::maintenance(), &codecs),
        EncryptedPackWriteContext {
            provider: provider.as_ref(),
            active_key_id: KEY_ID,
            database_id: DATABASE_ID,
            security_domain: SECURITY_DOMAIN,
            generation,
            memory: &pack_memory,
        },
        |sink| sink(1, &first_bytes),
    )
    .unwrap();
    let allowed = [KEY_ID];
    crate::engine::recovery_pack::encrypted_anchor::advance_verified_retention(
        &mut first_owner.wal,
        directory.path(),
        &pack.descriptor,
        &config.recovery.pack,
        RecoveryPackResources::new(&governor, IoContext::maintenance(), &codecs),
        EncryptedPackReadContext {
            provider: provider.as_ref(),
            expected: EncryptedPackReadExpectation {
                database_id: DATABASE_ID,
                security_domain: SECURITY_DOMAIN,
                generation,
                allowed_key_ids: &allowed,
            },
            memory: &pack_memory,
        },
    )
    .unwrap();
    let mut second = context_registration_record(2);
    let DurableRecord::Management(item) = &mut second else {
        unreachable!()
    };
    let ManagementOperation::RegisterContext { context } = &mut item.operation else {
        unreachable!()
    };
    context.context_id = "context-b".into();
    item.audit.object_ids[0] = context.context_id.clone();
    assert_eq!(
        first_owner
            .wal
            .append(&serde_json::to_vec(&second).unwrap())
            .unwrap(),
        2
    );
    assert!(matches!(
        super::super::encrypted_replay::visit_decoded_records(&first_owner.wal, |_| Ok(())),
        Err(Error::RecoveryRequired { code, .. }) if code == "ENCRYPTED_HISTORY_ANCHOR_REQUIRED"
    ));
    drop(first_owner);

    let pack_directory = directory.path().join("recovery-encrypted");
    let orphan_middle = pack_directory.join(format!("PACK-{:020}.cvpack.enc", 2));
    let orphan_high = pack_directory.join(format!("PACK-{:020}.cvpack.enc", 3));
    let interrupted = pack_directory.join(format!(".PACK-{:020}.tmp-{}-1", 4, std::process::id()));
    for path in [&orphan_middle, &orphan_high, &interrupted] {
        fs::write(path, b"unreferenced ciphertext").unwrap();
    }
    let unexpected = pack_directory.join("unexpected.txt");
    fs::write(&unexpected, b"preserve").unwrap();
    let catalog_memory = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let replay_memory = MemoryConsolidationMemory::new_replay(catalog_memory.clone());
    let durable_storage_head = fs::read(directory.path().join("base/MANIFEST.head")).unwrap();
    assert!(
        EncryptedBootstrap::open_nonempty_replayed(
            &config,
            resources(governor.clone(), provider.clone(), DATABASE_ID),
            replay_resources(&config, &catalog_memory, &replay_memory),
        )
        .is_err()
    );
    assert!(orphan_middle.exists());
    assert!(orphan_high.exists());
    assert!(interrupted.exists());
    assert_eq!(
        fs::read(directory.path().join("base/MANIFEST.head")).unwrap(),
        durable_storage_head
    );
    fs::remove_file(unexpected).unwrap();
    let wal_directory = directory.path().join("wal");
    let orphan_wal = wal_directory.join("WAL-000900.enc");
    let orphan_witness = wal_directory.join("WITNESS-000900.enc");
    let wal_temporary = wal_directory.join(format!(".MANIFEST.head.tmp-{}", "a".repeat(32)));
    for path in [&orphan_wal, &orphan_witness, &wal_temporary] {
        fs::write(path, b"interrupted WAL publication").unwrap();
    }
    let mut replayed = EncryptedBootstrap::open_nonempty_replayed(
        &config,
        resources(governor.clone(), provider.clone(), DATABASE_ID),
        replay_resources(&config, &catalog_memory, &replay_memory),
    )
    .unwrap();
    assert_eq!(replayed.wal.head(), 2);
    assert_eq!(replayed.state.commit_seq, 2);
    assert_eq!(replayed.storage.head().unwrap(), CommitSeq(2));
    assert!(!replayed.storage.is_write_healthy());
    assert_eq!(replayed.pack_reclaim.deleted_files, 2);
    assert!(!replayed.pack_reclaim.directory_sync_pending);
    assert!(replayed.wal_reclaim.deleted_segments >= 1);
    assert!(replayed.wal_reclaim.deleted_witnesses >= 1);
    assert!(replayed.wal_reclaim.deleted_temporaries >= 1);
    assert_eq!(replayed.wal_reclaim.pending_files, 0);
    assert!(!replayed.wal_reclaim.directory_sync_pending);
    assert!(!orphan_wal.exists());
    assert!(!orphan_witness.exists());
    assert!(!wal_temporary.exists());
    assert!(!orphan_middle.exists());
    assert!(orphan_high.exists());
    assert!(!interrupted.exists());
    assert!(pack.path.exists());
    for id in ["context-a", "context-b"] {
        assert!(
            replayed
                .state
                .semantic
                .active_contexts
                .contains_key(&(String::from("tenant-a"), String::from(id)))
        );
    }
    let backup = captured_storage_prefix::Input::from(
        tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap(),
    );
    let names = replayed
        .with_private_backup_plan(
            &config,
            &replay_resources(&config, &catalog_memory, &replay_memory),
            None,
            |plan| {
                let names: Vec<_> = plan.sources().keys().cloned().collect();
                assert!(names.contains(&"FORMAT".to_owned()));
                assert!(names.contains(&"DATABASE_ID".to_owned()));
                assert!(
                    names.contains(&format!("recovery-encrypted/{}", pack.descriptor.file_name))
                );
                assert!(!names.contains(
                    &"recovery-encrypted/PACK-00000000000000000003.cvpack.enc".to_owned()
                ));
                assert!(names.iter().any(|name| name.starts_with("wal/WITNESS-")));
                assert!(names.iter().any(|name| name.starts_with("base/MANIFEST-")));
                for (name, source) in plan.sources() {
                    let target = backup.path().join(name);
                    fs::create_dir_all(target.parent().unwrap()).unwrap();
                    fs::copy(&source.source, target).unwrap();
                }
                Ok(names)
            },
        )
        .unwrap();
    assert!(!names.iter().any(|name| name.ends_with(".tmp")));
    let published_parent = captured_storage_prefix::Input::from(
        tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap(),
    );
    let published = published_parent.path().join("snapshot");
    let manifest = replayed
        .publish_private_backup(
            &config,
            &replay_resources(&config, &catalog_memory, &replay_memory),
            &published,
            governor.clone(),
            None,
        )
        .unwrap();
    assert_eq!(manifest.commit_seq, 2);
    assert_eq!(manifest.files.len(), names.len());
    let verified = cognivium_backup_local::verify_with_governor(
        &published,
        &BackupLimits::default(),
        &governor,
        IoContext::maintenance(),
    )
    .unwrap();
    assert!(verified.valid);
    assert_eq!(verified.commit_seq, 2);
    let unbound_namespace = published.join("index-artifacts");
    fs::create_dir(&unbound_namespace).unwrap();
    let unbound_config = DatabaseConfig::new(&published);
    assert!(matches!(
        EncryptedBootstrap::verify_published_backup_target(
            &unbound_config,
            &resources(governor.clone(), provider.clone(), DATABASE_ID),
            &replay_resources(&unbound_config, &catalog_memory, &replay_memory),
        ),
        Err(Error::Corruption { reason, .. })
            if reason == "encrypted backup contains an unbound index artifact namespace"
    ));
    fs::remove_dir(&unbound_namespace).unwrap();
    let target_resources = resources(governor.clone(), provider.clone(), DATABASE_ID);
    let target_wal = cognivium_wal::EncryptedWalReadOnly::open_existing_with_resources(
        backup.path(),
        target_resources.wal_resources(),
    )
    .unwrap();
    let target_replay = replay_resources(&config, &catalog_memory, &replay_memory);
    let target_history = EncryptedReadOnlyHistorySource {
        wal: &target_wal,
        read: EncryptedHistoryReadContext {
            database_dir: backup.path(),
            pack_config: &config.recovery.pack,
            governor: &governor,
            page_codecs: &target_replay.page_codecs,
            provider: provider.as_ref(),
            root: &target_resources.root,
            memory: &catalog_memory,
        },
    };
    let target_head_path = backup.path().join("wal/MANIFEST.head");
    let target_head_before = fs::read(&target_head_path).unwrap();
    let target_storage_head = backup.path().join("base/MANIFEST.head");
    let target_storage_before = fs::read(&target_storage_head).unwrap();
    let target_config = DatabaseConfig::new(backup.path());
    EncryptedBootstrap::validate_existing_backup_target(
        &target_config,
        &target_resources,
        &target_replay,
        2,
    )
    .unwrap();
    assert_eq!(fs::read(&target_head_path).unwrap(), target_head_before);
    assert_eq!(
        fs::read(&target_storage_head).unwrap(),
        target_storage_before
    );
    assert!(
        EncryptedBootstrap::validate_existing_backup_target(
            &target_config,
            &target_resources,
            &target_replay,
            3,
        )
        .is_err()
    );
    let mut target_records = Vec::new();
    assert_eq!(
        target_history
            .visit_decoded(|record| {
                target_records.push(record.commit_seq());
                Ok(())
            })
            .unwrap(),
        2
    );
    assert_eq!(target_records, [1, 2]);
    assert_eq!(fs::read(&target_head_path).unwrap(), target_head_before);
    let target_pack_path = backup
        .path()
        .join("recovery-encrypted")
        .join(&pack.descriptor.file_name);
    let target_pack_before = fs::read(&target_pack_path).unwrap();
    let mut target_pack_corrupt = target_pack_before.clone();
    *target_pack_corrupt.last_mut().unwrap() ^= 1;
    fs::write(&target_pack_path, target_pack_corrupt).unwrap();
    assert!(target_history.visit_decoded(|_| Ok(())).is_err());
    assert!(
        EncryptedBootstrap::validate_existing_backup_target(
            &target_config,
            &target_resources,
            &target_replay,
            2,
        )
        .is_err()
    );
    fs::write(&target_pack_path, target_pack_before).unwrap();
    let mut target_storage_corrupt = target_storage_before.clone();
    target_storage_corrupt[0] ^= 1;
    fs::write(&target_storage_head, target_storage_corrupt).unwrap();
    assert!(
        EncryptedBootstrap::validate_existing_backup_target(
            &target_config,
            &target_resources,
            &target_replay,
            2,
        )
        .is_err()
    );
    fs::write(&target_storage_head, target_storage_before).unwrap();
    assert_eq!(fs::read(&target_head_path).unwrap(), target_head_before);
    let wrong_config = DatabaseConfig::new(backup.path());
    assert!(
        replayed
            .with_private_backup_plan(
                &wrong_config,
                &replay_resources(&config, &catalog_memory, &replay_memory),
                None,
                |_| -> Result<()> { panic!("wrong root reached backup copy") },
            )
            .is_err()
    );
    replayed.state.commit_seq += 1;
    assert!(
        replayed
            .with_private_backup_plan(
                &config,
                &replay_resources(&config, &catalog_memory, &replay_memory),
                None,
                |_| -> Result<()> { panic!("wrong head reached backup copy") },
            )
            .is_err()
    );
    replayed.state.commit_seq -= 1;
    let intact_pack_for_backup = fs::read(&pack.path).unwrap();
    let mut corrupted_pack_for_backup = intact_pack_for_backup.clone();
    *corrupted_pack_for_backup.last_mut().unwrap() ^= 1;
    fs::write(&pack.path, corrupted_pack_for_backup).unwrap();
    let rejected_snapshot = published_parent.path().join("rejected");
    assert!(
        replayed
            .publish_private_backup(
                &config,
                &replay_resources(&config, &catalog_memory, &replay_memory),
                &rejected_snapshot,
                governor.clone(),
                None,
            )
            .is_err()
    );
    assert!(
        !rejected_snapshot
            .join(cognivium_backup_local::MANIFEST)
            .exists()
    );
    assert!(
        replayed
            .with_private_backup_plan(
                &config,
                &replay_resources(&config, &catalog_memory, &replay_memory),
                None,
                |_| -> Result<()> { panic!("corrupt pack reached backup copy") },
            )
            .is_err()
    );
    fs::write(&pack.path, intact_pack_for_backup).unwrap();
    let head_path_for_backup = directory.path().join("base/MANIFEST.head");
    let intact_head_for_backup = fs::read(&head_path_for_backup).unwrap();
    let mut corrupt_head_for_backup = intact_head_for_backup.clone();
    corrupt_head_for_backup[0] ^= 1;
    fs::write(&head_path_for_backup, corrupt_head_for_backup).unwrap();
    assert!(
        replayed
            .with_private_backup_plan(
                &config,
                &replay_resources(&config, &catalog_memory, &replay_memory),
                None,
                |_| -> Result<()> { panic!("corrupt Storage reached backup copy") },
            )
            .is_err()
    );
    fs::write(&head_path_for_backup, intact_head_for_backup).unwrap();
    drop(replayed);
    let restored_config = DatabaseConfig::new(backup.path());
    let restored_catalog =
        SharedMemoryBudget::new(restored_config.resources.retained_memory_hard_bytes);
    let restored_replay = MemoryConsolidationMemory::new_replay(restored_catalog.clone());
    let published_config = DatabaseConfig::new(&published);
    let published_resources = resources(governor.clone(), provider.clone(), DATABASE_ID);
    let published_replay = replay_resources(&published_config, &restored_catalog, &restored_replay);
    assert_eq!(
        EncryptedBootstrap::verify_published_backup_target(
            &published_config,
            &published_resources,
            &published_replay,
        )
        .unwrap(),
        manifest
    );
    let staging_parent = captured_storage_prefix::Input::from(
        tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap(),
    );
    let staged_database = staging_parent.path().join("database");
    let staged_config = DatabaseConfig::new(&staged_database);
    let staged_resources = resources(governor.clone(), provider.clone(), DATABASE_ID);
    assert_eq!(
        EncryptedBootstrap::seed_private_restore_staging(
            &published,
            &staged_database,
            &staged_config,
            &published_resources,
            &staged_resources,
            &published_replay,
        )
        .unwrap()
        .0,
        manifest
    );
    assert!(
        !staged_database
            .join(cognivium_backup_local::MANIFEST)
            .exists()
    );
    let staged = EncryptedBootstrap::open_nonempty_replayed(
        &staged_config,
        staged_resources,
        replay_resources(&staged_config, &restored_catalog, &restored_replay),
    )
    .unwrap();
    assert_eq!(staged.state.commit_seq, 2);
    assert_eq!(staged.storage.head().unwrap(), CommitSeq(2));
    drop(staged);
    let installed_database = staging_parent.path().join("installed");
    let installed_config = DatabaseConfig::new(&installed_database);
    let held_parent = fs::File::open(staging_parent.path()).unwrap();
    rustix::fs::flock(
        &held_parent,
        rustix::fs::FlockOperation::NonBlockingLockExclusive,
    )
    .unwrap();
    assert!(matches!(
        EncryptedBootstrap::restore_published_backup_privately(
            &published,
            &installed_config,
            &published_resources,
            resources(governor.clone(), provider.clone(), DATABASE_ID),
            published_replay.clone(),
        ),
        Err(Error::Conflict(_))
    ));
    drop(held_parent);
    assert!(!installed_database.exists());
    let retained_staging = staging_parent.path().join(format!(
        ".cognivium-restore-{}",
        blake3::hash(installed_database.file_name().unwrap().as_encoded_bytes())
    ));
    fs::create_dir(&retained_staging).unwrap();
    fs::write(retained_staging.join("sentinel"), b"retain-for-inspection").unwrap();
    let entries_before_retry = fs::read_dir(staging_parent.path()).unwrap().count();
    for _ in 0..2 {
        assert!(matches!(
            EncryptedBootstrap::restore_published_backup_privately(
                &published,
                &installed_config,
                &published_resources,
                resources(governor.clone(), provider.clone(), DATABASE_ID),
                published_replay.clone(),
            ),
            Err(Error::RecoveryRequired { code, .. }) if code == "ENCRYPTED_RESTORE_STAGING_UNVERIFIED"
        ));
        assert!(!installed_database.exists());
        assert_eq!(
            fs::read_dir(staging_parent.path()).unwrap().count(),
            entries_before_retry
        );
        assert_eq!(
            fs::read(retained_staging.join("sentinel")).unwrap(),
            b"retain-for-inspection"
        );
    }
    fs::remove_dir_all(&retained_staging).unwrap();
    let seed_io = BackupIo::new(governor.clone(), governor.clone(), IoContext::bulk());
    assert_eq!(
        cognivium_backup_local::seed_verified_snapshot_with_io(
            &published,
            &retained_staging,
            &BackupLimits::default(),
            &seed_io,
        )
        .unwrap(),
        manifest
    );
    assert!(
        retained_staging
            .join(cognivium_backup_local::MANIFEST)
            .exists()
    );
    let staged_manifest_path = retained_staging.join(cognivium_backup_local::MANIFEST);
    let staged_manifest_bytes = fs::read(&staged_manifest_path).unwrap();
    let mut mismatched_manifest: BackupManifest =
        serde_json::from_slice(&staged_manifest_bytes).unwrap();
    mismatched_manifest.created_at += 1;
    fs::write(
        &staged_manifest_path,
        serde_json::to_vec(&mismatched_manifest).unwrap(),
    )
    .unwrap();
    assert!(matches!(
        EncryptedBootstrap::restore_published_backup_privately(
            &published,
            &installed_config,
            &published_resources,
            resources(governor.clone(), provider.clone(), DATABASE_ID),
            published_replay.clone(),
        ),
        Err(Error::RecoveryRequired { code, .. }) if code == "ENCRYPTED_RESTORE_STAGING_MISMATCH"
    ));
    assert!(!installed_database.exists());
    assert_eq!(
        fs::read(&staged_manifest_path).unwrap(),
        serde_json::to_vec(&mismatched_manifest).unwrap()
    );
    fs::write(&staged_manifest_path, staged_manifest_bytes).unwrap();
    assert_eq!(
        EncryptedBootstrap::restore_published_backup_privately(
            &published,
            &installed_config,
            &published_resources,
            resources(governor.clone(), provider.clone(), DATABASE_ID),
            published_replay.clone(),
        )
        .unwrap(),
        manifest
    );
    assert!(
        !installed_database
            .join(cognivium_backup_local::MANIFEST)
            .exists()
    );
    let installed = EncryptedBootstrap::open_nonempty_replayed(
        &installed_config,
        resources(governor.clone(), provider.clone(), DATABASE_ID),
        replay_resources(&installed_config, &restored_catalog, &restored_replay),
    )
    .unwrap();
    assert_eq!(installed.state.commit_seq, 2);
    assert_eq!(installed.wal.head(), 2);
    assert_eq!(installed.storage.head().unwrap(), CommitSeq(2));
    drop(installed);
    let installed_head = installed_database.join("base/MANIFEST.head");
    let installed_head_bytes = fs::read(&installed_head).unwrap();
    assert!(matches!(
        EncryptedBootstrap::restore_published_backup_privately(
            &published,
            &installed_config,
            &published_resources,
            resources(governor.clone(), provider.clone(), DATABASE_ID),
            published_replay.clone(),
        ),
        Err(Error::Conflict(_))
    ));
    assert_eq!(fs::read(installed_head).unwrap(), installed_head_bytes);
    let fresh_database = staging_parent.path().join("fresh-install");
    assert_eq!(
        EncryptedBootstrap::restore_published_backup_privately(
            &published,
            &DatabaseConfig::new(&fresh_database),
            &published_resources,
            resources(governor.clone(), provider.clone(), DATABASE_ID),
            published_replay.clone(),
        )
        .unwrap(),
        manifest
    );
    assert!(fresh_database.exists());
    let plain_database = staging_parent.path().join("plain-staging-install");
    let plain_config = DatabaseConfig::new(&plain_database);
    let plain_staging = staging_parent.path().join(format!(
        ".cognivium-restore-{}",
        blake3::hash(plain_database.file_name().unwrap().as_encoded_bytes())
    ));
    assert_eq!(
        cognivium_backup_local::seed_verified_snapshot_with_io(
            &published,
            &plain_staging,
            &BackupLimits::default(),
            &seed_io,
        )
        .unwrap(),
        manifest
    );
    fs::remove_file(plain_staging.join(cognivium_backup_local::MANIFEST)).unwrap();
    let plain_head_path = plain_staging.join("base/MANIFEST.head");
    let plain_head = fs::read(&plain_head_path).unwrap();
    let mut damaged_plain_head = plain_head.clone();
    damaged_plain_head[0] ^= 1;
    fs::write(&plain_head_path, &damaged_plain_head).unwrap();
    assert!(matches!(
        EncryptedBootstrap::restore_published_backup_privately(
            &published,
            &plain_config,
            &published_resources,
            resources(governor.clone(), provider.clone(), DATABASE_ID),
            published_replay.clone(),
        ),
        Err(Error::RecoveryRequired { code, .. }) if code == "ENCRYPTED_RESTORE_STAGING_UNVERIFIED"
    ));
    assert!(!plain_database.exists());
    assert_eq!(fs::read(&plain_head_path).unwrap(), damaged_plain_head);
    fs::write(&plain_head_path, plain_head).unwrap();
    assert_eq!(
        EncryptedBootstrap::restore_published_backup_privately(
            &published,
            &plain_config,
            &published_resources,
            resources(governor.clone(), provider.clone(), DATABASE_ID),
            published_replay.clone(),
        )
        .unwrap(),
        manifest
    );
    let plain_reopened = EncryptedBootstrap::open_nonempty_replayed(
        &plain_config,
        resources(governor.clone(), provider.clone(), DATABASE_ID),
        replay_resources(&plain_config, &restored_catalog, &restored_replay),
    )
    .unwrap();
    assert_eq!(plain_reopened.state.commit_seq, 2);
    assert_eq!(plain_reopened.storage.head().unwrap(), CommitSeq(2));
    drop(plain_reopened);
    for (phase, target_name, manifest_present) in [
        ("published_staging", "process-published", true),
        ("plain_staging", "process-plain", false),
        ("writable_staging", "process-writable", false),
        ("renamed_before_parent_sync", "process-renamed", false),
    ] {
        let process_target = staging_parent.path().join(target_name);
        let output = Command::new(std::env::current_exe().unwrap())
            .arg("retained_encrypted_history_replays_pack_prefix_and_wal_suffix_privately")
            .arg("--nocapture")
            .env("COGNIVIUM_ENCRYPTED_RESTORE_CHILD_TARGET", &process_target)
            .env("COGNIVIUM_ENCRYPTED_RESTORE_CHILD_BACKUP", &published)
            .env("COGNIVIUM_ENCRYPTED_RESTORE_PROCESS_EXIT_AT", phase)
            .output()
            .unwrap();
        assert_eq!(
            output.status.code(),
            Some(77),
            "phase {phase}: {} {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        let process_staging = staging_parent.path().join(format!(
            ".cognivium-restore-{}",
            blake3::hash(process_target.file_name().unwrap().as_encoded_bytes())
        ));
        let process_config = DatabaseConfig::new(&process_target);
        if phase == "renamed_before_parent_sync" {
            assert!(process_target.is_dir());
            assert!(!process_staging.exists());
            let head_path = process_target.join("wal/MANIFEST.head");
            let intact_head = fs::read(&head_path).unwrap();
            let mut damaged_head = intact_head.clone();
            damaged_head[0] ^= 1;
            fs::write(&head_path, &damaged_head).unwrap();
            assert!(
                EncryptedBootstrap::finalize_private_restore_install(
                    &published,
                    &process_config,
                    &published_resources,
                    &resources(governor.clone(), provider.clone(), DATABASE_ID),
                    &published_replay,
                )
                .is_err()
            );
            assert_eq!(fs::read(&head_path).unwrap(), damaged_head);
            fs::write(&head_path, intact_head).unwrap();
            let artifact_format = process_target.join("index-artifacts/FORMAT");
            let intact_artifact_format = fs::read(&artifact_format).unwrap();
            let mut damaged_artifact_format = intact_artifact_format.clone();
            damaged_artifact_format[0] ^= 1;
            fs::write(&artifact_format, &damaged_artifact_format).unwrap();
            assert!(matches!(
                EncryptedBootstrap::finalize_private_restore_install(
                    &published,
                    &process_config,
                    &published_resources,
                    &resources(governor.clone(), provider.clone(), DATABASE_ID),
                    &published_replay,
                ),
                Err(Error::IncompatibleFormat(_))
            ));
            assert_eq!(fs::read(&artifact_format).unwrap(), damaged_artifact_format);
            fs::write(&artifact_format, intact_artifact_format).unwrap();
            let held_target = DatabaseLock::acquire_with_mode(
                &process_target,
                &governor,
                IoContext::commit_recovery(),
                DatabaseLockMode::WritableOwner,
            )
            .unwrap();
            assert!(matches!(
                EncryptedBootstrap::finalize_private_restore_install(
                    &published,
                    &process_config,
                    &published_resources,
                    &resources(governor.clone(), provider.clone(), DATABASE_ID),
                    &published_replay,
                ),
                Err(Error::AlreadyOpen(_))
            ));
            drop(held_target);
            assert_eq!(
                EncryptedBootstrap::finalize_private_restore_install(
                    &published,
                    &process_config,
                    &published_resources,
                    &resources(governor.clone(), provider.clone(), DATABASE_ID),
                    &published_replay,
                )
                .unwrap(),
                manifest
            );
            assert!(matches!(
                EncryptedBootstrap::restore_published_backup_privately(
                    &published,
                    &process_config,
                    &published_resources,
                    resources(governor.clone(), provider.clone(), DATABASE_ID),
                    published_replay.clone(),
                ),
                Err(Error::Conflict(_))
            ));
            let installed = EncryptedBootstrap::open_nonempty_replayed(
                &process_config,
                resources(governor.clone(), provider.clone(), DATABASE_ID),
                replay_resources(&process_config, &restored_catalog, &restored_replay),
            )
            .unwrap();
            assert_eq!(installed.state.commit_seq, 2);
            assert_eq!(installed.storage.head().unwrap(), CommitSeq(2));
            drop(installed);
            continue;
        }
        assert!(!process_target.exists());
        assert!(process_staging.is_dir());
        assert_eq!(
            process_staging
                .join(cognivium_backup_local::MANIFEST)
                .exists(),
            manifest_present
        );
        if phase == "writable_staging" {
            assert!(process_staging.join("LOCK").exists());
            let changed: Vec<_> = manifest
                .files
                .iter()
                .filter(|(name, file)| {
                    fs::read(process_staging.join(name))
                        .map(|bytes| blake3::hash(&bytes).to_hex().as_str() != file.blake3)
                        .unwrap_or(true)
                })
                .map(|(name, _)| name.clone())
                .collect();
            assert!(changed.contains(&"wal/MANIFEST.head".to_owned()));
            assert!(changed.iter().all(|name| name.starts_with("wal/")));
            assert!(matches!(
                EncryptedBootstrap::restore_published_backup_privately(
                    &published,
                    &process_config,
                    &published_resources,
                    resources(governor.clone(), provider.clone(), [91; 16]),
                    published_replay.clone(),
                ),
                Err(Error::InvalidInput(_))
            ));
            assert!(!process_target.exists());
        }
        assert_eq!(
            EncryptedBootstrap::restore_published_backup_privately(
                &published,
                &process_config,
                &published_resources,
                resources(governor.clone(), provider.clone(), DATABASE_ID),
                published_replay.clone(),
            )
            .unwrap(),
            manifest
        );
        let resumed = EncryptedBootstrap::open_nonempty_replayed(
            &process_config,
            resources(governor.clone(), provider.clone(), DATABASE_ID),
            replay_resources(&process_config, &restored_catalog, &restored_replay),
        )
        .unwrap();
        assert_eq!(resumed.state.commit_seq, 2);
        assert_eq!(resumed.storage.head().unwrap(), CommitSeq(2));
        drop(resumed);
    }
    let wrong_staging = staging_parent.path().join("wrong-identity");
    assert!(
        EncryptedBootstrap::seed_private_restore_staging(
            &published,
            &wrong_staging,
            &DatabaseConfig::new(&wrong_staging),
            &published_resources,
            &resources(governor.clone(), provider.clone(), [91; 16]),
            &published_replay,
        )
        .is_err()
    );
    assert!(!wrong_staging.exists());
    let decrypts = provider.decrypts.load(Ordering::SeqCst);
    assert!(
        EncryptedBootstrap::verify_published_backup_target(
            &published_config,
            &resources(governor.clone(), provider.clone(), [91; 16]),
            &published_replay,
        )
        .is_err()
    );
    assert_eq!(provider.decrypts.load(Ordering::SeqCst), decrypts);
    let published_manifest_path = published.join(cognivium_backup_local::MANIFEST);
    let published_manifest_bytes = fs::read(&published_manifest_path).unwrap();
    let mut damaged_manifest = published_manifest_bytes.clone();
    damaged_manifest[0] ^= 1;
    fs::write(&published_manifest_path, damaged_manifest).unwrap();
    let damaged_staging = staging_parent.path().join("damaged-source");
    assert!(
        EncryptedBootstrap::seed_private_restore_staging(
            &published,
            &damaged_staging,
            &DatabaseConfig::new(&damaged_staging),
            &published_resources,
            &resources(governor.clone(), provider.clone(), DATABASE_ID),
            &published_replay,
        )
        .is_err()
    );
    assert!(!damaged_staging.exists());
    assert!(
        EncryptedBootstrap::verify_published_backup_target(
            &published_config,
            &published_resources,
            &published_replay,
        )
        .is_err()
    );
    fs::write(&published_manifest_path, published_manifest_bytes).unwrap();
    let published_pack = published
        .join("recovery-encrypted")
        .join(&pack.descriptor.file_name);
    let published_pack_bytes = fs::read(&published_pack).unwrap();
    let mut damaged_published_pack = published_pack_bytes.clone();
    *damaged_published_pack.last_mut().unwrap() ^= 1;
    fs::write(&published_pack, damaged_published_pack).unwrap();
    assert!(
        EncryptedBootstrap::verify_published_backup_target(
            &published_config,
            &published_resources,
            &published_replay,
        )
        .is_err()
    );
    fs::write(&published_pack, published_pack_bytes).unwrap();
    let restored = EncryptedBootstrap::open_nonempty_replayed(
        &restored_config,
        resources(governor.clone(), provider.clone(), DATABASE_ID),
        replay_resources(&restored_config, &restored_catalog, &restored_replay),
    )
    .unwrap();
    assert_eq!(restored.wal.head(), 2);
    assert_eq!(restored.storage.head().unwrap(), CommitSeq(2));
    for id in ["context-a", "context-b"] {
        assert!(
            restored
                .state
                .semantic
                .active_contexts
                .contains_key(&(String::from("tenant-a"), String::from(id),))
        );
    }
    drop(restored);

    let storage_head_path = directory.path().join("base/MANIFEST.head");
    let durable_storage_head = fs::read(&storage_head_path).unwrap();
    let intact_pack = fs::read(&pack.path).unwrap();
    let mut corrupted = intact_pack.clone();
    *corrupted.last_mut().unwrap() ^= 1;
    fs::write(&pack.path, corrupted).unwrap();
    let error = match EncryptedBootstrap::open_nonempty_replayed(
        &config,
        resources(governor.clone(), provider.clone(), DATABASE_ID),
        replay_resources(&config, &catalog_memory, &replay_memory),
    ) {
        Ok(_) => panic!("corrupted retained pack unexpectedly replayed"),
        Err(error) => error,
    };
    assert!(matches!(
        error,
        Error::RecoveryRequired { .. } | Error::Corruption { .. }
    ));
    assert_eq!(fs::read(storage_head_path).unwrap(), durable_storage_head);

    fs::write(&pack.path, intact_pack).unwrap();
    fs::File::open(&pack.path).unwrap().sync_all().unwrap();
    fs::remove_dir_all(directory.path().join("base")).unwrap();
    let intact_pack = fs::read(&pack.path).unwrap();
    let mut corrupted = intact_pack.clone();
    *corrupted.last_mut().unwrap() ^= 1;
    fs::write(&pack.path, corrupted).unwrap();
    assert!(
        EncryptedBootstrap::open_nonempty_replayed(
            &config,
            resources(governor.clone(), provider.clone(), DATABASE_ID),
            replay_resources(&config, &catalog_memory, &replay_memory),
        )
        .is_err()
    );
    assert!(!directory.path().join("base").exists());
    fs::write(&pack.path, intact_pack).unwrap();
    fs::File::open(&pack.path).unwrap().sync_all().unwrap();
    let recovered = EncryptedBootstrap::open_nonempty_replayed(
        &config,
        resources(governor, provider, DATABASE_ID),
        replay_resources(&config, &catalog_memory, &replay_memory),
    )
    .unwrap();
    assert_eq!(recovered.wal.head(), 2);
    assert_eq!(recovered.state.commit_seq, 2);
    assert_eq!(recovered.storage.head().unwrap(), CommitSeq(2));
    assert!(!recovered.storage.is_write_healthy());
}

#[test]
fn nonempty_encrypted_restart_keeps_joint_state_private_and_recovers_missing_storage() {
    for case in 0..3 {
        let directory = tempfile::tempdir().unwrap();
        let governor = governor();
        let provider = Arc::new(FakeProvider::default());
        let mut first_owner = EncryptedBootstrap::open_empty(
            directory.path(),
            resources(governor.clone(), provider.clone(), DATABASE_ID),
        )
        .unwrap();
        let first = context_registration_record(1);
        first_owner
            .wal
            .append(&serde_json::to_vec(&first).unwrap())
            .unwrap();
        if case != 1 {
            let authority = first_owner.storage.capture_authority(0, 0).unwrap();
            let batch =
                crate::engine::persistence::storage_record_batch(&first, true, authority.as_ref())
                    .unwrap();
            let prepared = first_owner.storage.prepare(&batch).unwrap();
            first_owner
                .storage
                .publish(
                    prepared,
                    CommitReceipt {
                        commit_seq: CommitSeq(1),
                        durable_lsn: 1,
                    },
                )
                .unwrap();
            assert!(first_owner.storage.flush_delta().unwrap());
        }
        let mut second = context_registration_record(2);
        let DurableRecord::Management(item) = &mut second else {
            unreachable!()
        };
        let ManagementOperation::RegisterContext { context } = &mut item.operation else {
            unreachable!()
        };
        context.context_id = "context-b".into();
        item.audit.object_ids[0] = context.context_id.clone();
        first_owner
            .wal
            .append(&serde_json::to_vec(&second).unwrap())
            .unwrap();
        if case == 2 {
            first_owner
                .wal
                .append(&serde_json::to_vec(&management_record(3)).unwrap())
                .unwrap();
        }
        drop(first_owner);
        if case == 1 {
            fs::remove_dir_all(directory.path().join("base")).unwrap();
        }
        let config = DatabaseConfig::new(directory.path());
        let catalog_memory = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
        let replay_memory = MemoryConsolidationMemory::new_replay(catalog_memory.clone());
        let result = EncryptedBootstrap::open_nonempty_replayed(
            &config,
            resources(governor.clone(), provider.clone(), DATABASE_ID),
            replay_resources(&config, &catalog_memory, &replay_memory),
        );
        if case == 2 {
            let error = match result {
                Ok(_) => panic!("invalid nonempty WAL unexpectedly recovered"),
                Err(error) => error,
            };
            let Error::Corruption { reason, .. } = error else {
                panic!("unexpected nonempty restart error: {error}");
            };
            assert!(reason.contains("ShapeSet activation target has no compiled program"));
        } else {
            let replayed = result.unwrap();
            assert_eq!(replayed.wal.head(), 2);
            assert_eq!(replayed.storage.head().unwrap(), CommitSeq(2));
            assert_eq!(replayed.state.commit_seq, 2);
            assert!(!replayed.storage.is_write_healthy());
            assert!(matches!(
                EncryptedBootstrap::open_empty(
                    directory.path(),
                    resources(governor.clone(), provider.clone(), DATABASE_ID),
                ),
                Err(Error::AlreadyOpen(_))
            ));
            drop(replayed);
        }
        let opened = resources(governor, provider.clone(), DATABASE_ID);
        let root = TrustedEncryptedStorageRoot {
            database_id: DATABASE_ID,
            security_domain: SECURITY_DOMAIN,
            active_key_id: KEY_ID,
            historical_key_ids: &[],
        };
        let disk = LocalStorage::open_existing_encrypted_read_only_with_resources(
            directory.path(),
            opened.storage_config,
            opened.storage_resources,
            provider.as_ref(),
            root,
        )
        .unwrap();
        assert_eq!(
            disk.head().unwrap(),
            CommitSeq(if case == 1 { 0 } else { 1 })
        );
    }
}

#[test]
fn nonempty_restart_rejects_wrong_root_and_late_wal_corruption_before_storage_creation() {
    for corrupt_wal in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let governor = governor();
        let provider = Arc::new(FakeProvider::default());
        let mut first = EncryptedBootstrap::open_empty(
            directory.path(),
            resources(governor.clone(), provider.clone(), DATABASE_ID),
        )
        .unwrap();
        first
            .wal
            .append(&serde_json::to_vec(&context_registration_record(1)).unwrap())
            .unwrap();
        first
            .wal
            .append(&serde_json::to_vec(&context_registration_record(2)).unwrap())
            .unwrap();
        drop(first);
        fs::remove_dir_all(directory.path().join("base")).unwrap();
        if corrupt_wal {
            let segment = directory.path().join("wal/WAL-000001.enc");
            let mut bytes = fs::read(&segment).unwrap();
            *bytes.last_mut().unwrap() ^= 1;
            fs::write(segment, bytes).unwrap();
        }
        let generates = provider.generates.load(Ordering::SeqCst);
        let decrypts = provider.decrypts.load(Ordering::SeqCst);
        let config = DatabaseConfig::new(directory.path());
        let catalog_memory = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
        let replay_memory = MemoryConsolidationMemory::new_replay(catalog_memory.clone());
        if !corrupt_wal {
            let mut mismatched = resources(governor.clone(), provider.clone(), DATABASE_ID);
            mismatched.storage_config.freeze_rows += 1;
            assert!(matches!(
                EncryptedBootstrap::open_nonempty_replayed(
                    &config,
                    mismatched,
                    replay_resources(&config, &catalog_memory, &replay_memory),
                ),
                Err(Error::InvalidInput(_))
            ));
            assert_eq!(provider.decrypts.load(Ordering::SeqCst), decrypts);
        }
        let trusted_id = if corrupt_wal { DATABASE_ID } else { [53; 16] };
        let result = EncryptedBootstrap::open_nonempty_replayed(
            &config,
            resources(governor, provider.clone(), trusted_id),
            replay_resources(&config, &catalog_memory, &replay_memory),
        );
        assert!(result.is_err());
        assert!(!directory.path().join("base").exists());
        assert_eq!(provider.generates.load(Ordering::SeqCst), generates);
        if !corrupt_wal {
            assert_eq!(provider.decrypts.load(Ordering::SeqCst), decrypts);
        }
    }
}

#[test]
fn nonempty_restart_rejects_storage_ahead_before_wal_publication() {
    let directory = tempfile::tempdir().unwrap();
    let governor = governor();
    let provider = Arc::new(FakeProvider::default());
    let mut first = EncryptedBootstrap::open_empty(
        directory.path(),
        resources(governor.clone(), provider.clone(), DATABASE_ID),
    )
    .unwrap();
    let record = context_registration_record(1);
    first
        .wal
        .append(&serde_json::to_vec(&record).unwrap())
        .unwrap();
    let authority = first.storage.capture_authority(0, 0).unwrap();
    let batch = crate::engine::persistence::storage_record_batch(&record, true, authority.as_ref())
        .unwrap();
    let prepared = first.storage.prepare(&batch).unwrap();
    first
        .storage
        .publish(
            prepared,
            CommitReceipt {
                commit_seq: CommitSeq(1),
                durable_lsn: 1,
            },
        )
        .unwrap();
    let ahead = MutationBatch {
        mutations: vec![Mutation {
            resource_id: ResourceId::parse("system:wal-record:2").unwrap(),
            type_url: "cognivium.durable_record".into(),
            schema_version: 1,
            operation: MutationOperation::Put,
            payload: serde_json::to_vec(&management_record(2)).unwrap(),
        }],
    };
    let prepared = first.storage.prepare(&ahead).unwrap();
    first
        .storage
        .publish(
            prepared,
            CommitReceipt {
                commit_seq: CommitSeq(2),
                durable_lsn: 2,
            },
        )
        .unwrap();
    assert!(first.storage.flush_delta().unwrap());
    drop(first);
    let wal_head_file = directory.path().join("wal/MANIFEST.head");
    let prior_head = fs::read(&wal_head_file).unwrap();
    let config = DatabaseConfig::new(directory.path());
    let catalog_memory = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let replay_memory = MemoryConsolidationMemory::new_replay(catalog_memory.clone());
    let result = EncryptedBootstrap::open_nonempty_replayed(
        &config,
        resources(governor, provider, DATABASE_ID),
        replay_resources(&config, &catalog_memory, &replay_memory),
    );
    let error = match result {
        Ok(_) => panic!("Storage ahead of WAL unexpectedly recovered"),
        Err(error) => error,
    };
    assert!(matches!(error, Error::Corruption { reason, .. }
            if reason.contains("Storage head exceeds authenticated WAL head")));
    assert_eq!(fs::read(wal_head_file).unwrap(), prior_head);
}

struct RetainedUnresolvedBackupRoot(Option<tempfile::TempDir>);
impl std::ops::Deref for RetainedUnresolvedBackupRoot {
    type Target = tempfile::TempDir;
    fn deref(&self) -> &Self::Target {
        self.0.as_ref().unwrap()
    }
}
impl Drop for RetainedUnresolvedBackupRoot {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!(
                "retained_unresolved_backup_root={}",
                self.0.take().unwrap().keep().display()
            );
        }
    }
}

#[test]
fn unresolved_encrypted_commit_has_stable_private_receipt_evidence_across_restarts() {
    let directory = RetainedUnresolvedBackupRoot(Some(tempfile::tempdir().unwrap()));
    let governor = governor();
    let provider = Arc::new(FakeProvider::default());
    let mut first = EncryptedBootstrap::open_empty(
        directory.path(),
        resources(governor.clone(), provider.clone(), DATABASE_ID),
    )
    .unwrap();
    first
        .wal
        .append(&serde_json::to_vec(&context_registration_record(1)).unwrap())
        .unwrap();
    let witness = directory.path().join("wal/WITNESS-000001.enc");
    let witnessed_bytes = fs::metadata(&witness).unwrap().len();
    let mut second = context_registration_record(2);
    let DurableRecord::Management(item) = &mut second else {
        unreachable!()
    };
    let ManagementOperation::RegisterContext { context } = &mut item.operation else {
        unreachable!()
    };
    context.context_id = "context-b".into();
    item.audit.object_ids[0] = context.context_id.clone();
    first
        .wal
        .append(&serde_json::to_vec(&second).unwrap())
        .unwrap();
    drop(first);
    fs::remove_dir_all(directory.path().join("base")).unwrap();
    let witness_file = fs::OpenOptions::new().write(true).open(&witness).unwrap();
    witness_file.set_len(witnessed_bytes).unwrap();
    witness_file.sync_all().unwrap();
    let config = DatabaseConfig::new(directory.path());
    let mut previous_digest = None;
    for pass in 0..2 {
        let catalog_memory = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
        let replay_memory = MemoryConsolidationMemory::new_replay(catalog_memory.clone());
        let mut replayed = EncryptedBootstrap::open_nonempty_replayed(
            &config,
            resources(governor.clone(), provider.clone(), DATABASE_ID),
            replay_resources(&config, &catalog_memory, &replay_memory),
        )
        .unwrap();
        assert_eq!(replayed.wal.head(), 2);
        assert_eq!(replayed.wal.access().unwrap().unresolved_commits().len(), 1);
        assert_eq!(
            replayed.wal.access().unwrap().unresolved_commits()[0].first_commit_seq,
            2
        );
        let evidence = replayed.unresolved.unwrap();
        assert_eq!(
            replayed
                .wal
                .access()
                .unwrap()
                .settlement_checkpoint()
                .unwrap(),
            Some(EncryptedWalSettlementProof {
                covered_range_count: evidence.range_count,
                covered_head: evidence.wal_head,
                record_count: evidence.record_count,
                replay_digest: evidence.digest,
            })
        );
        assert_eq!(
            (
                evidence.wal_head,
                evidence.range_count,
                evidence.record_count
            ),
            (2, 1, 1)
        );
        if let Some(previous) = previous_digest {
            assert_eq!(evidence.digest, previous);
        }
        previous_digest = Some(evidence.digest);
        assert_eq!(replayed.state.commit_seq, 2);
        assert_eq!(replayed.storage.head().unwrap(), CommitSeq(2));
        assert!(!replayed.storage.is_write_healthy());
        if pass == 0 {
            let backup = RetainedUnresolvedBackupRoot(Some(
                tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap(),
            ));
            let snapshot = backup.path().join("snapshot");
            let source_wal_head = fs::read(directory.path().join("wal/MANIFEST.head")).unwrap();
            let source_storage_head =
                fs::read(directory.path().join("base/MANIFEST.head")).unwrap();
            let manifest = replayed
                .publish_private_backup(
                    &config,
                    &replay_resources(&config, &catalog_memory, &replay_memory),
                    &snapshot,
                    governor.clone(),
                    None,
                )
                .unwrap();
            assert_eq!(manifest.commit_seq, 2);
            let backup_config = DatabaseConfig::new(&snapshot);
            assert_eq!(
                EncryptedBootstrap::verify_published_backup_target(
                    &backup_config,
                    &resources(governor.clone(), provider.clone(), DATABASE_ID),
                    &replay_resources(&backup_config, &catalog_memory, &replay_memory),
                )
                .unwrap(),
                manifest
            );
            assert!(
                cognivium_backup_local::verify_with_governor(
                    &snapshot,
                    &BackupLimits::default(),
                    &governor,
                    IoContext::maintenance(),
                )
                .unwrap()
                .valid
            );
            assert_eq!(
                fs::read(snapshot.join("wal/MANIFEST.head")).unwrap(),
                source_wal_head
            );
            assert_eq!(
                fs::read(snapshot.join("base/MANIFEST.head")).unwrap(),
                source_storage_head
            );
        }
        drop(replayed);
    }
    let original_digest = previous_digest.unwrap();
    let catalog_memory = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let replay_memory = MemoryConsolidationMemory::new_replay(catalog_memory.clone());
    let retained = EncryptedBootstrap::open_nonempty_replayed(
        &config,
        resources(governor.clone(), provider.clone(), DATABASE_ID),
        replay_resources(&config, &catalog_memory, &replay_memory),
    )
    .unwrap();
    let first_range = retained.wal.access().unwrap().unresolved_commits()[0];
    assert_eq!(
        retained
            .wal
            .access()
            .unwrap()
            .settlement_checkpoint()
            .unwrap()
            .unwrap()
            .replay_digest,
        original_digest
    );
    let generation = retained
        .wal
        .access()
        .unwrap()
        .next_retention_generation()
        .unwrap();
    let pack_memory = SharedMemoryBudget::new(2 * 1024 * 1024);
    let codecs = PageCodecRuntime::isolated_with_builtins();
    let first_bytes = serde_json::to_vec(&context_registration_record(1)).unwrap();
    let second_bytes = serde_json::to_vec(&second).unwrap();
    let pack = cognivium_recovery_pack_local::publish_encrypted_with_resources(
        &directory.path().join("recovery-encrypted"),
        &config.recovery.pack,
        2,
        RecoveryPackResources::new(&governor, IoContext::maintenance(), &codecs),
        EncryptedPackWriteContext {
            provider: provider.as_ref(),
            active_key_id: KEY_ID,
            database_id: DATABASE_ID,
            security_domain: SECURITY_DOMAIN,
            generation,
            memory: &pack_memory,
        },
        |sink| {
            sink(1, &first_bytes)?;
            sink(2, &second_bytes)
        },
    )
    .unwrap();
    let allowed = [KEY_ID];
    crate::engine::recovery_pack::encrypted_anchor::advance_verified_retention(
        &mut retained.wal.access().unwrap(),
        directory.path(),
        &pack.descriptor,
        &config.recovery.pack,
        RecoveryPackResources::new(&governor, IoContext::maintenance(), &codecs),
        EncryptedPackReadContext {
            provider: provider.as_ref(),
            expected: EncryptedPackReadExpectation {
                database_id: DATABASE_ID,
                security_domain: SECURITY_DOMAIN,
                generation,
                allowed_key_ids: &allowed,
            },
            memory: &pack_memory,
        },
    )
    .unwrap();
    assert_eq!(
        retained.wal.access().unwrap().retention_anchor_generation(),
        Some(generation)
    );
    assert_eq!(
        retained.wal.access().unwrap().unresolved_commits(),
        &[first_range]
    );
    assert_eq!(
        retained
            .wal
            .access()
            .unwrap()
            .settlement_checkpoint()
            .unwrap()
            .unwrap()
            .replay_digest,
        original_digest
    );
    assert!(matches!(
        super::super::encrypted_replay::visit_decoded_records(&*retained.wal.access().unwrap(), |_| Ok(())),
        Err(Error::RecoveryRequired { code, .. }) if code == "ENCRYPTED_HISTORY_ANCHOR_REQUIRED"
    ));
    drop(retained);

    let storage_head_path = directory.path().join("base/MANIFEST.head");
    let durable_storage_head = fs::read(&storage_head_path).unwrap();
    let intact_pack = fs::read(&pack.path).unwrap();
    let mut corrupted = intact_pack.clone();
    *corrupted.last_mut().unwrap() ^= 1;
    fs::write(&pack.path, corrupted).unwrap();
    let catalog_memory = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let replay_memory = MemoryConsolidationMemory::new_replay(catalog_memory.clone());
    assert!(
        EncryptedBootstrap::open_nonempty_replayed(
            &config,
            resources(governor.clone(), provider.clone(), DATABASE_ID),
            replay_resources(&config, &catalog_memory, &replay_memory),
        )
        .is_err()
    );
    assert_eq!(fs::read(storage_head_path).unwrap(), durable_storage_head);
    fs::write(&pack.path, intact_pack).unwrap();
    fs::File::open(&pack.path).unwrap().sync_all().unwrap();

    let catalog_memory = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let replay_memory = MemoryConsolidationMemory::new_replay(catalog_memory.clone());
    let with_new_commit = EncryptedBootstrap::open_nonempty_replayed(
        &config,
        resources(governor.clone(), provider.clone(), DATABASE_ID),
        replay_resources(&config, &catalog_memory, &replay_memory),
    )
    .unwrap();
    let current_witness = fs::read_dir(directory.path().join("wal"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            path.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("WITNESS-")
        })
        .max()
        .unwrap();
    let current_witness_bytes = fs::metadata(&current_witness).unwrap().len();
    let mut third = context_registration_record(3);
    let DurableRecord::Management(item) = &mut third else {
        unreachable!()
    };
    let ManagementOperation::RegisterContext { context } = &mut item.operation else {
        unreachable!()
    };
    context.context_id = "context-c".into();
    item.audit.object_ids[0] = context.context_id.clone();
    with_new_commit
        .wal
        .access()
        .unwrap()
        .append(&serde_json::to_vec(&third).unwrap())
        .unwrap();
    drop(with_new_commit);
    let witness_file = fs::OpenOptions::new()
        .write(true)
        .open(&current_witness)
        .unwrap();
    witness_file.set_len(current_witness_bytes).unwrap();
    witness_file.sync_all().unwrap();

    let catalog_memory = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let replay_memory = MemoryConsolidationMemory::new_replay(catalog_memory.clone());
    let later = EncryptedBootstrap::open_nonempty_replayed(
        &config,
        resources(governor.clone(), provider.clone(), DATABASE_ID),
        replay_resources(&config, &catalog_memory, &replay_memory),
    )
    .unwrap();
    assert_eq!(later.wal.head(), 3);
    assert_eq!(later.wal.access().unwrap().unresolved_commits().len(), 2);
    assert_eq!(
        later.wal.access().unwrap().unresolved_commits()[0],
        first_range
    );
    assert_eq!(
        later.wal.access().unwrap().retention_anchor_generation(),
        Some(generation)
    );
    assert_eq!(later.unresolved.unwrap().range_count, 2);
    assert_ne!(later.unresolved.unwrap().digest, original_digest);
    let history_root = EncryptedBootstrapRoot {
        database_id: DATABASE_ID,
        security_domain: SECURITY_DOMAIN,
        active_key_id: KEY_ID.into(),
        historical_key_ids: Vec::new(),
    };
    let history_codecs = PageCodecRuntime::isolated_with_builtins();
    let wal = later.wal.access().unwrap();
    let history = EncryptedHistorySource {
        wal: &wal,
        database_dir: directory.path(),
        pack_config: &config.recovery.pack,
        governor: &governor,
        page_codecs: &history_codecs,
        provider: provider.as_ref(),
        root: &history_root,
        memory: &catalog_memory,
        root_lock: &later._lock,
        pack_owners: None,
    };
    let original = super::super::encrypted_unresolved::verify_prefix(
        &history,
        &later.storage,
        &later.state,
        2,
        1,
    )
    .unwrap();
    assert_eq!(original.digest, original_digest);
    assert_eq!(
        (
            original.wal_head,
            original.range_count,
            original.record_count
        ),
        (2, 1, 1)
    );
    for (head, count) in [(1, 1), (4, 1), (2, 0), (2, 3)] {
        assert!(matches!(
            super::super::encrypted_unresolved::verify_prefix(
                &history,
                &later.storage,
                &later.state,
                head,
                count,
            ),
            Err(Error::Corruption { .. })
        ));
    }
    drop(wal);
    let latest = later.unresolved.unwrap();
    assert!(
        later
            .wal
            .access()
            .unwrap()
            .publish_settlement(EncryptedWalSettlementProof {
                covered_range_count: latest.range_count,
                covered_head: latest.wal_head - 1,
                record_count: latest.record_count,
                replay_digest: latest.digest,
            })
            .is_err()
    );
    let expected = EncryptedWalSettlementProof {
        covered_range_count: latest.range_count,
        covered_head: latest.wal_head,
        record_count: latest.record_count,
        replay_digest: latest.digest,
    };
    assert_eq!(
        later.wal.access().unwrap().settlement_checkpoint().unwrap(),
        Some(expected)
    );
    let pointer = directory.path().join("wal/MANIFEST.head");
    let before = fs::read(&pointer).unwrap();
    let settled = later.publish_unresolved_settlement().unwrap();
    assert_eq!(fs::read(&pointer).unwrap(), before);
    assert_eq!(
        settled
            .wal
            .access()
            .unwrap()
            .settlement_checkpoint()
            .unwrap(),
        Some(expected)
    );
    assert!(!settled.storage.is_write_healthy());
    drop(settled);

    let catalog_memory = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let replay_memory = MemoryConsolidationMemory::new_replay(catalog_memory.clone());
    let reopened = EncryptedBootstrap::open_nonempty_replayed(
        &config,
        resources(governor.clone(), provider.clone(), DATABASE_ID),
        replay_resources(&config, &catalog_memory, &replay_memory),
    )
    .unwrap();
    assert_eq!(
        reopened
            .wal
            .access()
            .unwrap()
            .settlement_checkpoint()
            .unwrap(),
        Some(expected)
    );
    assert_eq!(reopened.wal.access().unwrap().unresolved_commits().len(), 2);
    let pointer = directory.path().join("wal/MANIFEST.head");
    let before = fs::read(&pointer).unwrap();
    let reopened = reopened.publish_unresolved_settlement().unwrap();
    assert_eq!(fs::read(&pointer).unwrap(), before);
    assert!(!reopened.storage.is_write_healthy());
    let mut fourth = context_registration_record(4);
    let DurableRecord::Management(item) = &mut fourth else {
        unreachable!()
    };
    let ManagementOperation::RegisterContext { context } = &mut item.operation else {
        unreachable!()
    };
    context.context_id = "context-d".into();
    item.audit.object_ids[0] = context.context_id.clone();
    assert_eq!(
        reopened
            .wal
            .access()
            .unwrap()
            .append(&serde_json::to_vec(&fourth).unwrap())
            .unwrap(),
        4
    );
    drop(reopened);

    let catalog_memory = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let replay_memory = MemoryConsolidationMemory::new_replay(catalog_memory.clone());
    let after_witnessed_append = EncryptedBootstrap::open_nonempty_replayed(
        &config,
        resources(governor, provider, DATABASE_ID),
        replay_resources(&config, &catalog_memory, &replay_memory),
    )
    .unwrap();
    assert_eq!(after_witnessed_append.wal.head(), 4);
    assert_eq!(
        after_witnessed_append
            .wal
            .access()
            .unwrap()
            .unresolved_commits()
            .len(),
        2
    );
    assert_eq!(
        after_witnessed_append
            .wal
            .access()
            .unwrap()
            .settlement_checkpoint()
            .unwrap(),
        Some(expected)
    );
    assert_ne!(
        after_witnessed_append.unresolved.unwrap().digest,
        expected.replay_digest
    );
    assert!(!after_witnessed_append.storage.is_write_healthy());
}

#[test]
fn encrypted_restart_rejects_authenticated_settlement_with_wrong_semantic_digest() {
    let directory = captured_storage_prefix::Input::from(tempfile::tempdir().unwrap());
    let governor = governor();
    let provider = Arc::new(FakeProvider::default());
    let mut first = EncryptedBootstrap::open_empty(
        directory.path(),
        resources(governor.clone(), provider.clone(), DATABASE_ID),
    )
    .unwrap();
    let witness = directory.path().join("wal/WITNESS-000001.enc");
    let initial_witness_bytes = fs::metadata(&witness).unwrap().len();
    first
        .wal
        .append(&serde_json::to_vec(&context_registration_record(1)).unwrap())
        .unwrap();
    drop(first);
    fs::remove_dir_all(directory.path().join("base")).unwrap();
    let witness_file = fs::OpenOptions::new().write(true).open(&witness).unwrap();
    witness_file.set_len(initial_witness_bytes).unwrap();
    witness_file.sync_all().unwrap();

    let config = DatabaseConfig::new(directory.path());
    let lock = DatabaseLock::acquire_with_mode(
        directory.path(),
        &governor,
        IoContext::commit_recovery(),
        DatabaseLockMode::WritableOwner,
    )
    .unwrap();
    let (mut wal, _) = EncryptedWalRuntime::open_existing_with_resources(
        directory.path(),
        resources(governor.clone(), provider.clone(), DATABASE_ID).wal_resources(),
        |_| Ok(()),
    )
    .unwrap();
    assert_eq!(wal.head(), 1);
    assert_eq!(wal.unresolved_commits().len(), 1);
    wal.publish_settlement(EncryptedWalSettlementProof {
        covered_range_count: 1,
        covered_head: 1,
        record_count: 1,
        replay_digest: [0; 32],
    })
    .unwrap();
    drop(wal);
    drop(lock);

    let catalog_memory = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let replay_memory = MemoryConsolidationMemory::new_replay(catalog_memory.clone());
    let result = EncryptedBootstrap::open_nonempty_replayed(
        &config,
        resources(governor, provider, DATABASE_ID),
        replay_resources(&config, &catalog_memory, &replay_memory),
    );
    assert!(matches!(result, Err(Error::Corruption { reason, .. })
            if reason.contains("encrypted WAL settlement replay proof differs")));
}

#[test]
fn settlement_key_outage_discards_private_replay_and_allows_retry() {
    let directory = tempfile::tempdir().unwrap();
    let governor = governor();
    let provider = Arc::new(FakeProvider::default());
    let mut first = EncryptedBootstrap::open_empty(
        directory.path(),
        resources(governor.clone(), provider.clone(), DATABASE_ID),
    )
    .unwrap();
    let witness = directory.path().join("wal/WITNESS-000001.enc");
    let witnessed_bytes = fs::metadata(&witness).unwrap().len();
    assert_eq!(
        first
            .wal
            .append(&serde_json::to_vec(&context_registration_record(1)).unwrap())
            .unwrap(),
        1
    );
    drop(first);
    let witness_file = fs::OpenOptions::new().write(true).open(&witness).unwrap();
    witness_file.set_len(witnessed_bytes).unwrap();
    witness_file.sync_all().unwrap();
    let storage_pointer = directory.path().join("base/MANIFEST.head");
    let original_storage_pointer = fs::read(&storage_pointer).unwrap();

    let config = DatabaseConfig::new(directory.path());
    let catalog_memory = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let replay_memory = MemoryConsolidationMemory::new_replay(catalog_memory.clone());
    provider.fail_wal_generation.store(3, Ordering::SeqCst);
    let result = EncryptedBootstrap::open_nonempty_replayed(
        &config,
        resources(governor.clone(), provider.clone(), DATABASE_ID),
        replay_resources(&config, &catalog_memory, &replay_memory),
    );
    assert!(matches!(result, Err(Error::Backpressure { code, .. })
            if code == "KEY_PROVIDER_UNAVAILABLE"));
    assert!(
        provider
            .wal_generation_failure_observed
            .load(Ordering::SeqCst)
    );
    assert_eq!(
        fs::read(&storage_pointer).unwrap(),
        original_storage_pointer
    );
    let lock = DatabaseLock::acquire_with_mode(
        directory.path(),
        &governor,
        IoContext::commit_recovery(),
        DatabaseLockMode::WritableOwner,
    )
    .unwrap();
    drop(lock);

    provider.fail_wal_generation.store(0, Ordering::SeqCst);
    let catalog_memory = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let replay_memory = MemoryConsolidationMemory::new_replay(catalog_memory.clone());
    let recovered = EncryptedBootstrap::open_nonempty_replayed(
        &config,
        resources(governor, provider, DATABASE_ID),
        replay_resources(&config, &catalog_memory, &replay_memory),
    )
    .unwrap();
    assert_eq!(recovered.wal.head(), 1);
    assert_eq!(
        recovered.wal.access().unwrap().unresolved_commits().len(),
        1
    );
    assert_eq!(recovered.state.commit_seq, 1);
    assert_eq!(recovered.storage.head().unwrap(), CommitSeq(1));
    let candidate = recovered.unresolved.unwrap();
    assert_eq!(
        recovered
            .wal
            .access()
            .unwrap()
            .settlement_checkpoint()
            .unwrap(),
        Some(EncryptedWalSettlementProof {
            covered_range_count: candidate.range_count,
            covered_head: candidate.wal_head,
            record_count: candidate.record_count,
            replay_digest: candidate.digest,
        })
    );
    assert!(!recovered.storage.is_write_healthy());
}

#[test]
fn duplicate_management_key_rejects_replay_with_confirmed_or_unresolved_prefix() {
    for witnessed_first in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let governor = governor();
        let provider = Arc::new(FakeProvider::default());
        let mut first = EncryptedBootstrap::open_empty(
            directory.path(),
            resources(governor.clone(), provider.clone(), DATABASE_ID),
        )
        .unwrap();
        let witness = directory.path().join("wal/WITNESS-000001.enc");
        let initial_bytes = fs::metadata(&witness).unwrap().len();
        let first_record = context_registration_record(1);
        let mut second_record = context_registration_record(2);
        let DurableRecord::Management(item) = &mut second_record else {
            unreachable!()
        };
        item.idempotency_key = "replay-1".into();
        let ManagementOperation::RegisterContext { context } = &mut item.operation else {
            unreachable!()
        };
        context.context_id = "context-b".into();
        item.audit.object_ids[0] = context.context_id.clone();
        first
            .wal
            .append(&serde_json::to_vec(&first_record).unwrap())
            .unwrap();
        let first_witness_bytes = fs::metadata(&witness).unwrap().len();
        first
            .wal
            .append(&serde_json::to_vec(&second_record).unwrap())
            .unwrap();
        drop(first);
        fs::remove_dir_all(directory.path().join("base")).unwrap();
        let witness_file = fs::OpenOptions::new().write(true).open(&witness).unwrap();
        witness_file
            .set_len(if witnessed_first {
                first_witness_bytes
            } else {
                initial_bytes
            })
            .unwrap();
        witness_file.sync_all().unwrap();
        let config = DatabaseConfig::new(directory.path());
        let catalog_memory = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
        let replay_memory = MemoryConsolidationMemory::new_replay(catalog_memory.clone());
        let result = EncryptedBootstrap::open_nonempty_replayed(
            &config,
            resources(governor.clone(), provider.clone(), DATABASE_ID),
            replay_resources(&config, &catalog_memory, &replay_memory),
        );
        let error = match result {
            Ok(_) => panic!("duplicate management key unexpectedly recovered"),
            Err(error) => error,
        };
        assert!(matches!(error, Error::Corruption { reason, .. }
            if reason.contains("management record repeats a durable idempotency key")));
        let opened = resources(governor, provider.clone(), DATABASE_ID);
        let root = TrustedEncryptedStorageRoot {
            database_id: DATABASE_ID,
            security_domain: SECURITY_DOMAIN,
            active_key_id: KEY_ID,
            historical_key_ids: &[],
        };
        let disk = LocalStorage::open_existing_encrypted_read_only_with_resources(
            directory.path(),
            opened.storage_config,
            opened.storage_resources,
            provider.as_ref(),
            root,
        )
        .unwrap();
        assert_eq!(disk.head().unwrap(), CommitSeq(0));
    }
}

#[test]
fn encrypted_storage_replay_keeps_suffix_private_and_discards_failed_delta() {
    for late_failure in [false, true] {
        let directory = captured_storage_prefix::Input::from(tempfile::tempdir().unwrap());
        let governor = governor();
        let provider = Arc::new(FakeProvider::default());
        let mut bootstrap = EncryptedBootstrap::open_empty(
            directory.path(),
            resources(governor.clone(), provider.clone(), DATABASE_ID),
        )
        .unwrap();
        let first = context_registration_record(1);
        bootstrap
            .wal
            .append(&serde_json::to_vec(&first).unwrap())
            .unwrap();
        let authority = bootstrap.storage.capture_authority(0, 0).unwrap();
        let batch =
            crate::engine::persistence::storage_record_batch(&first, true, authority.as_ref())
                .unwrap();
        let prepared = bootstrap.storage.prepare(&batch).unwrap();
        bootstrap
            .storage
            .publish(
                prepared,
                CommitReceipt {
                    commit_seq: CommitSeq(1),
                    durable_lsn: 1,
                },
            )
            .unwrap();
        assert!(bootstrap.storage.flush_delta().unwrap());

        let mut second = context_registration_record(2);
        let DurableRecord::Management(item) = &mut second else {
            unreachable!()
        };
        let ManagementOperation::RegisterContext { context } = &mut item.operation else {
            unreachable!()
        };
        context.context_id = "context-b".into();
        item.audit.object_ids[0] = context.context_id.clone();
        bootstrap
            .wal
            .append(&serde_json::to_vec(&second).unwrap())
            .unwrap();
        if late_failure {
            bootstrap
                .wal
                .append(&serde_json::to_vec(&management_record(3)).unwrap())
                .unwrap();
        }

        let EncryptedBootstrap {
            wal,
            storage,
            artifact_store,
            _lock: _root_lock,
        } = bootstrap;
        drop(artifact_store);
        drop(storage);
        let opened = resources(governor.clone(), provider.clone(), DATABASE_ID);
        let root = TrustedEncryptedStorageRoot {
            database_id: DATABASE_ID,
            security_domain: SECURITY_DOMAIN,
            active_key_id: KEY_ID,
            historical_key_ids: &[],
        };
        let pending = LocalStorage::open_existing_encrypted_writable_with_resources(
            directory.path(),
            opened.storage_config,
            opened.storage_resources,
            provider.clone(),
            root,
        )
        .unwrap();
        assert!(!pending.is_write_healthy());
        assert_eq!(pending.head().unwrap(), CommitSeq(1));
        let config = crate::engine::DatabaseConfig::new(directory.path());
        let catalog_memory = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
        let replay_memory =
            crate::engine::memory_consolidation_memory::MemoryConsolidationMemory::new_replay(
                catalog_memory.clone(),
            );
        let proof_limit =
            crate::engine::recovery::RecoveryProofMemory::required_limit(&config.recovery).unwrap();
        let proof_memory = crate::engine::recovery::RecoveryProofMemory::from_budget(
            SharedMemoryBudget::new(proof_limit),
            &config.recovery,
        )
        .unwrap();
        let replayed = super::super::encrypted_replay::replay_storage_suffix(
            &wal,
            pending,
            &config,
            cognivium_page_codec::PageCodecRuntime::isolated_with_builtins(),
            proof_memory,
            &catalog_memory,
            &replay_memory,
        );
        if late_failure {
            let error = match replayed {
                Ok(_) => panic!("invalid suffix unexpectedly recovered"),
                Err(error) => error,
            };
            let Error::Corruption { reason, .. } = error else {
                panic!("unexpected suffix replay error: {error}");
            };
            assert!(
                reason.contains("ShapeSet activation target has no compiled program"),
                "{reason}"
            );
        } else {
            let super::super::encrypted_replay::ReplayedStorageSuffix {
                storage: pending,
                state,
                unresolved,
                ..
            } = replayed.unwrap();
            assert!(unresolved.is_none());
            assert_eq!(state.commit_seq, 2);
            assert!(
                state
                    .semantic
                    .active_contexts
                    .contains_key(&(String::from("tenant-a"), String::from("context-b"),))
            );
            assert_eq!(pending.head().unwrap(), CommitSeq(2));
            assert!(!pending.is_write_healthy());
            drop(pending);
        }
        let disk_resources = resources(governor, provider.clone(), DATABASE_ID);
        let disk = LocalStorage::open_existing_encrypted_read_only_with_resources(
            directory.path(),
            disk_resources.storage_config,
            disk_resources.storage_resources,
            provider.as_ref(),
            root,
        )
        .unwrap();
        assert_eq!(disk.head().unwrap(), CommitSeq(1));
    }
}

#[test]
fn encrypted_storage_durable_prefix_is_checked_after_disk_reopen() {
    for case in 0..6 {
        let directory = captured_storage_prefix::Input::from(tempfile::tempdir().unwrap());
        let governor = governor();
        let provider = Arc::new(FakeProvider::default());
        let mut bootstrap = EncryptedBootstrap::open_empty(
            directory.path(),
            resources(governor.clone(), provider.clone(), DATABASE_ID),
        )
        .unwrap();
        assert_eq!(
            verify_prefix(&bootstrap.wal, &bootstrap.storage).unwrap(),
            0
        );
        let durable = context_registration_record(1);
        bootstrap
            .wal
            .append(&serde_json::to_vec(&durable).unwrap())
            .unwrap();
        assert_eq!(
            verify_prefix(&bootstrap.wal, &bootstrap.storage).unwrap(),
            0
        );

        let mut stored = durable.clone();
        if case == 1 || case == 5 {
            let DurableRecord::Management(record) = &mut stored else {
                unreachable!()
            };
            record.audit.action = "changed-after-wal".into();
        }
        let authority = bootstrap.storage.capture_authority(0, 0).unwrap();
        let mut batch =
            crate::engine::persistence::storage_record_batch(&stored, true, authority.as_ref())
                .unwrap();
        if case == 2 {
            batch.mutations[0].type_url = "cognivium.unrelated".into();
        }
        if case == 4 {
            batch.mutations.retain(|mutation| {
                !mutation
                    .resource_id
                    .as_str()
                    .starts_with("system:object-projection:2:coverage:")
            });
        }
        if case == 5 {
            batch.mutations[0].payload = serde_json::to_vec(&durable).unwrap();
        }
        let prepared = bootstrap.storage.prepare(&batch).unwrap();
        bootstrap
            .storage
            .publish(
                prepared,
                CommitReceipt {
                    commit_seq: CommitSeq(1),
                    durable_lsn: 1,
                },
            )
            .unwrap();
        if case == 3 {
            let second = MutationBatch {
                mutations: vec![Mutation {
                    resource_id: ResourceId::parse("system:wal-record:2").unwrap(),
                    type_url: "cognivium.durable_record".into(),
                    schema_version: 1,
                    operation: MutationOperation::Put,
                    payload: serde_json::to_vec(&management_record(2)).unwrap(),
                }],
            };
            let prepared = bootstrap.storage.prepare(&second).unwrap();
            bootstrap
                .storage
                .publish(
                    prepared,
                    CommitReceipt {
                        commit_seq: CommitSeq(2),
                        durable_lsn: 2,
                    },
                )
                .unwrap();
        }
        assert!(bootstrap.storage.flush_delta().unwrap());

        let opened = resources(governor, provider.clone(), DATABASE_ID);
        let root = TrustedEncryptedStorageRoot {
            database_id: DATABASE_ID,
            security_domain: SECURITY_DOMAIN,
            active_key_id: KEY_ID,
            historical_key_ids: &[],
        };
        let disk = LocalStorage::open_existing_encrypted_read_only_with_resources(
            directory.path(),
            opened.storage_config,
            opened.storage_resources,
            provider.as_ref(),
            root,
        )
        .unwrap();
        assert_eq!(
            disk.head().unwrap(),
            CommitSeq(if case == 3 { 2 } else { 1 })
        );
        if case != 0 {
            let error = verify_prefix(&bootstrap.wal, &disk).unwrap_err();
            let Error::Corruption { reason, .. } = error else {
                panic!("unexpected prefix verification error: {error}");
            };
            if case == 4 {
                assert!(reason.contains("coverage is missing"), "{reason}");
            }
            if case == 5 {
                assert!(reason.contains("source digest disagrees"), "{reason}");
            }
        } else {
            assert_eq!(verify_prefix(&bootstrap.wal, &disk).unwrap(), 1);
        }
    }
}

#[test]
fn empty_encrypted_bootstrap_creates_all_owners_and_reopens_under_lock() {
    let directory = captured_storage_prefix::Input::from(tempfile::tempdir().unwrap());
    let governor = governor();
    let provider = Arc::new(FakeProvider::default());
    let first = EncryptedBootstrap::open_empty(
        directory.path(),
        resources(governor.clone(), provider.clone(), DATABASE_ID),
    )
    .unwrap();
    assert_eq!(first.wal.head(), 0);
    assert_eq!(first.storage.head().unwrap(), CommitSeq(0));
    assert!(first.storage.is_write_healthy());
    assert!(directory.path().join("wal/MANIFEST.head").is_file());
    assert!(directory.path().join("base/MANIFEST.head").is_file());
    assert!(directory.path().join("index-artifacts/FORMAT").is_file());
    assert!(matches!(
        EncryptedBootstrap::open_empty(
            directory.path(),
            resources(governor.clone(), provider.clone(), DATABASE_ID),
        ),
        Err(Error::AlreadyOpen(_))
    ));
    let orphan = index_artifacts::publish_encrypted_index_generation(&first.artifact_store, 2);
    let orphan_name = format!(
        "i-{}-g-{:020}",
        Digest::blake3(orphan.descriptor.id.as_str().as_bytes()).value,
        orphan.descriptor.generation.0
    );
    let orphan_path = directory
        .path()
        .join("index-artifacts/generations")
        .join(orphan_name);
    assert!(orphan_path.is_dir());
    drop(first);

    let reopened = EncryptedBootstrap::open_empty(
        directory.path(),
        resources(governor, provider.clone(), DATABASE_ID),
    )
    .unwrap();
    assert!(!orphan_path.exists());
    assert_eq!(reopened.wal.head(), 0);
    assert!(reopened.storage.is_write_healthy());
    assert!(provider.decrypts.load(Ordering::SeqCst) > 0);
}

#[test]
fn encrypted_replay_decodes_records_and_discards_provisional_prefix_on_sequence_error() {
    let directory = tempfile::tempdir().unwrap();
    let governor = governor();
    let provider = Arc::new(FakeProvider::default());
    let mut bootstrap = EncryptedBootstrap::open_empty(
        directory.path(),
        resources(governor, provider, DATABASE_ID),
    )
    .unwrap();
    bootstrap
        .wal
        .append(&serde_json::to_vec(&management_record(1)).unwrap())
        .unwrap();
    let mut decoded = Vec::new();
    assert_eq!(
        super::super::encrypted_replay::visit_decoded_records(&bootstrap.wal, |record| {
            decoded.push(record.commit_seq());
            Ok(())
        })
        .unwrap(),
        1
    );
    assert_eq!(decoded, [1]);
    assert!(matches!(
        super::super::encrypted_replay::visit_decoded_records(&bootstrap.wal, |_| {
            Err(Error::Backpressure {
                code: "TEST_REPLAY_BUDGET".into(),
                message: "test budget exhausted".into(),
            })
        }),
        Err(Error::Backpressure { code, .. }) if code == "TEST_REPLAY_BUDGET"
    ));

    bootstrap
        .wal
        .append(&serde_json::to_vec(&management_record(3)).unwrap())
        .unwrap();
    let mut provisional = Vec::new();
    assert!(matches!(
        super::super::encrypted_replay::visit_decoded_records(&bootstrap.wal, |record| {
            provisional.push(record.commit_seq());
            Ok(())
        }),
        Err(Error::Corruption { .. })
    ));
    assert_eq!(provisional, [1]);
}

#[test]
fn encrypted_replay_builds_private_state_and_rejects_invalid_business_transition() {
    let directory = tempfile::tempdir().unwrap();
    let governor = governor();
    let provider = Arc::new(FakeProvider::default());
    let mut bootstrap = EncryptedBootstrap::open_empty(
        directory.path(),
        resources(governor, provider, DATABASE_ID),
    )
    .unwrap();
    bootstrap
        .wal
        .append(&serde_json::to_vec(&context_registration_record(1)).unwrap())
        .unwrap();
    let config = crate::engine::DatabaseConfig::new(directory.path());
    let memory = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let replay_memory =
        crate::engine::memory_consolidation_memory::MemoryConsolidationMemory::new_replay(
            memory.clone(),
        );
    let state = super::super::encrypted_replay::restore_state(
        &bootstrap.wal,
        &config,
        &memory,
        &replay_memory,
    )
    .unwrap();
    assert_eq!(state.commit_seq, 1);
    assert!(
        state
            .semantic
            .active_contexts
            .contains_key(&(String::from("tenant-a"), String::from("context-a")))
    );
    drop(state);

    bootstrap
        .wal
        .append(&serde_json::to_vec(&management_record(2)).unwrap())
        .unwrap();
    assert!(matches!(
        super::super::encrypted_replay::restore_state(
            &bootstrap.wal,
            &config,
            &memory,
            &replay_memory,
        ),
        Err(Error::Corruption { .. })
    ));
}

#[test]
fn empty_encrypted_bootstrap_resumes_after_wal_before_storage_publication() {
    for empty_base_directory in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let governor = governor();
        let provider = Arc::new(FakeProvider::default());
        let first = EncryptedBootstrap::open_empty(
            directory.path(),
            resources(governor.clone(), provider.clone(), DATABASE_ID),
        )
        .unwrap();
        drop(first);
        fs::remove_dir_all(directory.path().join("base")).unwrap();
        if empty_base_directory {
            fs::create_dir(directory.path().join("base")).unwrap();
        }

        let resumed = EncryptedBootstrap::open_empty(
            directory.path(),
            resources(governor, provider.clone(), DATABASE_ID),
        )
        .unwrap();
        assert_eq!(resumed.wal.head(), 0);
        assert_eq!(resumed.storage.head().unwrap(), CommitSeq(0));
        assert!(resumed.storage.is_write_healthy());
        assert!(provider.decrypts.load(Ordering::SeqCst) > 0);
    }
}

#[test]
fn encrypted_bootstrap_rejects_wrong_root_before_kms_and_nonempty_wal_before_storage() {
    let directory = tempfile::tempdir().unwrap();
    let governor = governor();
    let provider = Arc::new(FakeProvider::default());
    let first = EncryptedBootstrap::open_empty(
        directory.path(),
        resources(governor.clone(), provider.clone(), DATABASE_ID),
    )
    .unwrap();
    drop(first);
    let generates = provider.generates.load(Ordering::SeqCst);
    let decrypts = provider.decrypts.load(Ordering::SeqCst);
    assert!(
        EncryptedBootstrap::open_empty(
            directory.path(),
            resources(governor.clone(), provider.clone(), [53; 16]),
        )
        .is_err()
    );
    assert_eq!(provider.generates.load(Ordering::SeqCst), generates);
    assert_eq!(provider.decrypts.load(Ordering::SeqCst), decrypts);

    let mut reopened = EncryptedBootstrap::open_empty(
        directory.path(),
        resources(governor.clone(), provider.clone(), DATABASE_ID),
    )
    .unwrap();
    assert_eq!(
        reopened
            .wal
            .append(b"committed-before-storage-replay")
            .unwrap(),
        1
    );
    drop(reopened);
    assert!(matches!(
        EncryptedBootstrap::open_empty(
            directory.path(),
            resources(governor, provider, DATABASE_ID),
        ),
        Err(Error::RecoveryRequired { code, .. }) if code == "ENCRYPTED_REPLAY_REQUIRED"
    ));
}

#[test]
fn empty_bootstrap_authenticates_late_wal_corruption_before_replay_gate() {
    let directory = tempfile::tempdir().unwrap();
    let governor = governor();
    let provider = Arc::new(FakeProvider::default());
    let mut first = EncryptedBootstrap::open_empty(
        directory.path(),
        resources(governor.clone(), provider.clone(), DATABASE_ID),
    )
    .unwrap();
    first.wal.append(b"first-record").unwrap();
    first.wal.append(b"second-record").unwrap();
    drop(first);
    fs::remove_dir_all(directory.path().join("base")).unwrap();
    let segment = directory.path().join("wal/WAL-000001.enc");
    let mut bytes = fs::read(&segment).unwrap();
    *bytes.last_mut().unwrap() ^= 1;
    fs::write(segment, bytes).unwrap();

    assert!(matches!(
        EncryptedBootstrap::open_empty(
            directory.path(),
            resources(governor, provider, DATABASE_ID),
        ),
        Err(Error::Corruption { .. })
    ));
    assert!(!directory.path().join("base").exists());
}

#[test]
fn encrypted_bootstrap_does_not_create_storage_for_unverified_wal_head() {
    let directory = tempfile::tempdir().unwrap();
    let governor = governor();
    let context = IoContext::commit_recovery();
    let lock = DatabaseLock::acquire_with_mode(
        directory.path(),
        &governor,
        context,
        DatabaseLockMode::WritableOwner,
    )
    .unwrap();
    encrypted_root::provision_before_wal(directory.path(), DATABASE_ID, &governor, context)
        .unwrap();
    fs::create_dir(directory.path().join("wal")).unwrap();
    fs::write(directory.path().join("wal/MANIFEST.head"), b"forged").unwrap();
    drop(lock);
    let provider = Arc::new(FakeProvider::default());
    assert!(
        EncryptedBootstrap::open_empty(
            directory.path(),
            resources(governor, provider.clone(), DATABASE_ID),
        )
        .is_err()
    );
    assert!(!directory.path().join("base").exists());
    assert_eq!(provider.generates.load(Ordering::SeqCst), 0);
}

#[test]
fn empty_bootstrap_rejects_plaintext_root_member_before_kms() {
    let directory = tempfile::tempdir().unwrap();
    let governor = governor();
    let provider = Arc::new(FakeProvider::default());
    let first = EncryptedBootstrap::open_empty(
        directory.path(),
        resources(governor.clone(), provider.clone(), DATABASE_ID),
    )
    .unwrap();
    drop(first);
    fs::write(directory.path().join("CURRENT"), b"wal/MANIFEST.json\n").unwrap();
    let generates = provider.generates.load(Ordering::SeqCst);
    let decrypts = provider.decrypts.load(Ordering::SeqCst);
    assert!(
        EncryptedBootstrap::open_empty(
            directory.path(),
            resources(governor.clone(), provider.clone(), DATABASE_ID),
        )
        .is_err()
    );
    assert_eq!(provider.generates.load(Ordering::SeqCst), generates);
    assert_eq!(provider.decrypts.load(Ordering::SeqCst), decrypts);
    fs::remove_file(directory.path().join("CURRENT")).unwrap();
    fs::remove_dir_all(directory.path().join("base")).unwrap();
    fs::create_dir(directory.path().join("recovery-encrypted")).unwrap();
    assert!(
        EncryptedBootstrap::open_empty(
            directory.path(),
            resources(governor, provider.clone(), DATABASE_ID),
        )
        .is_err()
    );
    assert_eq!(provider.generates.load(Ordering::SeqCst), generates);
    assert_eq!(provider.decrypts.load(Ordering::SeqCst), decrypts);
}

#[path = "tests/captured_backup_data.rs"]
mod captured_backup_data;
