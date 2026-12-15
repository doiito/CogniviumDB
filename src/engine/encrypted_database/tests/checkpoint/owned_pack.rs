//! The live Root owner must keep the exact selected pack after checkpoint/reopen.
use super::*;
use crate::engine::test_tempdir as tempfile;
use std::os::unix::fs::MetadataExt;

struct FailureRoot(Option<tempfile::TempDir>);
impl FailureRoot {
    fn new() -> Self {
        Self(Some(tempfile::tempdir().unwrap()))
    }
    fn path(&self) -> &Path {
        self.0.as_ref().unwrap().path()
    }
}
impl Drop for FailureRoot {
    fn drop(&mut self) {
        if thread::panicking() {
            eprintln!(
                "retained_root_pack_owner_failure_root={}",
                self.0.take().unwrap().keep().display()
            );
        }
    }
}

fn runtime(provider: &Arc<Provider>) -> DatabaseRuntime {
    DatabaseRuntime::default()
        .with_encryption_key_provider(provider.clone())
        .unwrap()
}

fn readable_originals(identity: (u64, u64)) -> usize {
    let mut count = 0;
    for entry in fs::read_dir("/proc/self/fd").unwrap() {
        let entry = entry.unwrap();
        let Ok(meta) = fs::metadata(entry.path()) else {
            continue;
        };
        if (meta.dev(), meta.ino()) == identity {
            let info =
                fs::read_to_string(Path::new("/proc/self/fdinfo").join(entry.file_name())).unwrap();
            let flags = info
                .lines()
                .find_map(|s| s.strip_prefix("flags:\t"))
                .unwrap();
            assert_ne!(u32::from_str_radix(flags, 8).unwrap() & 3, 1);
            count += 1;
        }
    }
    count
}

fn checkpointed(
    root: &FailureRoot,
    provider: &Arc<Provider>,
) -> (EncryptedDatabase, DatabaseConfig, (u64, u64)) {
    let target = root.path().join("database");
    let config = DatabaseConfig::new(&target).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    let db = EncryptedDatabase::open(config.clone(), runtime(provider)).unwrap();
    db.ingest("tenant-pack-owner", "seed", input("pack-owner:seed"))
        .unwrap();
    db.checkpoint(
        checkpoint_options(EncryptedCheckpointMode::Advance, SUCCESS_DEADLINE),
        &AtomicBool::new(false),
    )
    .unwrap();
    let (anchor, _) = db.runtime.encrypted_checkpoint_anchor_for_test().unwrap();
    let path = target.join(anchor.unwrap().artifact_path);
    let meta = fs::metadata(path).unwrap();
    (db, config, (meta.dev(), meta.ino()))
}

#[test]
fn completed_checkpoint_keeps_selected_pack_original_readable_until_database_drop() {
    let root = FailureRoot::new();
    let provider = Arc::new(Provider::default());
    let (database, _, identity) = checkpointed(&root, &provider);
    assert_eq!(
        readable_originals(identity),
        1,
        "completed checkpoint must transfer its original File into the live Root owner"
    );
    std::hint::black_box(&database);
    drop(database);
    assert_eq!(readable_originals(identity), 0);
}

#[test]
fn restart_keeps_first_authenticated_pack_file_until_database_drop() {
    let root = FailureRoot::new();
    let provider = Arc::new(Provider::default());
    let (database, config, identity) = checkpointed(&root, &provider);
    drop(database);
    assert_eq!(readable_originals(identity), 0);
    let reopened = EncryptedDatabase::open(config, runtime(&provider)).unwrap();
    assert_eq!(reopened.commit_seq().unwrap(), 1);
    assert_eq!(
        readable_originals(identity),
        1,
        "restart must retain the original authenticated pack File instead of reopening later"
    );
    std::hint::black_box(&reopened);
    drop(reopened);
    assert_eq!(readable_originals(identity), 0);
}

#[test]
fn refresh_reclaims_old_name_but_captured_predecessor_keeps_original_readable() {
    let root = FailureRoot::new();
    let provider = Arc::new(Provider::default());
    let (database, config, identity) = checkpointed(&root, &provider);
    let old_anchor = database
        .runtime
        .encrypted_checkpoint_anchor_for_test()
        .unwrap()
        .0
        .unwrap();
    let phase = database
        .runtime
        .capture_encrypted_checkpoint_phase_a(cognivium_wal::EncryptedWalRetentionPlanMode::Refresh)
        .unwrap()
        .unwrap();
    database
        .checkpoint(
            checkpoint_options(EncryptedCheckpointMode::Refresh, SUCCESS_DEADLINE),
            &AtomicBool::new(false),
        )
        .unwrap();
    assert!(!config.data_dir.join(old_anchor.artifact_path).exists());
    assert_eq!(readable_originals(identity), 1);
    let keys = [KEY_ID];
    let resources = &database.resources;
    let mut seen = 0;
    assert_eq!(
        phase
            .history()
            .visit_authenticated_records(
                &config.data_dir,
                &config.recovery.pack,
                cognivium_recovery_pack_local::RecoveryPackResources::new(
                    resources.resource_governor.device_io(),
                    cognivium_resource_governor::IoContext::maintenance(),
                    &resources.page_codecs,
                ),
                cognivium_recovery_pack_local::EncryptedPackReadContext {
                    provider: provider.as_ref(),
                    expected: cognivium_recovery_pack_local::EncryptedPackReadExpectation {
                        database_id: DATABASE_ID,
                        security_domain: SECURITY_DOMAIN,
                        generation: phase.history().retention_epoch(),
                        allowed_key_ids: &keys,
                    },
                    memory: &resources.recovery_pack_envelope_memory,
                },
                |seq, _| {
                    seen += 1;
                    assert_eq!(seq, 1);
                    Ok(())
                },
            )
            .unwrap(),
        1
    );
    assert_eq!(seen, 1);
    drop(phase);
    assert_eq!(readable_originals(identity), 0);
}

#[derive(Default)]
struct RotatingProvider(AtomicUsize);
const KEY_B: &str = "kms://encrypted-checkpoint-production-owner/B";
impl KeyProvider for RotatingProvider {
    fn generate_data_key(
        &self,
        key: &str,
        _: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
        if key != KEY_ID && key != KEY_B {
            return Err(KeyProviderError::AccessDenied);
        }
        let ordinal = self.0.fetch_add(1, Ordering::SeqCst).wrapping_add(1) as u8;
        GeneratedDataKey::new(key.into(), vec![ordinal], Zeroizing::new([ordinal; 32]))
    }
    fn decrypt_data_key(
        &self,
        key: &str,
        wrapped: &[u8],
        _: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        if (key != KEY_ID && key != KEY_B) || wrapped.len() != 1 {
            return Err(KeyProviderError::AccessDenied);
        }
        Ok(Zeroizing::new([wrapped[0]; 32]))
    }
}

#[test]
fn historical_predecessor_key_remains_in_live_audit_until_last_phase_drop() {
    let root = FailureRoot::new();
    let target = root.path().join("database");
    let provider = Arc::new(RotatingProvider::default());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider)
        .unwrap();
    let old = EncryptedDatabase::open(
        DatabaseConfig::new(&target).with_encryption(
            DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
        ),
        runtime.clone(),
    )
    .unwrap();
    old.ingest("tenant-old-pack", "seed", input("old-pack:seed"))
        .unwrap();
    old.checkpoint(
        checkpoint_options(EncryptedCheckpointMode::Advance, SUCCESS_DEADLINE),
        &AtomicBool::new(false),
    )
    .unwrap();
    drop(old);
    let config = DatabaseConfig::new(&target).with_encryption(
        DatabaseEncryptionConfig::from_key_policy(
            DATABASE_ID,
            SECURITY_DOMAIN,
            KEY_B.to_owned(),
            vec![KEY_ID.into()],
        )
        .unwrap(),
    );
    let database = EncryptedDatabase::open(config, runtime).unwrap();
    assert_eq!(
        database
            .key_dependency_snapshot()
            .unwrap()
            .recovery_pack_historical_version_owners,
        1
    );
    let phase = database
        .runtime
        .capture_encrypted_checkpoint_phase_a(cognivium_wal::EncryptedWalRetentionPlanMode::Refresh)
        .unwrap()
        .unwrap();
    database
        .checkpoint(
            checkpoint_options(EncryptedCheckpointMode::Refresh, SUCCESS_DEADLINE),
            &AtomicBool::new(false),
        )
        .unwrap();
    let retained = database.key_dependency_snapshot().unwrap();
    assert!(!retained.recovery_pack_uses_historical_key);
    assert_eq!(retained.recovery_pack_historical_version_owners, 1);
    assert!(!retained.local_retirement_ready);
    drop(phase);
    assert_eq!(
        database
            .key_dependency_snapshot()
            .unwrap()
            .recovery_pack_historical_version_owners,
        0
    );
}

#[cfg(feature = "fault-injection")]
#[test]
fn audit_rejects_last_pack_owner_drop_between_real_captures_without_head_change() {
    let root = FailureRoot::new();
    let target = root.path().join("database");
    let provider = Arc::new(RotatingProvider::default());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider)
        .unwrap();
    let old = EncryptedDatabase::open(
        DatabaseConfig::new(&target).with_encryption(
            DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
        ),
        runtime.clone(),
    )
    .unwrap();
    old.ingest("tenant-audit-pack", "seed", input("audit-pack:seed"))
        .unwrap();
    old.checkpoint(
        checkpoint_options(EncryptedCheckpointMode::Advance, SUCCESS_DEADLINE),
        &AtomicBool::new(false),
    )
    .unwrap();
    drop(old);
    let controller = EncryptedKeyDependencyAuditFaultController::default();
    let mut config = DatabaseConfig::new(&target).with_encryption(
        DatabaseEncryptionConfig::from_key_policy(
            DATABASE_ID,
            SECURITY_DOMAIN,
            KEY_B.to_owned(),
            vec![KEY_ID.into()],
        )
        .unwrap(),
    );
    config.key_dependency_audit_faults = Some(controller.clone());
    let database = Arc::new(EncryptedDatabase::open(config, runtime).unwrap());
    let phase = database
        .runtime
        .capture_encrypted_checkpoint_phase_a(cognivium_wal::EncryptedWalRetentionPlanMode::Refresh)
        .unwrap()
        .unwrap();
    // Isolate the pack lifetime: release WAL/Storage plan leases before the
    // first audit so dropping this cap changes only pack owner facts.
    let original = phase.history().predecessor_owner_for_test().unwrap();
    database
        .checkpoint(
            checkpoint_options(EncryptedCheckpointMode::Refresh, SUCCESS_DEADLINE),
            &AtomicBool::new(false),
        )
        .unwrap();
    drop(phase);
    let mut before = database.key_dependency_snapshot().unwrap();
    assert!(!before.recovery_pack_uses_historical_key);
    assert_eq!(before.recovery_pack_historical_version_owners, 1);
    assert!(!before.local_retirement_ready);
    let pause = controller
        .arm_pause(EncryptedKeyDependencyAuditFaultPoint::AfterIndexScan)
        .unwrap();
    let auditing = database.clone();
    let audit = thread::spawn(move || auditing.key_dependency_snapshot());
    pause.wait_until_hit(Duration::from_secs(30)).unwrap();
    drop(original);
    pause.release().unwrap();
    let error = audit.join().unwrap().unwrap_err();
    assert!(matches!(error, Error::Backpressure { ref code, .. }
        if code=="ENCRYPTION_DEPENDENCY_AUDIT_STALE"));
    let after = database.key_dependency_snapshot().unwrap();
    assert_eq!(after.recovery_pack_historical_version_owners, 0);
    assert_eq!(after.snapshot_seq, before.snapshot_seq);
    before.recovery_pack_historical_version_owners = 0;
    before.local_retirement_ready = after.local_retirement_ready;
    assert_eq!(before, after);
}
