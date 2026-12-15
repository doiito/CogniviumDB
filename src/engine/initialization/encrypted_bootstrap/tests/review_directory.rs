use crate::engine::test_tempdir as tempfile;
use std::collections::BTreeMap;
use std::time::Duration;

use super::*;
use crate::engine::{Database, DatabaseEncryptionConfig, DatabaseRuntime, EncryptedDatabase};

const LOCATOR: &str = "cognivium.observation.review-locator.v1";
const COVERAGE: &str = "cognivium.object.coverage.v4";
const MARKER: &[u8] = b"private-review-backfill-payload-marker";

#[path = "review_directory/stream.rs"]
mod stream;

#[derive(Default)]
struct ProbeProvider {
    inner: FakeProvider,
    scratch: AtomicUsize,
    generation: AtomicU64,
    deny_scratch: AtomicBool,
    unavailable_scratch: AtomicBool,
    scratch_delay: std::sync::Mutex<Option<Duration>>,
}

impl KeyProvider for ProbeProvider {
    fn generate_data_key(
        &self,
        key: &str,
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
        if context[64] == ObjectKind::Scratch as u8 {
            assert_eq!(&context[8..24], &DATABASE_ID);
            assert_eq!(&context[24..40], &SECURITY_DOMAIN);
            let generation = u64::from_le_bytes(context[56..64].try_into().unwrap());
            assert_ne!(generation, 0);
            let old = self.generation.swap(generation, Ordering::SeqCst);
            assert!(old == 0 || old == generation);
            self.scratch.fetch_add(1, Ordering::SeqCst);
            if self.unavailable_scratch.load(Ordering::SeqCst) {
                return Err(KeyProviderError::Unavailable);
            }
            if self.deny_scratch.load(Ordering::SeqCst) {
                return Err(KeyProviderError::AccessDenied);
            }
            if let Some(delay) = self.scratch_delay.lock().unwrap().take() {
                std::thread::sleep(delay);
            }
        }
        self.inner.generate_data_key(key, context)
    }

    fn decrypt_data_key(
        &self,
        key: &str,
        wrapped: &[u8],
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        self.inner.decrypt_data_key(key, wrapped, context)
    }
}

fn proof_key(seq: u64) -> ResourceId {
    ResourceId::parse(format!("system:object-projection:4:coverage:{seq:020}")).unwrap()
}

fn strip(batch: &mut MutationBatch) {
    batch
        .mutations
        .retain(|row| row.type_url != LOCATOR && row.type_url != COVERAGE);
}

fn source() -> (tempfile::TempDir, Database, Vec<DurableRecord>) {
    let directory = tempfile::tempdir().unwrap();
    let mut config = crate::engine::test_config::bounded_database_fixture(directory.path());
    config.observation_quarantine.review_ttl = None;
    config.observation_quarantine.rejected_ttl = None;
    let db = Database::open(config).unwrap();
    let mut input = crate::engine::tests::input();
    input.text = std::str::from_utf8(MARKER).unwrap().into();
    input.confidence = 0.7;
    let first = db.ingest("tenant-a", "review-a", input.clone()).unwrap();
    db.ingest("tenant-b", "review-b", input.clone()).unwrap();
    db.promote(
        "tenant-a",
        &first.external_observation_id,
        "promote-a",
        &crate::model::PromotionRequest {
            expected_commit_seq: first.commit_seq,
            reviewer: "authenticated-fixture".into(),
            reason: "accepted".into(),
        },
    )
    .unwrap();
    input.valid_to = Some(0);
    input.confidence = 0.95;
    db.ingest("tenant-a", "reject-a", input).unwrap();
    let records = stored_records(&db, 4);
    (directory, db, records)
}

fn stored_records(db: &Database, head: u64) -> Vec<DurableRecord> {
    (1..=head)
        .map(|seq| {
            let snapshot = db.storage.snapshot(CommitSeq(seq)).unwrap();
            let key = ResourceId::parse(format!("system:wal-record:{seq}")).unwrap();
            serde_json::from_slice(&snapshot.get_row(&key).unwrap().unwrap().payload).unwrap()
        })
        .collect()
}

fn seed(
    config: &DatabaseConfig,
    provider: Arc<dyn KeyProvider>,
    records: &[DurableRecord],
    storage_head: u64,
    pack_head: u64,
    mut revise: impl FnMut(u64, &mut MutationBatch),
) {
    let governor = governor();
    let mut owner = EncryptedBootstrap::open_empty(
        &config.data_dir,
        resources(governor.clone(), provider.clone(), DATABASE_ID),
    )
    .unwrap();
    for record in records {
        let seq = record.commit_seq();
        assert_eq!(
            owner
                .wal
                .append(&serde_json::to_vec(record).unwrap())
                .unwrap(),
            seq
        );
        if seq <= storage_head {
            let authority = owner.storage.capture_authority(seq - 1, seq - 1).unwrap();
            let mut batch =
                crate::engine::persistence::storage_record_batch(record, true, authority.as_ref())
                    .unwrap();
            revise(seq, &mut batch);
            let prepared = owner.storage.prepare(&batch).unwrap();
            owner
                .storage
                .publish(
                    prepared,
                    CommitReceipt {
                        commit_seq: CommitSeq(seq),
                        durable_lsn: seq,
                    },
                )
                .unwrap();
            if seq == storage_head || seq == pack_head {
                assert!(owner.storage.flush_delta().unwrap());
            }
        }
        if seq == pack_head {
            let codecs = PageCodecRuntime::isolated_with_builtins();
            let memory = SharedMemoryBudget::new(2 * 1024 * 1024);
            let generation = owner.wal.next_retention_epoch().unwrap();
            let pack = cognivium_recovery_pack_local::publish_encrypted_with_resources(
                &config.data_dir.join("recovery-encrypted"),
                &config.recovery.pack,
                seq,
                RecoveryPackResources::new(&governor, IoContext::maintenance(), &codecs),
                EncryptedPackWriteContext {
                    provider: provider.as_ref(),
                    active_key_id: KEY_ID,
                    database_id: DATABASE_ID,
                    security_domain: SECURITY_DOMAIN,
                    generation,
                    memory: &memory,
                },
                |sink| {
                    for item in &records[..seq as usize] {
                        sink(item.commit_seq(), &serde_json::to_vec(item).unwrap())?;
                    }
                    Ok(())
                },
            )
            .unwrap();
            crate::engine::recovery_pack::encrypted_anchor::advance_verified_retention(
                &mut owner.wal,
                &config.data_dir,
                &pack.descriptor,
                &config.recovery.pack,
                RecoveryPackResources::new(&governor, IoContext::maintenance(), &codecs),
                EncryptedPackReadContext {
                    provider: provider.as_ref(),
                    expected: EncryptedPackReadExpectation {
                        database_id: DATABASE_ID,
                        security_domain: SECURITY_DOMAIN,
                        generation,
                        allowed_key_ids: &[KEY_ID],
                    },
                    memory: &memory,
                },
            )
            .unwrap();
        }
    }
}

fn open(
    config: &DatabaseConfig,
    provider: Arc<dyn KeyProvider>,
) -> Result<EncryptedReplayedBootstrap> {
    let catalog = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let replay = MemoryConsolidationMemory::new_replay(catalog.clone());
    EncryptedBootstrap::open_nonempty_replayed(
        config,
        resources(governor(), provider, DATABASE_ID),
        replay_resources(config, &catalog, &replay),
    )
}

fn assert_coverage(storage: &LocalStorage, head: u64, expected: bool) {
    let authority = storage.capture_authority(head, head).unwrap();
    assert_eq!(
        authority
            .review_directory_prefix(authority.projection_source().unwrap())
            .unwrap()
            .is_some(),
        expected
    );
}

fn bytes(path: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut files = BTreeMap::new();
    let mut pending = vec![path.to_path_buf()];
    while let Some(path) = pending.pop() {
        for entry in fs::read_dir(path).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_dir() {
                pending.push(entry.path());
            } else {
                files.insert(entry.path(), fs::read(entry.path()).unwrap());
            }
        }
    }
    files
}

fn head(config: &DatabaseConfig) -> Vec<u8> {
    fs::read(config.data_dir.join("base/MANIFEST.head")).unwrap()
}

fn assert_ciphertext(config: &DatabaseConfig) {
    for namespace in ["wal", "base", "recovery-encrypted", "projection-scratch"] {
        let path = config.data_dir.join(namespace);
        if !path.exists() {
            continue;
        }
        for value in bytes(&path).values() {
            for needle in [MARKER, b"CGORBE01", b"CGORVW01"] {
                assert!(!value.windows(needle.len()).any(|part| part == needle));
            }
        }
    }
}

#[test]
fn retained_pack_and_partial_prefix_rebuild_all_snapshots_before_public_open() {
    let (_source_dir, source, records) = source();
    let directory = tempfile::tempdir().unwrap();
    let config = DatabaseConfig::new(directory.path());
    let provider = Arc::new(ProbeProvider::default());
    seed(&config, provider.clone(), &records, 3, 2, |seq, batch| {
        if seq <= 2 {
            strip(batch);
        }
    });
    let before = head(&config);
    let opened = open(&config, provider.clone()).unwrap();
    assert_eq!(opened.state.commit_seq, 4);
    assert!(!opened.storage.is_write_healthy());
    assert_coverage(&opened.storage, 4, true);
    for seq in 1..=4 {
        assert_eq!(
            opened
                .storage
                .snapshot(CommitSeq(seq))
                .unwrap()
                .scan_type(LOCATOR)
                .unwrap(),
            source
                .storage
                .snapshot(CommitSeq(seq))
                .unwrap()
                .scan_type(LOCATOR)
                .unwrap(),
            "at {seq}"
        );
    }
    assert_ne!(head(&config), before);
    // Writable recovery can publish a settlement Control and reclaim obsolete
    // WAL files. Compare authenticated business history, including the pack.
    let inspection = resources(governor(), provider.clone(), DATABASE_ID);
    let codecs = PageCodecRuntime::isolated_with_builtins();
    let catalog = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let wal = opened.wal.access().unwrap();
    let history = EncryptedHistorySource {
        wal: &wal,
        database_dir: &config.data_dir,
        pack_config: &config.recovery.pack,
        governor: &inspection.governor,
        page_codecs: &codecs,
        provider: provider.as_ref(),
        root: &inspection.root,
        memory: &catalog,
        root_lock: &opened._lock,
        pack_owners: None,
    };
    let mut observed = 0;
    assert_eq!(
        history
            .visit_decoded(|record| {
                assert_eq!(
                    serde_json::to_vec(&record).unwrap(),
                    serde_json::to_vec(&records[observed]).unwrap()
                );
                observed += 1;
                Ok(())
            })
            .unwrap(),
        4
    );
    assert_eq!(observed, 4);
    assert!(provider.scratch.load(Ordering::SeqCst) >= 2);
    assert_ciphertext(&config);
    assert!(
        fs::read_dir(directory.path().join("projection-scratch"))
            .unwrap()
            .next()
            .is_none()
    );
    let migrated = head(&config);
    let keys = provider.scratch.load(Ordering::SeqCst);
    drop(wal);
    drop(opened);
    let profile = DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap();
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider.clone())
        .unwrap();
    let db = EncryptedDatabase::open(config.clone().with_encryption(profile), runtime).unwrap();
    assert_eq!(head(&config), migrated);
    assert_eq!(provider.scratch.load(Ordering::SeqCst), keys);
    drop(db);
}

#[test]
fn public_open_migrates_before_online_write_and_offline_key_inspection() {
    let directory = tempfile::tempdir().unwrap();
    let config = DatabaseConfig::new(directory.path());
    let provider = Arc::new(ProbeProvider::default());
    seed(
        &config,
        provider.clone(),
        &[context_registration_record(1)],
        1,
        0,
        |_, batch| strip(batch),
    );
    let profile = DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap();
    let config = config.with_encryption(profile);
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider.clone())
        .unwrap();
    let db = EncryptedDatabase::open(config.clone(), runtime.clone()).unwrap();
    assert!(provider.scratch.load(Ordering::SeqCst) >= 1);
    let result = db
        .ingest(
            "tenant-public",
            "after-directory-migration",
            crate::engine::tests::input(),
        )
        .unwrap();
    assert_eq!(result.commit_seq, 2);
    assert_eq!(db.key_dependency_snapshot().unwrap().snapshot_seq, 2);
    let scratch_keys = provider.scratch.load(Ordering::SeqCst);
    let backup_parent = tempfile::tempdir().unwrap();
    let backup = backup_parent.path().join("backup");
    let manifest = db.backup(&backup).unwrap();
    assert_eq!(manifest.commit_seq, 2);
    assert!(
        manifest
            .files
            .keys()
            .all(|path| !path.starts_with("projection-scratch"))
    );
    assert!(!backup.join("projection-scratch").exists());
    let mut restored_config = config.clone();
    restored_config.data_dir = backup_parent.path().join("restored");
    EncryptedDatabase::restore(&backup, restored_config.clone(), runtime.clone()).unwrap();
    let restored = EncryptedDatabase::open(restored_config, runtime.clone()).unwrap();
    assert_eq!(restored.key_dependency_snapshot().unwrap().snapshot_seq, 2);
    assert_eq!(
        restored
            .ingest(
                "tenant-public",
                "after-restore",
                crate::engine::tests::input()
            )
            .unwrap()
            .commit_seq,
        3
    );
    assert_eq!(provider.scratch.load(Ordering::SeqCst), scratch_keys);
    drop(restored);
    drop(db);
    let before = bytes(directory.path());
    assert_eq!(
        EncryptedDatabase::inspect_key_dependencies(config, runtime)
            .unwrap()
            .snapshot_seq,
        2
    );
    assert_eq!(bytes(directory.path()), before);
}

#[test]
fn legacy_read_only_open_preserves_missing_coverage_and_every_file() {
    let (_source_dir, _source, records) = source();
    let directory = tempfile::tempdir().unwrap();
    let config = DatabaseConfig::new(directory.path());
    let provider = Arc::new(ProbeProvider::default());
    seed(&config, provider.clone(), &records, 2, 0, |_, batch| {
        strip(batch)
    });
    let before = bytes(directory.path());
    let catalog = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let replay = MemoryConsolidationMemory::new_replay(catalog.clone());
    let opened = EncryptedBootstrap::open_installed_read_only(
        &config,
        &resources(governor(), provider.clone(), DATABASE_ID),
        &replay_resources(&config, &catalog, &replay),
        4,
    )
    .unwrap();
    assert_coverage(&opened.storage, 4, false);
    assert_eq!(bytes(directory.path()), before);
    assert_eq!(provider.scratch.load(Ordering::SeqCst), 0);
}

#[test]
fn non_observation_history_backfills_empty_directory_at_the_authenticated_head() {
    let directory = tempfile::tempdir().unwrap();
    let config = DatabaseConfig::new(directory.path());
    let provider = Arc::new(ProbeProvider::default());
    seed(
        &config,
        provider.clone(),
        &[context_registration_record(1)],
        1,
        0,
        |_, batch| strip(batch),
    );
    let opened = open(&config, provider.clone()).unwrap();
    assert_coverage(&opened.storage, 1, true);
    assert!(
        opened
            .storage
            .snapshot(CommitSeq(1))
            .unwrap()
            .scan_type(LOCATOR)
            .unwrap()
            .is_empty()
    );
    assert!(provider.scratch.load(Ordering::SeqCst) >= 1);
    assert_ciphertext(&config);
}

#[test]
fn unexpected_locator_and_forged_v4_never_publish_a_rebuilt_root() {
    let (_source_dir, _source, records) = source();
    for forged in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let config = DatabaseConfig::new(directory.path());
        let provider = Arc::new(ProbeProvider::default());
        seed(
            &config,
            provider.clone(),
            &records[..1],
            1,
            0,
            |seq, batch| {
                if forged {
                    let proof = batch
                        .mutations
                        .iter_mut()
                        .find(|row| row.resource_id == proof_key(seq))
                        .unwrap();
                    proof.payload[52] ^= 0x80;
                    let crc = cognivium_common::checksum::hash(&proof.payload[..84]);
                    proof.payload[84..].copy_from_slice(&crc.to_le_bytes());
                } else {
                    strip(batch);
                    batch.mutations.push(Mutation {
                        resource_id: ResourceId::parse("system:observation-review:1:unexpected")
                            .unwrap(),
                        type_url: LOCATOR.into(),
                        schema_version: 1,
                        operation: MutationOperation::Put,
                        payload: vec![1, 2, 3],
                    });
                }
            },
        );
        let before = head(&config);
        let error = open(&config, provider.clone())
            .err()
            .expect("bad projection recovered");
        assert!(matches!(error, Error::Corruption { .. }), "{error}");
        assert_eq!(head(&config), before);
        if forged {
            assert_eq!(provider.scratch.load(Ordering::SeqCst), 0);
        }
    }
}

#[test]
fn shared_migration_memory_and_scratch_key_rejections_preserve_the_selected_head() {
    for deny_key in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let config = DatabaseConfig::new(directory.path());
        let provider = Arc::new(ProbeProvider::default());
        seed(
            &config,
            provider.clone(),
            &[context_registration_record(1)],
            1,
            0,
            |_, batch| strip(batch),
        );
        let before = head(&config);
        let catalog = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
        let replay_memory = MemoryConsolidationMemory::new_replay(catalog.clone());
        let mut replay = replay_resources(&config, &catalog, &replay_memory);
        let parent = SharedMemoryBudget::new(config.projection_migration.memory_hard_bytes);
        replay.projection_memory = parent.child(config.projection_migration.memory_hard_bytes);
        let budget = replay.projection_memory.clone();
        let blocker = (!deny_key).then(|| parent.reserve(parent.usage().limit).unwrap());
        provider.deny_scratch.store(deny_key, Ordering::SeqCst);
        let error = EncryptedBootstrap::open_nonempty_replayed(
            &config,
            resources(governor(), provider.clone(), DATABASE_ID),
            replay,
        )
        .err()
        .expect("blocked migration recovered");
        if deny_key {
            assert!(
                matches!(error, Error::Corruption { ref reason, .. } if reason.contains("EXTERNAL_SORT_SCRATCH_KEY")),
                "{error}"
            );
        } else {
            assert!(matches!(error, Error::Backpressure { .. }), "{error}");
        }
        assert_eq!(head(&config), before);
        if deny_key {
            assert!(provider.scratch.load(Ordering::SeqCst) > 0);
        } else {
            assert_eq!(provider.scratch.load(Ordering::SeqCst), 0);
        }
        drop(blocker);
        assert_eq!(budget.usage().used, 0);
        provider.deny_scratch.store(false, Ordering::SeqCst);
        let opened = open(&config, provider).unwrap();
        assert_coverage(&opened.storage, 1, true);
    }
}

#[test]
fn retryable_sort_key_outage_preserves_code_head_and_same_root_retry() {
    let directory = tempfile::tempdir().unwrap();
    let config = DatabaseConfig::new(directory.path());
    let provider = Arc::new(ProbeProvider::default());
    seed(
        &config,
        provider.clone(),
        &[context_registration_record(1)],
        1,
        0,
        |_, batch| strip(batch),
    );
    let before = head(&config);
    provider.unavailable_scratch.store(true, Ordering::SeqCst);
    let error = open(&config, provider.clone())
        .err()
        .expect("unavailable key recovered");
    assert_eq!(head(&config), before);
    assert!(provider.scratch.load(Ordering::SeqCst) > 0);
    assert!(
        fs::read_dir(directory.path().join("projection-scratch"))
            .unwrap()
            .next()
            .is_none()
    );
    assert!(
        matches!(error, Error::Backpressure { ref code, .. } if code == "EXTERNAL_SORT_IO"),
        "{error}"
    );
    provider.unavailable_scratch.store(false, Ordering::SeqCst);
    assert_coverage(&open(&config, provider).unwrap().storage, 1, true);
}

#[test]
fn retryable_sort_memory_pressure_after_reconcile_preserves_code_and_releases_parent() {
    let directory = tempfile::tempdir().unwrap();
    let config = DatabaseConfig::new(directory.path());
    let provider = Arc::new(ProbeProvider::default());
    seed(
        &config,
        provider.clone(),
        &[context_registration_record(1)],
        1,
        0,
        |_, batch| strip(batch),
    );
    let before = head(&config);
    let catalog = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let replay_memory = MemoryConsolidationMemory::new_replay(catalog.clone());
    let mut replay = replay_resources(&config, &catalog, &replay_memory);
    let parent = SharedMemoryBudget::new(config.projection_migration.memory_hard_bytes);
    replay.projection_memory = parent.child(config.projection_migration.memory_hard_bytes);
    let budget = replay.projection_memory.clone();
    let blocker = parent.reserve(parent.usage().limit - 1024 * 1024).unwrap();
    let error = EncryptedBootstrap::open_nonempty_replayed(
        &config,
        resources(governor(), provider.clone(), DATABASE_ID),
        replay,
    )
    .err()
    .expect("unfunded sorter recovered");
    assert_eq!(head(&config), before);
    assert_eq!(provider.scratch.load(Ordering::SeqCst), 0);
    assert_eq!(budget.usage().used, 0);
    assert!(budget.usage().peak >= 512 * 1024);
    assert!(
        fs::read_dir(directory.path().join("projection-scratch"))
            .unwrap()
            .next()
            .is_none()
    );
    assert!(
        matches!(error, Error::Backpressure { ref code, .. } if code == "MEMORY_BUDGET_EXCEEDED"),
        "{error}"
    );
    drop(blocker);
    assert_eq!(parent.usage().used, 0);
    assert_coverage(&open(&config, provider).unwrap().storage, 1, true);
}

#[test]
fn original_deadline_expiring_inside_scratch_kms_never_publishes_or_resets() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = DatabaseConfig::new(directory.path());
    config.projection_migration.startup_deadline_millis = 5_000;
    let provider = Arc::new(ProbeProvider::default());
    seed(
        &config,
        provider.clone(),
        &[context_registration_record(1)],
        1,
        0,
        |_, batch| strip(batch),
    );
    let before = head(&config);
    *provider.scratch_delay.lock().unwrap() = Some(Duration::from_millis(5_020));
    assert!(matches!(
        open(&config, provider.clone()),
        Err(Error::DeadlineExceeded)
    ));
    assert!(provider.scratch.load(Ordering::SeqCst) > 0);
    assert_eq!(head(&config), before);
    assert!(
        fs::read_dir(directory.path().join("projection-scratch"))
            .unwrap()
            .next()
            .is_none()
    );
    // A separate retry uses the product's normal startup policy. The forced
    // five-second deadline above belongs only to the expired operation.
    let retry = DatabaseConfig::new(directory.path());
    assert_coverage(&open(&retry, provider).unwrap().storage, 1, true);
}

#[test]
fn actual_expiration_tombstones_rebuild_from_pack_and_authenticated_tail() {
    let source_dir = tempfile::tempdir().unwrap();
    let mut source_config = crate::engine::test_config::bounded_database_fixture(source_dir.path());
    source_config.observation_quarantine.review_ttl = Some(Duration::from_secs(1));
    let source = Database::open(source_config).unwrap();
    let mut input = crate::engine::tests::input();
    input.confidence = 0.7;
    source
        .ingest("tenant-a", "expiring-a", input.clone())
        .unwrap();
    let last = source.ingest("tenant-a", "expiring-b", input).unwrap();
    let authority = source.storage.capture_authority(2, 2).unwrap();
    let observation = authority
        .observation("tenant-a", &last.external_observation_id)
        .unwrap();
    let cutoff = observation.quarantine.unwrap().expires_at;
    while crate::engine::now_millis() < cutoff {
        std::thread::sleep(Duration::from_millis(5));
    }
    let response = source
        .reap_expired_observations(
            "tenant-a",
            &crate::model::ObservationQuarantineReapRequest {
                cutoff: Some(cutoff),
                max_items: 2,
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!((response.reaped, response.last_commit_seq), (2, Some(3)));
    let records = stored_records(&source, 3);
    let directory = tempfile::tempdir().unwrap();
    let config = DatabaseConfig::new(directory.path());
    let provider = Arc::new(ProbeProvider::default());
    seed(&config, provider.clone(), &records, 2, 1, |_, batch| {
        strip(batch)
    });
    let opened = open(&config, provider).unwrap();
    assert_coverage(&opened.storage, 3, true);
    for seq in 1..=3 {
        assert_eq!(
            opened
                .storage
                .snapshot(CommitSeq(seq))
                .unwrap()
                .scan_type(LOCATOR)
                .unwrap(),
            source
                .storage
                .snapshot(CommitSeq(seq))
                .unwrap()
                .scan_type(LOCATOR)
                .unwrap()
        );
    }
}

#[test]
fn expired_original_migration_deadline_rejects_before_history_or_scratch_io() {
    struct NeverRead;
    impl EncryptedRecordSource for NeverRead {
        fn head(&self) -> u64 {
            panic!("expired migration queried history")
        }
        fn unresolved_commits(&self) -> &[cognivium_wal::EncryptedWalUnresolvedCommitRange] {
            panic!("expired migration queried unresolved commits")
        }
        fn visit_decoded(&self, _: impl FnMut(DurableRecord) -> Result<()>) -> Result<u64> {
            panic!("expired migration read history")
        }
    }
    let directory = tempfile::tempdir().unwrap();
    let config = DatabaseConfig::new(directory.path());
    let provider = Arc::new(ProbeProvider::default());
    seed(
        &config,
        provider.clone(),
        &[context_registration_record(1)],
        1,
        0,
        |_, batch| strip(batch),
    );
    let resources = resources(governor(), provider, DATABASE_ID);
    let storage = LocalStorage::open_existing_encrypted_writable_with_resources(
        &config.data_dir,
        resources.storage_config.clone(),
        resources.storage_resources.clone(),
        resources.provider.clone(),
        EncryptedBootstrapResources::storage_root(&resources.root, &[]),
    )
    .unwrap();
    let catalog = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let replay_memory = MemoryConsolidationMemory::new_replay(catalog.clone());
    let source = storage
        .capture_authority(1, 1)
        .unwrap()
        .projection_source()
        .unwrap();
    let before = bytes(directory.path());
    let directory_proof = super::super::super::encrypted_replay::ReviewDirectoryReplay {
        shape: crate::engine::authority::ReviewDirectoryEventShape::default(),
        source,
        deadline: Deadline::after(Duration::ZERO),
    };
    assert!(matches!(
        super::super::review_directory::finish_startup(
            &config,
            &resources,
            &replay_resources(&config, &catalog, &replay_memory),
            &NeverRead,
            &storage,
            Some(directory_proof)
        ),
        Err(Error::DeadlineExceeded)
    ));
    assert_eq!(bytes(directory.path()), before);
}

#[cfg(unix)]
#[test]
fn scratch_symlink_and_regular_file_reject_both_startup_modes_before_kms() {
    let directory = tempfile::tempdir().unwrap();
    let foreign = tempfile::tempdir().unwrap();
    fs::write(foreign.path().join("keep"), b"foreign-owner").unwrap();
    let config = DatabaseConfig::new(directory.path());
    let provider = Arc::new(ProbeProvider::default());
    seed(
        &config,
        provider.clone(),
        &[context_registration_record(1)],
        1,
        0,
        |_, batch| strip(batch),
    );
    let scratch = directory.path().join("projection-scratch");
    let before = head(&config);
    for symlink in [true, false] {
        if symlink {
            std::os::unix::fs::symlink(foreign.path(), &scratch).unwrap();
        } else {
            fs::write(&scratch, b"not-a-directory").unwrap();
        }
        let keys = provider.inner.decrypts.load(Ordering::SeqCst);
        assert!(matches!(
            open(&config, provider.clone()),
            Err(Error::IncompatibleFormat(_))
        ));
        let catalog = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
        let replay_memory = MemoryConsolidationMemory::new_replay(catalog.clone());
        let readonly = EncryptedBootstrap::open_installed_read_only(
            &config,
            &resources(governor(), provider.clone(), DATABASE_ID),
            &replay_resources(&config, &catalog, &replay_memory),
            1,
        );
        assert!(matches!(readonly, Err(Error::IncompatibleFormat(_))));
        assert_eq!(provider.inner.decrypts.load(Ordering::SeqCst), keys);
        assert_eq!(head(&config), before);
        fs::remove_file(&scratch).unwrap();
    }
    assert_eq!(
        fs::read(foreign.path().join("keep")).unwrap(),
        b"foreign-owner"
    );
}

#[cfg(feature = "fault-injection")]
#[test]
fn startup_sort_process_exit_keeps_ciphertext_and_readonly_then_retries_same_root() {
    const ROOT: &str = "COGNIVIUM_REVIEW_DIRECTORY_ENCRYPTED_EXIT_ROOT";
    const POINT: &str = "COGNIVIUM_REVIEW_DIRECTORY_ENCRYPTED_EXIT_POINT";
    if let Some(root) = std::env::var_os(ROOT) {
        let mut config = DatabaseConfig::new(Path::new(&root));
        let point_name = std::env::var(POINT).unwrap();
        let point = match point_name.as_str() {
            "synced" => cognivium_external_sort::FaultPoint::RunFileSynced,
            "verified" | "covered" => cognivium_external_sort::FaultPoint::RunVerified,
            _ => panic!("unknown migration exit point"),
        };
        let faults = cognivium_external_sort::FaultController::default();
        faults
            .arm(point, 1, cognivium_external_sort::FaultAction::Exit)
            .unwrap();
        if point_name == "covered" {
            use cognivium_external_sort::{
                ExternalSortAdmissionPlan, ExternalSortRuntimeAdmission, ExternalSorter,
                ScratchEncryption, ScratchRoot, SortPlan, SortRecord, SourceShape,
            };
            let provider = Arc::new(ProbeProvider::default());
            let _lock =
                DatabaseLock::acquire(&config.data_dir, &governor(), IoContext::maintenance())
                    .unwrap();
            let scratch = ScratchRoot::open_with_fault_controller(
                &config.data_dir.join("projection-scratch"),
                governor(),
                config.projection_migration.scratch_limits,
                faults,
            )
            .unwrap();
            let plan = SortPlan::build(
                SourceShape {
                    records: 1,
                    key_bytes: 1,
                    value_bytes: MARKER.len() as u64,
                    maximum_key_bytes: 1,
                    maximum_value_bytes: MARKER.len() as u32,
                },
                config.projection_migration.sort_policy,
            )
            .unwrap();
            let codecs = PageCodecRuntime::isolated_with_builtins();
            let admission = ExternalSortAdmissionPlan::build(plan, Some(&codecs)).unwrap();
            let memory = SharedMemoryBudget::new(config.projection_migration.memory_hard_bytes);
            let mut sorter = ExternalSorter::create_encrypted_with_runtime(
                &scratch,
                ExternalSortRuntimeAdmission::new(admission, &codecs).unwrap(),
                &memory,
                config.projection_migration.scratch_emergency_reserve_bytes,
                ScratchEncryption::new(provider, KEY_ID, DATABASE_ID, SECURITY_DOMAIN, 100)
                    .unwrap(),
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap();
            sorter
                .push(SortRecord::new(vec![1], MARKER.to_vec()).unwrap())
                .unwrap();
            let _ = sorter.finish();
            std::process::exit(92);
        }
        config.projection_migration.scratch_fault_controller = Some(faults);
        let _ = open(&config, Arc::new(ProbeProvider::default()));
        std::process::exit(91);
    }
    for point in ["synced", "verified", "covered"] {
        let directory = tempfile::tempdir().unwrap();
        let config = DatabaseConfig::new(directory.path());
        let provider = Arc::new(ProbeProvider::default());
        seed(
            &config,
            provider.clone(),
            &[context_registration_record(1)],
            1,
            0,
            |_, batch| strip(batch),
        );
        if point == "covered" {
            drop(open(&config, provider.clone()).unwrap());
        }
        let before = head(&config);
        let key_count = provider.scratch.load(Ordering::SeqCst);
        let status = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "engine::initialization::encrypted_bootstrap::tests::review_directory::startup_sort_process_exit_keeps_ciphertext_and_readonly_then_retries_same_root"])
            .env(ROOT, directory.path()).env(POINT, point).status().unwrap();
        assert_eq!(status.code(), Some(86));
        assert_eq!(head(&config), before);
        assert_ciphertext(&config);
        let residue = bytes(&directory.path().join("projection-scratch"));
        assert!(residue.keys().any(|path| path.ends_with("owner.cgm")));
        let catalog = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
        let replay_memory = MemoryConsolidationMemory::new_replay(catalog.clone());
        let readonly = EncryptedBootstrap::open_installed_read_only(
            &config,
            &resources(governor(), provider.clone(), DATABASE_ID),
            &replay_resources(&config, &catalog, &replay_memory),
            1,
        )
        .unwrap();
        assert_coverage(&readonly.storage, 1, point == "covered");
        assert_eq!(bytes(&directory.path().join("projection-scratch")), residue);
        drop(readonly);
        let opened = open(&config, provider.clone()).unwrap();
        assert_coverage(&opened.storage, 1, true);
        if point == "covered" {
            assert_eq!(head(&config), before);
            assert_eq!(provider.scratch.load(Ordering::SeqCst), key_count);
        }
        assert!(
            fs::read_dir(directory.path().join("projection-scratch"))
                .unwrap()
                .next()
                .is_none()
        );
    }
}

#[cfg(feature = "fault-injection")]
#[test]
fn startup_history_process_exit_reopens_old_or_new_complete_directory() {
    const ROOT: &str = "COGNIVIUM_REVIEW_DIRECTORY_ENCRYPTED_HISTORY_EXIT_ROOT";
    const POINT: &str = "COGNIVIUM_REVIEW_DIRECTORY_ENCRYPTED_HISTORY_EXIT_POINT";
    if let Some(root) = std::env::var_os(ROOT) {
        let config = DatabaseConfig::new(Path::new(&root));
        let provider = Arc::new(ProbeProvider::default());
        let resources = resources(governor(), provider.clone(), DATABASE_ID);
        let lock = DatabaseLock::acquire(
            &config.data_dir,
            &resources.governor,
            IoContext::commit_recovery(),
        )
        .unwrap();
        let (wal, _) = EncryptedWalRuntime::open_existing_with_resources(
            &config.data_dir,
            resources.wal_resources(),
            |_| Ok(()),
        )
        .unwrap();
        let catalog = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
        let replay_memory = MemoryConsolidationMemory::new_replay(catalog.clone());
        let replay = replay_resources(&config, &catalog, &replay_memory);
        let history = EncryptedHistorySource {
            wal: &wal,
            database_dir: &config.data_dir,
            pack_config: &config.recovery.pack,
            governor: &resources.governor,
            page_codecs: &replay.page_codecs,
            provider: provider.as_ref(),
            root: &resources.root,
            memory: &catalog,
            root_lock: &lock,
            pack_owners: None,
        };
        let storage = LocalStorage::open_existing_encrypted_writable_with_resources(
            &config.data_dir,
            resources.storage_config.clone(),
            resources.storage_resources.clone(),
            provider.clone(),
            EncryptedBootstrapResources::storage_root(&resources.root, &[]),
        )
        .unwrap();
        let replayed = super::super::super::encrypted_replay::replay_storage_suffix(
            &history,
            storage,
            &config,
            replay.page_codecs.clone(),
            replay.proof_memory.clone(),
            &catalog,
            &replay_memory,
        )
        .unwrap();
        let point = match std::env::var(POINT).unwrap().as_str() {
            "prepared" => cognivium_storage_local::FaultPoint::EncryptedHistoryPrepared,
            "head-synced" => cognivium_storage_local::FaultPoint::EncryptedHistoryHeadFileSynced,
            "head-replaced" => cognivium_storage_local::FaultPoint::EncryptedHistoryHeadReplaced,
            "before-install" => cognivium_storage_local::FaultPoint::BeforeInstall,
            "installed" => cognivium_storage_local::FaultPoint::Installed,
            _ => panic!("unknown encrypted history process exit point"),
        };
        replayed
            .storage
            .fault_controller()
            .arm(point, 1, cognivium_storage_local::FaultAction::Exit)
            .unwrap();
        let _ = super::super::review_directory::finish_startup(
            &config,
            &resources,
            &replay,
            &history,
            &replayed.storage,
            replayed.directory,
        );
        std::process::exit(91);
    }
    let (_source_dir, source, records) = source();
    for (point, complete) in [
        ("prepared", false),
        ("head-synced", false),
        ("head-replaced", true),
        ("before-install", true),
        ("installed", true),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let config = DatabaseConfig::new(directory.path());
        let provider = Arc::new(ProbeProvider::default());
        seed(&config, provider.clone(), &records, 3, 2, |seq, batch| {
            if seq <= 2 {
                strip(batch);
            }
        });
        let before = head(&config);
        let status = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "engine::initialization::encrypted_bootstrap::tests::review_directory::startup_history_process_exit_reopens_old_or_new_complete_directory"])
            .env(ROOT, directory.path()).env(POINT, point).status().unwrap();
        assert_eq!(status.code(), Some(86), "{point}");
        assert_eq!(head(&config) != before, complete, "{point}");
        assert_ciphertext(&config);
        let catalog = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
        let replay_memory = MemoryConsolidationMemory::new_replay(catalog.clone());
        let readonly = EncryptedBootstrap::open_installed_read_only(
            &config,
            &resources(governor(), provider.clone(), DATABASE_ID),
            &replay_resources(&config, &catalog, &replay_memory),
            4,
        )
        .unwrap();
        assert_coverage(&readonly.storage, 4, complete);
        if complete {
            for seq in 1..=4 {
                assert_eq!(
                    readonly
                        .storage
                        .snapshot(CommitSeq(seq))
                        .unwrap()
                        .scan_type(LOCATOR)
                        .unwrap(),
                    source
                        .storage
                        .snapshot(CommitSeq(seq))
                        .unwrap()
                        .scan_type(LOCATOR)
                        .unwrap(),
                    "{point} at {seq}"
                );
            }
        }
        drop(readonly);
        let opened = open(&config, provider).unwrap();
        assert_coverage(&opened.storage, 4, true);
        for seq in 1..=4 {
            assert_eq!(
                opened
                    .storage
                    .snapshot(CommitSeq(seq))
                    .unwrap()
                    .scan_type(LOCATOR)
                    .unwrap(),
                source
                    .storage
                    .snapshot(CommitSeq(seq))
                    .unwrap()
                    .scan_type(LOCATOR)
                    .unwrap(),
                "retry {point} at {seq}"
            );
        }
    }
}
