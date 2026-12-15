use super::*;
use crate::engine::retention_runtime::tests::{artifact_request, candidate_open};
use crate::engine::retention_runtime::{self, RetentionRuntimePhase};
use cognivium_common::{Deadline, ResourceBudget};
use cognivium_index_api::{ArtifactKey, ArtifactStore};
use cognivium_retention_catalog::RetentionActivation;
use cognivium_retention_catalog::{RetentionArtifactEncryption, RetentionGenerationRecord};
use cognivium_types::{Generation, IndexId};
use std::collections::BTreeMap;
use std::time::Duration;

#[path = "retention_restore/backup.rs"]
mod backup;
#[path = "retention_restore/online.rs"]
mod online;
#[path = "retention_restore/record_compatibility.rs"]
mod record_compatibility;

type KeyHook = dyn Fn(&[u8; KMS_CONTEXT_BYTES], bool) + Send + Sync;

#[derive(Default)]
struct ControlledProvider {
    inner: FakeProvider,
    deny_indexes: AtomicBool,
    legacy_public: Option<record_compatibility::LegacyPublicProvider>,
    hook: std::sync::Mutex<Option<Arc<KeyHook>>>,
}

impl ControlledProvider {
    fn set(&self, hook: impl Fn(&[u8; KMS_CONTEXT_BYTES], bool) + Send + Sync + 'static) {
        *self.hook.lock().unwrap() = Some(Arc::new(hook));
    }
    fn observe(&self, context: &[u8; KMS_CONTEXT_BYTES], generate: bool) {
        let hook = self.hook.lock().unwrap().clone();
        if let Some(hook) = hook {
            hook(context, generate);
        }
    }
}

impl KeyProvider for ControlledProvider {
    fn generate_data_key(
        &self,
        key: &str,
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
        self.observe(context, true);
        match &self.legacy_public {
            Some(provider) => provider.generate_data_key(key, context),
            None => self.inner.generate_data_key(key, context),
        }
    }
    fn decrypt_data_key(
        &self,
        key: &str,
        wrapped: &[u8],
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        self.observe(context, false);
        if self.deny_indexes.load(Ordering::SeqCst) && context[64] == ObjectKind::Index as u8 {
            return Err(KeyProviderError::AccessDenied);
        }
        match &self.legacy_public {
            Some(provider) => provider.decrypt_data_key(key, wrapped, context),
            None => self.inner.decrypt_data_key(key, wrapped, context),
        }
    }
}

struct Seeded {
    _source: crate::engine::Database,
    _plain_root: captured_storage_prefix::Input,
    root: captured_storage_prefix::Input,
    config: DatabaseConfig,
    resources: EncryptedBootstrapResources,
    provider: Arc<ControlledProvider>,
}

fn seed(active: bool, drift: usize) -> Seeded {
    seed_for_schema(active, drift, None)
}

fn seed_for_schema(active: bool, drift: usize, legacy_schema: Option<u16>) -> Seeded {
    seed_for_state(active, drift, legacy_schema, None)
}

fn seed_for_state(
    active: bool,
    drift: usize,
    legacy_schema: Option<u16>,
    history: Option<cognivium_retention_catalog::RetentionLifecycleState>,
) -> Seeded {
    seed_with_wal(active, drift, legacy_schema, history, None)
}

fn seed_with_wal(
    active: bool,
    drift: usize,
    legacy_schema: Option<u16>,
    history: Option<cognivium_retention_catalog::RetentionLifecycleState>,
    wal_segment_bytes: Option<u64>,
) -> Seeded {
    let plain_root = captured_storage_prefix::Input::from(tempfile::tempdir().unwrap());
    let root = captured_storage_prefix::Input::from(tempfile::tempdir().unwrap());
    let source = crate::engine::Database::open(
        crate::engine::test_config::bounded_database_fixture(plain_root.path()),
    )
    .unwrap();
    source
        .upsert_resource(
            "tenant",
            "seed",
            &artifact_request("retention-source", 5000),
        )
        .unwrap();
    let memory = SharedMemoryBudget::new(512 * 1024 * 1024);
    let registry = candidate_open::registry(&source, &memory);
    let plain = candidate_open::build_ready(&source, &registry, 7);
    // Both artifacts precede the control records whose physical encryption
    // bindings are rewritten below. A later plaintext base would authenticate
    // the pre-conversion history and cannot be a valid encrypted Active base.
    let next_plain = (history
        == Some(cognivium_retention_catalog::RetentionLifecycleState::Retired))
    .then(|| candidate_open::build_ready(&source, &registry, 8));
    let provider = Arc::new(ControlledProvider {
        legacy_public: legacy_schema.map(|_| record_compatibility::LegacyPublicProvider::default()),
        ..ControlledProvider::default()
    });
    let mut resources = resources(
        governor(),
        provider.clone(),
        if legacy_schema.is_some() {
            [81; 16]
        } else {
            DATABASE_ID
        },
    );
    if legacy_schema.is_some() {
        resources.root.security_domain = [82; 16];
        resources.root.active_key_id = record_compatibility::LEGACY_KEY.into();
    }
    if let Some(bytes) = wal_segment_bytes {
        resources.wal_config.segment_bytes = bytes;
    }
    let mut bootstrap = EncryptedBootstrap::open_empty(root.path(), resources.clone()).unwrap();
    let encrypted = encrypted_generation(&source, &bootstrap.artifact_store, plain.clone());
    let mut physical =
        BTreeMap::from([(7, encrypted.artifact.as_ref().unwrap().encryption.clone())]);
    crate::engine::retention_catalog_tests::commit(
        &source,
        "ready-retention",
        crate::model::IntegrationOperation::PublishRetentionGeneration { generation: plain },
    );
    if active {
        crate::engine::retention_catalog_tests::commit(
            &source,
            "active-retention",
            crate::model::IntegrationOperation::ActivateRetentionGeneration {
                activation: RetentionActivation {
                    previous: None,
                    current: Generation(7),
                    commit_seq: CommitSeq(3),
                    verified_through: CommitSeq(3),
                },
            },
        );
        assert_eq!(
            source.metrics().unwrap().retention_runtime.phase,
            RetentionRuntimePhase::Active
        );
    }
    if history == Some(cognivium_retention_catalog::RetentionLifecycleState::Failed) {
        crate::engine::retention_catalog_tests::commit(
            &source,
            "failed-retention",
            crate::model::IntegrationOperation::FailRetentionGeneration {
                generation: 7,
                failure_code: "BUILD_IO".into(),
            },
        );
    }
    if history == Some(cognivium_retention_catalog::RetentionLifecycleState::Retired) {
        assert!(active);
        let plain = next_plain.expect("second physical generation built before conversion");
        let encrypted = encrypted_generation(&source, &bootstrap.artifact_store, plain.clone());
        physical.insert(8, encrypted.artifact.as_ref().unwrap().encryption.clone());
        crate::engine::retention_catalog_tests::commit(
            &source,
            "ready-retention-next",
            crate::model::IntegrationOperation::PublishRetentionGeneration { generation: plain },
        );
        crate::engine::retention_catalog_tests::commit(
            &source,
            "active-retention-next",
            crate::model::IntegrationOperation::ActivateRetentionGeneration {
                activation: RetentionActivation {
                    previous: Some(Generation(7)),
                    current: Generation(8),
                    commit_seq: CommitSeq(5),
                    verified_through: CommitSeq(5),
                },
            },
        );
    }
    let records = crate::engine::persistence::load_checkpoint_records(
        &source.storage,
        source.metrics().unwrap().commit_seq,
    )
    .unwrap();
    for mut record in records {
        if let DurableRecord::Integration(integration) = &mut record
            && let crate::model::IntegrationOperation::PublishRetentionGeneration { generation } =
                &mut integration.operation
        {
            generation.artifact.as_mut().unwrap().encryption = physical
                .get(&generation.descriptor.generation.0)
                .unwrap()
                .clone();
            let artifact = generation.artifact.as_mut().unwrap();
            match drift {
                1 => {
                    artifact
                        .encryption
                        .as_mut()
                        .unwrap()
                        .encrypted_manifest_digest = Digest::blake3(b"foreign-outer")
                }
                2 => artifact.manifest_digest = Digest::blake3(b"foreign-logical"),
                3 => artifact.encryption = None,
                _ => {}
            }
            integration.format_version = if artifact.encryption.is_some() {
                crate::model::ENCRYPTED_RETENTION_RECORD_FORMAT
            } else {
                1
            };
            if let Some(version) = legacy_schema {
                integration.format_version = version;
            }
        }
        bootstrap
            .wal
            .append(&serde_json::to_vec(&record).unwrap())
            .unwrap();
        if legacy_schema.is_none() || record.commit_seq() == 1 {
            publish_storage_record(&bootstrap.storage, &record);
        }
    }
    if legacy_schema.is_some() {
        assert_eq!(bootstrap.wal.head(), 2);
        assert_eq!(bootstrap.storage.head().unwrap(), CommitSeq(1));
    }
    bootstrap.storage.flush_delta().unwrap();
    drop(bootstrap);
    let mut config = DatabaseConfig::new(root.path());
    if wal_segment_bytes.is_some() {
        config.wal = resources.wal_config.clone();
    }
    Seeded {
        _source: source,
        _plain_root: plain_root,
        config,
        root,
        resources,
        provider,
    }
}

fn replay(f: &Seeded, catalog: &SharedMemoryBudget) -> Result<EncryptedReplayedBootstrap> {
    let memory = MemoryConsolidationMemory::new_replay(catalog.clone());
    EncryptedBootstrap::open_nonempty_replayed(
        &f.config,
        f.resources.clone(),
        replay_resources(&f.config, catalog, &memory),
    )
}

fn handoff(
    replayed: EncryptedReplayedBootstrap,
    metadata: &SharedMemoryBudget,
) -> Result<index_runtime::EncryptedDatabaseRuntime> {
    let indexes = cognivium_index_runtime::IndexMemoryRuntime::isolated(256 * 1024 * 1024);
    let vector = cognivium_index_vector_paged::PagedVectorResources::isolated(64 * 1024 * 1024);
    let text = cognivium_index_bm25_paged::PagedFullTextResources::new(
        PageCodecRuntime::with_builtins(metadata.clone()).unwrap(),
        SharedMemoryBudget::new(64 * 1024 * 1024),
    );
    replayed.into_database_runtime(
        EncryptedIndexRuntimeResources {
            index_memory: &indexes,
            metadata_memory: metadata,
            paged_vector: &vector,
            paged_fulltext: &text,
            learned_sparse: None,
        },
        SharedMemoryBudget::new(64 * 1024 * 1024),
    )
}

fn file_fingerprints(root: &std::path::Path) -> BTreeMap<PathBuf, Digest> {
    fn visit(root: &std::path::Path, path: &std::path::Path, out: &mut BTreeMap<PathBuf, Digest>) {
        for entry in std::fs::read_dir(path).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            let kind = entry.file_type().unwrap();
            if kind.is_dir() {
                visit(root, &path, out);
            } else {
                assert!(kind.is_file(), "fixture contains only regular files");
                out.insert(
                    path.strip_prefix(root).unwrap().to_path_buf(),
                    Digest::blake3(&std::fs::read(path).unwrap()),
                );
            }
        }
    }
    let mut out = BTreeMap::new();
    visit(root, root, &mut out);
    out
}

#[test]
fn real_encrypted_retention_replays_before_writable_and_readonly_handoff() {
    let _physical = crate::engine::test_native_admission::physical_permit();
    for readonly in [false, true] {
        let f = seed(true, 0);
        let catalog = SharedMemoryBudget::new(512 * 1024 * 1024);
        let metadata = SharedMemoryBudget::new(512 * 1024 * 1024);
        if readonly {
            let before = file_fingerprints(f.root.path());
            let memory = MemoryConsolidationMemory::new_replay(catalog.clone());
            let replayed = EncryptedBootstrap::open_installed_read_only(
                &f.config,
                &f.resources,
                &replay_resources(&f.config, &catalog, &memory),
                3,
            )
            .unwrap();
            let indexes = cognivium_index_runtime::IndexMemoryRuntime::isolated(256 * 1024 * 1024);
            let vector =
                cognivium_index_vector_paged::PagedVectorResources::isolated(64 * 1024 * 1024);
            let text = cognivium_index_bm25_paged::PagedFullTextResources::new(
                PageCodecRuntime::with_builtins(metadata.clone()).unwrap(),
                SharedMemoryBudget::new(64 * 1024 * 1024),
            );
            let runtime = replayed
                .into_read_only_runtime(EncryptedIndexRuntimeResources {
                    index_memory: &indexes,
                    metadata_memory: &metadata,
                    paged_vector: &vector,
                    paged_fulltext: &text,
                    learned_sparse: None,
                })
                .unwrap();
            let status = runtime.retention_status_for_test().unwrap().unwrap();
            assert_eq!(runtime.common_ready_head().unwrap(), 3);
            assert_eq!(
                (status.phase, status.generation, status.durable_head),
                (RetentionRuntimePhase::Active, Some(7), Some(3))
            );
            assert!(status.verified_pages > 0 && status.verified_bytes > 0);
            drop(runtime);
            assert_eq!(file_fingerprints(f.root.path()), before);
        } else {
            let runtime = handoff(replay(&f, &catalog).unwrap(), &metadata).unwrap();
            let status = runtime.retention_status_for_test().unwrap().unwrap();
            assert_eq!(
                (status.phase, status.generation, status.durable_head),
                (RetentionRuntimePhase::Active, Some(7), Some(3))
            );
            assert!(status.verified_pages > 0 && status.verified_bytes > 0);
            assert_eq!(runtime.heads().unwrap(), (3, 3, 3));
            // Keep the original missing-owner negative: a restored provider
            // alone cannot authorize a commit without its bound coordinator.
            runtime.remove_retention_commit_owner_for_test().unwrap();
            let error = runtime
                .ingest("tenant", "not-yet-admitted", crate::engine::tests::input())
                .unwrap_err();
            assert!(
                matches!(error, Error::RecoveryRequired { ref code, .. } if code == "ENCRYPTED_RETENTION_RUNTIME_UNAVAILABLE")
            );
            assert_eq!(runtime.heads().unwrap(), (3, 3, 3));
            drop(runtime);
        }
        assert_eq!(
            metadata.usage().used,
            0,
            "last runtime releases original metadata and provider fees"
        );
    }
}

#[test]
fn encrypted_restore_parent_pressure_precedes_key_io_and_exact_retry_queries_original_data() {
    let _physical = crate::engine::test_native_admission::physical_permit();
    let f = seed(true, 0);
    let catalog = SharedMemoryBudget::new(512 * 1024 * 1024);
    let replayed = replay(&f, &catalog).unwrap();
    let memory = SharedMemoryBudget::new(512 * 1024 * 1024);
    let runtime = retention_runtime::with_paged_defaults(
        f.config.retention_runtime,
        memory.clone(),
        PageCodecRuntime::with_builtins(memory.clone()).unwrap(),
        None,
    )
    .unwrap();
    let baseline = memory.usage().used;
    let held = memory.reserve(memory.available_bytes()).unwrap();
    let before = f.provider.inner.decrypts.load(Ordering::SeqCst);
    let error = runtime
        .restore_encrypted_active(
            &replayed.state.catalog.retention_catalog,
            CommitSeq(3),
            &replayed.artifact_store,
            replayed.storage.as_ref(),
        )
        .unwrap_err();
    assert!(matches!(error, Error::Backpressure { .. }));
    assert_eq!(f.provider.inner.decrypts.load(Ordering::SeqCst), before);
    drop(held);
    assert_eq!(memory.usage().used, baseline);
    let provider = runtime
        .restore_encrypted_active(
            &replayed.state.catalog.retention_catalog,
            CommitSeq(3),
            &replayed.artifact_store,
            replayed.storage.as_ref(),
        )
        .unwrap()
        .unwrap();
    let rows = provider
        .due_artifacts(
            &cognivium_types::TenantId::parse("tenant").unwrap(),
            5000,
            None,
            10,
            &mut ResourceBudget::new(
                100,
                64 * 1024 * 1024,
                Deadline::after(Duration::from_secs(30)),
            ),
        )
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(provider.watermark().delta_seq, CommitSeq(3));
    drop(provider);
    drop(runtime);
    assert_eq!(memory.usage().used, 0);
    assert_eq!(replayed.state.commit_seq, 3);
    assert_eq!(replayed.storage.head().unwrap(), CommitSeq(3));
}

#[test]
fn corrupted_binding_key_or_payload_never_completes_runtime_handoff() {
    let _physical = crate::engine::test_native_admission::physical_permit();
    for case in 1..=6 {
        let f = seed(true, if case <= 3 { case } else { 0 });
        if case == 4 {
            f.provider.deny_indexes.store(true, Ordering::SeqCst);
        }
        if case >= 5 {
            let directory = std::fs::read_dir(f.root.path().join("index-artifacts/generations"))
                .unwrap()
                .next()
                .unwrap()
                .unwrap()
                .path();
            let path = directory.join("schedule.data");
            if case == 5 {
                std::fs::remove_file(path).unwrap();
            } else {
                use std::io::{Seek, SeekFrom, Write};
                use std::os::unix::fs::PermissionsExt;
                let original = std::fs::metadata(&path).unwrap().permissions();
                let mut bytes = std::fs::read(&path).unwrap();
                *bytes.last_mut().unwrap() ^= 1;
                std::fs::set_permissions(
                    &path,
                    std::fs::Permissions::from_mode(original.mode() | 0o200),
                )
                .unwrap();
                let mut file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
                file.seek(SeekFrom::Start(0)).unwrap();
                file.write_all(&bytes).unwrap();
                file.sync_all().unwrap();
                std::fs::set_permissions(&path, original).unwrap();
            }
        }
        let catalog = SharedMemoryBudget::new(512 * 1024 * 1024);
        let metadata = SharedMemoryBudget::new(512 * 1024 * 1024);
        let result = replay(&f, &catalog).and_then(|replayed| handoff(replayed, &metadata));
        let error = match &result {
            Err(error) => error,
            Ok(_) => panic!("case {case} cannot become ready"),
        };
        let expected = match (case, error) {
            (1 | 5, Error::Corruption { reason, .. }) => reason.contains("ARTIFACT_CORRUPT"),
            (2, Error::Corruption { reason, .. }) => reason.contains("differs from authenticated"),
            (3, Error::IncompatibleFormat(reason)) => reason.contains("plaintext retention"),
            (4, Error::Corruption { reason, .. }) => reason.contains("ARTIFACT_KEY_DENIED"),
            (6, Error::Corruption { reason, .. }) => {
                reason.contains("ARTIFACT_CORRUPT") || reason.contains("ARTIFACT_RANGE_IO")
            }
            _ => false,
        };
        assert!(expected, "case {case} rejected its own fault: {error:?}");
        drop(result);
        assert_eq!(
            metadata.usage().used,
            0,
            "case {case} refunds failed runtime"
        );
    }
}

#[test]
fn bound_retention_backup_preserves_all_files_while_authenticated_key_audit_succeeds() {
    let _physical = crate::engine::test_native_admission::physical_permit();
    let f = seed(false, 0);
    let catalog = SharedMemoryBudget::new(512 * 1024 * 1024);
    let mut replayed = replay(&f, &catalog).unwrap();
    let captured = replayed
        .capture_index_artifact_backup(Deadline::after(Duration::from_secs(30)))
        .unwrap();
    let mut plan = BackupPlan::new(BackupLimits::default())
        .unwrap()
        .with_source_owner_memory(&catalog)
        .unwrap();
    captured
        .authenticate()
        .unwrap()
        .add_to_plan(&mut plan)
        .unwrap();
    assert_eq!(plan.sources().len(), 10);
    let metadata = SharedMemoryBudget::new(512 * 1024 * 1024);
    let runtime = handoff(replayed, &metadata).unwrap();
    assert!(runtime.retention_status_for_test().unwrap().is_none());
    let report = runtime.key_dependency_snapshot().unwrap();
    assert_eq!(report.retention_historical_files, 0);
    assert_eq!(report.retention_historical_generations, 0);
    assert_eq!(runtime.heads().unwrap(), (2, 2, 2));
}

fn encrypted_generation(
    source: &crate::engine::Database,
    store: &EncryptedLocalArtifactStore,
    mut record: RetentionGenerationRecord,
) -> RetentionGenerationRecord {
    let key = ArtifactKey {
        index_id: IndexId::parse("retention").unwrap(),
        generation: record.descriptor.generation,
    };
    let original = source
        .artifact_store
        .open(&key, &record.artifact.as_ref().unwrap().manifest_digest)
        .unwrap();
    let publication = store
        .publish_buffered_for_catalog(original.manifest.body.seed.clone(), original.files.clone())
        .unwrap();
    let receipt = publication.receipt();
    assert_eq!(
        receipt.logical_manifest_digest(),
        &record.artifact.as_ref().unwrap().manifest_digest
    );
    record.artifact.as_mut().unwrap().encryption = Some(Box::new(RetentionArtifactEncryption {
        format_version: 1,
        encrypted_manifest_digest: receipt.encrypted_manifest_digest().clone(),
    }));
    publication.begin_catalog_commit();
    record
}

#[test]
fn reconciliation_preserves_authenticated_retention_generation() {
    let _physical = crate::engine::test_native_admission::physical_permit();
    let plain_root = captured_storage_prefix::Input::from(tempfile::tempdir().unwrap());
    let encrypted_root = captured_storage_prefix::Input::from(tempfile::tempdir().unwrap());
    let source = crate::engine::Database::open(
        crate::engine::test_config::bounded_database_fixture(plain_root.path()),
    )
    .unwrap();
    source
        .upsert_resource(
            "tenant",
            "seed",
            &artifact_request("retention-source", 5000),
        )
        .unwrap();
    let memory = SharedMemoryBudget::new(512 * 1024 * 1024);
    let registry = candidate_open::registry(&source, &memory);
    let record = candidate_open::build_ready(&source, &registry, 7);
    let provider = Arc::new(FakeProvider::default());
    let bootstrap = EncryptedBootstrap::open_empty(
        encrypted_root.path(),
        resources(governor(), provider, DATABASE_ID),
    )
    .unwrap();
    let record = encrypted_generation(&source, &bootstrap.artifact_store, record);
    let physical = record
        .artifact
        .as_ref()
        .unwrap()
        .encryption
        .as_ref()
        .unwrap();
    let key = ArtifactKey {
        index_id: IndexId::parse("retention").unwrap(),
        generation: Generation(7),
    };
    let binding = EncryptedArtifactPhysicalBinding::new(
        physical.format_version,
        physical.encrypted_manifest_digest.clone(),
    )
    .unwrap();
    drop(
        bootstrap
            .artifact_store
            .open_range_bound(&key, &binding)
            .unwrap(),
    );
    let state = source.state.read().unwrap();
    state
        .catalog
        .retention_catalog
        .publish_ready(record)
        .unwrap();
    let result =
        reconcile_unbound_encrypted_index_artifacts(&state, &bootstrap.artifact_store).unwrap();
    assert_eq!(
        result.quarantined, 0,
        "authenticated Retention Catalog binding is live"
    );
    bootstrap
        .artifact_store
        .open_range_bound(&key, &binding)
        .unwrap();
}

#[test]
fn legacy_encrypted_retention_refuses_before_storage_or_artifact_mutation() {
    let _physical = crate::engine::test_native_admission::physical_permit();
    for readonly in [false, true] {
        let f = seed(true, 0);
        assert_eq!(
            std::fs::read(f.root.path().join("FORMAT")).unwrap(),
            cognivium_common::database_format::ENCRYPTED_ROOT_V3
        );
        // Offline fixture construction only: a root claiming the old contract
        // must not recover this authenticated new record into Storage.
        std::fs::write(
            f.root.path().join("FORMAT"),
            cognivium_common::database_format::ENCRYPTED_ROOT_V2,
        )
        .unwrap();
        if !readonly {
            std::fs::remove_dir_all(f.root.path().join("base")).unwrap();
        }
        let before = file_fingerprints(f.root.path());
        let catalog = SharedMemoryBudget::new(512 * 1024 * 1024);
        let result = if readonly {
            let memory = MemoryConsolidationMemory::new_replay(catalog.clone());
            EncryptedBootstrap::open_installed_read_only(
                &f.config,
                &f.resources,
                &replay_resources(&f.config, &catalog, &memory),
                3,
            )
            .map(drop)
        } else {
            replay(&f, &catalog).map(drop)
        };
        let error = result.unwrap_err();
        assert!(
            matches!(&error, Error::IncompatibleFormat(reason) if reason.contains("root format 3")),
            "readonly={readonly}: {error:?}"
        );
        assert_eq!(file_fingerprints(f.root.path()), before);
        assert_eq!(catalog.usage().used, 0);
        if !readonly {
            assert!(!f.root.path().join("base").exists());
        }
    }
}

#[cfg(unix)]
#[test]
fn pending_upgrade_with_actual_some_history_never_cleans_the_temporary() {
    let _physical = crate::engine::test_native_admission::physical_permit();
    for legacy in [false, true] {
        for length in [0, 25, 50] {
            let f = seed(true, 0);
            if legacy {
                fs::write(
                    f.root.path().join("FORMAT"),
                    cognivium_common::database_format::ENCRYPTED_ROOT_V2,
                )
                .unwrap();
            }
            let temporary = f.root.path().join(".FORMAT.retention-v3.upgrade");
            fs::write(
                &temporary,
                &cognivium_common::database_format::ENCRYPTED_ROOT_V3[..length],
            )
            .unwrap();
            let before = file_fingerprints(f.root.path());
            let catalog = SharedMemoryBudget::new(512 * 1024 * 1024);
            assert!(replay(&f, &catalog).is_err());
            assert_eq!(file_fingerprints(f.root.path()), before);
            assert_eq!(
                fs::read(&temporary).unwrap(),
                &cognivium_common::database_format::ENCRYPTED_ROOT_V3[..length]
            );
            assert_eq!(catalog.usage().used, 0);
        }
    }
}
