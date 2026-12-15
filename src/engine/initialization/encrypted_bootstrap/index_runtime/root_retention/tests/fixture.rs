use super::*;
use crate::DatabaseConfig;
use crate::engine::authority::AuthorityRepository;
use crate::engine::initialization::encrypted_bootstrap::{
    EncryptedBootstrap,
    root_upgrade_fixture::DATABASE_ID,
    tests::{FakeProvider, governor, replay_resources, resources},
};
use crate::engine::memory_consolidation_memory::MemoryConsolidationMemory;
use crate::engine::retention_runtime::tests::{artifact_request, candidate_open};
use crate::engine::test_tempdir as tempfile;
use cognivium_index_api::{ArtifactKey, ArtifactStore};
use cognivium_index_bm25_paged::PagedFullTextResources;
use cognivium_index_runtime::IndexMemoryRuntime;
use cognivium_index_vector_paged::PagedVectorResources;
use cognivium_resource_governor::{DeviceIoGovernor, DeviceIoOperationLimits};
use cognivium_retention_catalog::RetentionArtifactEncryption;
use cognivium_storage_api::{CommitReceipt, PreparedWrite, StorageEngine};
use cognivium_storage_local::EncryptedPrepare;
use cognivium_types::{CommitSeq, IndexId};
use std::sync::atomic::Ordering;

type ProviderSetup<'a> = dyn FnMut(Arc<FakeProvider>, &mut DatabaseConfig) -> Arc<dyn cognivium_envelope_crypto::KeyProvider>
    + 'a;

pub(in crate::engine::initialization::encrypted_bootstrap::index_runtime) struct Fixture {
    pub runtime: EncryptedDatabaseRuntime,
    pub record: DurableRecord,
    pub parent: SharedMemoryBudget,
    pub io: DeviceIoGovernor,
    pub provider: Arc<FakeProvider>,
    pub config: DatabaseConfig,
    _plain: crate::engine::Database,
    _plain_root: tempfile::TempDir,
    _root: tempfile::TempDir,
}

impl Fixture {
    pub fn new(legacy: bool) -> Self {
        Self::owned(legacy, SharedMemoryBudget::new(64 * 1024 * 1024))
    }

    pub fn owned(legacy: bool, parent: SharedMemoryBudget) -> Self {
        Self::owned_mode(legacy, parent, true)
    }

    pub fn unpublished(legacy: bool) -> Self {
        Self::owned_mode(legacy, SharedMemoryBudget::new(64 * 1024 * 1024), false)
    }

    fn owned_mode(legacy: bool, parent: SharedMemoryBudget, publish: bool) -> Self {
        Self::configured(legacy, parent, publish, None)
    }

    pub fn unpublished_with_provider(legacy: bool, setup: &mut ProviderSetup<'_>) -> Self {
        Self::configured(
            legacy,
            SharedMemoryBudget::new(64 * 1024 * 1024),
            false,
            Some(setup),
        )
    }

    fn configured(
        legacy: bool,
        parent: SharedMemoryBudget,
        publish: bool,
        setup: Option<&mut ProviderSetup<'_>>,
    ) -> Self {
        let plain_root = tempfile::tempdir().unwrap();
        let plain = crate::engine::Database::open(
            crate::engine::test_config::bounded_database_fixture(plain_root.path()),
        )
        .unwrap();
        plain
            .upsert_resource("tenant", "seed", &artifact_request("root-record", 5000))
            .unwrap();
        let root = tempfile::tempdir().unwrap();
        let mut config = DatabaseConfig::new(root.path());
        let io = governor();
        let provider = Arc::new(FakeProvider::default());
        let kms: Arc<dyn cognivium_envelope_crypto::KeyProvider> = match setup {
            Some(setup) => setup(provider.clone(), &mut config),
            None => provider.clone(),
        };
        let governed_resources = || {
            let mut actual = resources(io.clone(), kms.clone(), DATABASE_ID);
            actual.wal_config = config.wal.clone();
            actual
        };
        let mut bootstrap =
            EncryptedBootstrap::open_empty(root.path(), governed_resources()).unwrap();
        let first = crate::engine::persistence::load_checkpoint_records(&plain.storage, 1)
            .unwrap()
            .pop()
            .unwrap();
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
        if legacy {
            // Exact v2 boundary with real None history, not old-binary evidence.
            fs::write(
                root.path().join("FORMAT"),
                cognivium_common::database_format::ENCRYPTED_ROOT_V2,
            )
            .unwrap();
        }
        drop(bootstrap);
        let memory = MemoryConsolidationMemory::new_replay(parent.clone());
        let replayed = EncryptedBootstrap::open_replayed_for_runtime(
            &config,
            governed_resources(),
            replay_resources(&config, &parent, &memory),
        )
        .unwrap();
        let runtime = handoff(replayed);
        let store = runtime.lock().unwrap().replayed.artifact_store.clone();
        let registry_memory = SharedMemoryBudget::new(512 * 1024 * 1024);
        let registry = candidate_open::registry(&plain, &registry_memory);
        let mut generation = candidate_open::build_ready(&plain, &registry, 7);
        let key = ArtifactKey {
            index_id: IndexId::parse("retention").unwrap(),
            generation: generation.descriptor.generation,
        };
        let original = plain
            .artifact_store
            .open(&key, &generation.artifact.as_ref().unwrap().manifest_digest)
            .unwrap();
        if publish {
            let publication = store
                .publish_buffered_for_catalog(
                    original.manifest.body.seed.clone(),
                    original.files.clone(),
                )
                .unwrap();
            generation.artifact.as_mut().unwrap().encryption =
                Some(Box::new(RetentionArtifactEncryption {
                    format_version: 1,
                    encrypted_manifest_digest: publication
                        .receipt()
                        .encrypted_manifest_digest()
                        .clone(),
                }));
            // C4a1 consumes root authority, not the as-yet-unwired publication
            // producer. Keep the real AEAD artifact as a recovery input like S2.
            publication.begin_catalog_commit();
        }
        crate::engine::retention_catalog_tests::commit(
            &plain,
            "publish-some",
            IntegrationOperation::PublishRetentionGeneration { generation },
        );
        let record = crate::engine::persistence::load_checkpoint_records(&plain.storage, 2)
            .unwrap()
            .pop()
            .unwrap();
        assert!(matches!(&record, DurableRecord::Integration(r)
            if r.format_version == if publish {15} else {1} && r.supported_format_pair()));
        Self {
            runtime,
            record,
            parent,
            io,
            provider,
            config,
            _plain: plain,
            _plain_root: plain_root,
            _root: root,
        }
    }

    /// Actual plaintext backend output is only a bounded test input. Production
    /// streaming generation remains separate from this private Ready consumer.
    pub fn prepare_publication<'a>(
        &mut self,
        store: &'a Arc<cognivium_index_artifact_local::EncryptedLocalArtifactStore>,
    ) -> cognivium_index_artifact_local::PreparedEncryptedArtifactPublication<'a> {
        let DurableRecord::Integration(record) = &mut self.record else {
            unreachable!()
        };
        let IntegrationOperation::PublishRetentionGeneration { generation } = &mut record.operation
        else {
            unreachable!()
        };
        let key = ArtifactKey {
            index_id: IndexId::parse("retention").unwrap(),
            generation: generation.descriptor.generation,
        };
        let original = self
            ._plain
            .artifact_store
            .open(&key, &generation.artifact.as_ref().unwrap().manifest_digest)
            .unwrap();
        let publication = store
            .publish_buffered_for_catalog(original.manifest.body.seed, original.files)
            .unwrap();
        generation.artifact.as_mut().unwrap().encryption =
            Some(Box::new(RetentionArtifactEncryption {
                format_version: 1,
                encrypted_manifest_digest: publication
                    .receipt()
                    .encrypted_manifest_digest()
                    .clone(),
            }));
        publication
    }

    pub fn generation(&self) -> &cognivium_retention_catalog::RetentionGenerationRecord {
        let DurableRecord::Integration(record) = &self.record else {
            unreachable!()
        };
        let IntegrationOperation::PublishRetentionGeneration { generation } = &record.operation
        else {
            unreachable!()
        };
        generation
    }

    pub fn fence(&self) -> DurableRootFence {
        self.fence_at(Deadline::after(Duration::from_secs(30)))
    }

    pub fn fence_at(&self, deadline: Deadline) -> DurableRootFence {
        let (op, _observer) = self
            .io
            .observe_operation(
                &SharedMemoryBudget::new(512),
                DeviceIoOperationLimits {
                    maximum_admitted_data_bytes: 64 * 1024 * 1024,
                    maximum_metadata_operations: 4096,
                },
                deadline,
            )
            .unwrap();
        let capture = op
            .run_with_inherited_deadline(None, || {
                Ok(self.runtime.capture_root_upgrade(Deadline::unbounded()))
            })
            .unwrap()
            .unwrap();
        capture.complete().unwrap()
    }

    pub fn bind(&self, deadline: Deadline) -> RetentionRootCommit {
        self.runtime
            .bind_retention_root(Some(self.fence()), &self.record, deadline)
            .unwrap()
    }

    pub(super) fn prepare(&self) -> Prepared {
        let inner = self.runtime.lock().unwrap();
        let memory = &inner.transaction_memory;
        let bytes = crate::wal::validate_record_size(&self.record).unwrap();
        let fee = memory.reserve(bytes).unwrap();
        let payload = serde_json::to_vec(&self.record).unwrap();
        assert_eq!(payload.len(), bytes);
        let record = crate::engine::initialization::encrypted_history::decode_record(
            2,
            &payload,
            &self.parent,
        )
        .unwrap();
        let DurableRecord::Integration(integration) = &record else {
            unreachable!()
        };
        let catalog = crate::engine::retention_catalog_admission::prepare(
            &inner.replayed.state.catalog.retention_catalog,
            &integration.operation,
            2,
        )
        .unwrap()
        .unwrap();
        let authority = inner.replayed.storage.capture_authority(1, 1).unwrap();
        let mut batch = crate::engine::persistence::owned_storage_record_batch_until(
            &record,
            true,
            authority.as_ref(),
            memory,
            None,
        )
        .unwrap();
        let storage = match inner
            .replayed
            .storage
            .prepare_encrypted_commit(batch.batch().unwrap(), None)
            .unwrap()
        {
            EncryptedPrepare::Admitted(write) => write,
            EncryptedPrepare::Pressure(_) => {
                panic!("bounded original fixture unexpectedly requires pressure")
            }
        };
        Prepared {
            storage,
            catalog,
            payload,
            record,
            _fee: fee,
        }
    }

    pub fn keys(&self) -> (usize, usize) {
        (
            self.provider.generates.load(Ordering::SeqCst),
            self.provider.decrypts.load(Ordering::SeqCst),
        )
    }

    pub fn assert_authenticated_reopen(self) {
        self.assert_authenticated_reopen_at(2);
    }

    pub fn assert_authenticated_reopen_at(self, expected_head: u64) {
        drop(self.runtime);
        let memory = MemoryConsolidationMemory::new_replay(self.parent.clone());
        let mut original = resources(self.io.clone(), self.provider.clone(), DATABASE_ID);
        original.wal_config = self.config.wal.clone();
        let readonly = EncryptedBootstrap::open_installed_read_only(
            &self.config,
            &original,
            &replay_resources(&self.config, &self.parent, &memory),
            expected_head,
        )
        .unwrap();
        assert_eq!(readonly.state.commit_seq, expected_head);
        let generation = readonly
            .state
            .catalog
            .retention_catalog
            .get(cognivium_types::Generation(7))
            .unwrap()
            .unwrap();
        assert!(generation.artifact.as_ref().unwrap().encryption.is_some());
        drop(readonly);
        let replayed = EncryptedBootstrap::open_replayed_for_runtime(
            &self.config,
            original,
            replay_resources(&self.config, &self.parent, &memory),
        )
        .unwrap();
        let runtime = handoff(replayed);
        assert_eq!(
            runtime.heads().unwrap(),
            (expected_head, expected_head, expected_head)
        );
        assert!(runtime.metrics_snapshot().unwrap().ready);
        drop(runtime);
        assert_eq!(self.parent.usage().used, 0);
    }
}

pub(super) struct Prepared {
    pub storage: Box<dyn PreparedWrite>,
    pub catalog: crate::engine::retention_catalog_admission::CatalogAdmission,
    pub payload: Vec<u8>,
    record: DurableRecord,
    _fee: MemoryReservation,
}

impl Prepared {
    pub fn apply(self, fixture: &Fixture, durable: DurableRetentionWal) {
        let Prepared {
            storage: write,
            catalog,
            payload,
            record,
            _fee,
        } = self;
        let _payload = payload;
        fixture
            .runtime
            .complete_retention_root_wal(durable, |_, wal, storage, state, _| {
                assert_eq!(wal.head(), 2);
                storage
                    .publish_encrypted_commit_deferred(
                        write,
                        CommitReceipt {
                            commit_seq: CommitSeq(2),
                            durable_lsn: 2,
                        },
                    )
                    .map_err(storage_error)?;
                let DurableRecord::Integration(record) = record else {
                    unreachable!()
                };
                crate::engine::persistence::apply_integration_record_with_retention_admission(
                    state,
                    *record,
                    Some(catalog),
                )
            })
            .unwrap();
        assert_eq!(fixture.runtime.heads().unwrap(), (2, 2, 2));
    }
}

pub(super) fn handoff(replayed: EncryptedReplayedBootstrap) -> EncryptedDatabaseRuntime {
    replayed
        .into_database_runtime(
            EncryptedIndexRuntimeResources {
                index_memory: &IndexMemoryRuntime::isolated(64 * 1024 * 1024),
                metadata_memory: &SharedMemoryBudget::new(64 * 1024),
                paged_vector: &PagedVectorResources::isolated(64 * 1024 * 1024),
                paged_fulltext: &PagedFullTextResources::isolated(64 * 1024 * 1024),
                learned_sparse: None,
            },
            SharedMemoryBudget::new(16 * 1024 * 1024),
        )
        .unwrap()
}
