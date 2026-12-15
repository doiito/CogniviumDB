use super::*;
use crate::DatabaseConfig;
use crate::engine::authority::AuthorityRepository;
use cognivium_index_bm25_paged::PagedFullTextResources;
use cognivium_index_runtime::IndexMemoryRuntime;
use cognivium_index_vector_paged::PagedVectorResources;
use cognivium_retention_control_api::RetentionRegisterRequest;
use cognivium_storage_api::CommitReceipt;
use std::sync::Mutex;

type Hook = dyn Fn(&[u8; KMS_CONTEXT_BYTES], bool) -> std::result::Result<(), KeyProviderError>
    + Send
    + Sync;
#[derive(Default)]
pub(super) struct Provider {
    pub base: FakeProvider,
    pub outputs: AtomicUsize,
    hook: Mutex<Option<Arc<Hook>>>,
}
impl Provider {
    pub fn set(
        &self,
        hook: impl Fn(&[u8; KMS_CONTEXT_BYTES], bool) -> std::result::Result<(), KeyProviderError>
        + Send
        + Sync
        + 'static,
    ) {
        *self.hook.lock().unwrap() = Some(Arc::new(hook));
    }
    fn observe(
        &self,
        context: &[u8; KMS_CONTEXT_BYTES],
        generate: bool,
    ) -> std::result::Result<(), KeyProviderError> {
        if generate && [ObjectKind::Scratch as u8, ObjectKind::Index as u8].contains(&context[64]) {
            self.outputs.fetch_add(1, Ordering::Relaxed);
        }
        let hook = self.hook.lock().unwrap().clone();
        if let Some(hook) = hook {
            hook(context, generate)?;
        }
        Ok(())
    }
}
impl KeyProvider for Provider {
    fn generate_data_key(
        &self,
        key: &str,
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
        self.observe(context, true)?;
        self.base.generate_data_key(key, context)
    }
    fn decrypt_data_key(
        &self,
        key: &str,
        wrapped: &[u8],
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        self.observe(context, false)?;
        self.base.decrypt_data_key(key, wrapped, context)
    }
}

pub(super) struct Fixture {
    pub runtime: Arc<EncryptedDatabaseRuntime>,
    pub parent: SharedMemoryBudget,
    pub config: DatabaseConfig,
    pub provider: Arc<Provider>,
    pub io: DeviceIoGovernor,
    pub head: u64,
    pub target: u64,
    _root: tempfile::TempDir,
}
fn artifact(id: &str, retained: bool) -> ResourceWriteRequest {
    ResourceWriteRequest {
        id: Some(id.into()),
        payload: ResourcePayload::Artifact {
            uri: format!("urn:{id}"),
            content_digest: format!("sha256:{id}00000000"),
            mime_type: "text/plain".into(),
            license: None,
            retention_class: retained.then(|| "standard".into()),
            retention_until: retained.then_some(5000),
            legal_hold: false,
        },
        attributes: BTreeMap::new(),
        expected_version: None,
    }
}

impl Fixture {
    pub fn new(empty: bool, participants: Option<usize>) -> Self {
        let plain_root = tempfile::tempdir().unwrap();
        let plain = crate::engine::Database::open(
            crate::engine::test_config::bounded_database_fixture(plain_root.path()),
        )
        .unwrap();
        if empty {
            plain
                .upsert_resource("tenant", "unretained", &artifact("unretained", false))
                .unwrap();
        } else {
            for i in 0..2 {
                let id = format!("secret-retention-{i}");
                let resource = plain
                    .upsert_resource("tenant", &format!("artifact-{i}"), &artifact(&id, true))
                    .unwrap();
                plain
                    .upsert_resource(
                        "tenant",
                        &format!("chunk-{i}"),
                        &ResourceWriteRequest {
                            id: Some(format!("chunk-{i}")),
                            payload: ResourcePayload::Chunk {
                                artifact_id: resource.id.clone(),
                                locator: "line:1".into(),
                                text: "secret-retention-body".into(),
                                content_digest: None,
                            },
                            attributes: BTreeMap::new(),
                            expected_version: None,
                        },
                    )
                    .unwrap();
                let mut input: ObservationInput = crate::engine::tests::input();
                input.subject = format!("subject-{i}");
                input.evidence.artifact_id = Some(resource.id);
                input.evidence.artifact_uri = format!("urn:{id}");
                input.evidence.content_hash = format!("sha256:{id}00000000");
                plain
                    .ingest("tenant", &format!("evidence-{i}"), input)
                    .unwrap();
            }
        }
        let target = plain.metrics().unwrap().commit_seq;
        let options =
            crate::engine::retention_runtime::tests::candidate_open::bounded_options(target);
        let register: RetentionRegisterRequest = serde_json::from_value(serde_json::json!({
            "provider":"retention.paged", "options":serde_json::from_slice::<serde_json::Value>(&options).unwrap(), "deadline_ms":30000,
        })).unwrap();
        plain
            .register_retention_generation(
                "system",
                "registered",
                &register,
                &crate::engine::retention_control::RetentionManageScope::new(
                    "build-admin",
                    1,
                    [5; 32],
                )
                .unwrap(),
                Deadline::unbounded(),
            )
            .unwrap();
        plain
            .upsert_resource("tenant", "later-authority", &artifact("later-only", false))
            .unwrap();
        let head = plain.metrics().unwrap().commit_seq;
        let records =
            crate::engine::persistence::load_checkpoint_records(&plain.storage, head).unwrap();
        let root = tempfile::tempdir().unwrap();
        let mut config = DatabaseConfig::new(root.path());
        config.retention_runtime.build_sync_participants = participants;
        config
            .projection_migration
            .sort_policy
            .maximum_records_per_run = 1;
        let io = governor();
        let provider = Arc::new(Provider::default());
        let actual = resources(io.clone(), provider.clone(), [51; 16]);
        let mut bootstrap = EncryptedBootstrap::open_empty(root.path(), actual).unwrap();
        for record in &records {
            let seq = record.commit_seq();
            bootstrap
                .wal
                .append(&serde_json::to_vec(record).unwrap())
                .unwrap();
            let authority = bootstrap
                .storage
                .capture_authority(seq - 1, seq - 1)
                .unwrap();
            let batch =
                crate::engine::persistence::storage_record_batch(record, true, authority.as_ref())
                    .unwrap();
            let prepared = bootstrap.storage.prepare(&batch).unwrap();
            bootstrap
                .storage
                .publish(
                    prepared,
                    CommitReceipt {
                        commit_seq: CommitSeq(seq),
                        durable_lsn: seq,
                    },
                )
                .unwrap();
        }
        std::fs::write(
            root.path().join("FORMAT"),
            cognivium_common::database_format::ENCRYPTED_ROOT_V2,
        )
        .unwrap();
        drop((bootstrap, records, plain, plain_root));
        let parent = SharedMemoryBudget::new(64 * 1024 * 1024);
        let replay_memory = MemoryConsolidationMemory::new_replay(parent.clone());
        let replayed = EncryptedBootstrap::open_replayed_for_runtime(
            &config,
            resources(io.clone(), provider.clone(), [51; 16]),
            replay_resources(&config, &parent, &replay_memory),
        )
        .unwrap();
        let runtime = Arc::new(handoff(replayed));
        assert_eq!(runtime.heads().unwrap(), (head, head, head));
        assert_eq!(
            runtime
                .lock()
                .unwrap()
                .replayed
                .state
                .catalog
                .retention_catalog
                .get(Generation(1))
                .unwrap()
                .unwrap()
                .target_seq
                .0,
            target
        );
        Self {
            runtime,
            parent,
            config,
            provider,
            io,
            head,
            target,
            _root: root,
        }
    }
    pub fn generation(&self) -> cognivium_retention_catalog::RetentionGenerationRecord {
        self.runtime
            .lock()
            .unwrap()
            .replayed
            .state
            .catalog
            .retention_catalog
            .get(Generation(1))
            .unwrap()
            .unwrap()
    }
    pub fn assert_clean_scratch(&self) {
        let p = self.config.data_dir.join("projection-scratch");
        if p.exists() {
            assert_eq!(std::fs::read_dir(p).unwrap().count(), 0);
        }
    }
    pub fn reopen_building(self) -> Self {
        let Self {
            runtime,
            parent,
            config,
            provider,
            io,
            head,
            target,
            _root,
        } = self;
        drop(runtime);
        let replay_memory = MemoryConsolidationMemory::new_replay(parent.clone());
        let replayed = EncryptedBootstrap::open_replayed_for_runtime(
            &config,
            resources(io.clone(), provider.clone(), [51; 16]),
            replay_resources(&config, &parent, &replay_memory),
        )
        .unwrap();
        let runtime = Arc::new(handoff(replayed));
        let result = Self {
            runtime,
            parent,
            config,
            provider,
            io,
            head,
            target,
            _root,
        };
        assert_eq!(result.generation().state, RetentionLifecycleState::Building);
        result
    }

    pub fn assert_reopen(self, head: u64) {
        drop(self.runtime);
        let replay_memory = MemoryConsolidationMemory::new_replay(self.parent.clone());
        let readonly = EncryptedBootstrap::open_installed_read_only(
            &self.config,
            &resources(self.io.clone(), self.provider.clone(), [51; 16]),
            &replay_resources(&self.config, &self.parent, &replay_memory),
            head,
        )
        .unwrap();
        let generation = readonly
            .state
            .catalog
            .retention_catalog
            .get(Generation(1))
            .unwrap()
            .unwrap();
        assert_eq!(generation.state, RetentionLifecycleState::Ready);
        assert_eq!(generation.target_seq.0, self.target);
        assert!(generation.artifact.as_ref().unwrap().encryption.is_some());
        drop(readonly);
        let replayed = EncryptedBootstrap::open_replayed_for_runtime(
            &self.config,
            resources(self.io.clone(), self.provider.clone(), [51; 16]),
            replay_resources(&self.config, &self.parent, &replay_memory),
        )
        .unwrap();
        let runtime = handoff(replayed);
        assert_eq!(runtime.heads().unwrap(), (head, head, head));
        drop(runtime);
        drop(replay_memory);
        assert_eq!(self.parent.usage().used, 0);
    }
}
fn handoff(replayed: EncryptedReplayedBootstrap) -> EncryptedDatabaseRuntime {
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
