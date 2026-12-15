use super::*;
use crate::engine::authority::AuthorityRepository;
use crate::engine::initialization::{test_bootstrap_resources, test_open_empty_bootstrap};
use cognivium_common::database_format::ENCRYPTED_ROOT_V2;
use cognivium_envelope_crypto::{
    GeneratedDataKey, KMS_CONTEXT_BYTES, KeyProviderError, ObjectKind,
};
use cognivium_storage_api::{CommitReceipt, StorageEngine};
use cognivium_types::CommitSeq;
use std::sync::{
    Mutex,
    atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering},
};
use zeroize::Zeroizing;

pub(super) const KEY: &str = "engine-encrypted-bootstrap-test";
type Hook = dyn Fn(&[u8; KMS_CONTEXT_BYTES], bool) + Send + Sync;
#[derive(Default)]
pub(super) struct Provider {
    next: AtomicU8,
    pub wal: AtomicUsize,
    pub outputs: AtomicUsize,
    pub deny_wal: AtomicBool,
    pub deny_outputs: AtomicBool,
    pub deny_index_decrypt: AtomicBool,
    hook: Mutex<Option<Arc<Hook>>>,
}
impl Provider {
    pub fn set(&self, hook: impl Fn(&[u8; KMS_CONTEXT_BYTES], bool) + Send + Sync + 'static) {
        *self.hook.lock().unwrap() = Some(Arc::new(hook));
    }
    fn observe(&self, context: &[u8; KMS_CONTEXT_BYTES], generate: bool) {
        let hook = self.hook.lock().unwrap().clone();
        if let Some(hook) = hook {
            hook(context, generate);
        }
    }
}
impl KeyProvider for Provider {
    fn generate_data_key(
        &self,
        key: &str,
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
        self.observe(context, true);
        if key != KEY {
            return Err(KeyProviderError::AccessDenied);
        }
        if context[64] == ObjectKind::Wal as u8 {
            self.wal.fetch_add(1, Ordering::Relaxed);
            if self.deny_wal.load(Ordering::Relaxed) {
                return Err(KeyProviderError::Unavailable);
            }
        }
        if [ObjectKind::Scratch as u8, ObjectKind::Index as u8].contains(&context[64]) {
            self.outputs.fetch_add(1, Ordering::Relaxed);
            if self.deny_outputs.load(Ordering::Relaxed) {
                return Err(KeyProviderError::AccessDenied);
            }
        }
        let n = self.next.fetch_add(1, Ordering::SeqCst).wrapping_add(1);
        GeneratedDataKey::new(KEY.into(), vec![n], Zeroizing::new([n; 32]))
    }
    fn decrypt_data_key(
        &self,
        key: &str,
        wrapped: &[u8],
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        self.observe(context, false);
        if self.deny_index_decrypt.load(Ordering::Relaxed) && context[64] == ObjectKind::Index as u8
        {
            return Err(KeyProviderError::AccessDenied);
        }
        if key != KEY || wrapped.len() != 1 {
            return Err(KeyProviderError::AccessDenied);
        }
        Ok(Zeroizing::new([wrapped[0]; 32]))
    }
}

pub(super) struct Fixture {
    pub db: Arc<EncryptedDatabase>,
    pub provider: Arc<Provider>,
    pub config: DatabaseConfig,
    pub runtime: DatabaseRuntime,
    pub head: u64,
    _root: FailureRoot,
}
impl Fixture {
    pub fn new(empty: bool, participants: Option<usize>, rotating: bool) -> Self {
        Self::with_database_id(empty, participants, rotating, [51; 16])
    }
    pub fn with_database_id(
        empty: bool,
        participants: Option<usize>,
        rotating: bool,
        database_id: [u8; 16],
    ) -> Self {
        let plain_root = tempfile::tempdir().unwrap();
        let plain = Database::open(crate::engine::test_config::bounded_database_fixture(
            plain_root.path(),
        ))
        .unwrap();
        if empty {
            plain
                .ingest("tenant", "empty-head", crate::engine::tests::input())
                .unwrap();
        } else {
            for i in 0..2 {
                let id = format!("secret-retention-public-{i}");
                let artifact = plain
                    .upsert_resource(
                        "tenant",
                        &format!("artifact-{i}"),
                        &crate::engine::retention_runtime::tests::artifact_request(&id, 5000),
                    )
                    .unwrap();
                plain
                    .upsert_resource(
                        "tenant",
                        &format!("chunk-{i}"),
                        &ResourceWriteRequest {
                            id: Some(format!("chunk-{i}")),
                            payload: ResourcePayload::Chunk {
                                artifact_id: artifact.id.clone(),
                                locator: "line:1".into(),
                                text: "secret-retention-public-body".into(),
                                content_digest: None,
                            },
                            attributes: Default::default(),
                            expected_version: None,
                        },
                    )
                    .unwrap();
                let mut input = crate::engine::tests::input();
                input.subject = format!("subject-{i}");
                input.evidence.artifact_id = Some(artifact.id);
                input.evidence.artifact_uri = format!("urn:{id}");
                input.evidence.content_hash = format!("sha256:{id}00000000");
                plain
                    .ingest("tenant", &format!("evidence-{i}"), input)
                    .unwrap();
            }
        }
        let head = plain.metrics().unwrap().commit_seq;
        let records =
            crate::engine::persistence::load_checkpoint_records(&plain.storage, head).unwrap();
        let root = FailureRoot(Some(tempfile::tempdir().unwrap()));
        let mut config = DatabaseConfig::new(root.path())
            .with_encryption(DatabaseEncryptionConfig::new(database_id, [52; 16], KEY).unwrap());
        config.retention_runtime.build_sync_participants = participants;
        config
            .projection_migration
            .sort_policy
            .maximum_records_per_run = 1;
        if rotating {
            config.wal.segment_bytes = 1024;
        }
        let provider = Arc::new(Provider::default());
        let io = DeviceIoGovernor::new(cognivium_resource_governor::IoGovernorConfig::default())
            .unwrap();
        let mut resources = test_bootstrap_resources(io, provider.clone(), database_id);
        resources.wal_config = config.wal.clone();
        let mut bootstrap = test_open_empty_bootstrap(root.path(), resources).unwrap();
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
            let write = bootstrap.storage.prepare(&batch).unwrap();
            bootstrap
                .storage
                .publish(
                    write,
                    CommitReceipt {
                        commit_seq: CommitSeq(seq),
                        durable_lsn: seq,
                    },
                )
                .unwrap();
        }
        std::fs::write(root.path().join("FORMAT"), ENCRYPTED_ROOT_V2).unwrap();
        drop((bootstrap, records, plain, plain_root));
        let runtime = DatabaseRuntime::default()
            .with_encryption_key_provider(provider.clone())
            .unwrap();
        let db = Arc::new(EncryptedDatabase::open(config.clone(), runtime.clone()).unwrap());
        assert_eq!(db.commit_seq().unwrap(), head);
        Self {
            db,
            provider,
            config,
            runtime,
            head,
            _root: root,
        }
    }
    pub fn reopen(self, head: u64) {
        drop(self.db);
        let io = DeviceIoGovernor::new(cognivium_resource_governor::IoGovernorConfig::default())
            .unwrap();
        let mut resources = test_bootstrap_resources(
            io,
            self.provider.clone(),
            self.config.encryption.as_ref().unwrap().database_id(),
        );
        resources.wal_config = self.config.wal.clone();
        let record =
            crate::engine::initialization::test_retention_read_only(&self.config, resources, head)
                .unwrap();
        assert_eq!(record.descriptor.generation.0, 1);
        if record.state == RetentionLifecycleState::Ready {
            assert!(record.artifact.as_ref().unwrap().encryption.is_some());
        } else {
            assert_eq!(record.state, RetentionLifecycleState::Building);
            assert!(record.artifact.is_none());
        }
        let db = EncryptedDatabase::open(self.config, self.runtime).unwrap();
        assert_eq!(db.commit_seq().unwrap(), head);
        db.ready().unwrap();
    }
}

struct FailureRoot(Option<tempfile::TempDir>);
impl FailureRoot {
    fn path(&self) -> &std::path::Path {
        self.0.as_ref().unwrap().path()
    }
}
impl Drop for FailureRoot {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!(
                "retained_test_failure_root={:?}",
                self.0.take().unwrap().keep()
            );
        }
    }
}
