use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};

use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode};
use cogniviumdb::api::{
    ApiKeys, EncryptedObservabilityRuntime, PROTOCOL_VERSION, PROTOCOL_VERSION_HEADER,
    encrypted_database_router, encrypted_knowledge_router, encrypted_observability_router,
    encrypted_observability_router_with_runtime,
};
use cogniviumdb::model::{
    ClaimBatchTransitionItem, ClaimBatchTransitionRequest, ClaimStatus, ClaimTransitionRequest,
    ContradictionClaimRef, ContradictionEvidenceLink, ContradictionEvidencePolarity,
    ContradictionPageRequest, ContradictionResolution, ContradictionResolutionKind,
    ContradictionResolver, ContradictionResolverKind, ContradictionStatus, EvidenceInput,
    IndexActivationRequest, IndexBuildRequest, IndexReclaimRequest, IndexRollbackRequest,
    LifecycleState, ObservationInput, ObservationStatus, OpenContradictionRequest,
    PromotionRequest, ResolveContradictionRequest, RetrievalMode, RetrievalRequest, TypedValue,
};
use cogniviumdb::{
    Database, DatabaseAccessMode, DatabaseConfig, DatabaseEncryptionConfig, DatabaseRuntime,
    EncryptedCheckpointDisposition, EncryptedCheckpointMode, EncryptedCheckpointOptions,
    EncryptedCheckpointRetirementState, EncryptedDatabase, GeneratedDataKey, KMS_CONTEXT_BYTES,
    KeyProvider, KeyProviderError,
};
#[cfg(feature = "fault-injection")]
use cogniviumdb::{
    EncryptedKeyDependencyAuditFaultController, EncryptedKeyDependencyAuditFaultPoint,
};
use tower::ServiceExt;
use zeroize::Zeroizing;

// Reuse the qualified failure-preserving fixture for public API regressions.
#[path = "../src/engine/test_tempdir.rs"]
#[allow(dead_code)] // The shared fixture also exposes helpers used by other targets.
mod tempfile;

const DATABASE_ID: [u8; 16] = [81; 16];
const SECURITY_DOMAIN: [u8; 16] = [82; 16];
const KEY_ID: &str = "kms://public-encrypted-database-test";
const ROTATION_KEY_A: &str = "kms://public-encrypted-database-rotation-a";
const ROTATION_KEY_B: &str = "kms://public-encrypted-database-rotation-b";
const ROTATION_KEY_OTHER: &str = "kms://public-encrypted-database-rotation-other";
const INSPECTION_PROCESS_ROOT: &str = "COGNIVIUM_KEY_INSPECTION_PROCESS_ROOT";
const INSPECTION_PROCESS_BOUNDARY: &str = "COGNIVIUM_KEY_INSPECTION_PROCESS_BOUNDARY";
const INSPECTION_PROCESS_MARKER: &str = "COGNIVIUM_KEY_INSPECTION_PROCESS_MARKER";

#[derive(Default)]
struct ExternalProvider {
    next: AtomicU8,
    generates: AtomicUsize,
    decrypts: AtomicUsize,
    unavailable: AtomicBool,
    build_gate: Mutex<Option<Arc<BuildGate>>>,
}

struct BuildGate {
    armed: AtomicBool,
    entered: Mutex<Option<std::sync::mpsc::Sender<()>>>,
    released: Mutex<bool>,
    release: Condvar,
}

impl BuildGate {
    fn new() -> (Self, std::sync::mpsc::Receiver<()>) {
        let (sender, receiver) = std::sync::mpsc::channel();
        (
            Self {
                armed: AtomicBool::new(true),
                entered: Mutex::new(Some(sender)),
                released: Mutex::new(false),
                release: Condvar::new(),
            },
            receiver,
        )
    }

    fn block(&self) {
        if let Some(sender) = self.entered.lock().unwrap().take() {
            let _ = sender.send(());
        }
        let mut released = self.released.lock().unwrap();
        while !*released {
            released = self.release.wait(released).unwrap();
        }
    }

    fn release(&self) {
        *self.released.lock().unwrap() = true;
        self.release.notify_all();
    }
}

impl KeyProvider for ExternalProvider {
    fn generate_data_key(
        &self,
        expected_key_id: &str,
        _context: &[u8; KMS_CONTEXT_BYTES],
    ) -> Result<GeneratedDataKey, KeyProviderError> {
        if self.unavailable.load(Ordering::SeqCst) {
            return Err(KeyProviderError::Unavailable);
        }
        if expected_key_id != KEY_ID {
            return Err(KeyProviderError::AccessDenied);
        }
        let gate = self.build_gate.lock().unwrap().clone();
        if std::thread::current().name() == Some("encrypted-public-index-builder")
            && gate
                .as_ref()
                .is_some_and(|gate| gate.armed.swap(false, Ordering::SeqCst))
        {
            let gate = gate.unwrap();
            gate.block();
        }
        self.generates.fetch_add(1, Ordering::SeqCst);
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
    ) -> Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        self.decrypts.fetch_add(1, Ordering::SeqCst);
        if self.unavailable.load(Ordering::SeqCst) {
            return Err(KeyProviderError::Unavailable);
        }
        if expected_key_id != KEY_ID || wrapped_key.len() != 1 {
            return Err(KeyProviderError::AccessDenied);
        }
        Ok(Zeroizing::new([wrapped_key[0]; 32]))
    }
}

#[derive(Default)]
struct RotatingProvider {
    next: AtomicU8,
    generates: Mutex<Vec<String>>,
    decrypts: Mutex<Vec<String>>,
    unavailable: AtomicBool,
    reencryption_gate: Mutex<Option<Arc<BuildGate>>>,
    inspection_gate: Mutex<Option<Arc<BuildGate>>>,
    inspection_process_pause_hit: AtomicBool,
}

impl RotatingProvider {
    fn marker(key_id: &str) -> Result<u8, KeyProviderError> {
        match key_id {
            ROTATION_KEY_A => Ok(0xa1),
            ROTATION_KEY_B => Ok(0xb2),
            _ => Err(KeyProviderError::AccessDenied),
        }
    }

    fn generated_keys(&self) -> Vec<String> {
        self.generates.lock().unwrap().clone()
    }

    fn decrypt_count(&self, key_id: &str) -> usize {
        self.decrypts
            .lock()
            .unwrap()
            .iter()
            .filter(|candidate| candidate.as_str() == key_id)
            .count()
    }

    fn manifest_head_object_id(role: &[u8]) -> [u8; 16] {
        let mut hasher = blake3::Hasher::new();
        hasher.update(role);
        hasher.update(&DATABASE_ID);
        hasher.update(&SECURITY_DOMAIN);
        let mut object_id = [0_u8; 16];
        object_id.copy_from_slice(&hasher.finalize().as_bytes()[..16]);
        object_id[0] |= 0x80;
        object_id
    }

    fn pause_process_inspection(&self, context: &[u8; KMS_CONTEXT_BYTES]) {
        let Ok(boundary) = std::env::var(INSPECTION_PROCESS_BOUNDARY) else {
            return;
        };
        let matches = context[8..24] == DATABASE_ID
            && context[24..40] == SECURITY_DOMAIN
            && match boundary.as_str() {
                "wal-head" => {
                    context[64] == 8
                        && context[40..56]
                            == Self::manifest_head_object_id(b"cogniviumdb-wal-manifest-head-v1")
                }
                "storage-head" => {
                    context[64] == 8
                        && context[40..56]
                            == Self::manifest_head_object_id(
                                b"cogniviumdb-storage-manifest-head-v1",
                            )
                }
                "index-manifest" => context[64] == 4,
                _ => panic!("unknown encrypted inspection process boundary"),
            };
        if !matches
            || self
                .inspection_process_pause_hit
                .swap(true, Ordering::SeqCst)
        {
            return;
        }
        let marker = std::env::var_os(INSPECTION_PROCESS_MARKER)
            .expect("inspection process marker must be explicit");
        std::fs::write(marker, b"paused\n").expect("publish inspection process marker");
        loop {
            std::thread::park_timeout(std::time::Duration::from_secs(60));
        }
    }
}

impl KeyProvider for RotatingProvider {
    fn generate_data_key(
        &self,
        expected_key_id: &str,
        _context: &[u8; KMS_CONTEXT_BYTES],
    ) -> Result<GeneratedDataKey, KeyProviderError> {
        if self.unavailable.load(Ordering::SeqCst) {
            return Err(KeyProviderError::Unavailable);
        }
        let marker = Self::marker(expected_key_id)?;
        let ordinal = self.next.fetch_add(1, Ordering::SeqCst).wrapping_add(1);
        self.generates
            .lock()
            .unwrap()
            .push(expected_key_id.to_owned());
        GeneratedDataKey::new(
            expected_key_id.to_owned(),
            vec![marker, ordinal],
            Zeroizing::new([marker ^ ordinal; 32]),
        )
    }

    fn decrypt_data_key(
        &self,
        expected_key_id: &str,
        wrapped_key: &[u8],
        _context: &[u8; KMS_CONTEXT_BYTES],
    ) -> Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        self.decrypts
            .lock()
            .unwrap()
            .push(expected_key_id.to_owned());
        if self.unavailable.load(Ordering::SeqCst) {
            return Err(KeyProviderError::Unavailable);
        }
        let marker = Self::marker(expected_key_id)?;
        let [wrapped_marker, ordinal] = wrapped_key else {
            return Err(KeyProviderError::AccessDenied);
        };
        if *wrapped_marker != marker {
            return Err(KeyProviderError::AccessDenied);
        }
        let gate = self.reencryption_gate.lock().unwrap().clone();
        if expected_key_id == ROTATION_KEY_A
            && std::thread::current().name() == Some("encrypted-storage-reencryption")
            && gate
                .as_ref()
                .is_some_and(|gate| gate.armed.swap(false, Ordering::SeqCst))
        {
            gate.unwrap().block();
        }
        let inspection_gate = self.inspection_gate.lock().unwrap().clone();
        if std::thread::current().name() == Some("encrypted-key-inspection-holder")
            && inspection_gate
                .as_ref()
                .is_some_and(|gate| gate.armed.swap(false, Ordering::SeqCst))
        {
            inspection_gate.unwrap().block();
        }
        self.pause_process_inspection(_context);
        Ok(Zeroizing::new([marker ^ ordinal; 32]))
    }
}

fn profile(database_id: [u8; 16], key_id: &str) -> DatabaseEncryptionConfig {
    DatabaseEncryptionConfig::new(database_id, SECURITY_DOMAIN, key_id).unwrap()
}

fn rotation_config(
    target: &std::path::Path,
    database_id: [u8; 16],
    active_key_id: &str,
    historical_key_ids: &[&str],
) -> DatabaseConfig {
    let encryption = DatabaseEncryptionConfig::from_key_policy(
        database_id,
        SECURITY_DOMAIN,
        active_key_id.to_owned(),
        historical_key_ids
            .iter()
            .map(|key_id| (*key_id).to_owned())
            .collect(),
    )
    .unwrap();
    let mut config = DatabaseConfig::new(target).with_encryption(encryption);
    // Force each Knowledge commit through the real encrypted Run and Control
    // publication paths instead of leaving Storage authority only in WAL.
    config.storage.freeze_rows = 1;
    config.storage.freeze_bytes = 1;
    config
}

fn input(subject: &str) -> ObservationInput {
    ObservationInput {
        subject: subject.into(),
        predicate: "describes".into(),
        object: TypedValue::String("encrypted persistence".into()),
        valid_from: 1,
        valid_to: None,
        confidence: 0.99,
        evidence: EvidenceInput {
            artifact_id: None,
            artifact_uri: format!("urn:encrypted:{subject}"),
            content_hash: format!("sha256:{subject}"),
            locator: "row:1".into(),
            trust: 0.99,
        },
        text: "public encrypted database".into(),
        embedding: vec![0.25, 0.75],
        context_hash: None,
        attributes: BTreeMap::new(),
    }
}

fn assert_payload_not_plaintext(root: &std::path::Path, needle: &[u8]) {
    for namespace in ["wal", "base"] {
        for entry in std::fs::read_dir(root.join(namespace)).unwrap() {
            let path = entry.unwrap().path();
            if path.is_file() {
                let bytes = std::fs::read(path).unwrap();
                assert!(!bytes.windows(needle.len()).any(|window| window == needle));
            }
        }
    }
}

fn governance_input(source: &str, value: &str, confidence: f32) -> ObservationInput {
    let mut value_input = input("entity:encrypted-governance");
    value_input.object = TypedValue::String(value.into());
    value_input.confidence = confidence;
    value_input.text = format!("encrypted governance {source}");
    value_input.evidence.artifact_uri = format!("urn:encrypted:governance:{source}");
    value_input.evidence.content_hash = format!("sha256:governance:{source}");
    value_input.evidence.locator = format!("row:{source}");
    value_input
}

fn paged_fulltext_config() -> serde_json::Value {
    serde_json::json!({
        "data_page_bytes": 16 * 1024,
        "directory_leaf_bytes": 16 * 1024,
        "max_document_metadata_bytes": 1024 * 1024,
        "compression": "adaptive_lz4_fast",
        "max_query_io_bytes": 64 * 1024 * 1024,
        "max_query_candidates": 100_000,
        "max_apply_io_bytes": 4 * 1024 * 1024,
        "max_buffered_build_bytes": 64 * 1024 * 1024,
        "max_documents": 100_000,
        "max_positions_per_document": 100_000
    })
}

fn assert_tree_not_plaintext(root: &std::path::Path, needle: &[u8]) {
    let mut pending = vec![root.to_path_buf()];
    while let Some(path) = pending.pop() {
        for entry in std::fs::read_dir(path).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                pending.push(path);
            } else if path.is_file() {
                let bytes = std::fs::read(path).unwrap();
                assert!(!bytes.windows(needle.len()).any(|window| window == needle));
            }
        }
    }
}

fn snapshot_tree(root: &std::path::Path) -> BTreeMap<std::path::PathBuf, Option<Vec<u8>>> {
    let mut snapshot = BTreeMap::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(directory) = pending.pop() {
        for entry in std::fs::read_dir(&directory).unwrap() {
            let path = entry.unwrap().path();
            let metadata = std::fs::symlink_metadata(&path).unwrap();
            let relative = path.strip_prefix(root).unwrap().to_path_buf();
            if metadata.file_type().is_dir() {
                assert!(snapshot.insert(relative, None).is_none());
                pending.push(path);
            } else if metadata.file_type().is_file() {
                assert!(
                    snapshot
                        .insert(relative, Some(std::fs::read(path).unwrap()))
                        .is_none()
                );
            } else {
                panic!("encrypted database tree contains a non-file entry");
            }
        }
    }
    snapshot
}

#[cfg(all(feature = "fault-injection", unix))]
#[path = "encrypted_database_public/index_reencryption_recovery.rs"]
mod index_reencryption_recovery_tests;
#[path = "encrypted_database_public/key_rotation.rs"]
mod key_rotation_tests;
#[path = "encrypted_database_public/metrics_contract.rs"]
mod metrics_contract_tests;
#[path = "encrypted_database_public/root_format.rs"]
mod root_format_tests;
#[path = "encrypted_database_public/storage_reencryption.rs"]
mod storage_reencryption_tests;

#[test]
fn public_encrypted_database_creates_ingests_replays_and_reopens() {
    let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let target = parent.path().join("database");
    let mut config = DatabaseConfig::new(&target).with_encryption(profile(DATABASE_ID, KEY_ID));
    config.resources.io.device_label = "private-device-label-do-not-export".into();
    let provider = Arc::new(ExternalProvider::default());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider.clone())
        .unwrap();

    let database = Database::open_encrypted(config.clone(), runtime.clone()).unwrap();
    database.ready().unwrap();
    assert_eq!(database.commit_seq().unwrap(), 0);
    let key_activity_before_disabled_maintenance = (
        provider.generates.load(Ordering::SeqCst),
        provider.decrypts.load(Ordering::SeqCst),
    );
    assert!(database.run_background_maintenance().unwrap().is_none());
    assert_eq!(
        (
            provider.generates.load(Ordering::SeqCst),
            provider.decrypts.load(Ordering::SeqCst),
        ),
        key_activity_before_disabled_maintenance
    );
    assert!(!format!("{database:?}").contains(KEY_ID));
    assert!(!format!("{database:?}").contains(&target.display().to_string()));
    let key_activity_before_metrics = (
        provider.generates.load(Ordering::SeqCst),
        provider.decrypts.load(Ordering::SeqCst),
    );
    let empty_metrics = database.metrics().unwrap();
    assert!(empty_metrics.ready);
    assert_eq!(
        (
            empty_metrics.wal_head,
            empty_metrics.storage_head,
            empty_metrics.state_head,
            empty_metrics.active_index_generations,
        ),
        (0, 0, 0, 0)
    );
    assert_eq!(empty_metrics.transaction_memory.used, 0);
    assert_eq!(empty_metrics.query_result_memory.used, 0);
    assert_eq!(empty_metrics.index_source_memory.used, 0);
    assert_eq!(empty_metrics.artifact_encryption_memory.used, 0);
    assert_eq!(
        empty_metrics.retained_memory.limit,
        config.resources.retained_memory_hard_bytes
    );
    assert_eq!(
        empty_metrics.query_result_memory.limit,
        config.resources.query_result_memory_hard_bytes
    );
    assert_eq!(
        empty_metrics.artifact_encryption_memory.limit,
        config.resources.index_artifact_load_hard_bytes
    );
    assert_eq!(empty_metrics.device_io.classes.len(), 4);
    assert!(!empty_metrics.storage.prepared_write_pending);
    assert_eq!(
        (
            provider.generates.load(Ordering::SeqCst),
            provider.decrypts.load(Ordering::SeqCst),
        ),
        key_activity_before_metrics
    );
    let metrics_json = serde_json::to_string(&empty_metrics).unwrap();
    assert!(!metrics_json.contains(KEY_ID));
    assert!(!metrics_json.contains("private-device-label-do-not-export"));
    assert!(!metrics_json.contains(&target.display().to_string()));

    let first = database
        .ingest("tenant-public", "request-one", input("entity:one"))
        .unwrap();
    assert_eq!(first.commit_seq, 1);
    assert!(!first.idempotent_replay);
    let replay = database
        .ingest("tenant-public", "request-one", input("entity:one"))
        .unwrap();
    assert_eq!(replay.commit_seq, 1);
    assert!(replay.idempotent_replay);
    assert_eq!(database.commit_seq().unwrap(), 1);
    let key_activity_before_metrics = (
        provider.generates.load(Ordering::SeqCst),
        provider.decrypts.load(Ordering::SeqCst),
    );
    let committed_metrics = database.metrics().unwrap();
    assert!(committed_metrics.ready);
    assert_eq!(
        (
            committed_metrics.wal_head,
            committed_metrics.storage_head,
            committed_metrics.state_head,
        ),
        (1, 1, 1)
    );
    assert_eq!(
        (
            provider.generates.load(Ordering::SeqCst),
            provider.decrypts.load(Ordering::SeqCst),
        ),
        key_activity_before_metrics
    );

    assert!(EncryptedDatabase::open(config.clone(), runtime.clone()).is_err());
    drop(database);

    let decrypts_before_wrong_identity = provider.decrypts.load(Ordering::SeqCst);
    let wrong_identity = DatabaseConfig::new(&target).with_encryption(profile([91; 16], KEY_ID));
    assert!(EncryptedDatabase::open(wrong_identity, runtime.clone()).is_err());
    assert_eq!(
        provider.decrypts.load(Ordering::SeqCst),
        decrypts_before_wrong_identity
    );
    let wrong_key =
        DatabaseConfig::new(&target).with_encryption(profile(DATABASE_ID, "kms://wrong-key"));
    assert!(EncryptedDatabase::open(wrong_key, runtime.clone()).is_err());

    let reopened = EncryptedDatabase::open(config, runtime).unwrap();
    assert_eq!(reopened.commit_seq().unwrap(), 1);
    let second = reopened
        .ingest("tenant-public", "request-two", input("entity:two"))
        .unwrap();
    assert_eq!(second.commit_seq, 2);
    assert_eq!(reopened.commit_seq().unwrap(), 2);
    assert!(provider.generates.load(Ordering::SeqCst) > 0);
    assert!(provider.decrypts.load(Ordering::SeqCst) > 0);
    drop(reopened);

    let format = std::fs::read_to_string(target.join("FORMAT")).unwrap();
    assert!(format.contains("encryption=aes-256-gcm"));
    assert!(!target.join("CURRENT").exists());
    assert_payload_not_plaintext(&target, b"public encrypted database");
    assert_payload_not_plaintext(&target, b"entity:one");
}

#[tokio::test]
async fn encrypted_observability_transport_is_authenticated_bounded_and_redacted() {
    let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let target = parent.path().join("observability-database");
    let mut config = DatabaseConfig::new(&target).with_encryption(profile(DATABASE_ID, KEY_ID));
    config.resources.io.device_label = "encrypted-observability-private-device".into();
    let provider = Arc::new(ExternalProvider::default());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider.clone())
        .unwrap();
    let database = Arc::new(EncryptedDatabase::open(config, runtime).unwrap());
    let app = encrypted_observability_router(
        database.clone(),
        ApiKeys::parse(
            "metrics-key=tenant-observer|subject=operator|allow=metrics.read|purposes=ops|workspaces=production|resources=metrics,reader-key=tenant-reader|roles=reader",
        )
        .unwrap(),
        1_024,
    );

    let provider_activity = || {
        (
            provider.generates.load(Ordering::SeqCst),
            provider.decrypts.load(Ordering::SeqCst),
        )
    };
    let activity_before_observation = provider_activity();
    let ready = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/health/ready")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ready.status(), StatusCode::OK);
    assert_eq!(
        ready.headers().get(PROTOCOL_VERSION_HEADER).unwrap(),
        PROTOCOL_VERSION
    );
    let ready: serde_json::Value =
        serde_json::from_slice(&to_bytes(ready.into_body(), 1_024).await.unwrap()).unwrap();
    assert_eq!(ready["commit_seq"], 0);
    assert_eq!(provider_activity(), activity_before_observation);

    let missing = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/metrics")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(missing.status(), StatusCode::UNAUTHORIZED);

    let forbidden = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/metrics")
                .header("authorization", "Bearer reader-key")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(forbidden.status(), StatusCode::FORBIDDEN);

    let invalid_context = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/metrics")
                .header("authorization", "Bearer metrics-key")
                .header("x-cognivium-purpose", "ops")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(invalid_context.status(), StatusCode::FORBIDDEN);

    let protocol_rejection = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/metrics")
                .header(PROTOCOL_VERSION_HEADER, "999")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(protocol_rejection.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        protocol_rejection
            .headers()
            .get(PROTOCOL_VERSION_HEADER)
            .unwrap(),
        PROTOCOL_VERSION
    );

    let metrics = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/metrics")
                .header("authorization", "Bearer metrics-key")
                .header("x-cognivium-purpose", "ops")
                .header("x-cognivium-workspace", "production")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(metrics.status(), StatusCode::OK);
    let metrics = to_bytes(metrics.into_body(), 1024 * 1024).await.unwrap();
    let metrics_text = std::str::from_utf8(&metrics).unwrap();
    assert!(!metrics_text.contains(KEY_ID));
    assert!(!metrics_text.contains("tenant-observer"));
    assert!(!metrics_text.contains("encrypted-observability-private-device"));
    assert!(!metrics_text.contains(&target.display().to_string()));
    let metrics: serde_json::Value = serde_json::from_slice(&metrics).unwrap();
    assert_eq!(metrics["ready"], true);
    assert_eq!(metrics["wal_head"], 0);
    assert_eq!(metrics["authorization"]["attempts"], 4);
    assert_eq!(metrics["authorization"]["authorized"], 1);
    assert_eq!(metrics["authorization"]["unauthorized"], 1);
    assert_eq!(metrics["authorization"]["forbidden"], 2);
    assert_eq!(provider_activity(), activity_before_observation);

    let readiness = Arc::new(AtomicBool::new(false));
    let gated = encrypted_observability_router_with_runtime(
        database.clone(),
        ApiKeys::parse("gated-metrics-key=tenant-observer|allow=metrics.read")
            .unwrap()
            .authorizer(),
        1_024,
        EncryptedObservabilityRuntime {
            readiness: Some(readiness.clone()),
            transport: None,
        },
    );
    let unavailable = gated
        .clone()
        .oneshot(
            Request::builder()
                .uri("/health/ready")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unavailable.status(), StatusCode::SERVICE_UNAVAILABLE);
    readiness.store(true, Ordering::Release);
    assert_eq!(
        gated
            .oneshot(
                Request::builder()
                    .uri("/health/ready")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(provider_activity(), activity_before_observation);

    let unsupported = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/knowledge/external-observations")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unsupported.status(), StatusCode::NOT_FOUND);

    database
        .ingest(
            "tenant-observer",
            "observability-head-one",
            input("entity:observability"),
        )
        .unwrap();
    let activity_after_ingest = provider_activity();
    let ready = app
        .oneshot(
            Request::builder()
                .uri("/health/ready")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ready.status(), StatusCode::OK);
    let ready: serde_json::Value =
        serde_json::from_slice(&to_bytes(ready.into_body(), 1_024).await.unwrap()).unwrap();
    assert_eq!(ready["commit_seq"], 1);
    assert_eq!(provider_activity(), activity_after_ingest);
}

#[tokio::test]
async fn encrypted_knowledge_http_is_closed_tenant_scoped_and_wire_governed() {
    let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let target = parent.path().join("knowledge-http-database");
    let config = DatabaseConfig::new(&target).with_encryption(profile(DATABASE_ID, KEY_ID));
    let provider = Arc::new(ExternalProvider::default());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider.clone())
        .unwrap();
    let database = Arc::new(EncryptedDatabase::open(config, runtime).unwrap());
    let app = encrypted_knowledge_router(
        database.clone(),
        ApiKeys::parse(
            "business-key=tenant-http|subject=agent|allow=knowledge.read+knowledge.write+retrieval.execute,read-key=tenant-http|allow=knowledge.read,other-key=tenant-other|allow=knowledge.read",
        )
        .unwrap(),
        2 * 1024 * 1024,
    );

    let missing_key = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/knowledge/external-observations")
                .header("authorization", "Bearer business-key")
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::to_vec(&input("entity:http")).unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(missing_key.status(), StatusCode::BAD_REQUEST);
    assert_eq!(database.commit_seq().unwrap(), 0);

    let forbidden = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/knowledge/external-observations")
                .header("authorization", "Bearer read-key")
                .header("idempotency-key", "http-forbidden")
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::to_vec(&input("entity:http")).unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(forbidden.status(), StatusCode::FORBIDDEN);
    assert_eq!(database.commit_seq().unwrap(), 0);

    let committed = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/knowledge/external-observations")
                .header("authorization", "Bearer business-key")
                .header("idempotency-key", "http-ingest")
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::to_vec(&governance_input("http-one", "http-value-one", 0.99))
                        .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(committed.status(), StatusCode::CREATED);
    assert!(database.metrics().unwrap().query_wire_memory.used > 0);
    let committed: cogniviumdb::model::IngestResponse = serde_json::from_slice(
        &to_bytes(committed.into_body(), 2 * 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(committed.commit_seq, 1);
    assert_eq!(database.metrics().unwrap().query_wire_memory.used, 0);
    let claim_id = committed.claim_ids[0].clone();

    let governance = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/v1/knowledge/claims/{claim_id}/governance"))
                .header("authorization", "Bearer business-key")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(governance.status(), StatusCode::OK);
    let governance: serde_json::Value = serde_json::from_slice(
        &to_bytes(governance.into_body(), 2 * 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(governance["claim_id"], claim_id);
    assert!(governance.get("text").is_none());

    let isolated = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/v1/knowledge/claims/{claim_id}/governance"))
                .header("authorization", "Bearer other-key")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(isolated.status(), StatusCode::NOT_FOUND);

    let second = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/knowledge/external-observations")
                .header("authorization", "Bearer business-key")
                .header("idempotency-key", "http-ingest-two")
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::to_vec(&governance_input("http-two", "http-value-two", 0.99))
                        .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(second.status(), StatusCode::CREATED);
    let second: cogniviumdb::model::IngestResponse =
        serde_json::from_slice(&to_bytes(second.into_body(), 2 * 1024 * 1024).await.unwrap())
            .unwrap();
    let second_claim = second.claim_ids[0].clone();
    let second_governance = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/v1/knowledge/claims/{second_claim}/governance"))
                .header("authorization", "Bearer business-key")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(second_governance.status(), StatusCode::OK);
    let second_governance: serde_json::Value = serde_json::from_slice(
        &to_bytes(second_governance.into_body(), 2 * 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    let first_evidence = governance["evidence_ids"][0].as_str().unwrap();
    let second_evidence = second_governance["evidence_ids"][0].as_str().unwrap();
    let contradiction_request = OpenContradictionRequest {
        claims: [
            ContradictionClaimRef {
                claim_id: claim_id.clone(),
                expected_system_from: governance["system_from"].as_u64().unwrap(),
            },
            ContradictionClaimRef {
                claim_id: second_claim.clone(),
                expected_system_from: second_governance["system_from"].as_u64().unwrap(),
            },
        ],
        evidence_links: vec![
            ContradictionEvidenceLink {
                claim_id: claim_id.clone(),
                evidence_id: first_evidence.into(),
                polarity: ContradictionEvidencePolarity::Support,
            },
            ContradictionEvidenceLink {
                claim_id: second_claim.clone(),
                evidence_id: first_evidence.into(),
                polarity: ContradictionEvidencePolarity::Refute,
            },
            ContradictionEvidenceLink {
                claim_id: claim_id.clone(),
                evidence_id: second_evidence.into(),
                polarity: ContradictionEvidencePolarity::Refute,
            },
            ContradictionEvidenceLink {
                claim_id: second_claim.clone(),
                evidence_id: second_evidence.into(),
                polarity: ContradictionEvidencePolarity::Support,
            },
        ],
        expected_relation_system_from: None,
        actor: "http-reviewer".into(),
        reason_code: "HTTP_CONFLICT".into(),
        reason: "exercise encrypted contradiction HTTP".into(),
    };
    let contradiction = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/knowledge/contradictions")
                .header("authorization", "Bearer business-key")
                .header("idempotency-key", "http-contradiction")
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::to_vec(&contradiction_request).unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(contradiction.status(), StatusCode::OK);
    let contradiction: cogniviumdb::model::ManagementResponse = serde_json::from_slice(
        &to_bytes(contradiction.into_body(), 2 * 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(contradiction.commit_seq, 3);
    let reads_before = (
        provider.generates.load(Ordering::SeqCst),
        provider.decrypts.load(Ordering::SeqCst),
    );
    let relation = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/v1/knowledge/contradictions/{}",
                    contradiction.resource_id
                ))
                .header("authorization", "Bearer business-key")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(relation.status(), StatusCode::OK);
    let relation: serde_json::Value = serde_json::from_slice(
        &to_bytes(relation.into_body(), 2 * 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(relation["id"], contradiction.resource_id);
    let page = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/v1/knowledge/contradictions?claim_id={claim_id}&max_rows=10&max_materialized_bytes=1048576&deadline_ms=5000"
                ))
                .header("authorization", "Bearer business-key")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(page.status(), StatusCode::OK);
    let page: serde_json::Value =
        serde_json::from_slice(&to_bytes(page.into_body(), 2 * 1024 * 1024).await.unwrap())
            .unwrap();
    assert_eq!(page["relations"].as_array().unwrap().len(), 1);

    let retrieval = RetrievalRequest {
        query: "encrypted governance".into(),
        query_vector: vec![0.25, 0.75],
        max_hops: 1,
        max_candidates: 10,
        max_index_work: RetrievalRequest::DEFAULT_MAX_INDEX_WORK,
        max_evidence: 10,
        max_scan_work: RetrievalRequest::DEFAULT_MAX_SCAN_WORK,
        max_materialized_bytes: 4 * 1024 * 1024,
        deadline_ms: 5_000,
        valid_time: Some(1),
        snapshot_seq: None,
        mode: RetrievalMode::Strict,
    };
    let retrieval_response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/retrieval/graph-rag")
                .header("authorization", "Bearer business-key")
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&retrieval).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(retrieval_response.status(), StatusCode::OK);
    assert_eq!(database.metrics().unwrap().query_result_memory.used, 0);
    assert!(database.metrics().unwrap().query_wire_memory.used > 0);
    let retrieval: serde_json::Value = serde_json::from_slice(
        &to_bytes(retrieval_response.into_body(), 2 * 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(retrieval["snapshot_seq"], 3);
    assert_eq!(retrieval["facts"].as_array().unwrap().len(), 2);
    assert_eq!(database.metrics().unwrap().query_result_memory.used, 0);
    assert_eq!(database.metrics().unwrap().query_wire_memory.used, 0);
    assert_eq!(
        (
            provider.generates.load(Ordering::SeqCst),
            provider.decrypts.load(Ordering::SeqCst),
        ),
        reads_before
    );

    let protocol = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/v1/knowledge/claims/{claim_id}/governance"))
                .header(PROTOCOL_VERSION_HEADER, "999")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(protocol.status(), StatusCode::BAD_REQUEST);
    let unsupported = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/indexes/generations")
                .header("authorization", "Bearer business-key")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unsupported.status(), StatusCode::NOT_FOUND);
    assert_payload_not_plaintext(&target, b"encrypted governance http-one");
}

#[tokio::test]
async fn encrypted_knowledge_http_wire_rejection_is_retryable_and_releases_results() {
    let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let target = parent.path().join("knowledge-http-wire-database");
    let mut config = DatabaseConfig::new(&target).with_encryption(profile(DATABASE_ID, KEY_ID));
    config.resources.query_wire_memory_hard_bytes = 1;
    let provider = Arc::new(ExternalProvider::default());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider.clone())
        .unwrap();
    let database = Arc::new(EncryptedDatabase::open(config, runtime).unwrap());
    let committed = database
        .ingest("tenant-wire", "wire-seed", input("entity:wire"))
        .unwrap();
    let app = encrypted_knowledge_router(
        database.clone(),
        ApiKeys::parse("wire-key=tenant-wire|allow=knowledge.read+retrieval.execute").unwrap(),
        2 * 1024 * 1024,
    );
    let decrypts_before = provider.decrypts.load(Ordering::SeqCst);
    let response = app
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/v1/knowledge/claims/{}/governance",
                    committed.claim_ids[0]
                ))
                .header("authorization", "Bearer wire-key")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let error: serde_json::Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 64 * 1024).await.unwrap()).unwrap();
    assert_eq!(error["code"], "QUERY_WIRE_MEMORY");
    let metrics = database.metrics().unwrap();
    assert_eq!(metrics.wal_head, 1);
    assert_eq!(metrics.query_wire_memory.used, 0);
    assert_eq!(metrics.query_result_memory.used, 0);
    assert_eq!(metrics.query_wire_memory_rejections, 1);
    assert_eq!(metrics.query_wire_encoded_responses_total, 0);
    assert_eq!(provider.decrypts.load(Ordering::SeqCst), decrypts_before);
}

#[tokio::test]
async fn encrypted_index_http_is_bounded_authenticated_and_replayable() {
    let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let target = parent.path().join("index-http-database");
    let config = DatabaseConfig::new(&target).with_encryption(profile(DATABASE_ID, KEY_ID));
    let provider = Arc::new(ExternalProvider::default());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider.clone())
        .unwrap();
    let database = Arc::new(EncryptedDatabase::open(config, runtime).unwrap());
    let mut seeded = input("entity:index-http");
    seeded.text = "encrypted index http indexneedle".into();
    assert_eq!(
        database
            .ingest("tenant-index", "index-http-seed", seeded)
            .unwrap()
            .commit_seq,
        1
    );
    let app = encrypted_database_router(
        database.clone(),
        ApiKeys::parse(
            "index-admin=system|allow=index.read+index.manage,index-reader=system|allow=index.read,tenant-reader=tenant-index|allow=index.read",
        )
        .unwrap(),
        2 * 1024 * 1024,
    );
    let build = IndexBuildRequest {
        index_id: "claim-fulltext".into(),
        provider: "builtin.bm25.paged".into(),
        config: paged_fulltext_config(),
    };
    let build_body = serde_json::to_vec(&build).unwrap();

    let missing_key = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/indexes/generations")
                .header("authorization", "Bearer index-admin")
                .header("content-type", "application/json")
                .body(Body::from(build_body.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(missing_key.status(), StatusCode::BAD_REQUEST);
    assert_eq!(database.commit_seq().unwrap(), 1);

    let duplicate_key = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/indexes/generations")
                .header("authorization", "Bearer index-admin")
                .header("idempotency-key", "duplicate-one")
                .header("idempotency-key", "duplicate-two")
                .header("content-type", "application/json")
                .body(Body::from(build_body.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(duplicate_key.status(), StatusCode::BAD_REQUEST);
    assert_eq!(database.commit_seq().unwrap(), 1);

    let protocol = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/indexes/claim-fulltext/generations/2")
                .header(PROTOCOL_VERSION_HEADER, "999")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(protocol.status(), StatusCode::BAD_REQUEST);
    assert_eq!(database.commit_seq().unwrap(), 1);

    let forbidden = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/indexes/generations")
                .header("authorization", "Bearer index-reader")
                .header("idempotency-key", "forbidden-index-build")
                .header("content-type", "application/json")
                .body(Body::from(build_body.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(forbidden.status(), StatusCode::FORBIDDEN);
    assert_eq!(database.commit_seq().unwrap(), 1);

    let built = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/indexes/generations")
                .header("authorization", "Bearer index-admin")
                .header("idempotency-key", "index-http-build-two")
                .header("content-type", "application/json")
                .body(Body::from(build_body.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(built.status(), StatusCode::CREATED);
    assert!(database.metrics().unwrap().query_wire_memory.used > 0);
    assert_eq!(built.headers()["cache-control"], "private, no-store");
    let content_length = built.headers()["content-length"]
        .to_str()
        .unwrap()
        .parse::<usize>()
        .unwrap();
    let built_body = to_bytes(built.into_body(), 2 * 1024 * 1024).await.unwrap();
    assert_eq!(built_body.len(), content_length);
    let built: serde_json::Value = serde_json::from_slice(&built_body).unwrap();
    assert_eq!(
        (built["commit_seq"].as_u64(), built["version"].as_u64()),
        (Some(2), Some(2))
    );
    assert!(database.metrics().unwrap().query_wire_memory.used > 0);
    drop(built_body);
    assert_eq!(database.metrics().unwrap().query_wire_memory.used, 0);
    let key_activity_after_build = (
        provider.generates.load(Ordering::SeqCst),
        provider.decrypts.load(Ordering::SeqCst),
    );

    let replay = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/indexes/generations")
                .header("authorization", "Bearer index-admin")
                .header("idempotency-key", "index-http-build-two")
                .header("content-type", "application/json")
                .body(Body::from(build_body.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(replay.status(), StatusCode::CREATED);
    let replay: serde_json::Value =
        serde_json::from_slice(&to_bytes(replay.into_body(), 2 * 1024 * 1024).await.unwrap())
            .unwrap();
    assert_eq!(replay["idempotent_replay"], true);
    assert_eq!(replay["commit_seq"], 2);
    assert_eq!(
        (
            provider.generates.load(Ordering::SeqCst),
            provider.decrypts.load(Ordering::SeqCst),
        ),
        key_activity_after_build
    );

    let active_missing = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/indexes/claim-fulltext/active-generation")
                .header("authorization", "Bearer index-reader")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(active_missing.status(), StatusCode::NOT_FOUND);
    let metadata_activity = (
        provider.generates.load(Ordering::SeqCst),
        provider.decrypts.load(Ordering::SeqCst),
    );
    let exact = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/indexes/claim-fulltext/generations/2")
                .header("authorization", "Bearer index-reader")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(exact.status(), StatusCode::OK);
    let exact: serde_json::Value =
        serde_json::from_slice(&to_bytes(exact.into_body(), 2 * 1024 * 1024).await.unwrap())
            .unwrap();
    assert_eq!(exact["generation"], 2);
    assert_eq!(exact["state"], "ready");
    let exact_text = exact.to_string();
    assert!(!exact_text.contains("config"));
    assert!(!exact_text.contains("digest"));
    assert!(!exact_text.contains(KEY_ID));
    assert!(!exact_text.contains(&target.display().to_string()));
    assert_eq!(
        (
            provider.generates.load(Ordering::SeqCst),
            provider.decrypts.load(Ordering::SeqCst),
        ),
        metadata_activity
    );

    let activate = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/indexes/claim-fulltext/activate")
                .header("authorization", "Bearer index-admin")
                .header("idempotency-key", "index-http-activate-two")
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::to_vec(&IndexActivationRequest {
                        generation: 2,
                        expected_active_generation: None,
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(activate.status(), StatusCode::OK);
    let activate: serde_json::Value = serde_json::from_slice(
        &to_bytes(activate.into_body(), 2 * 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(activate["commit_seq"], 3);
    let active = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/indexes/claim-fulltext/active-generation")
                .header("authorization", "Bearer index-reader")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(active.status(), StatusCode::OK);
    let active: serde_json::Value =
        serde_json::from_slice(&to_bytes(active.into_body(), 2 * 1024 * 1024).await.unwrap())
            .unwrap();
    assert_eq!(
        (active["generation"].as_u64(), &active["state"]),
        (Some(2), &serde_json::json!("active"))
    );

    let mut suffix = input("entity:index-http-suffix");
    suffix.text = "encrypted index http suffixneedle".into();
    assert_eq!(
        database
            .ingest("tenant-index", "index-http-suffix", suffix)
            .unwrap()
            .commit_seq,
        4
    );
    let built_three = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/indexes/generations")
                .header("authorization", "Bearer index-admin")
                .header("idempotency-key", "index-http-build-three")
                .header("content-type", "application/json")
                .body(Body::from(build_body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(built_three.status(), StatusCode::CREATED);
    let built_three: serde_json::Value = serde_json::from_slice(
        &to_bytes(built_three.into_body(), 2 * 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        (
            built_three["commit_seq"].as_u64(),
            built_three["version"].as_u64()
        ),
        (Some(5), Some(3))
    );

    let activate_three = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/indexes/claim-fulltext/activate")
                .header("authorization", "Bearer index-admin")
                .header("idempotency-key", "index-http-activate-three")
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::to_vec(&IndexActivationRequest {
                        generation: 3,
                        expected_active_generation: Some(2),
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(activate_three.status(), StatusCode::OK);
    let _: serde_json::Value = serde_json::from_slice(
        &to_bytes(activate_three.into_body(), 2 * 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(database.commit_seq().unwrap(), 6);

    let rollback = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/indexes/claim-fulltext/rollback")
                .header("authorization", "Bearer index-admin")
                .header("idempotency-key", "index-http-rollback-two")
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::to_vec(&IndexRollbackRequest {
                        target_generation: 2,
                        expected_active_generation: 3,
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(rollback.status(), StatusCode::OK);
    let _: serde_json::Value = serde_json::from_slice(
        &to_bytes(rollback.into_body(), 2 * 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(database.commit_seq().unwrap(), 7);

    let reclaim = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/indexes/claim-fulltext/reclaim")
                .header("authorization", "Bearer index-admin")
                .header("idempotency-key", "index-http-reclaim-three")
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::to_vec(&IndexReclaimRequest {
                        retain_retired_generations: 0,
                        minimum_retired_commits: 0,
                        max_reclaims: 16,
                        quarantine_grace_seconds: 3_600,
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(reclaim.status(), StatusCode::OK);
    let reclaim: serde_json::Value = serde_json::from_slice(
        &to_bytes(reclaim.into_body(), 2 * 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(reclaim["transaction"]["commit_seq"], 8);
    assert_eq!(reclaim["reclaimed_generations"], serde_json::json!([3]));

    let final_active = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/indexes/claim-fulltext/active-generation")
                .header("authorization", "Bearer index-reader")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(final_active.status(), StatusCode::OK);
    let final_active: serde_json::Value = serde_json::from_slice(
        &to_bytes(final_active.into_body(), 2 * 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(final_active["generation"], 2);
    assert_eq!(final_active["state"], "active");
    let reclaimed_generation = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/indexes/claim-fulltext/generations/3")
                .header("authorization", "Bearer index-reader")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(reclaimed_generation.status(), StatusCode::OK);
    let reclaimed_generation: serde_json::Value = serde_json::from_slice(
        &to_bytes(reclaimed_generation.into_body(), 2 * 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(reclaimed_generation["state"], "reclaimed");

    let isolated = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/indexes/claim-fulltext/active-generation")
                .header("authorization", "Bearer tenant-reader")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(isolated.status(), StatusCode::FORBIDDEN);
    let missing = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/indexes/claim-fulltext/generations/99")
                .header("authorization", "Bearer index-reader")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);
    let unbounded = app
        .oneshot(
            Request::builder()
                .uri("/v1/indexes/claim-fulltext/generations")
                .header("authorization", "Bearer index-reader")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unbounded.status(), StatusCode::NOT_FOUND);
    let metrics = database.metrics().unwrap();
    assert_eq!(
        (metrics.wal_head, metrics.storage_head, metrics.state_head),
        (8, 8, 8)
    );
    assert_eq!(metrics.query_wire_memory.used, 0);
    assert_eq!(metrics.index_source_memory.used, 0);
    assert_payload_not_plaintext(&target, b"encrypted index http");
    assert_payload_not_plaintext(&target, b"suffixneedle");
}

#[test]
fn public_encrypted_database_rejects_unsupported_modes_before_side_effects() {
    let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let missing_profile = parent.path().join("missing-profile");
    let error = EncryptedDatabase::open(
        DatabaseConfig::new(&missing_profile),
        DatabaseRuntime::default(),
    )
    .unwrap_err();
    assert!(matches!(error, cogniviumdb::Error::InvalidInput(_)));
    assert!(!missing_profile.exists());

    let missing_provider = parent.path().join("missing-provider");
    let config =
        DatabaseConfig::new(&missing_provider).with_encryption(profile(DATABASE_ID, KEY_ID));
    assert!(EncryptedDatabase::open(config, DatabaseRuntime::default()).is_err());
    assert!(!missing_provider.exists());

    let provider = Arc::new(ExternalProvider::default());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider.clone())
        .unwrap();
    let read_only = parent.path().join("read-only");
    let mut config = DatabaseConfig::new(&read_only).with_encryption(profile(DATABASE_ID, KEY_ID));
    config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    let error = EncryptedDatabase::open(config, runtime.clone()).unwrap_err();
    assert!(matches!(
        error,
        cogniviumdb::Error::RecoveryRequired { ref code, .. }
            if code == "ENCRYPTED_READ_ONLY_UNAVAILABLE"
    ));
    assert!(!read_only.exists());

    let sparse = parent.path().join("learned-sparse");
    let example: serde_json::Value =
        serde_json::from_str(include_str!("../examples/config/learned-sparse.json")).unwrap();
    let mut config = DatabaseConfig::new(&sparse).with_encryption(profile(DATABASE_ID, KEY_ID));
    config.learned_sparse = Some(serde_json::from_value(example["runtime"].clone()).unwrap());
    let error = EncryptedDatabase::open(config, runtime.clone()).unwrap_err();
    assert!(matches!(
        error,
        cogniviumdb::Error::RecoveryRequired { ref code, .. }
            if code == "ENCRYPTED_LEARNED_SPARSE_UNAVAILABLE"
    ));
    assert!(!sparse.exists());

    let invalid = parent.path().join("invalid-config");
    let mut config = DatabaseConfig::new(&invalid).with_encryption(profile(DATABASE_ID, KEY_ID));
    config.history_directory_memory_hard_bytes = Some(0);
    assert!(EncryptedDatabase::open(config, runtime).is_err());
    assert!(!invalid.exists());
    assert_eq!(provider.generates.load(Ordering::SeqCst), 0);
    assert_eq!(provider.decrypts.load(Ordering::SeqCst), 0);
}

#[test]
fn public_encrypted_backup_is_authenticated_ciphertext_only_and_no_replace() {
    let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let target = parent.path().join("database");
    let config = DatabaseConfig::new(&target).with_encryption(profile(DATABASE_ID, KEY_ID));
    let provider = Arc::new(ExternalProvider::default());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider.clone())
        .unwrap();
    let database = EncryptedDatabase::open(config, runtime).unwrap();
    database
        .ingest("tenant-backup", "request-one", input("backup:one"))
        .unwrap();
    database
        .ingest("tenant-backup", "request-two", input("backup:two"))
        .unwrap();
    assert_eq!(database.commit_seq().unwrap(), 2);

    let nested = target.join("forbidden-backup");
    let decrypts_before_nested = provider.decrypts.load(Ordering::SeqCst);
    assert!(matches!(
        database.backup(&nested),
        Err(cogniviumdb::Error::InvalidInput(_))
    ));
    assert!(!nested.exists());
    assert_eq!(
        provider.decrypts.load(Ordering::SeqCst),
        decrypts_before_nested
    );

    let unavailable = parent.path().join("unavailable-backup");
    provider.unavailable.store(true, Ordering::SeqCst);
    assert!(database.backup(&unavailable).is_err());
    provider.unavailable.store(false, Ordering::SeqCst);
    assert!(!unavailable.exists());
    assert_eq!(database.commit_seq().unwrap(), 2);

    let first = parent.path().join("snapshot-one");
    let manifest: cogniviumdb::BackupManifest = database.backup(&first).unwrap();
    assert_eq!(manifest.commit_seq, 2);
    let independently_verified =
        cognivium_backup_local::verify(&first, &cognivium_backup_local::BackupLimits::default())
            .unwrap();
    assert!(independently_verified.valid);
    assert_eq!(independently_verified.commit_seq, 2);
    assert_payload_not_plaintext(&first, b"public encrypted database");
    assert_payload_not_plaintext(&first, b"backup:one");

    assert!(matches!(
        database.backup(&first),
        Err(cogniviumdb::Error::Conflict(_))
    ));
    assert_eq!(database.commit_seq().unwrap(), 2);
    database
        .ingest("tenant-backup", "request-three", input("backup:three"))
        .unwrap();
    let second = parent.path().join("snapshot-two");
    assert_eq!(database.backup(&second).unwrap().commit_seq, 3);
    assert_eq!(database.commit_seq().unwrap(), 3);
}

#[test]
fn public_encrypted_restore_installs_finalizes_reopens_and_continues() {
    let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let source = parent.path().join("source-database");
    let source_config = DatabaseConfig::new(&source).with_encryption(profile(DATABASE_ID, KEY_ID));
    let provider = Arc::new(ExternalProvider::default());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider.clone())
        .unwrap();
    let database = EncryptedDatabase::open(source_config, runtime.clone()).unwrap();
    database
        .ingest("tenant-restore", "request-one", input("restore:one"))
        .unwrap();
    database
        .ingest("tenant-restore", "request-two", input("restore:two"))
        .unwrap();
    let backup = parent.path().join("published-backup");
    assert_eq!(database.backup(&backup).unwrap().commit_seq, 2);
    drop(database);

    let decrypts_before_overlap = provider.decrypts.load(Ordering::SeqCst);
    let generates_before_overlap = provider.generates.load(Ordering::SeqCst);
    let nested_target = backup.join("forbidden-target");
    let nested_config =
        DatabaseConfig::new(&nested_target).with_encryption(profile(DATABASE_ID, KEY_ID));
    assert!(matches!(
        EncryptedDatabase::restore(&backup, nested_config, runtime.clone()),
        Err(cogniviumdb::Error::InvalidInput(_))
    ));
    assert!(!nested_target.exists());
    let ancestor_config =
        DatabaseConfig::new(parent.path()).with_encryption(profile(DATABASE_ID, KEY_ID));
    assert!(matches!(
        EncryptedDatabase::restore(&backup, ancestor_config, runtime.clone()),
        Err(cogniviumdb::Error::InvalidInput(_))
    ));
    assert_eq!(
        provider.decrypts.load(Ordering::SeqCst),
        decrypts_before_overlap
    );
    assert_eq!(
        provider.generates.load(Ordering::SeqCst),
        generates_before_overlap
    );

    let restored = parent.path().join("restored-database");
    let restored_config =
        DatabaseConfig::new(&restored).with_encryption(profile(DATABASE_ID, KEY_ID));
    assert!(matches!(
        EncryptedDatabase::finalize_restore(&backup, restored_config.clone(), runtime.clone()),
        Err(cogniviumdb::Error::NotFound)
    ));
    assert!(!restored.exists());
    assert_eq!(
        EncryptedDatabase::restore(&backup, restored_config.clone(), runtime.clone())
            .unwrap()
            .commit_seq,
        2
    );
    assert_eq!(
        EncryptedDatabase::finalize_restore(&backup, restored_config.clone(), runtime.clone())
            .unwrap()
            .commit_seq,
        2
    );

    let installed_head = restored.join("wal/MANIFEST.head");
    let installed_head_bytes = std::fs::read(&installed_head).unwrap();
    let decrypts_before_conflict = provider.decrypts.load(Ordering::SeqCst);
    let generates_before_conflict = provider.generates.load(Ordering::SeqCst);
    assert!(matches!(
        EncryptedDatabase::restore(&backup, restored_config.clone(), runtime.clone()),
        Err(cogniviumdb::Error::Conflict(_))
    ));
    assert_eq!(std::fs::read(installed_head).unwrap(), installed_head_bytes);
    assert_eq!(
        provider.decrypts.load(Ordering::SeqCst),
        decrypts_before_conflict
    );
    assert_eq!(
        provider.generates.load(Ordering::SeqCst),
        generates_before_conflict
    );

    let reopened = EncryptedDatabase::open(restored_config, runtime).unwrap();
    assert_eq!(reopened.commit_seq().unwrap(), 2);
    let restored_dependencies = reopened.key_dependency_snapshot().unwrap();
    assert_eq!(restored_dependencies.snapshot_seq, 2);
    assert!(restored_dependencies.local_retirement_ready);
    assert!(restored_dependencies.external_backup_attestation_required);
    let replay = reopened
        .ingest("tenant-restore", "request-one", input("restore:one"))
        .unwrap();
    assert_eq!(replay.commit_seq, 1);
    assert!(replay.idempotent_replay);
    assert_eq!(reopened.commit_seq().unwrap(), 2);
    let continued = reopened
        .ingest("tenant-restore", "request-three", input("restore:three"))
        .unwrap();
    assert_eq!(continued.commit_seq, 3);
    assert_eq!(reopened.commit_seq().unwrap(), 3);
    drop(reopened);
    assert_payload_not_plaintext(&restored, b"public encrypted database");
    assert_payload_not_plaintext(&restored, b"restore:one");
}

#[test]
fn public_encrypted_knowledge_governance_is_idempotent_snapshot_bound_and_tenant_scoped() {
    let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let target = parent.path().join("database");
    let config = DatabaseConfig::new(&target).with_encryption(profile(DATABASE_ID, KEY_ID));
    let provider = Arc::new(ExternalProvider::default());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider)
        .unwrap();
    let database = EncryptedDatabase::open(config.clone(), runtime.clone()).unwrap();

    let review = database
        .ingest(
            "tenant-governance",
            "review-observation",
            governance_input("source-one", "value-one", 0.1),
        )
        .unwrap();
    assert_eq!(review.status, ObservationStatus::ReviewRequired);
    assert!(review.claim_ids.is_empty());
    assert_eq!(review.commit_seq, 1);
    let promotion = PromotionRequest {
        expected_commit_seq: 1,
        reviewer: "reviewer-one".into(),
        reason: "independent review passed".into(),
    };
    assert!(
        database
            .promote(
                "tenant-other",
                &review.external_observation_id,
                "wrong-tenant-promotion",
                &promotion,
            )
            .is_err()
    );
    assert_eq!(database.commit_seq().unwrap(), 1);
    let promoted = database
        .promote(
            "tenant-governance",
            &review.external_observation_id,
            "promote-observation",
            &promotion,
        )
        .unwrap();
    assert_eq!(promoted.status, ObservationStatus::Committed);
    assert_eq!(promoted.commit_seq, 2);
    let first_claim = promoted.claim_ids[0].clone();
    let promoted_replay = database
        .promote(
            "tenant-governance",
            &review.external_observation_id,
            "promote-observation",
            &promotion,
        )
        .unwrap();
    assert!(promoted_replay.idempotent_replay);
    assert_eq!(promoted_replay.trace_id, promoted.trace_id);
    assert_eq!(database.commit_seq().unwrap(), 2);

    let second = database
        .ingest(
            "tenant-governance",
            "second-observation",
            governance_input("source-two", "value-two", 0.99),
        )
        .unwrap();
    assert_eq!(second.commit_seq, 3);
    let second_claim = second.claim_ids[0].clone();
    let first_current = database
        .claim_governance("tenant-governance", &first_claim)
        .unwrap();
    let second_current = database
        .claim_governance("tenant-governance", &second_claim)
        .unwrap();
    assert!(matches!(
        database.claim_governance("tenant-other", &first_claim),
        Err(cogniviumdb::Error::NotFound)
    ));
    let first_governance_json = serde_json::to_value(&first_current).unwrap();
    assert!(first_governance_json.get("text").is_none());
    assert!(first_governance_json.get("embedding").is_none());
    assert!(first_governance_json.get("object").is_none());
    assert!(first_governance_json.get("attributes").is_none());
    let open_request = OpenContradictionRequest {
        claims: [
            ContradictionClaimRef {
                claim_id: first_claim.clone(),
                expected_system_from: first_current.system_from,
            },
            ContradictionClaimRef {
                claim_id: second_claim.clone(),
                expected_system_from: second_current.system_from,
            },
        ],
        evidence_links: vec![
            ContradictionEvidenceLink {
                claim_id: first_claim.clone(),
                evidence_id: first_current.evidence_ids[0].clone(),
                polarity: ContradictionEvidencePolarity::Support,
            },
            ContradictionEvidenceLink {
                claim_id: second_claim.clone(),
                evidence_id: first_current.evidence_ids[0].clone(),
                polarity: ContradictionEvidencePolarity::Refute,
            },
            ContradictionEvidenceLink {
                claim_id: first_claim.clone(),
                evidence_id: second_current.evidence_ids[0].clone(),
                polarity: ContradictionEvidencePolarity::Refute,
            },
            ContradictionEvidenceLink {
                claim_id: second_claim.clone(),
                evidence_id: second_current.evidence_ids[0].clone(),
                polarity: ContradictionEvidencePolarity::Support,
            },
        ],
        expected_relation_system_from: None,
        actor: "reviewer-one".into(),
        reason_code: "VALUE_CONFLICT".into(),
        reason: "independent encrypted sources disagree".into(),
    };
    let opened = database
        .open_contradiction("tenant-governance", "open-contradiction", &open_request)
        .unwrap();
    assert_eq!(opened.commit_seq, 4);
    let opened_replay = database
        .open_contradiction("tenant-governance", "open-contradiction", &open_request)
        .unwrap();
    assert!(opened_replay.idempotent_replay);
    assert_eq!(opened_replay.resource_id, opened.resource_id);
    assert_eq!(database.commit_seq().unwrap(), 4);

    let relation = database
        .contradiction_relation("tenant-governance", &opened.resource_id, None)
        .unwrap();
    assert_eq!(relation.status, ContradictionStatus::Open);
    assert!(matches!(
        database.contradiction_relation("tenant-other", &opened.resource_id, None),
        Err(cogniviumdb::Error::NotFound)
    ));
    let page_request = ContradictionPageRequest {
        claim_id: first_claim.clone(),
        snapshot_seq: Some(4),
        include_resolved: false,
        after: None,
        max_rows: 1,
        max_materialized_bytes: 1024 * 1024,
        deadline_ms: 5_000,
    };
    let page = database
        .contradictions_for_claim("tenant-governance", &page_request)
        .unwrap();
    assert_eq!(page.snapshot_seq, 4);
    assert_eq!(page.relations.len(), 1);
    assert_eq!(page.relations[0].id, relation.id);
    drop(page);
    let other_tenant_page = database
        .contradictions_for_claim("tenant-other", &page_request)
        .unwrap();
    assert!(other_tenant_page.relations.is_empty());
    drop(other_tenant_page);

    let resolution = ContradictionResolution {
        kind: ContradictionResolutionKind::DominantClaim,
        dominant_claim_id: Some(first_claim.clone()),
        resolver: ContradictionResolver {
            kind: ContradictionResolverKind::Reviewer,
            id: "reviewer-one".into(),
            version: None,
        },
        reason_code: "SOURCE_AUTHORITY".into(),
        reason: "the first source is authoritative".into(),
    };
    let contested_first = database
        .claim_governance("tenant-governance", &first_claim)
        .unwrap();
    let contested_second = database
        .claim_governance("tenant-governance", &second_claim)
        .unwrap();
    assert_eq!(contested_first.status, ClaimStatus::Contested);
    assert_eq!(contested_second.status, ClaimStatus::Contested);
    let resolve_request = ResolveContradictionRequest {
        expected_relation_system_from: relation.system_from,
        claims: [
            ContradictionClaimRef {
                claim_id: first_claim.clone(),
                expected_system_from: contested_first.system_from,
            },
            ContradictionClaimRef {
                claim_id: second_claim,
                expected_system_from: contested_second.system_from,
            },
        ],
        resolution,
    };
    let resolved = database
        .resolve_contradiction(
            "tenant-governance",
            &relation.id,
            "resolve-contradiction",
            &resolve_request,
        )
        .unwrap();
    assert_eq!(resolved.commit_seq, 5);
    assert_eq!(
        database
            .contradiction_relation("tenant-governance", &relation.id, Some(4))
            .unwrap()
            .status,
        ContradictionStatus::Open
    );
    assert_eq!(
        database
            .contradiction_relation("tenant-governance", &relation.id, None)
            .unwrap()
            .status,
        ContradictionStatus::Resolved
    );
    let current_filtered = database
        .contradictions_for_claim(
            "tenant-governance",
            &ContradictionPageRequest {
                snapshot_seq: None,
                ..page_request.clone()
            },
        )
        .unwrap();
    assert!(current_filtered.relations.is_empty());
    drop(current_filtered);
    let current_resolved = database
        .contradictions_for_claim(
            "tenant-governance",
            &ContradictionPageRequest {
                snapshot_seq: None,
                include_resolved: true,
                ..page_request
            },
        )
        .unwrap();
    assert_eq!(current_resolved.relations.len(), 1);
    assert_eq!(
        current_resolved.relations[0].status,
        ContradictionStatus::Resolved
    );
    drop(current_resolved);

    let dominant = database
        .claim_governance("tenant-governance", &first_claim)
        .unwrap();
    assert_eq!(dominant.status, ClaimStatus::Verified);
    let transitioned = database
        .transition_claim(
            "tenant-governance",
            &first_claim,
            "expire-dominant-claim",
            &ClaimTransitionRequest {
                expected_system_from: dominant.system_from,
                new_status: ClaimStatus::Expired,
                superseded_by: None,
                actor: "reviewer-one".into(),
                reason: "claim validity ended".into(),
            },
        )
        .unwrap();
    assert_eq!(transitioned.commit_seq, 6);
    let third = database
        .ingest(
            "tenant-governance",
            "third-observation",
            governance_input("source-three", "value-three", 0.99),
        )
        .unwrap();
    let fourth = database
        .ingest(
            "tenant-governance",
            "fourth-observation",
            governance_input("source-four", "value-four", 0.99),
        )
        .unwrap();
    assert_eq!((third.commit_seq, fourth.commit_seq), (7, 8));
    let batch_request = ClaimBatchTransitionRequest {
        items: vec![
            ClaimBatchTransitionItem {
                claim_id: third.claim_ids[0].clone(),
                expected_system_from: database
                    .claim_governance("tenant-governance", &third.claim_ids[0])
                    .unwrap()
                    .system_from,
            },
            ClaimBatchTransitionItem {
                claim_id: fourth.claim_ids[0].clone(),
                expected_system_from: database
                    .claim_governance("tenant-governance", &fourth.claim_ids[0])
                    .unwrap()
                    .system_from,
            },
        ],
        new_status: ClaimStatus::Expired,
        actor: "reviewer-one".into(),
        reason: "batch validity ended".into(),
    };
    let batch = database
        .transition_claims_batch("tenant-governance", "expire-claim-batch", &batch_request)
        .unwrap();
    assert_eq!(batch.commit_seq, 9);
    assert_eq!(database.commit_seq().unwrap(), 9);
    drop(database);

    let reopened = EncryptedDatabase::open(config, runtime).unwrap();
    assert_eq!(reopened.commit_seq().unwrap(), 9);
    assert_eq!(
        reopened
            .contradiction_relation("tenant-governance", &relation.id, None)
            .unwrap()
            .status,
        ContradictionStatus::Resolved
    );
    let transition_replay = reopened
        .transition_claim(
            "tenant-governance",
            &first_claim,
            "expire-dominant-claim",
            &ClaimTransitionRequest {
                expected_system_from: dominant.system_from,
                new_status: ClaimStatus::Expired,
                superseded_by: None,
                actor: "reviewer-one".into(),
                reason: "claim validity ended".into(),
            },
        )
        .unwrap();
    assert!(transition_replay.idempotent_replay);
    assert_eq!(transition_replay.commit_seq, 6);
    let batch_replay = reopened
        .transition_claims_batch("tenant-governance", "expire-claim-batch", &batch_request)
        .unwrap();
    assert!(batch_replay.idempotent_replay);
    assert_eq!(batch_replay.commit_seq, 9);
    assert_eq!(reopened.commit_seq().unwrap(), 9);
    drop(reopened);
    assert_payload_not_plaintext(&target, b"encrypted governance source-one");
    assert_payload_not_plaintext(&target, b"encrypted governance source-four");
}

#[test]
fn public_encrypted_retrieval_is_snapshot_bound_tenant_scoped_and_governed() {
    let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let target = parent.path().join("retrieval-database");
    let config = DatabaseConfig::new(&target).with_encryption(profile(DATABASE_ID, KEY_ID));
    let provider = Arc::new(ExternalProvider::default());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider)
        .unwrap();
    let database = EncryptedDatabase::open(config.clone(), runtime.clone()).unwrap();

    let first = database
        .ingest(
            "tenant-retrieval",
            "retrieval-first",
            governance_input("retrieval-one", "retrieval-value-one", 0.99),
        )
        .unwrap();
    let first_claim = first.claim_ids[0].clone();
    let other = database
        .ingest(
            "tenant-other",
            "retrieval-other",
            governance_input("retrieval-other", "retrieval-value-other", 0.99),
        )
        .unwrap();
    let second = database
        .ingest(
            "tenant-retrieval",
            "retrieval-second",
            governance_input("retrieval-two", "retrieval-value-two", 0.99),
        )
        .unwrap();
    let second_claim = second.claim_ids[0].clone();
    assert_eq!(
        (first.commit_seq, other.commit_seq, second.commit_seq),
        (1, 2, 3)
    );

    let first_current = database
        .claim_governance("tenant-retrieval", &first_claim)
        .unwrap();
    let second_current = database
        .claim_governance("tenant-retrieval", &second_claim)
        .unwrap();
    let relation = database
        .open_contradiction(
            "tenant-retrieval",
            "retrieval-contradiction",
            &OpenContradictionRequest {
                claims: [
                    ContradictionClaimRef {
                        claim_id: first_claim.clone(),
                        expected_system_from: first_current.system_from,
                    },
                    ContradictionClaimRef {
                        claim_id: second_claim.clone(),
                        expected_system_from: second_current.system_from,
                    },
                ],
                evidence_links: vec![
                    ContradictionEvidenceLink {
                        claim_id: first_claim.clone(),
                        evidence_id: first_current.evidence_ids[0].clone(),
                        polarity: ContradictionEvidencePolarity::Support,
                    },
                    ContradictionEvidenceLink {
                        claim_id: second_claim.clone(),
                        evidence_id: first_current.evidence_ids[0].clone(),
                        polarity: ContradictionEvidencePolarity::Refute,
                    },
                    ContradictionEvidenceLink {
                        claim_id: first_claim.clone(),
                        evidence_id: second_current.evidence_ids[0].clone(),
                        polarity: ContradictionEvidencePolarity::Refute,
                    },
                    ContradictionEvidenceLink {
                        claim_id: second_claim.clone(),
                        evidence_id: second_current.evidence_ids[0].clone(),
                        polarity: ContradictionEvidencePolarity::Support,
                    },
                ],
                expected_relation_system_from: None,
                actor: "retrieval-reviewer".into(),
                reason_code: "RETRIEVAL_CONFLICT".into(),
                reason: "exercise encrypted EvidenceBundle assembly".into(),
            },
        )
        .unwrap();
    assert_eq!(relation.commit_seq, 4);

    let request = RetrievalRequest {
        query: "encrypted governance".into(),
        query_vector: vec![0.25, 0.75],
        max_hops: 1,
        max_candidates: 10,
        max_index_work: RetrievalRequest::DEFAULT_MAX_INDEX_WORK,
        max_evidence: 10,
        max_scan_work: RetrievalRequest::DEFAULT_MAX_SCAN_WORK,
        max_materialized_bytes: RetrievalRequest::DEFAULT_MAX_MATERIALIZED_BYTES,
        deadline_ms: 5_000,
        valid_time: Some(1),
        snapshot_seq: None,
        mode: RetrievalMode::Strict,
    };
    let current = database.retrieve("tenant-retrieval", &request).unwrap();
    assert_eq!(current.snapshot_seq, 4);
    assert_eq!(current.facts.len(), 2);
    assert!(
        current
            .facts
            .iter()
            .all(|fact| fact.claim.tenant_id == "tenant-retrieval")
    );
    assert_eq!(current.evidence.len(), 2);
    assert_eq!(current.conflict_relations.len(), 1);
    assert_eq!(current.conflict_relations[0].id, relation.resource_id);
    assert_eq!(current.trace.text_index_generation, 0);
    assert_eq!(current.trace.vector_index_generation, 0);
    assert!(
        current
            .degradation
            .iter()
            .any(|reason| reason.contains("exact retrieval"))
    );
    let cloned = current.clone();
    assert_eq!(cloned.snapshot_seq, current.snapshot_seq);

    let historical = database
        .retrieve(
            "tenant-retrieval",
            &RetrievalRequest {
                snapshot_seq: Some(1),
                ..request.clone()
            },
        )
        .unwrap();
    assert_eq!(historical.snapshot_seq, 1);
    assert_eq!(historical.facts.len(), 1);
    assert_eq!(historical.facts[0].claim.id, first_claim);
    assert!(historical.conflict_relations.is_empty());
    let isolated = database.retrieve("tenant-other", &request).unwrap();
    assert_eq!(isolated.facts.len(), 1);
    assert_eq!(isolated.facts[0].claim.id, other.claim_ids[0]);
    assert!(isolated.conflict_relations.is_empty());

    let scan_error = database
        .retrieve(
            "tenant-retrieval",
            &RetrievalRequest {
                max_scan_work: 1,
                ..request.clone()
            },
        )
        .unwrap_err();
    assert!(matches!(
        scan_error,
        cogniviumdb::Error::Backpressure { .. }
    ));
    let byte_error = database
        .retrieve(
            "tenant-retrieval",
            &RetrievalRequest {
                max_materialized_bytes: 1,
                ..request.clone()
            },
        )
        .unwrap_err();
    assert!(matches!(
        byte_error,
        cogniviumdb::Error::Backpressure { .. }
    ));
    assert_eq!(database.commit_seq().unwrap(), 4);
    drop((current, cloned, historical, isolated));
    drop(database);

    let reopened = EncryptedDatabase::open(config.clone(), runtime.clone()).unwrap();
    let reopened_result = reopened.retrieve("tenant-retrieval", &request).unwrap();
    assert_eq!(reopened_result.snapshot_seq, 4);
    assert_eq!(reopened_result.facts.len(), 2);
    let continued = reopened
        .ingest(
            "tenant-retrieval",
            "retrieval-after-reopen",
            governance_input("retrieval-three", "retrieval-value-three", 0.99),
        )
        .unwrap();
    assert_eq!(continued.commit_seq, 5);
    assert_eq!(
        reopened
            .retrieve("tenant-retrieval", &request)
            .unwrap()
            .facts
            .len(),
        3
    );
    drop((reopened_result, reopened));

    let mut low_memory_config = config;
    low_memory_config.resources.query_result_memory_hard_bytes = 1;
    let low_memory = EncryptedDatabase::open(low_memory_config, runtime).unwrap();
    let memory_error = low_memory
        .retrieve("tenant-retrieval", &request)
        .unwrap_err();
    assert!(matches!(
        memory_error,
        cogniviumdb::Error::Backpressure { .. }
    ));
    drop(low_memory);
    assert_payload_not_plaintext(&target, b"retrieval-value-one");
    assert_payload_not_plaintext(&target, b"encrypted governance retrieval-one");
}

#[test]
fn public_encrypted_index_lifecycle_is_authenticated_replayable_and_reopenable() {
    let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let target = parent.path().join("index-database");
    let mut config = DatabaseConfig::new(&target).with_encryption(profile(DATABASE_ID, KEY_ID));
    config.artifact_purge.enabled = true;
    config.artifact_purge.grace_seconds = 3_600;
    config.artifact_purge.window_candidates = 1;
    config.artifact_purge.batch_limit = 1;
    config.artifact_purge.cycle_interval_millis = 1_000;
    let provider = Arc::new(ExternalProvider::default());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider.clone())
        .unwrap();
    let database = EncryptedDatabase::open(config.clone(), runtime.clone()).unwrap();
    let mut first_input = input("entity:index-one");
    first_input.text = "encrypted index lifecycle indexneedleone".into();
    let first = database
        .ingest("tenant-index", "index-first", first_input)
        .unwrap();
    assert_eq!(first.commit_seq, 1);

    let build = IndexBuildRequest {
        index_id: "claim-fulltext".into(),
        provider: "builtin.bm25.paged".into(),
        config: paged_fulltext_config(),
    };
    let head_before_rejections = database.commit_seq().unwrap();
    let key_activity_before_rejections = (
        provider.generates.load(Ordering::SeqCst),
        provider.decrypts.load(Ordering::SeqCst),
    );
    assert!(
        database
            .build_index_generation("tenant-index", "wrong-admin", &build)
            .is_err()
    );
    assert_eq!(database.commit_seq().unwrap(), head_before_rejections);
    assert_eq!(
        (
            provider.generates.load(Ordering::SeqCst),
            provider.decrypts.load(Ordering::SeqCst),
        ),
        key_activity_before_rejections
    );

    let built_two = database
        .build_index_generation("system", "build-index-two", &build)
        .unwrap();
    assert_eq!((built_two.commit_seq, built_two.version), (2, 2));
    let key_activity_after_build = (
        provider.generates.load(Ordering::SeqCst),
        provider.decrypts.load(Ordering::SeqCst),
    );
    let replay = database
        .build_index_generation("system", "build-index-two", &build)
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.commit_seq, 2);
    assert_eq!(
        (
            provider.generates.load(Ordering::SeqCst),
            provider.decrypts.load(Ordering::SeqCst),
        ),
        key_activity_after_build
    );
    let ready_two = database
        .index_generation("system", "claim-fulltext", 2)
        .unwrap()
        .unwrap();
    assert_eq!(ready_two.state, LifecycleState::Ready);
    assert_eq!((ready_two.base_seq, ready_two.delta_seq), (1, 2));
    assert!(ready_two.artifact_bytes.is_some());

    let activated_two = database
        .activate_index_generation(
            "system",
            "claim-fulltext",
            "activate-index-two",
            &IndexActivationRequest {
                generation: 2,
                expected_active_generation: None,
            },
        )
        .unwrap();
    assert_eq!(activated_two.commit_seq, 3);
    let active_two = database
        .active_index_generation("system", "claim-fulltext")
        .unwrap()
        .unwrap();
    assert_eq!(
        (active_two.generation, active_two.state),
        (2, LifecycleState::Active)
    );
    let retrieval = RetrievalRequest {
        query: "indexneedleone".into(),
        valid_time: Some(1),
        ..RetrievalRequest::default()
    };
    let indexed = database.retrieve("tenant-index", &retrieval).unwrap();
    assert_eq!(indexed.trace.text_index_generation, 2);
    assert_eq!(indexed.facts[0].claim.id, first.claim_ids[0]);
    drop(indexed);

    let mut suffix_input = input("entity:index-suffix");
    suffix_input.text = "encrypted index lifecycle suffixneedle".into();
    let suffix = database
        .ingest("tenant-index", "index-suffix", suffix_input)
        .unwrap();
    assert_eq!(suffix.commit_seq, 4);
    let suffix_result = database
        .retrieve(
            "tenant-index",
            &RetrievalRequest {
                query: "suffixneedle".into(),
                ..retrieval.clone()
            },
        )
        .unwrap();
    assert_eq!(suffix_result.trace.text_index_generation, 2);
    assert_eq!(suffix_result.facts[0].claim.id, suffix.claim_ids[0]);
    drop(suffix_result);

    let built_three = database
        .build_index_generation("system", "build-index-three", &build)
        .unwrap();
    assert_eq!((built_three.commit_seq, built_three.version), (5, 3));
    database
        .activate_index_generation(
            "system",
            "claim-fulltext",
            "activate-index-three",
            &IndexActivationRequest {
                generation: 3,
                expected_active_generation: Some(2),
            },
        )
        .unwrap();
    assert_eq!(database.commit_seq().unwrap(), 6);
    assert_eq!(
        database
            .active_index_generation("system", "claim-fulltext")
            .unwrap()
            .unwrap()
            .generation,
        3
    );
    assert!(
        database
            .activate_index_generation(
                "system",
                "claim-fulltext",
                "stale-index-switch",
                &IndexActivationRequest {
                    generation: 3,
                    expected_active_generation: Some(2),
                },
            )
            .is_err()
    );
    assert_eq!(database.commit_seq().unwrap(), 6);

    database
        .rollback_index_generation(
            "system",
            "claim-fulltext",
            "rollback-index-two",
            &IndexRollbackRequest {
                target_generation: 2,
                expected_active_generation: 3,
            },
        )
        .unwrap();
    assert_eq!(database.commit_seq().unwrap(), 7);
    assert_eq!(
        database
            .retrieve("tenant-index", &retrieval)
            .unwrap()
            .trace
            .text_index_generation,
        2
    );
    let reclaimed = database
        .reclaim_index_generations(
            "system",
            "claim-fulltext",
            "reclaim-index-three",
            &IndexReclaimRequest {
                retain_retired_generations: 0,
                minimum_retired_commits: 0,
                max_reclaims: 16,
                quarantine_grace_seconds: 3_600,
            },
        )
        .unwrap();
    assert_eq!(reclaimed.transaction.commit_seq, 8);
    assert_eq!(reclaimed.reclaimed_generations, vec![3]);
    assert!(reclaimed.quarantined_bytes > 0);
    assert_eq!(reclaimed.quarantine_purged, 0);
    assert_eq!(
        database
            .index_generation("system", "claim-fulltext", 3)
            .unwrap()
            .unwrap()
            .state,
        LifecycleState::Reclaimed
    );
    let quarantine = target.join("index-artifacts/quarantine");
    let quarantined: Vec<_> = std::fs::read_dir(&quarantine)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    assert_eq!(quarantined.len(), 1);
    let name = quarantined[0].file_name().unwrap().to_str().unwrap();
    let timestamp = name.rfind("-t-").expect("canonical quarantine timestamp");
    let aged = quarantine.join(format!("{}-t-00000000000000000001", &name[..timestamp]));
    std::fs::rename(&quarantined[0], &aged).unwrap();

    let before_maintenance = database.metrics().unwrap();
    let mut observed_partial = false;
    let completed = (0..10_000)
        .find_map(|_| {
            let progress = database
                .run_background_maintenance()
                .unwrap()
                .expect("enabled maintenance cycle must return progress");
            observed_partial |= !progress.complete;
            progress.complete.then_some(progress)
        })
        .expect("bounded encrypted maintenance cycle did not complete");
    assert!(observed_partial);
    assert!(completed.scan_complete);
    assert_eq!(completed.deferred_busy, 0);
    assert_eq!(completed.scanned, 1);
    assert_eq!(completed.purged, 1);
    assert_eq!(completed.purged_bytes, reclaimed.quarantined_bytes);
    assert!(!aged.exists());
    assert_eq!(std::fs::read_dir(&quarantine).unwrap().count(), 0);
    assert_eq!(database.commit_seq().unwrap(), 8);

    let after_maintenance = database.metrics().unwrap();
    assert_eq!(
        after_maintenance.artifact_load.memory.used,
        before_maintenance.artifact_load.memory.used
    );
    assert_eq!(
        after_maintenance.index_quarantine_purged_total
            - before_maintenance.index_quarantine_purged_total,
        1
    );
    assert_eq!(
        after_maintenance.index_quarantine_purged_bytes_total
            - before_maintenance.index_quarantine_purged_bytes_total,
        reclaimed.quarantined_bytes
    );
    assert_eq!(
        after_maintenance.index_artifact_physical_pending_total,
        before_maintenance.index_artifact_physical_pending_total
    );
    let admitted = |metrics: &cogniviumdb::EncryptedDatabaseMetricsSnapshot| {
        metrics
            .device_io
            .classes
            .values()
            .map(|class| class.admitted_total)
            .sum::<u64>()
    };
    let completed_io = |metrics: &cogniviumdb::EncryptedDatabaseMetricsSnapshot| {
        metrics
            .device_io
            .classes
            .values()
            .map(|class| class.completed_total)
            .sum::<u64>()
    };
    let control_snapshot = database.metrics().unwrap();
    let control_admitted = admitted(&control_snapshot) - admitted(&after_maintenance);
    let control_completed = completed_io(&control_snapshot) - completed_io(&after_maintenance);
    assert!(database.run_background_maintenance().unwrap().is_none());
    let cooldown_snapshot = database.metrics().unwrap();
    assert_eq!(
        admitted(&cooldown_snapshot) - admitted(&control_snapshot),
        control_admitted
    );
    assert_eq!(
        completed_io(&cooldown_snapshot) - completed_io(&control_snapshot),
        control_completed
    );
    assert_eq!(
        (
            cooldown_snapshot.wal_head,
            cooldown_snapshot.storage_head,
            cooldown_snapshot.state_head,
            cooldown_snapshot.index_quarantine_purged_total,
            cooldown_snapshot.index_quarantine_purged_bytes_total,
            cooldown_snapshot.artifact_load.memory.used,
        ),
        (
            after_maintenance.wal_head,
            after_maintenance.storage_head,
            after_maintenance.state_head,
            after_maintenance.index_quarantine_purged_total,
            after_maintenance.index_quarantine_purged_bytes_total,
            after_maintenance.artifact_load.memory.used,
        )
    );
    let metrics = database.metrics().unwrap();
    assert!(metrics.ready);
    assert_eq!(
        (metrics.wal_head, metrics.storage_head, metrics.state_head),
        (8, 8, 8)
    );
    assert_eq!(metrics.active_index_generations, 1);
    assert!(metrics.index_provider.external_profile_admissions >= 2);
    assert!(metrics.index_provider.external_build_admissions >= 2);
    assert!(metrics.artifact_capacity.external_admissions >= 2);
    assert_eq!(metrics.index_generations_reclaimed_total, 1);
    assert_eq!(metrics.index_reclaim_lease_skips_total, 0);
    assert_eq!(metrics.index_artifact_quarantines_total, 1);
    assert_eq!(metrics.transaction_memory.used, 0);
    assert_eq!(metrics.query_result_memory.used, 0);
    assert_eq!(metrics.index_source_memory.used, 0);
    assert!(metrics.artifact_encryption_memory.used > 0);
    assert!(metrics.artifact_encryption_memory.used <= metrics.artifact_encryption_memory.limit);
    let metrics_json = serde_json::to_string(&metrics).unwrap();
    assert!(!metrics_json.contains("tenant-index"));
    assert!(!metrics_json.contains("claim-fulltext"));
    assert!(!metrics_json.contains(KEY_ID));
    assert!(!metrics_json.contains(&target.display().to_string()));
    drop(database);

    let reopened = EncryptedDatabase::open(config, runtime).unwrap();
    assert_eq!(reopened.commit_seq().unwrap(), 8);
    assert_eq!(
        reopened
            .active_index_generation("system", "claim-fulltext")
            .unwrap()
            .unwrap()
            .generation,
        2
    );
    let key_activity_before_replay = (
        provider.generates.load(Ordering::SeqCst),
        provider.decrypts.load(Ordering::SeqCst),
    );
    assert!(
        reopened
            .build_index_generation("system", "build-index-two", &build)
            .unwrap()
            .idempotent_replay
    );
    assert_eq!(
        (
            provider.generates.load(Ordering::SeqCst),
            provider.decrypts.load(Ordering::SeqCst),
        ),
        key_activity_before_replay
    );
    let mut continued_input = input("entity:index-continued");
    continued_input.text = "encrypted index lifecycle continuedneedle".into();
    let continued = reopened
        .ingest("tenant-index", "index-continued", continued_input)
        .unwrap();
    assert_eq!(continued.commit_seq, 9);
    let continued_result = reopened
        .retrieve(
            "tenant-index",
            &RetrievalRequest {
                query: "continuedneedle".into(),
                ..retrieval
            },
        )
        .unwrap();
    assert_eq!(continued_result.trace.text_index_generation, 2);
    assert_eq!(continued_result.facts[0].claim.id, continued.claim_ids[0]);
    let reopened_metrics = reopened.metrics().unwrap();
    assert!(reopened_metrics.ready);
    assert_eq!(
        (
            reopened_metrics.wal_head,
            reopened_metrics.storage_head,
            reopened_metrics.state_head,
        ),
        (9, 9, 9)
    );
    assert_eq!(reopened_metrics.active_index_generations, 1);
    assert_eq!(reopened_metrics.index_generations_reclaimed_total, 0);
    drop((continued_result, reopened));
    assert_tree_not_plaintext(&target, b"encrypted index lifecycle");
    assert_tree_not_plaintext(&target, b"continuedneedle");
}

#[test]
fn public_encrypted_index_build_releases_transaction_mutex_and_catches_up_writer() {
    let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let target = parent.path().join("concurrent-index-database");
    let config = DatabaseConfig::new(&target).with_encryption(profile(DATABASE_ID, KEY_ID));
    let provider = Arc::new(ExternalProvider::default());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider.clone())
        .unwrap();
    let database = Arc::new(EncryptedDatabase::open(config, runtime).unwrap());
    let mut base_input = input("entity:concurrent-base");
    base_input.text = "encrypted concurrent base buildmutexbase".into();
    database
        .ingest("tenant-concurrent", "concurrent-base", base_input)
        .unwrap();

    let (gate, entered) = BuildGate::new();
    let gate = Arc::new(gate);
    *provider.build_gate.lock().unwrap() = Some(gate.clone());
    let builder_database = database.clone();
    let builder = std::thread::Builder::new()
        .name("encrypted-public-index-builder".into())
        .spawn(move || {
            builder_database.build_index_generation(
                "system",
                "concurrent-index-build",
                &IndexBuildRequest {
                    index_id: "claim-fulltext".into(),
                    provider: "builtin.bm25.paged".into(),
                    config: paged_fulltext_config(),
                },
            )
        })
        .unwrap();
    if entered
        .recv_timeout(std::time::Duration::from_secs(10))
        .is_err()
    {
        gate.release();
        let _ = builder.join();
        panic!("external index construction did not reach its lock-free artifact phase");
    }

    let (writer_send, writer_receive) = std::sync::mpsc::channel();
    let writer_database = database.clone();
    let writer = std::thread::spawn(move || {
        let mut writer_input = input("entity:concurrent-writer");
        writer_input.text = "encrypted concurrent writer buildmutexwriter".into();
        let result = writer_database.ingest("tenant-concurrent", "concurrent-writer", writer_input);
        let _ = writer_send.send(result);
    });
    let writer_result = writer_receive.recv_timeout(std::time::Duration::from_secs(10));
    gate.release();
    let writer_result = writer_result
        .expect("writer remained blocked behind external index construction")
        .unwrap();
    writer.join().unwrap();
    assert_eq!(writer_result.commit_seq, 2);
    let built = builder.join().unwrap().unwrap();
    assert_eq!((built.commit_seq, built.version), (3, 2));
    let ready = database
        .index_generation("system", "claim-fulltext", 2)
        .unwrap()
        .unwrap();
    assert_eq!((ready.base_seq, ready.delta_seq), (1, 3));
    database
        .activate_index_generation(
            "system",
            "claim-fulltext",
            "concurrent-index-activate",
            &IndexActivationRequest {
                generation: 2,
                expected_active_generation: None,
            },
        )
        .unwrap();
    let result = database
        .retrieve(
            "tenant-concurrent",
            &RetrievalRequest {
                query: "buildmutexwriter".into(),
                valid_time: Some(1),
                ..RetrievalRequest::default()
            },
        )
        .unwrap();
    assert_eq!(result.trace.text_index_generation, 2);
    assert_eq!(result.facts[0].claim.id, writer_result.claim_ids[0]);
    drop((result, database));
    assert_tree_not_plaintext(&target, b"buildmutexwriter");
}

#[test]
fn public_encrypted_index_build_source_budget_fails_before_artifact_publication() {
    let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let target = parent.path().join("budgeted-index-database");
    let mut config = DatabaseConfig::new(&target).with_encryption(profile(DATABASE_ID, KEY_ID));
    config.index_scrub_io_budget_bytes = 1;
    let provider = Arc::new(ExternalProvider::default());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider.clone())
        .unwrap();
    let database = EncryptedDatabase::open(config, runtime).unwrap();
    database
        .ingest(
            "tenant-budgeted-index",
            "budgeted-index-input",
            input("entity:budgeted-index"),
        )
        .unwrap();
    let generates_before = provider.generates.load(Ordering::SeqCst);
    let error = database
        .build_index_generation(
            "system",
            "budgeted-index-build",
            &IndexBuildRequest {
                index_id: "claim-fulltext".into(),
                provider: "builtin.bm25.paged".into(),
                config: paged_fulltext_config(),
            },
        )
        .unwrap_err();
    assert!(matches!(error, cogniviumdb::Error::Backpressure { .. }));
    assert_eq!(database.commit_seq().unwrap(), 1);
    assert_eq!(provider.generates.load(Ordering::SeqCst), generates_before);
    assert!(
        database
            .index_generation("system", "claim-fulltext", 2)
            .unwrap()
            .is_none()
    );
    let generations = target.join("index-artifacts/generations");
    assert_eq!(std::fs::read_dir(generations).unwrap().count(), 0);
}
