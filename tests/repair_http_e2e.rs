use std::{
    collections::BTreeMap,
    fs,
    io::{Read, Write},
    path::Path,
    process::Command,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use axum::Router;
use axum::body::Body;
use axum::extract::Json;
use axum::http::header::{CACHE_CONTROL, CONTENT_LENGTH, CONTENT_TYPE};
use axum::http::{HeaderName, HeaderValue, StatusCode};
use axum::routing::{get, post};
use base64::{Engine as _, engine::general_purpose::STANDARD_NO_PAD};
use cognivium_common::{Deadline, Digest, SharedMemoryBudget, StableError};
use cognivium_hook_ir::{HookTrustSnapshotV2, TrustHead, TrustLineage, TrustedKey, TrustedKeys};
use cognivium_integrity_tree::{AlgorithmKey, LeafRange, MINIMUM_LEAF_BYTES};
use cognivium_replication_api::{LineageId, ReplicationReceiverState, ReplicationSeed, SourceId};
use cognivium_replication_http::{
    HttpGenerationRepairExtentSource, RepairExtentWireRequest, ReplicationHttpConfig,
};
use cognivium_replication_http::{
    PROTOCOL_VERSION as HTTP_PROTOCOL_VERSION, PROTOCOL_VERSION_HEADER as HTTP_PROTOCOL_HEADER,
    REPAIR_BODY_DIGEST_HEADER, REPAIR_EXTENT_CONTENT_TYPE, REPAIR_GENERATION_DIGEST_HEADER,
    REPAIR_MANIFEST_BODY_DIGEST_HEADER, REPAIR_MANIFEST_CONTENT_TYPE,
    REPAIR_RECEIVER_STATE_DIGEST_HEADER, REPAIR_REQUEST_DIGEST_HEADER,
};
use cognivium_replication_local::{
    GENERATION_REPAIR_MAX_RESPONSE_HEADER_BYTES, GenerationBuildFile, GenerationIntegrityPolicy,
    GenerationIntegrityRuntime, GenerationRepairExecutionLimits, GenerationRepairExecutionStep,
    GenerationRepairExtentIdentity, GenerationRepairExtentMember, GenerationRepairExtentRequest,
    GenerationRepairExtentSource, GenerationRepairExtentSourceIdentity,
    GenerationRepairFileIdentity, GenerationRepairPlanLimits, GenerationRepairPlanningLimits,
    GenerationRepairSemanticLimits, GenerationRepairSemanticProfile,
    GenerationRepairSemanticReceipt, GenerationRepairSemanticRequest,
    GenerationRepairSemanticVerifier, GenerationRepairSource, GenerationRepairTransferReceipt,
    GenerationStaging, LocalGenerationStore, LocalPackageStore, LocalReceiverControl,
    RECEIVER_CONTROL_PATH, ReplicaGenerationManifest, integrity_sidecar_path,
};
use cognivium_resource_governor::DeviceIoGovernor;
use cogniviumdb::api::{ApiKeys, router};
use cogniviumdb::engine::{
    Database, DatabaseAccessMode, DatabaseConfig, ManagedReplicaInstallRequest,
    ManagedReplicaRepairConfig, ManagedReplicaRepairReceipt, ManagedReplicaRepairRequest,
    ManagedReplicaSeedRequest, ReplicationExportEncoding, ReplicationExportRequest,
    ReplicationGenerationConfig, ReplicationGenerationFormat, ReplicationSourceEnableRequest,
};
use cogniviumdb::model::{EvidenceInput, ObservationInput, TypedValue};
use ring::signature::{Ed25519KeyPair, KeyPair};

fn persistent_directory() -> tempfile::TempDir {
    tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap()
}

fn observation() -> ObservationInput {
    ObservationInput {
        subject: "entity:repair-source".into(),
        predicate: "related".into(),
        object: TypedValue::Resource("entity:repair-target".into()),
        valid_from: 0,
        valid_to: None,
        confidence: 0.99,
        evidence: EvidenceInput {
            artifact_id: None,
            artifact_uri: "urn:repair:http:e2e".into(),
            content_hash: "sha256:repair-http-e2e".into(),
            locator: "row:1".into(),
            trust: 0.99,
        },
        text: "repair-http-merkle-payload-".repeat(12_000),
        embedding: vec![1.0, 0.0],
        context_hash: None,
        attributes: BTreeMap::new(),
    }
}

fn hook_trust_snapshot(path: &Path, tenant: &str, key_id: &str, seed: u8) -> HookTrustSnapshotV2 {
    let key = Ed25519KeyPair::from_seed_unchecked(&[seed; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: tenant.into(),
        key_id: key_id.into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let snapshot = HookTrustSnapshotV2::new(
        roots.clone(),
        [TrustLineage::new(tenant, key_id, vec![TrustHead::genesis(key_id)], &roots).unwrap()],
    )
    .unwrap();
    fs::write(
        path,
        serde_json::json!({
            "format":"cognivium.hook-trust.v2",
            "roots":[{
                "tenant":tenant,
                "key_id":key_id,
                "public_key_base64":STANDARD_NO_PAD.encode(key.public_key().as_ref())
            }],
            "lineages":[{
                "tenant":tenant,
                "genesis_key_id":key_id,
                "accepted_heads":[{"generation":0,"active_key_id":key_id}]
            }]
        })
        .to_string(),
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
    }
    snapshot
}

#[derive(Debug, Clone)]
struct FailFirstExtentSource {
    inner: HttpGenerationRepairExtentSource,
    attempts: Arc<AtomicU64>,
}

impl GenerationRepairExtentSource for FailFirstExtentSource {
    fn open_extent(
        &self,
        request: &GenerationRepairExtentRequest,
    ) -> cognivium_common::Result<cognivium_replication_local::GenerationRepairExtentResponse> {
        if self.attempts.fetch_add(1, Ordering::SeqCst) == 0 {
            return Err(StableError {
                code: "TEST_REPAIR_EXTENT_INTERRUPTED".into(),
                message: "injected repair extent interruption".into(),
                retryable: true,
            });
        }
        self.inner.open_extent(request)
    }
}

impl GenerationRepairSource for FailFirstExtentSource {
    fn current_manifest(
        &self,
        deadline: Deadline,
    ) -> cognivium_common::Result<cognivium_replication_local::GenerationRepairManifestResponse>
    {
        GenerationRepairSource::current_manifest(&self.inner, deadline)
    }

    fn source_configuration_digest(&self) -> Option<cognivium_common::Digest> {
        self.inner.source_configuration_digest()
    }
}

#[derive(Debug)]
struct ManifestSemanticVerifier {
    profile: GenerationRepairSemanticProfile,
}

impl ManifestSemanticVerifier {
    fn new() -> Self {
        Self {
            profile: GenerationRepairSemanticProfile::new(
                "repair-http-merkle-test-v1",
                GenerationRepairSemanticLimits {
                    maximum_resident_bytes: 1024 * 1024,
                    maximum_logical_read_bytes: 1024 * 1024,
                    maximum_backend_read_bytes: 1024 * 1024,
                    maximum_metadata_operations: 128,
                    maximum_elapsed_micros: 30_000_000,
                },
            )
            .unwrap(),
        }
    }
}

impl GenerationRepairSemanticVerifier for ManifestSemanticVerifier {
    fn profile(&self) -> cognivium_common::Result<GenerationRepairSemanticProfile> {
        Ok(self.profile.clone())
    }

    fn verify(
        &self,
        request: &GenerationRepairSemanticRequest<'_>,
    ) -> cognivium_common::Result<GenerationRepairSemanticReceipt> {
        let control = fs::read(request.candidate_root.join(RECEIVER_CONTROL_PATH))
            .map_err(|error| StableError::new("TEST_REPAIR_SEMANTIC_IO", error.to_string()))?;
        let held = request.memory.reserve(control.len())?;
        drop(held);
        GenerationRepairSemanticReceipt::new(
            request,
            "repair-http-merkle-test-v1",
            Digest::blake3(&control),
            control.len() as u64,
            control.len() as u64,
            control.len() as u64,
            1,
            0,
            false,
            1,
        )
    }
}

const PLANNING_PAYLOAD_PATH: &str = "database/PLANNING.bin";

fn planning_seed() -> ReplicationSeed {
    ReplicationSeed {
        lineage_id: LineageId::parse("repair-planning-lineage").unwrap(),
        source_id: SourceId::parse("repair-planning-source").unwrap(),
        term: 1,
        base_commit_seq: 7,
        backup_manifest_digest: Digest::blake3(b"repair-planning-backup"),
    }
}

fn next_planning_state(current: &ReplicationReceiverState) -> ReplicationReceiverState {
    let mut next = current.clone();
    next.installed_head += 1;
    next.revision += 1;
    next.last_package_digest = Digest::blake3(b"repair-planning-next-package");
    next.validate().unwrap();
    next
}

#[allow(clippy::too_many_arguments)]
fn stage_planning_generation(
    store: &LocalGenerationStore,
    governor: &DeviceIoGovernor,
    config: cognivium_replication_local::LocalReplicationConfig,
    parent: Option<Digest>,
    receiver: ReplicationReceiverState,
    payload: &[u8],
) -> (GenerationStaging, ReplicaGenerationManifest, Vec<u8>) {
    let mut staging = store.begin_staging().unwrap();
    fs::create_dir(staging.database_path()).unwrap();
    let control = LocalReceiverControl::initialize(
        staging.path(),
        governor.clone(),
        config,
        SharedMemoryBudget::new(1024 * 1024),
        receiver.clone(),
    )
    .unwrap();
    let receiver_file = control.backup_file().unwrap();
    drop(control);
    fs::write(staging.path().join(PLANNING_PAYLOAD_PATH), payload).unwrap();
    let files = vec![
        GenerationBuildFile::new(
            RECEIVER_CONTROL_PATH,
            receiver_file.integrity.bytes,
            Some(receiver_file.integrity.digest),
        )
        .unwrap(),
        GenerationBuildFile::new(PLANNING_PAYLOAD_PATH, payload.len() as u64, None).unwrap(),
    ];
    let policy = GenerationIntegrityPolicy::merkle_v1(
        AlgorithmKey::blake3_binary_v1(),
        MINIMUM_LEAF_BYTES,
        Vec::new(),
        1,
        64 * 1024 * 1024,
    )
    .unwrap();
    let (manifest, _) = store
        .prepare_v2_manifest(&mut staging, parent, receiver, files, policy)
        .unwrap();
    let ordinal = manifest
        .files
        .iter()
        .position(|file| file.relative_path == PLANNING_PAYLOAD_PATH)
        .unwrap();
    let sidecar = fs::read(staging.path().join(integrity_sidecar_path(ordinal as u64))).unwrap();
    (staging, manifest, sidecar)
}

fn snapshot(root: &Path) -> BTreeMap<String, Option<Vec<u8>>> {
    fn visit(root: &Path, path: &Path, found: &mut BTreeMap<String, Option<Vec<u8>>>) {
        for entry in fs::read_dir(path).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            let relative = path
                .strip_prefix(root)
                .unwrap()
                .to_str()
                .unwrap()
                .to_owned();
            let kind = entry.file_type().unwrap();
            assert!(!kind.is_symlink());
            if kind.is_dir() {
                found.insert(relative, None);
                visit(root, &path, found);
            } else {
                assert!(kind.is_file());
                found.insert(relative, Some(fs::read(path).unwrap()));
            }
        }
    }
    let mut found = BTreeMap::new();
    visit(root, root, &mut found);
    found
}

fn identity(manifest: &ReplicaGenerationManifest) -> GenerationRepairExtentSourceIdentity {
    GenerationRepairExtentSourceIdentity::new(
        Digest::blake3(b"repair-http-e2e-execution"),
        manifest.generation_digest.clone(),
        manifest.receiver_state_digest.clone(),
    )
    .unwrap()
}

fn whole_request(
    manifest: &ReplicaGenerationManifest,
    ordinal: usize,
    member: GenerationRepairExtentMember,
) -> GenerationRepairExtentRequest {
    let file = &manifest.files[ordinal];
    GenerationRepairExtentRequest::new(
        GenerationRepairExtentIdentity::whole(
            identity(manifest),
            ordinal as u64,
            file.relative_path.clone(),
            GenerationRepairFileIdentity::from_file(file),
            member,
        )
        .unwrap(),
        Deadline::after(Duration::from_secs(30)),
        GENERATION_REPAIR_MAX_RESPONSE_HEADER_BYTES,
    )
    .unwrap()
}

async fn body(
    client: HttpGenerationRepairExtentSource,
    request: GenerationRepairExtentRequest,
) -> Vec<u8> {
    body_with_transfer(client, request).await.0
}

async fn body_with_transfer(
    client: HttpGenerationRepairExtentSource,
    request: GenerationRepairExtentRequest,
) -> (Vec<u8>, GenerationRepairTransferReceipt) {
    tokio::task::spawn_blocking(move || {
        let response = client.open_extent(&request).unwrap();
        let transfer = response.transfer_receipt();
        let mut reader = response.into_validated(&request).unwrap().into_reader();
        let mut bytes = Vec::new();
        reader.read_to_end(&mut bytes).unwrap();
        (bytes, transfer)
    })
    .await
    .unwrap()
}

async fn protocol_fixture(
    body: Vec<u8>,
    declared_bytes: u64,
    request_digest: Digest,
    body_digest: Digest,
) -> axum::response::Response {
    let mut response = axum::response::Response::new(Body::from(body));
    *response.status_mut() = StatusCode::OK;
    let headers = response.headers_mut();
    headers.insert(
        CONTENT_TYPE,
        HeaderValue::from_static(REPAIR_EXTENT_CONTENT_TYPE),
    );
    headers.insert(CONTENT_LENGTH, HeaderValue::from(declared_bytes));
    headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers.insert(
        HeaderName::from_static(HTTP_PROTOCOL_HEADER),
        HeaderValue::from_static(HTTP_PROTOCOL_VERSION),
    );
    headers.insert(
        HeaderName::from_static(REPAIR_REQUEST_DIGEST_HEADER),
        HeaderValue::from_str(&format!(
            "{}:{}",
            request_digest.algorithm, request_digest.value
        ))
        .unwrap(),
    );
    headers.insert(
        HeaderName::from_static(REPAIR_BODY_DIGEST_HEADER),
        HeaderValue::from_str(&format!("{}:{}", body_digest.algorithm, body_digest.value)).unwrap(),
    );
    response
}

fn manifest_protocol_response(
    body: Vec<u8>,
    body_digest: &Digest,
    generation_digest: &Digest,
    receiver_digest: &Digest,
) -> axum::response::Response {
    let body_len = body.len();
    let mut response = axum::response::Response::new(Body::from(body));
    *response.status_mut() = StatusCode::OK;
    let headers = response.headers_mut();
    headers.insert(
        CONTENT_TYPE,
        HeaderValue::from_static(REPAIR_MANIFEST_CONTENT_TYPE),
    );
    headers.insert(CONTENT_LENGTH, HeaderValue::from(body_len));
    headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers.insert(
        HeaderName::from_static(HTTP_PROTOCOL_HEADER),
        HeaderValue::from_static(HTTP_PROTOCOL_VERSION),
    );
    for (name, digest) in [
        (REPAIR_MANIFEST_BODY_DIGEST_HEADER, body_digest),
        (REPAIR_GENERATION_DIGEST_HEADER, generation_digest),
        (REPAIR_RECEIVER_STATE_DIGEST_HEADER, receiver_digest),
    ] {
        headers.insert(
            HeaderName::from_static(name),
            HeaderValue::from_str(&format!("{}:{}", digest.algorithm, digest.value)).unwrap(),
        );
    }
    response
}

async fn start_protocol_server(app: Router) -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (address, server)
}

fn start_raw_short_server(
    declared_bytes: u64,
    request_digest: Digest,
    body_digest: Digest,
    body: Vec<u8>,
) -> (std::net::SocketAddr, std::thread::JoinHandle<()>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let handle = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut request = Vec::new();
        let mut buffer = [0_u8; 16 * 1024];
        loop {
            let read = stream.read(&mut buffer).unwrap();
            if read == 0 {
                break;
            }
            request.extend_from_slice(&buffer[..read]);
            if request.windows(4).any(|window| window == b"\r\n\r\n") {
                break;
            }
        }
        let headers = format!(
            concat!(
                "HTTP/1.1 200 OK\r\n",
                "content-type: {}\r\n",
                "content-length: {}\r\n",
                "cache-control: no-store\r\n",
                "{}: {}\r\n",
                "{}: {}:{}\r\n",
                "{}: {}:{}\r\n",
                "connection: close\r\n\r\n"
            ),
            REPAIR_EXTENT_CONTENT_TYPE,
            declared_bytes,
            HTTP_PROTOCOL_HEADER,
            HTTP_PROTOCOL_VERSION,
            REPAIR_REQUEST_DIGEST_HEADER,
            request_digest.algorithm,
            request_digest.value,
            REPAIR_BODY_DIGEST_HEADER,
            body_digest.algorithm,
            body_digest.value,
        );
        stream.write_all(headers.as_bytes()).unwrap();
        stream.write_all(&body).unwrap();
        stream.flush().unwrap();
    });
    (address, handle)
}

fn start_raw_short_manifest_server(
    declared_bytes: usize,
    body_digest: Digest,
    generation_digest: Digest,
    receiver_digest: Digest,
    body: Vec<u8>,
) -> (std::net::SocketAddr, std::thread::JoinHandle<()>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let handle = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut request = Vec::new();
        let mut buffer = [0_u8; 4096];
        loop {
            let read = stream.read(&mut buffer).unwrap();
            if read == 0 {
                break;
            }
            request.extend_from_slice(&buffer[..read]);
            if request.windows(4).any(|window| window == b"\r\n\r\n") {
                break;
            }
        }
        let headers = format!(
            concat!(
                "HTTP/1.1 200 OK\r\n",
                "content-type: {}\r\n",
                "content-length: {}\r\n",
                "cache-control: no-store\r\n",
                "{}: {}\r\n",
                "{}: {}:{}\r\n",
                "{}: {}:{}\r\n",
                "{}: {}:{}\r\n",
                "connection: close\r\n\r\n"
            ),
            REPAIR_MANIFEST_CONTENT_TYPE,
            declared_bytes,
            HTTP_PROTOCOL_HEADER,
            HTTP_PROTOCOL_VERSION,
            REPAIR_MANIFEST_BODY_DIGEST_HEADER,
            body_digest.algorithm,
            body_digest.value,
            REPAIR_GENERATION_DIGEST_HEADER,
            generation_digest.algorithm,
            generation_digest.value,
            REPAIR_RECEIVER_STATE_DIGEST_HEADER,
            receiver_digest.algorithm,
            receiver_digest.value,
        );
        stream.write_all(headers.as_bytes()).unwrap();
        stream.write_all(&body).unwrap();
        stream.flush().unwrap();
    });
    (address, handle)
}

fn protocol_request(bytes: &[u8]) -> GenerationRepairExtentRequest {
    let source = GenerationRepairExtentSourceIdentity::new(
        Digest::blake3(b"protocol-execution"),
        Digest::blake3(b"protocol-generation"),
        Digest::blake3(b"protocol-receiver"),
    )
    .unwrap();
    GenerationRepairExtentRequest::new(
        GenerationRepairExtentIdentity::whole(
            source,
            0,
            "database/PAYLOAD",
            GenerationRepairFileIdentity {
                bytes: bytes.len() as u64,
                file_digest: Digest::blake3(bytes),
                merkle: None,
            },
            GenerationRepairExtentMember::Payload,
        )
        .unwrap(),
        Deadline::after(Duration::from_secs(10)),
        GENERATION_REPAIR_MAX_RESPONSE_HEADER_BYTES,
    )
    .unwrap()
}

async fn protocol_client(
    address: std::net::SocketAddr,
    header_limit: u64,
) -> HttpGenerationRepairExtentSource {
    let config = ReplicationHttpConfig::builder(format!("http://{address}"), "replica-secret")
        .allow_insecure_loopback(true)
        .request_timeout(Duration::from_secs(5))
        .maximum_repair_response_header_bytes(header_limit)
        .build()
        .unwrap();
    tokio::task::spawn_blocking(move || HttpGenerationRepairExtentSource::new(config))
        .await
        .unwrap()
        .unwrap()
}

async fn manifest_client(
    address: std::net::SocketAddr,
    maximum_manifest_bytes: usize,
    timeout: Duration,
) -> HttpGenerationRepairExtentSource {
    let config = ReplicationHttpConfig::builder(format!("http://{address}"), "replica-secret")
        .allow_insecure_loopback(true)
        .request_timeout(timeout)
        .max_manifest_bytes(maximum_manifest_bytes)
        .build()
        .unwrap();
    tokio::task::spawn_blocking(move || HttpGenerationRepairExtentSource::new(config))
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn managed_replica_socket_serves_exact_flat_merkle_and_sidecar_extents() {
    let source_root = persistent_directory();
    let backup_parent = persistent_directory();
    let backup = backup_parent.path().join("repair-http-backup");
    let source = Database::open(DatabaseConfig::new(source_root.path())).unwrap();
    source.ingest("tenant-a", "seed", observation()).unwrap();
    source.backup(&backup).unwrap();
    drop(source);

    let replica_parent = persistent_directory();
    let replica_root = replica_parent.path().join("repair-http-replica");
    let mut config = DatabaseConfig::new(&replica_root);
    config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    config.replication_generation = ReplicationGenerationConfig {
        format: ReplicationGenerationFormat::V2(
            GenerationIntegrityPolicy::merkle_v1(
                AlgorithmKey::blake3_binary_v1(),
                MINIMUM_LEAF_BYTES,
                Vec::new(),
                1,
                64 * 1024 * 1024,
            )
            .unwrap(),
        ),
        ..ReplicationGenerationConfig::default()
    };
    let seeded = Database::initialize_managed_replica(
        config.clone(),
        ManagedReplicaSeedRequest {
            backup_directory: backup,
            lineage_id: LineageId::parse("repair-http-lineage").unwrap(),
            source_id: SourceId::parse("repair-http-source").unwrap(),
            term: 1,
        },
    )
    .unwrap();
    let generation = replica_root
        .join("generations")
        .join(&seeded.generation_name);
    let manifest: ReplicaGenerationManifest =
        serde_json::from_slice(&fs::read(generation.join("GENERATION.json")).unwrap()).unwrap();
    manifest.validate().unwrap();
    let flat_ordinal = manifest
        .files
        .iter()
        .position(|file| file.relative_path == "database/FORMAT")
        .unwrap();
    let merkle_ordinal = manifest
        .files
        .iter()
        .position(|file| {
            file.merkle
                .as_ref()
                .is_some_and(|tree| tree.descriptor.leaf_count >= 2)
        })
        .expect("large seed must create a multi-leaf Merkle member");

    let replica = Database::open_managed_replica(config).unwrap();
    let app = router(
        Arc::new(replica),
        ApiKeys::parse("replica-secret=tenant-a|roles=replica,reader-secret=tenant-a|roles=reader")
            .unwrap(),
        1024 * 1024,
    );
    let before = snapshot(&replica_root);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let http = ReplicationHttpConfig::builder(format!("http://{address}"), "replica-secret")
        .allow_insecure_loopback(true)
        .request_timeout(Duration::from_secs(30))
        .build()
        .unwrap();
    let client = tokio::task::spawn_blocking(move || HttpGenerationRepairExtentSource::new(http))
        .await
        .unwrap()
        .unwrap();
    let discovered = tokio::task::spawn_blocking({
        let client = client.clone();
        move || {
            GenerationRepairSource::current_manifest(
                &client,
                Deadline::after(Duration::from_secs(30)),
            )
        }
    })
    .await
    .unwrap()
    .unwrap();
    let transfer = discovered.transfer_receipt();
    assert_eq!(
        transfer.layer,
        cognivium_replication_local::GenerationRepairTransferLayer::HttpApplication
    );
    assert!(transfer.request_header_bytes > 0);
    assert_eq!(transfer.request_body_bytes, 0);
    assert!(transfer.response_header_bytes > 0);
    assert_eq!(
        transfer.response_body_bytes,
        u64::try_from(serde_json::to_vec(&manifest).unwrap().len()).unwrap()
    );
    assert!(client.source_configuration_digest().is_some());
    assert_eq!(discovered.into_manifest(), manifest);

    let flat = whole_request(
        &manifest,
        flat_ordinal,
        GenerationRepairExtentMember::Payload,
    );
    let (flat_body, flat_transfer) = body_with_transfer(client.clone(), flat).await;
    assert_eq!(
        flat_body,
        fs::read(generation.join("database/FORMAT")).unwrap()
    );
    assert!(flat_transfer.request_header_bytes > 0);
    assert!(flat_transfer.request_body_bytes > 0);
    assert!(flat_transfer.response_header_bytes > 0);
    let sidecar = whole_request(
        &manifest,
        merkle_ordinal,
        GenerationRepairExtentMember::Sidecar,
    );
    assert_eq!(
        body(client.clone(), sidecar).await,
        fs::read(generation.join(integrity_sidecar_path(merkle_ordinal as u64))).unwrap()
    );
    let file = &manifest.files[merkle_ordinal];
    let range = GenerationRepairExtentRequest::new(
        GenerationRepairExtentIdentity::merkle_range(
            identity(&manifest),
            merkle_ordinal as u64,
            file.relative_path.clone(),
            GenerationRepairFileIdentity::from_file(file),
            LeafRange { first: 0, end: 1 },
        )
        .unwrap(),
        Deadline::after(Duration::from_secs(30)),
        GENERATION_REPAIR_MAX_RESPONSE_HEADER_BYTES,
    )
    .unwrap();
    assert_eq!(
        body(client.clone(), range.clone()).await,
        fs::read(generation.join(&file.relative_path)).unwrap()[..MINIMUM_LEAF_BYTES as usize]
    );

    let undersized_headers = protocol_client(address, 1).await;
    let error = tokio::task::spawn_blocking({
        let request = range.clone();
        move || undersized_headers.open_extent(&request).unwrap_err()
    })
    .await
    .unwrap();
    assert_eq!(error.code, "REPLICA_REPAIR_HTTP_STATUS");
    assert!(!error.retryable);

    let wrong_generation = {
        let mut request = range.clone();
        request.identity.source.generation_digest = Digest::blake3(b"wrong-generation");
        request.identity.request_digest = request.identity.canonical_digest();
        request
    };
    let error = tokio::task::spawn_blocking({
        let client = client.clone();
        move || client.open_extent(&wrong_generation).unwrap_err()
    })
    .await
    .unwrap();
    assert_eq!(error.code, "REPLICA_REPAIR_HTTP_STATUS");

    let denied_config =
        ReplicationHttpConfig::builder(format!("http://{address}"), "reader-secret")
            .allow_insecure_loopback(true)
            .build()
            .unwrap();
    let denied =
        tokio::task::spawn_blocking(move || HttpGenerationRepairExtentSource::new(denied_config))
            .await
            .unwrap()
            .unwrap();
    let error = tokio::task::spawn_blocking(move || denied.open_extent(&range).unwrap_err())
        .await
        .unwrap();
    assert_eq!(error.code, "REPLICA_REPAIR_HTTP_STATUS");
    assert!(!error.retryable);
    assert_eq!(before, snapshot(&replica_root));
    tokio::task::spawn_blocking(move || drop(client))
        .await
        .unwrap();
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn repair_request_header_limit_rejects_manifest_and_extent_before_connect() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let config = ReplicationHttpConfig::builder(format!("http://{address}"), "replica-secret")
        .allow_insecure_loopback(true)
        .maximum_repair_request_header_bytes(1)
        .build()
        .unwrap();
    let client = tokio::task::spawn_blocking(move || HttpGenerationRepairExtentSource::new(config))
        .await
        .unwrap()
        .unwrap();

    let error = tokio::task::spawn_blocking({
        let client = client.clone();
        move || {
            GenerationRepairSource::current_manifest(
                &client,
                Deadline::after(Duration::from_secs(5)),
            )
            .unwrap_err()
        }
    })
    .await
    .unwrap();
    assert_eq!(error.code, "REPLICA_REPAIR_HTTP_PROTOCOL");

    let request = protocol_request(b"bounded-request-header");
    let error = tokio::task::spawn_blocking({
        let client = client.clone();
        move || client.open_extent(&request).unwrap_err()
    })
    .await
    .unwrap();
    assert_eq!(error.code, "REPLICA_REPAIR_HTTP_PROTOCOL");

    assert!(
        tokio::time::timeout(Duration::from_millis(100), listener.accept())
            .await
            .is_err(),
        "request-header admission must fail before opening a connection"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn repair_http_client_fails_closed_on_digest_short_body_headers_and_timeout() {
    let expected = b"strict-repair-body".to_vec();
    let request = protocol_request(&expected);

    let wrong_body = b"strict-repair-bodz".to_vec();
    let wrong_request_digest = request.identity.request_digest.clone();
    let wrong_declared_digest = request.identity.file.file_digest.clone();
    let wrong_length = request.identity.bytes;
    let wrong_app = Router::new().route(
        "/v1/replication/repair/extents/current",
        post(move || {
            let body = wrong_body.clone();
            let request_digest = wrong_request_digest.clone();
            let body_digest = wrong_declared_digest.clone();
            async move { protocol_fixture(body, wrong_length, request_digest, body_digest).await }
        }),
    );
    let (address, server) = start_protocol_server(wrong_app).await;
    let client = protocol_client(address, GENERATION_REPAIR_MAX_RESPONSE_HEADER_BYTES).await;
    let digest_error = tokio::task::spawn_blocking({
        let client = client.clone();
        let request = request.clone();
        move || {
            let response = client.open_extent(&request).unwrap();
            let mut reader = response.into_validated(&request).unwrap().into_reader();
            let error = reader.read_to_end(&mut Vec::new()).unwrap_err();
            assert!(reader.read(&mut [0_u8; 1]).is_err());
            error
        }
    })
    .await
    .unwrap();
    assert!(digest_error.to_string().contains("digest"));
    tokio::task::spawn_blocking(move || drop(client))
        .await
        .unwrap();
    server.abort();

    let short_body = expected[..expected.len() - 1].to_vec();
    let short_request_digest = request.identity.request_digest.clone();
    let short_body_digest = request.identity.file.file_digest.clone();
    let short_length = request.identity.bytes;
    let (address, server) = start_raw_short_server(
        short_length,
        short_request_digest,
        short_body_digest,
        short_body,
    );
    let client = protocol_client(address, GENERATION_REPAIR_MAX_RESPONSE_HEADER_BYTES).await;
    let short_rejected = tokio::task::spawn_blocking({
        let client = client.clone();
        let request = request.clone();
        move || match client.open_extent(&request) {
            Ok(response) => {
                let mut reader = response.into_validated(&request).unwrap().into_reader();
                reader.read_to_end(&mut Vec::new()).is_err()
            }
            Err(error) => matches!(
                error.code.as_str(),
                "REPLICA_REPAIR_HTTP_TRANSPORT" | "REPLICA_REPAIR_HTTP_PROTOCOL"
            ),
        }
    })
    .await
    .unwrap();
    assert!(short_rejected);
    tokio::task::spawn_blocking(move || drop(client))
        .await
        .unwrap();
    server.join().unwrap();

    let duplicate_body = expected.clone();
    let duplicate_request_digest = request.identity.request_digest.clone();
    let duplicate_body_digest = request.identity.file.file_digest.clone();
    let duplicate_length = request.identity.bytes;
    let duplicate_app = Router::new().route(
        "/v1/replication/repair/extents/current",
        post(move || {
            let body = duplicate_body.clone();
            let request_digest = duplicate_request_digest.clone();
            let body_digest = duplicate_body_digest.clone();
            async move {
                let mut response =
                    protocol_fixture(body, duplicate_length, request_digest, body_digest).await;
                response.headers_mut().append(
                    HeaderName::from_static(REPAIR_REQUEST_DIGEST_HEADER),
                    HeaderValue::from_static(
                        "blake3:0000000000000000000000000000000000000000000000000000000000000000",
                    ),
                );
                response
            }
        }),
    );
    let (address, server) = start_protocol_server(duplicate_app).await;
    let client = protocol_client(address, GENERATION_REPAIR_MAX_RESPONSE_HEADER_BYTES).await;
    let error = tokio::task::spawn_blocking({
        let client = client.clone();
        let request = request.clone();
        move || client.open_extent(&request).unwrap_err()
    })
    .await
    .unwrap();
    assert_eq!(error.code, "REPLICA_REPAIR_HTTP_PROTOCOL");
    tokio::task::spawn_blocking(move || drop(client))
        .await
        .unwrap();
    server.abort();

    let large_header_body = expected.clone();
    let large_header_request_digest = request.identity.request_digest.clone();
    let large_header_body_digest = request.identity.file.file_digest.clone();
    let large_header_length = request.identity.bytes;
    let large_header_app = Router::new().route(
        "/v1/replication/repair/extents/current",
        post(move || {
            let body = large_header_body.clone();
            let request_digest = large_header_request_digest.clone();
            let body_digest = large_header_body_digest.clone();
            async move {
                let mut response =
                    protocol_fixture(body, large_header_length, request_digest, body_digest).await;
                response.headers_mut().insert(
                    HeaderName::from_static("x-padding"),
                    HeaderValue::from_str(&"x".repeat(512)).unwrap(),
                );
                response
            }
        }),
    );
    let (address, server) = start_protocol_server(large_header_app).await;
    let client = protocol_client(address, 256).await;
    let error = tokio::task::spawn_blocking({
        let client = client.clone();
        let request = request.clone();
        move || client.open_extent(&request).unwrap_err()
    })
    .await
    .unwrap();
    assert_eq!(error.code, "REPLICA_REPAIR_HTTP_PROTOCOL");
    tokio::task::spawn_blocking(move || drop(client))
        .await
        .unwrap();
    server.abort();

    let timeout_app = Router::new().route(
        "/v1/replication/repair/extents/current",
        post(|| async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            StatusCode::NO_CONTENT
        }),
    );
    let (address, server) = start_protocol_server(timeout_app).await;
    let client = protocol_client(address, GENERATION_REPAIR_MAX_RESPONSE_HEADER_BYTES).await;
    let mut timeout_request = request;
    timeout_request.deadline = Deadline::after(Duration::from_millis(25));
    let error = tokio::task::spawn_blocking({
        let client = client.clone();
        move || client.open_extent(&timeout_request).unwrap_err()
    })
    .await
    .unwrap();
    assert_eq!(error.code, "REPLICA_REPAIR_HTTP_TRANSPORT");
    assert!(error.retryable);
    tokio::task::spawn_blocking(move || drop(client))
        .await
        .unwrap();
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn repair_manifest_client_rejects_malformed_bounded_responses() {
    let source_root = persistent_directory();
    let backup_parent = persistent_directory();
    let backup = backup_parent.path().join("repair-manifest-protocol-backup");
    let source = Database::open(DatabaseConfig::new(source_root.path())).unwrap();
    source.ingest("tenant-a", "seed", observation()).unwrap();
    source.backup(&backup).unwrap();
    drop(source);
    let replica_parent = persistent_directory();
    let replica_root = replica_parent
        .path()
        .join("repair-manifest-protocol-replica");
    let mut config = DatabaseConfig::new(&replica_root);
    config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    let seeded = Database::initialize_managed_replica(
        config,
        ManagedReplicaSeedRequest {
            backup_directory: backup,
            lineage_id: LineageId::parse("repair-manifest-protocol-lineage").unwrap(),
            source_id: SourceId::parse("repair-manifest-protocol-source").unwrap(),
            term: 1,
        },
    )
    .unwrap();
    let manifest: ReplicaGenerationManifest = serde_json::from_slice(
        &fs::read(
            replica_root
                .join("generations")
                .join(seeded.generation_name)
                .join("GENERATION.json"),
        )
        .unwrap(),
    )
    .unwrap();
    let canonical = serde_json::to_vec(&manifest).unwrap();
    let body_digest = Digest::blake3(&canonical);
    let generation_digest = manifest.generation_digest.clone();
    let receiver_digest = manifest.receiver_state_digest.clone();
    let path = "/v1/replication/repair/generations/current";

    let wrong_body = canonical.clone();
    let wrong_generation = generation_digest.clone();
    let wrong_receiver = receiver_digest.clone();
    let wrong_app = Router::new().route(
        path,
        get(move || {
            let body = wrong_body.clone();
            let generation = wrong_generation.clone();
            let receiver = wrong_receiver.clone();
            async move {
                manifest_protocol_response(
                    body,
                    &Digest::blake3(b"wrong-manifest-body"),
                    &generation,
                    &receiver,
                )
            }
        }),
    );
    let (address, server) = start_protocol_server(wrong_app).await;
    let client = manifest_client(address, 8 * 1024 * 1024, Duration::from_secs(5)).await;
    let error = tokio::task::spawn_blocking(move || {
        client
            .current_manifest(Deadline::after(Duration::from_secs(5)))
            .unwrap_err()
    })
    .await
    .unwrap();
    assert_eq!(error.code, "REPLICA_REPAIR_HTTP_PROTOCOL");
    server.abort();

    let duplicate_body = canonical.clone();
    let duplicate_body_digest = body_digest.clone();
    let duplicate_generation = generation_digest.clone();
    let duplicate_receiver = receiver_digest.clone();
    let duplicate_app = Router::new().route(
        path,
        get(move || {
            let body = duplicate_body.clone();
            let body_digest = duplicate_body_digest.clone();
            let generation = duplicate_generation.clone();
            let receiver = duplicate_receiver.clone();
            async move {
                let mut response =
                    manifest_protocol_response(body, &body_digest, &generation, &receiver);
                response.headers_mut().append(
                    HeaderName::from_static(REPAIR_GENERATION_DIGEST_HEADER),
                    HeaderValue::from_static(
                        "blake3:0000000000000000000000000000000000000000000000000000000000000000",
                    ),
                );
                response
            }
        }),
    );
    let (address, server) = start_protocol_server(duplicate_app).await;
    let client = manifest_client(address, 8 * 1024 * 1024, Duration::from_secs(5)).await;
    let error = tokio::task::spawn_blocking(move || {
        client
            .current_manifest(Deadline::after(Duration::from_secs(5)))
            .unwrap_err()
    })
    .await
    .unwrap();
    assert_eq!(error.code, "REPLICA_REPAIR_HTTP_PROTOCOL");
    server.abort();

    let noncanonical = serde_json::to_vec_pretty(&manifest).unwrap();
    let noncanonical_digest = Digest::blake3(&noncanonical);
    let noncanonical_generation = generation_digest.clone();
    let noncanonical_receiver = receiver_digest.clone();
    let noncanonical_app = Router::new().route(
        path,
        get(move || {
            let body = noncanonical.clone();
            let body_digest = noncanonical_digest.clone();
            let generation = noncanonical_generation.clone();
            let receiver = noncanonical_receiver.clone();
            async move { manifest_protocol_response(body, &body_digest, &generation, &receiver) }
        }),
    );
    let (address, server) = start_protocol_server(noncanonical_app).await;
    let client = manifest_client(address, 8 * 1024 * 1024, Duration::from_secs(5)).await;
    let error = tokio::task::spawn_blocking(move || {
        client
            .current_manifest(Deadline::after(Duration::from_secs(5)))
            .unwrap_err()
    })
    .await
    .unwrap();
    assert_eq!(error.code, "REPLICA_REPAIR_HTTP_PROTOCOL");
    server.abort();

    let bounded_body = canonical.clone();
    let bounded_body_digest = body_digest.clone();
    let bounded_generation = generation_digest.clone();
    let bounded_receiver = receiver_digest.clone();
    let bounded_app = Router::new().route(
        path,
        get(move || {
            let body = bounded_body.clone();
            let body_digest = bounded_body_digest.clone();
            let generation = bounded_generation.clone();
            let receiver = bounded_receiver.clone();
            async move { manifest_protocol_response(body, &body_digest, &generation, &receiver) }
        }),
    );
    let (address, server) = start_protocol_server(bounded_app).await;
    let client = manifest_client(address, canonical.len() - 1, Duration::from_secs(5)).await;
    let error = tokio::task::spawn_blocking(move || {
        client
            .current_manifest(Deadline::after(Duration::from_secs(5)))
            .unwrap_err()
    })
    .await
    .unwrap();
    assert_eq!(error.code, "REPLICA_REPAIR_HTTP_PROTOCOL");
    server.abort();

    let (address, server) = start_raw_short_manifest_server(
        canonical.len(),
        body_digest,
        generation_digest,
        receiver_digest,
        canonical[..canonical.len() - 1].to_vec(),
    );
    let client = manifest_client(address, 8 * 1024 * 1024, Duration::from_secs(5)).await;
    let error = tokio::task::spawn_blocking(move || {
        client
            .current_manifest(Deadline::after(Duration::from_secs(5)))
            .unwrap_err()
    })
    .await
    .unwrap();
    assert!(matches!(
        error.code.as_str(),
        "REPLICA_REPAIR_HTTP_PROTOCOL" | "REPLICA_REPAIR_HTTP_TRANSPORT"
    ));
    server.join().unwrap();

    let timeout_app = Router::new().route(
        path,
        get(|| async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            StatusCode::NO_CONTENT
        }),
    );
    let (address, server) = start_protocol_server(timeout_app).await;
    let client = manifest_client(address, 8 * 1024 * 1024, Duration::from_millis(25)).await;
    let error = tokio::task::spawn_blocking(move || {
        client
            .current_manifest(Deadline::after(Duration::from_millis(25)))
            .unwrap_err()
    })
    .await
    .unwrap();
    assert_eq!(error.code, "REPLICA_REPAIR_HTTP_TRANSPORT");
    assert!(error.retryable);
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn writable_database_cannot_expose_repair_extent_namespace() {
    let root = persistent_directory();
    let app = router(
        Arc::new(Database::open(DatabaseConfig::new(root.path())).unwrap()),
        ApiKeys::parse("replica-secret=tenant-a|roles=replica").unwrap(),
        1024 * 1024,
    );
    let (address, server) = start_protocol_server(app).await;
    let client = protocol_client(address, GENERATION_REPAIR_MAX_RESPONSE_HEADER_BYTES).await;
    let request = protocol_request(b"primary-must-not-serve-files");
    let error = tokio::task::spawn_blocking({
        let client = client.clone();
        move || client.open_extent(&request).unwrap_err()
    })
    .await
    .unwrap();
    assert_eq!(error.code, "REPLICA_REPAIR_HTTP_STATUS");
    assert!(!error.retryable);
    let error = tokio::task::spawn_blocking({
        let client = client.clone();
        move || {
            client
                .current_manifest(Deadline::after(Duration::from_secs(10)))
                .unwrap_err()
        }
    })
    .await
    .unwrap();
    assert_eq!(error.code, "REPLICA_REPAIR_HTTP_STATUS");
    assert!(!error.retryable);
    tokio::task::spawn_blocking(move || drop(client))
        .await
        .unwrap();
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_merkle_planner_and_executor_publish_sparse_http_ranges() {
    let target_root = persistent_directory();
    let source_root = persistent_directory();
    let config = cognivium_replication_local::LocalReplicationConfig {
        capacity_emergency_reserve_bytes: 0,
        ..cognivium_replication_local::LocalReplicationConfig::default()
    };
    let target_governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let target_runtime = GenerationIntegrityRuntime::with_builtins(
        SharedMemoryBudget::new(128 * 1024 * 1024),
        Default::default(),
    )
    .unwrap();
    let mut target = LocalGenerationStore::initialize_with_integrity(
        target_root.path(),
        target_governor.clone(),
        config,
        target_runtime,
    )
    .unwrap();
    let mut basis_payload = vec![0_u8; MINIMUM_LEAF_BYTES as usize * 65];
    for (ordinal, byte) in basis_payload.iter_mut().enumerate() {
        *byte = (ordinal as u64)
            .wrapping_mul(0x9e37_79b9_7f4a_7c15)
            .rotate_left((ordinal % 63) as u32) as u8;
    }
    let basis_state = ReplicationReceiverState::from_seed(planning_seed()).unwrap();
    let (basis_staging, basis_manifest, _) = stage_planning_generation(
        &target,
        &target_governor,
        config,
        None,
        basis_state.clone(),
        &basis_payload,
    );
    let basis = target.publish(basis_staging, &basis_manifest).unwrap();

    let source_governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let source_runtime = GenerationIntegrityRuntime::with_builtins(
        SharedMemoryBudget::new(128 * 1024 * 1024),
        Default::default(),
    )
    .unwrap();
    let source_store = LocalGenerationStore::initialize_with_integrity(
        source_root.path(),
        source_governor.clone(),
        config,
        source_runtime,
    )
    .unwrap();
    let mut source_payload = basis_payload;
    for leaf in [3_usize, 61] {
        source_payload[leaf * MINIMUM_LEAF_BYTES as usize + 17] ^= 0x80;
    }
    let (source_staging, source_manifest, source_sidecar) = stage_planning_generation(
        &source_store,
        &source_governor,
        config,
        Some(basis.manifest.generation_digest.clone()),
        next_planning_state(&basis_state),
        &source_payload,
    );
    let source_ordinal = source_manifest
        .files
        .iter()
        .position(|file| file.relative_path == PLANNING_PAYLOAD_PATH)
        .unwrap();
    let sidecar_bytes = source_sidecar.len() as u64;
    let source_members = Arc::new(
        source_manifest
            .files
            .iter()
            .enumerate()
            .map(|(ordinal, file)| {
                let payload = fs::read(source_staging.path().join(&file.relative_path)).unwrap();
                let sidecar = file.merkle.as_ref().map(|_| {
                    fs::read(
                        source_staging
                            .path()
                            .join(integrity_sidecar_path(ordinal as u64)),
                    )
                    .unwrap()
                });
                (payload, sidecar)
            })
            .collect::<Vec<_>>(),
    );
    assert_eq!(
        source_members[source_ordinal].1.as_deref(),
        Some(source_sidecar.as_slice())
    );
    let expected_manifest = Arc::new(source_manifest.clone());
    let app = Router::new().route(
        "/v1/replication/repair/extents/current",
        post(move |Json(wire): Json<RepairExtentWireRequest>| {
            let members = Arc::clone(&source_members);
            let expected = Arc::clone(&expected_manifest);
            async move {
                wire.validate().unwrap();
                assert_eq!(
                    wire.identity.source.generation_digest,
                    expected.generation_digest
                );
                assert_eq!(
                    wire.identity.source.receiver_state_digest,
                    expected.receiver_state_digest
                );
                let ordinal = usize::try_from(wire.identity.source_file_ordinal).unwrap();
                let file = &expected.files[ordinal];
                assert_eq!(wire.identity.relative_path, file.relative_path);
                assert_eq!(
                    wire.identity.file,
                    GenerationRepairFileIdentity::from_file(file)
                );
                let member = match wire.identity.member {
                    GenerationRepairExtentMember::Payload => &members[ordinal].0,
                    GenerationRepairExtentMember::Sidecar => members[ordinal].1.as_ref().unwrap(),
                };
                let start = usize::try_from(wire.identity.offset).unwrap();
                let end = usize::try_from(wire.identity.offset + wire.identity.bytes).unwrap();
                let body = member[start..end].to_vec();
                let request_digest = wire.identity.request_digest;
                let body_digest = Digest::blake3(&body);
                protocol_fixture(body, wire.identity.bytes, request_digest, body_digest).await
            }
        }),
    );
    let (address, server) = start_protocol_server(app).await;
    let client = protocol_client(address, GENERATION_REPAIR_MAX_RESPONSE_HEADER_BYTES).await;
    let before = snapshot(target_root.path());
    let target_path = target_root.path().to_path_buf();
    let source_payload_bytes = source_payload.len() as u64;
    let outcome = tokio::task::spawn_blocking(move || {
        let logical_limits = GenerationRepairPlanLimits {
            maximum_files: 8,
            maximum_removed_files: 8,
            maximum_ranges: 8,
            maximum_differing_leaves: 8,
            maximum_payload_transfer_bytes: source_payload_bytes,
            maximum_sidecar_transfer_bytes: 1024 * 1024,
            maximum_network_bytes: source_payload_bytes + 1024 * 1024,
            maximum_basis_copy_bytes: source_payload_bytes + 1024 * 1024,
            maximum_output_bytes: source_payload_bytes + 1024 * 1024,
        };
        let planning_limits = GenerationRepairPlanningLimits {
            maximum_candidate_files: 2,
            maximum_source_sidecar_bytes: 1024 * 1024,
            maximum_network_bytes: 1024 * 1024,
            maximum_ranges: 8,
            maximum_differing_leaves: 8,
            maximum_compared_nodes: 512,
            maximum_resident_bytes: 64 * 1024 * 1024,
            deadline_millis: 30_000,
            ..GenerationRepairPlanningLimits::default()
        };
        let memory = SharedMemoryBudget::new(64 * 1024 * 1024);
        let planning = target
            .plan_generation_repair_from_source(
                &basis,
                &source_manifest,
                &client,
                logical_limits,
                planning_limits,
                &memory,
            )
            .unwrap();
        assert_eq!(memory.usage().used, 0);
        let constrained = GenerationRepairPlanningLimits {
            maximum_network_bytes: sidecar_bytes - 1,
            ..planning_limits
        };
        let error = target
            .plan_generation_repair_from_source(
                &basis,
                &source_manifest,
                &client,
                logical_limits,
                constrained,
                &memory,
            )
            .unwrap_err();
        assert_eq!(error.code, "REPLICA_REPAIR_PLANNING_LIMIT");
        assert_eq!(memory.usage().used, 0);
        assert_eq!(before, snapshot(&target_path));

        let verifier = ManifestSemanticVerifier::new();
        let execution_memory = SharedMemoryBudget::new(512 * 1024 * 1024);
        let admission = target
            .admit_generation_repair(
                &basis,
                source_manifest.clone(),
                planning.plan.clone(),
                verifier.profile().unwrap(),
                GenerationRepairExecutionLimits::default(),
                &execution_memory,
            )
            .unwrap();
        let mut workspace = target.begin_generation_repair_workspace(admission).unwrap();
        let mut range_steps = 0_u64;
        loop {
            match workspace.execute_next_file(&client).unwrap() {
                GenerationRepairExecutionStep::RangeCompleted(_) => range_steps += 1,
                GenerationRepairExecutionStep::FileCompleted(_) => {}
                GenerationRepairExecutionStep::AllFilesDurable { .. } => break,
            }
        }
        let publication = target
            .publish_generation_repair(workspace, &verifier)
            .unwrap();
        assert_eq!(publication.installed.manifest, source_manifest);
        assert_eq!(target.current().unwrap().unwrap().manifest, source_manifest);
        drop(source_staging);
        drop(source_store);
        assert_eq!(execution_memory.usage().used, 0);
        (planning, range_steps, publication)
    })
    .await
    .unwrap();
    let planning = outcome.0;
    assert_eq!(planning.candidate_file_count, 1);
    assert_eq!(planning.patch_file_count, 1);
    assert_eq!(planning.range_count, 2);
    assert_eq!(planning.differing_leaf_count, 2);
    assert!(planning.compared_nodes < 65);
    assert_eq!(planning.source_sidecar_bytes, sidecar_bytes);
    assert!(planning.plan.payload_transfer_bytes < source_payload_bytes);
    assert_eq!(outcome.1, 2);
    assert_eq!(outcome.2.installed.manifest.receiver.installed_head, 8);
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_manifest_and_extents_publish_with_real_engine_receipt() {
    let source_root = persistent_directory();
    let backup_parent = persistent_directory();
    let backup = backup_parent
        .path()
        .join("remote-repair-publication-backup");
    let hook_trust_file = backup_parent.path().join("hook-trust.json");
    let mismatched_hook_trust_file = backup_parent.path().join("hook-trust-mismatch.json");
    let snapshot_v2 = hook_trust_snapshot(&hook_trust_file, "tenant-a", "root-key", 101);
    hook_trust_snapshot(
        &mismatched_hook_trust_file,
        "tenant-a",
        "different-root-key",
        102,
    );
    let mut source_config = DatabaseConfig::new(source_root.path());
    source_config.hook_trust_snapshot = Some(snapshot_v2.clone());
    let source = Database::open(source_config).unwrap();
    source.ingest("tenant-a", "seed", observation()).unwrap();
    source.backup(&backup).unwrap();
    source
        .enable_replication_source(ReplicationSourceEnableRequest {
            backup_directory: backup.clone(),
            lineage_id: LineageId::parse("remote-repair-lineage").unwrap(),
            source_id: SourceId::parse("remote-repair-source").unwrap(),
            term: 1,
        })
        .unwrap();
    source.ingest("tenant-a", "next", observation()).unwrap();
    source
        .export_replication_package(
            ReplicationExportRequest {
                last_commit_seq: None,
                target_page_bytes: 64 * 1024,
                maximum_pages: 1024,
                maximum_payload_bytes: 1024 * 1024 * 1024,
                encoding: ReplicationExportEncoding::raw(),
            },
            Deadline::after(Duration::from_secs(120)),
        )
        .unwrap()
        .unwrap();

    let replicas_parent = persistent_directory();
    let target_root = replicas_parent.path().join("remote-repair-target");
    let remote_root = replicas_parent.path().join("remote-repair-source");
    let mut target_config = DatabaseConfig::new(&target_root);
    target_config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    target_config.hook_trust_snapshot = Some(snapshot_v2);
    let mut remote_config = target_config.clone();
    remote_config.data_dir = remote_root.clone();
    let seed = ManagedReplicaSeedRequest {
        backup_directory: backup,
        lineage_id: LineageId::parse("remote-repair-lineage").unwrap(),
        source_id: SourceId::parse("remote-repair-source").unwrap(),
        term: 1,
    };
    Database::initialize_managed_replica(target_config.clone(), seed.clone()).unwrap();
    Database::initialize_managed_replica(remote_config.clone(), seed).unwrap();
    let packages = LocalPackageStore::open(
        source_root.path().join("replication"),
        DeviceIoGovernor::new(remote_config.resources.io.clone()).unwrap(),
        remote_config.replication,
    )
    .unwrap();
    let advanced = Database::install_managed_replica(
        remote_config.clone(),
        ManagedReplicaInstallRequest {
            source: &packages,
            target_head: 2,
            deadline: Deadline::after(Duration::from_secs(120)),
        },
    )
    .unwrap();
    assert_eq!(advanced.installed_head, 2);
    drop(packages);
    drop(source);

    let remote_database = Database::open_managed_replica(remote_config.clone()).unwrap();
    let app = router(
        Arc::new(remote_database),
        ApiKeys::parse("replica-secret=tenant-a|roles=replica").unwrap(),
        1024 * 1024,
    );
    let remote_before = snapshot(&remote_root);
    let (address, server) = start_protocol_server(app).await;
    let source_url = format!("http://{address}");
    let http = ReplicationHttpConfig::builder(&source_url, "replica-secret")
        .allow_insecure_loopback(true)
        .request_timeout(Duration::from_secs(120))
        .build()
        .unwrap();
    let client = tokio::task::spawn_blocking(move || HttpGenerationRepairExtentSource::new(http))
        .await
        .unwrap()
        .unwrap();
    let token_file = replicas_parent.path().join("repair-token");
    fs::write(&token_file, b"replica-secret\n").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&token_file, fs::Permissions::from_mode(0o600)).unwrap();
    }

    let target_for_reopen = target_config.clone();
    let repaired = tokio::task::spawn_blocking(move || {
        let before_negative = snapshot(&target_root);
        let missing_trust = Command::new(env!("CARGO_BIN_EXE_cognivium-replica-admin"))
            .args([
                "repair",
                "--replica-root",
                target_root.to_str().unwrap(),
                "--source-url",
                &source_url,
                "--bearer-token-file",
                token_file.to_str().unwrap(),
                "--deadline-seconds",
                "3600",
                "--allow-insecure-loopback",
            ])
            .output()
            .map_err(|error| error.to_string())?;
        assert!(!missing_trust.status.success());
        assert_eq!(snapshot(&target_root), before_negative);
        let mismatched_trust = Command::new(env!("CARGO_BIN_EXE_cognivium-replica-admin"))
            .args([
                "repair",
                "--replica-root",
                target_root.to_str().unwrap(),
                "--source-url",
                &source_url,
                "--bearer-token-file",
                token_file.to_str().unwrap(),
                "--deadline-seconds",
                "3600",
                "--allow-insecure-loopback",
                "--hook-trust-file",
                mismatched_hook_trust_file.to_str().unwrap(),
            ])
            .output()
            .map_err(|error| error.to_string())?;
        assert!(!mismatched_trust.status.success());
        assert!(
            String::from_utf8_lossy(&mismatched_trust.stderr)
                .contains("HOOK_TRUST_GENERATION_CONTEXT_MISMATCH")
        );
        assert_eq!(snapshot(&target_root), before_negative);
        let repair = ManagedReplicaRepairConfig::for_database(&target_config)
            .map_err(|error| error.to_string())?;
        let interrupted = FailFirstExtentSource {
            inner: client.clone(),
            attempts: Arc::new(AtomicU64::new(0)),
        };
        let error = Database::repair_managed_replica(
            target_config.clone(),
            ManagedReplicaRepairRequest {
                source: &interrupted,
                config: repair,
                deadline: Deadline::after(Duration::from_secs(3_600)),
            },
        )
        .unwrap_err();
        assert!(matches!(
            error,
            cogniviumdb::Error::Backpressure { ref code, .. }
                if code == "TEST_REPAIR_EXTENT_INTERRUPTED"
        ));
        let output = Command::new(env!("CARGO_BIN_EXE_cognivium-replica-admin"))
            .args([
                "repair",
                "--replica-root",
                target_root.to_str().unwrap(),
                "--source-url",
                &source_url,
                "--bearer-token-file",
                token_file.to_str().unwrap(),
                "--deadline-seconds",
                "3600",
                "--allow-insecure-loopback",
                "--hook-trust-file",
                hook_trust_file.to_str().unwrap(),
            ])
            .output()
            .map_err(|error| error.to_string())?;
        if !output.status.success() {
            return Err(String::from_utf8_lossy(&output.stderr).into_owned());
        }
        assert!(
            !output
                .stdout
                .windows(b"replica-secret".len())
                .any(|window| { window == b"replica-secret" })
        );
        assert!(
            !output
                .stderr
                .windows(b"replica-secret".len())
                .any(|window| { window == b"replica-secret" })
        );
        let published: serde_json::Value =
            serde_json::from_slice(&output.stdout).map_err(|error| error.to_string())?;
        assert_eq!(published["operation"], "repair");
        assert_eq!(published["receipt"]["outcome"], "published");
        assert_eq!(published["receipt"]["installed_head"], 2);
        assert_eq!(published["receipt"]["resumed_workspace"], true);
        assert_eq!(
            published["receipt"]["progress_before"]["phase"],
            "building_files"
        );
        assert!(
            published["receipt"]["execution_steps"]
                .as_u64()
                .is_some_and(|steps| steps > 0)
        );
        assert!(
            published["receipt"]["semantic_receipt"]["backend_read_bytes"]
                .as_u64()
                .is_some_and(|bytes| bytes > 0)
        );
        assert!(
            published["receipt"]["resources"]["local_io"]["completed_write_bytes"]
                .as_u64()
                .is_some_and(|bytes| bytes > 0)
        );
        assert!(
            published["receipt"]["resources"]["source"]["extent_requests"]
                .as_u64()
                .is_some_and(|requests| requests > 0)
        );
        assert!(
            published["receipt"]["resources"]["source"]["extent_response_body_bytes"]
                .as_u64()
                .is_some_and(|bytes| bytes > 0)
        );
        assert_eq!(published["receipt"]["resources"]["format_version"], 4);
        assert_eq!(
            published["receipt"]["resources"]["resolver_bootstrap_complete"],
            true
        );
        assert_eq!(
            published["receipt"]["resources"]["local_resolver"]["format_version"],
            1
        );
        assert_eq!(
            published["receipt"]["resources"]["local_resolver"]["complete"],
            true
        );
        assert!(
            published["receipt"]["resources"]["total_bootstrap_metadata_operations"]
                .as_u64()
                .is_some_and(|operations| operations >= 2)
        );
        assert_eq!(
            published["receipt"]["resources"]["source"]["transfer_layer"],
            "http_application"
        );
        assert!(
            published["receipt"]["resources"]["source"]["source_configuration_digest"]["value"]
                .as_str()
                .is_some_and(|value| value.len() == 64)
        );
        assert_eq!(
            published["receipt"]["resources"]["source"]["manifest_requests"],
            1
        );
        assert_eq!(
            published["receipt"]["resources"]["source"]["manifest_request_body_bytes"],
            0
        );
        assert!(
            published["receipt"]["resources"]["source"]["manifest_request_header_bytes"]
                .as_u64()
                .is_some_and(|bytes| bytes > 0)
        );
        assert!(
            published["receipt"]["resources"]["source"]["manifest_response_header_bytes"]
                .as_u64()
                .is_some_and(|bytes| bytes > 0)
        );
        assert!(
            published["receipt"]["resources"]["source"]["manifest_response_body_bytes"]
                .as_u64()
                .is_some_and(|bytes| bytes > 0)
        );
        assert!(
            published["receipt"]["resources"]["source"]["extent_request_body_bytes"]
                .as_u64()
                .is_some_and(|bytes| bytes > 0)
        );
        assert!(
            published["receipt"]["resources"]["source"]["extent_request_header_bytes"]
                .as_u64()
                .is_some_and(|bytes| bytes > 0)
        );
        assert_eq!(
            published["receipt"]["resources"]["source"]["http_application_complete"],
            true
        );
        let resources = &published["receipt"]["resources"];
        let expected_logical_read_bytes = resources["local_io"]["completed_read_bytes"]
            .as_u64()
            .unwrap()
            + resources["source"]["manifest_response_body_bytes"]
                .as_u64()
                .unwrap()
            + resources["source"]["extent_response_body_bytes"]
                .as_u64()
                .unwrap()
            + published["receipt"]["semantic_receipt"]["logical_read_bytes"]
                .as_u64()
                .unwrap();
        assert_eq!(
            resources["total_logical_read_bytes"],
            expected_logical_read_bytes
        );
        assert_eq!(published["receipt"]["resources"]["semantic_included"], true);
        assert_eq!(
            published["receipt"]["resources"]["transport_wire_complete"],
            false
        );
        let repeated = Database::repair_managed_replica(
            target_config.clone(),
            ManagedReplicaRepairRequest {
                source: &client,
                config: repair,
                deadline: Deadline::after(Duration::from_secs(30)),
            },
        )
        .map_err(|error| error.to_string())?;
        let (admitted_data_bytes, metadata_operations) = match &repeated {
            ManagedReplicaRepairReceipt::AlreadyCurrent {
                head: 2, resources, ..
            } => {
                assert_eq!(resources.local_io.completed_write_bytes, 0);
                assert_eq!(resources.source.manifest_requests, 1);
                assert_eq!(resources.source.extent_requests, 0);
                assert_eq!(resources.format_version, 4);
                assert_eq!(resources.local_io.bootstrap_metadata_operations, 1);
                assert_eq!(resources.local_resolver.metadata_operations, 1);
                assert!(resources.local_resolver.complete);
                assert_eq!(resources.total_bootstrap_metadata_operations, 1);
                assert!(resources.resolver_bootstrap_complete);
                assert_eq!(
                    resources.source.transfer_layer,
                    Some(
                        cognivium_replication_local::GenerationRepairTransferLayer::HttpApplication
                    )
                );
                assert!(resources.source.source_configuration_digest.is_some());
                assert!(resources.source.manifest_request_header_bytes > 0);
                assert_eq!(resources.source.manifest_request_body_bytes, 0);
                assert!(resources.source.manifest_response_header_bytes > 0);
                assert!(resources.source.manifest_response_body_bytes > 0);
                assert_eq!(resources.source.extent_request_body_bytes, 0);
                assert_eq!(resources.source.extent_request_header_bytes, 0);
                assert!(resources.source.http_application_complete);
                assert!(!resources.semantic_included);
                assert!(!resources.transport_wire_complete);
                assert_eq!(
                    resources.total_logical_read_bytes,
                    resources.local_io.completed_read_bytes
                        + resources.source.manifest_response_body_bytes
                );
                assert!(resources.operation_memory_peak_bytes > 0);
                (
                    resources.local_io.admitted_data_bytes,
                    resources.local_io.metadata_operations,
                )
            }
            other => panic!("unexpected repeated repair receipt: {other:?}"),
        };
        let before_limits = snapshot(&target_root);
        let mut data_limited = repair;
        data_limited.operation_io_limits.maximum_admitted_data_bytes =
            admitted_data_bytes.checked_sub(1).unwrap();
        assert!(matches!(
            Database::repair_managed_replica(
                target_config.clone(),
                ManagedReplicaRepairRequest {
                    source: &client,
                    config: data_limited,
                    deadline: Deadline::after(Duration::from_secs(30)),
                },
            ),
            Err(cogniviumdb::Error::Backpressure { ref code, .. }) if code == "IO_OPERATION_LIMIT"
        ));
        let mut metadata_limited = repair;
        metadata_limited
            .operation_io_limits
            .maximum_metadata_operations = metadata_operations.checked_sub(1).unwrap();
        assert!(matches!(
            Database::repair_managed_replica(
                target_config.clone(),
                ManagedReplicaRepairRequest {
                    source: &client,
                    config: metadata_limited,
                    deadline: Deadline::after(Duration::from_secs(30)),
                },
            ),
            Err(cogniviumdb::Error::Backpressure { ref code, .. }) if code == "IO_OPERATION_LIMIT"
        ));
        let mut memory_limited = repair;
        memory_limited.operation_memory_hard_bytes -= 1;
        assert!(matches!(
            Database::repair_managed_replica(
                target_config,
                ManagedReplicaRepairRequest {
                    source: &client,
                    config: memory_limited,
                    deadline: Deadline::after(Duration::from_secs(30)),
                },
            ),
            Err(cogniviumdb::Error::InvalidInput(ref message)) if message.contains("observer")
        ));
        assert_eq!(snapshot(&target_root), before_limits);
        Ok::<_, String>((published, repeated))
    })
    .await
    .unwrap()
    .unwrap();

    assert_eq!(remote_before, snapshot(&remote_root));
    let database = Database::open_managed_replica(target_for_reopen).unwrap();
    assert_eq!(database.verify().unwrap().commit_seq, 2);
    assert_eq!(
        database
            .current_claims("tenant-a", 2, None, 10)
            .unwrap()
            .len(),
        2
    );
    assert!(matches!(
        repaired.1,
        ManagedReplicaRepairReceipt::AlreadyCurrent { head: 2, .. }
    ));
    server.abort();
}
