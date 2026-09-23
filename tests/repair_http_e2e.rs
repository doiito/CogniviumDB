use std::{
    collections::BTreeMap,
    fs,
    io::{Read, Write},
    path::Path,
    sync::Arc,
    time::Duration,
};

use axum::Router;
use axum::body::Body;
use axum::extract::Json;
use axum::http::header::{CACHE_CONTROL, CONTENT_LENGTH, CONTENT_TYPE};
use axum::http::{HeaderName, HeaderValue, StatusCode};
use axum::routing::{get, post};
use cognivium_common::{Deadline, Digest, SharedMemoryBudget};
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
    GenerationRepairSemanticLimits, GenerationStaging, LocalGenerationStore, LocalPackageStore,
    LocalReceiverControl, RECEIVER_CONTROL_PATH, ReplicaGenerationManifest, integrity_sidecar_path,
    plan_generation_repair,
};
use cognivium_resource_governor::{
    DeviceIoGovernor, DeviceIoOperationLimits, OPERATION_OBSERVER_MEMORY_BYTES,
};
use cogniviumdb::DatabaseRuntime;
use cogniviumdb::api::{ApiKeys, router};
use cogniviumdb::engine::{
    Database, DatabaseAccessMode, DatabaseConfig, EngineRepairSemanticConfig,
    EngineRepairSemanticVerifier, ManagedReplicaInstallRequest, ManagedReplicaSeedRequest,
    RepairQueryOracleLimits, ReplicationExportEncoding, ReplicationExportRequest,
    ReplicationGenerationConfig, ReplicationGenerationFormat, ReplicationSourceEnableRequest,
};
use cogniviumdb::model::{EvidenceInput, ObservationInput, TypedValue};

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

fn semantic_config(database: &DatabaseConfig) -> EngineRepairSemanticConfig {
    let io_limits = DeviceIoOperationLimits {
        maximum_admitted_data_bytes: 1024 * 1024 * 1024,
        maximum_metadata_operations: 1_000_000,
    };
    EngineRepairSemanticConfig {
        limits: GenerationRepairSemanticLimits {
            maximum_resident_bytes: u64::try_from(
                database.resources.retained_memory_hard_bytes + OPERATION_OBSERVER_MEMORY_BYTES,
            )
            .unwrap(),
            maximum_logical_read_bytes: io_limits.maximum_admitted_data_bytes,
            maximum_backend_read_bytes: io_limits.maximum_admitted_data_bytes,
            maximum_metadata_operations: io_limits.maximum_metadata_operations,
            maximum_elapsed_micros: 120_000_000,
        },
        io_limits,
        query_limits: RepairQueryOracleLimits {
            maximum_index_candidates: 64,
            maximum_index_io_bytes: 64 * 1024 * 1024,
            maximum_witness_bytes: 1024 * 1024,
        },
    }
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
    tokio::task::spawn_blocking(move || {
        let response = client.open_extent(&request).unwrap();
        let mut reader = response.into_validated(&request).unwrap().into_reader();
        let mut bytes = Vec::new();
        reader.read_to_end(&mut bytes).unwrap();
        bytes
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
        move || client.current_manifest(Deadline::after(Duration::from_secs(30)))
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(discovered, manifest);

    let flat = whole_request(
        &manifest,
        flat_ordinal,
        GenerationRepairExtentMember::Payload,
    );
    assert_eq!(
        body(client.clone(), flat).await,
        fs::read(generation.join("database/FORMAT")).unwrap()
    );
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
async fn remote_merkle_planner_uses_sparse_http_sidecars_without_writing_target() {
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
    let sidecar = Arc::new(source_sidecar);
    let response_sidecar = Arc::clone(&sidecar);
    let expected_generation = source_manifest.generation_digest.clone();
    let app = Router::new().route(
        "/v1/replication/repair/extents/current",
        post(move |Json(wire): Json<RepairExtentWireRequest>| {
            let body = response_sidecar.as_ref().clone();
            let expected_generation = expected_generation.clone();
            async move {
                wire.validate().unwrap();
                assert_eq!(wire.identity.member, GenerationRepairExtentMember::Sidecar);
                assert_eq!(wire.identity.source_file_ordinal, source_ordinal as u64);
                assert_eq!(wire.identity.source.generation_digest, expected_generation);
                assert_eq!(wire.identity.bytes, body.len() as u64);
                let request_digest = wire.identity.request_digest;
                let body_digest = Digest::blake3(&body);
                protocol_fixture(body, wire.identity.bytes, request_digest, body_digest).await
            }
        }),
    );
    let (address, server) = start_protocol_server(app).await;
    let client = protocol_client(address, GENERATION_REPAIR_MAX_RESPONSE_HEADER_BYTES).await;
    let before = snapshot(target_root.path());
    let sidecar_bytes = sidecar.len() as u64;
    let source_payload_bytes = source_payload.len() as u64;
    let planning = tokio::task::spawn_blocking(move || {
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
        let receipt = target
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
        drop(source_staging);
        drop(source_store);
        receipt
    })
    .await
    .unwrap();
    assert_eq!(planning.candidate_file_count, 1);
    assert_eq!(planning.patch_file_count, 1);
    assert_eq!(planning.range_count, 2);
    assert_eq!(planning.differing_leaf_count, 2);
    assert!(planning.compared_nodes < 65);
    assert_eq!(planning.source_sidecar_bytes, sidecar_bytes);
    assert!(planning.plan.payload_transfer_bytes < source_payload_bytes);
    assert_eq!(before, snapshot(target_root.path()));
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_manifest_and_extents_publish_with_real_engine_receipt() {
    let source_root = persistent_directory();
    let backup_parent = persistent_directory();
    let backup = backup_parent
        .path()
        .join("remote-repair-publication-backup");
    let source = Database::open(DatabaseConfig::new(source_root.path())).unwrap();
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
    let http = ReplicationHttpConfig::builder(format!("http://{address}"), "replica-secret")
        .allow_insecure_loopback(true)
        .request_timeout(Duration::from_secs(120))
        .build()
        .unwrap();
    let client = tokio::task::spawn_blocking(move || HttpGenerationRepairExtentSource::new(http))
        .await
        .unwrap()
        .unwrap();

    let target_for_reopen = target_config.clone();
    let repaired = tokio::task::spawn_blocking(move || {
        let source_manifest = client
            .current_manifest(Deadline::after(Duration::from_secs(120)))
            .map_err(|error| error.to_string())?;
        assert_eq!(source_manifest.receiver.installed_head, 2);
        let io = DeviceIoGovernor::new(target_config.resources.io.clone())
            .map_err(|error| error.to_string())?;
        let mut store = LocalGenerationStore::open(&target_root, io, target_config.replication)
            .map_err(|error| error.to_string())?;
        let basis = store
            .current()
            .map_err(|error| error.to_string())?
            .ok_or_else(|| "target generation is absent".to_owned())?;
        assert_eq!(basis.manifest.receiver.installed_head, 1);
        let logical = plan_generation_repair(
            &basis.manifest,
            &source_manifest,
            Vec::new(),
            GenerationRepairPlanLimits {
                maximum_files: 65_536,
                maximum_removed_files: 65_536,
                maximum_ranges: 65_536,
                maximum_differing_leaves: 65_536,
                maximum_payload_transfer_bytes: 1024 * 1024 * 1024,
                maximum_sidecar_transfer_bytes: 1024 * 1024 * 1024,
                maximum_network_bytes: 2 * 1024 * 1024 * 1024,
                maximum_basis_copy_bytes: 1024 * 1024 * 1024,
                maximum_output_bytes: 2 * 1024 * 1024 * 1024,
            },
        )
        .map_err(|error| error.to_string())?;
        let semantic = semantic_config(&target_config);
        let verifier = EngineRepairSemanticVerifier::new(
            target_config.clone(),
            DatabaseRuntime::default(),
            &source_manifest,
            semantic,
        )
        .map_err(|error| error.to_string())?;
        let execution_limits = GenerationRepairExecutionLimits {
            maximum_resident_bytes: usize::try_from(
                semantic.limits.maximum_resident_bytes + 512 * 1024 * 1024,
            )
            .unwrap(),
            deadline_millis: 10 * 60 * 1_000,
            ..GenerationRepairExecutionLimits::default()
        };
        let parent = SharedMemoryBudget::new(execution_limits.maximum_resident_bytes);
        let admission = store
            .admit_generation_repair(
                &basis,
                source_manifest.clone(),
                logical,
                verifier.semantic_profile().clone(),
                execution_limits,
                &parent,
            )
            .map_err(|error| error.to_string())?;
        let mut workspace = store
            .begin_generation_repair_workspace(admission)
            .map_err(|error| error.to_string())?;
        loop {
            if matches!(
                workspace
                    .execute_next_file(&client)
                    .map_err(|error| error.to_string())?,
                GenerationRepairExecutionStep::AllFilesDurable { .. }
            ) {
                break;
            }
        }
        let publication = store
            .publish_generation_repair(workspace, &verifier)
            .map_err(|error| error.to_string())?;
        assert_eq!(publication.installed.manifest, source_manifest);
        assert!(publication.semantic_receipt.backend_read_bytes > 0);
        drop(store);
        assert_eq!(parent.usage().used, 0);
        Ok::<_, String>(source_manifest)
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
    assert_eq!(repaired.receiver.installed_head, 2);
    server.abort();
}
