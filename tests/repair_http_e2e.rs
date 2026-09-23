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
use axum::http::header::{CACHE_CONTROL, CONTENT_LENGTH, CONTENT_TYPE};
use axum::http::{HeaderName, HeaderValue, StatusCode};
use axum::routing::post;
use cognivium_common::{Deadline, Digest};
use cognivium_integrity_tree::{AlgorithmKey, LeafRange, MINIMUM_LEAF_BYTES};
use cognivium_replication_api::{LineageId, SourceId};
use cognivium_replication_http::{HttpGenerationRepairExtentSource, ReplicationHttpConfig};
use cognivium_replication_http::{
    PROTOCOL_VERSION as HTTP_PROTOCOL_VERSION, PROTOCOL_VERSION_HEADER as HTTP_PROTOCOL_HEADER,
    REPAIR_BODY_DIGEST_HEADER, REPAIR_EXTENT_CONTENT_TYPE, REPAIR_REQUEST_DIGEST_HEADER,
};
use cognivium_replication_local::{
    GENERATION_REPAIR_MAX_RESPONSE_HEADER_BYTES, GenerationIntegrityPolicy,
    GenerationRepairExtentIdentity, GenerationRepairExtentMember, GenerationRepairExtentRequest,
    GenerationRepairExtentSource, GenerationRepairExtentSourceIdentity,
    GenerationRepairFileIdentity, ReplicaGenerationManifest, integrity_sidecar_path,
};
use cogniviumdb::api::{ApiKeys, router};
use cogniviumdb::engine::{
    Database, DatabaseAccessMode, DatabaseConfig, ManagedReplicaSeedRequest,
    ReplicationGenerationConfig, ReplicationGenerationFormat,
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
    tokio::task::spawn_blocking(move || drop(client))
        .await
        .unwrap();
    server.abort();
}
