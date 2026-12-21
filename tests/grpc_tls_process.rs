#[path = "grpc_tls_support/external_consumer.rs"]
mod external_consumer;
#[allow(dead_code)] // Shared TLS fixtures have additional consumers in other test binaries.
#[path = "inbound_tls_support/mod.rs"]
mod inbound_tls_support;
#[allow(dead_code)] // The shared monitor's TLS-only final validator is intentionally not used here.
#[path = "inbound_tls_support/resource_monitor.rs"]
mod resource_monitor;
#[path = "grpc_tls_support/slow_h2.rs"]
mod slow_h2;

use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Arc, atomic::AtomicBool};
use std::time::{Duration, Instant};

use cognivium_policy::ObjectKind;
use cogniviumdb::engine::{
    ObjectLabelPrincipal, ObjectLabelRequestScope, ObjectPolicyRequestScope,
};
use cogniviumdb::model::{
    ObjectLabelConstraints, ObjectLabelMetadata, ObjectLabelTarget, ObjectLabelUpdateRequest,
    ResourceWriteRequest,
};
use cogniviumdb::{
    Database, DatabaseConfig, Deadline, ObjectPolicyFilePublishOptions, ObjectSecurityAnchorControl,
};
use external_consumer::run_bounded;
use inbound_tls_support::{
    CertificateFixture, Daemon, available_address, build_client, persistent_temp,
    server_tls_configuration, write_private,
};
use prost::Message;
use resource_monitor::ResourceMonitor;
use slow_h2::{SlowGrpcStream, StreamTerminal};
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint, Identity};

const READER_KEY: &str = "grpc-reader-key";
const QUERY_ONLY_KEY: &str = "grpc-query-only-key";
const MISMATCH_KEY: &str = "grpc-mismatch-key";
const HEALTH_KEY: &str = "grpc-health-key";
const STREAM_PATH: &str = "/cognivium.query.v1.QueryService/StreamPages";
const MTLS_API_KEYS: &[u8] = b"grpc-reader-key=tenant-a|subject=reader|allow=resource.read+query.execute|workspaces=space-a|purposes=research|resources=resource+query|policy_generation=7,grpc-query-only-key=tenant-a|subject=reader|allow=query.execute|workspaces=space-a|purposes=research|resources=query|policy_generation=7,grpc-mismatch-key=tenant-a|subject=impostor|allow=resource.read+query.execute|workspaces=space-a|purposes=research|resources=resource+query|policy_generation=7,grpc-health-key=tenant-a|subject=ops|allow=metrics.read|policy_generation=7";

#[derive(Clone, PartialEq, Message)]
struct StreamPagesRequest {
    #[prost(bytes = "vec", tag = "1")]
    query_json: Vec<u8>,
    #[prost(uint32, tag = "2")]
    page_rows: u32,
    #[prost(enumeration = "Execution", tag = "3")]
    execution: i32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, prost::Enumeration)]
#[repr(i32)]
#[allow(dead_code)] // The v1 proto zero sentinel is required for correct enum encoding.
enum Execution {
    Unspecified = 0,
    Materialized = 1,
}

#[derive(Clone, PartialEq, Message)]
struct StreamPage {
    #[prost(bytes = "vec", tag = "1")]
    page_json: Vec<u8>,
}

fn prepare_security(root: &Path) -> std::path::PathBuf {
    let source = root.join("source");
    fs::create_dir(&source).unwrap();
    fs::set_permissions(&source, fs::Permissions::from_mode(0o700)).unwrap();
    let db = Database::open(DatabaseConfig::new(root.join("data"))).unwrap();
    let control_file = root.join("control.json");
    write_private(
        &control_file,
        serde_json::json!({
            "format":"cognivium.security-anchor-control.v1",
            "source":source,
            "authority":"grpc-tls-e2e",
            "mode":"publish",
            "refresh_interval_ms":250,
            "tenants":[{"tenant":"tenant-a","subject":"admin","identity_generation":7}]
        })
        .to_string()
        .as_bytes(),
    );
    let control = db
        .prepare_object_security_anchor_control(
            &control_file,
            &mut ObjectSecurityAnchorControl::startup_budget(),
        )
        .unwrap();
    let policy_file = root.join("policy.json");
    write_private(
        &policy_file,
        serde_json::json!({
            "format":"cognivium.object-policy.v1",
            "tenant":"tenant-a",
            "generation":1,
            "rules":[
                {"id":"manage","effect":"allow","actions":["security.policy.manage","security.labels.manage","security.labels.read"],"selector":{"subjects":["admin"]},"fields":{"all":true,"names":[]}},
                {"id":"read","effect":"allow","actions":["resource.read"],"selector":{"subjects":["reader","impostor"],"workspaces":["space-a"],"purposes":["research"],"classifications":["internal"],"sources":["fixture"]},"fields":{"all":true,"names":[]}}
            ]
        })
        .to_string()
        .as_bytes(),
    );
    control
        .publish_policy_file(
            &db,
            "tenant-a",
            &policy_file,
            ObjectPolicyFilePublishOptions {
                expected_generation: None,
                idempotency_key: "grpc-tls-policy",
                bootstrap: true,
            },
            &mut control.operation_budget(),
        )
        .unwrap();
    let label_principal = ObjectLabelPrincipal::bootstrap(
        "tenant-a",
        "admin",
        7,
        [37; 32],
        ObjectLabelRequestScope {
            context: ObjectPolicyRequestScope {
                agent: None,
                purpose: None,
                workspace: None,
            },
            constraints: ObjectLabelConstraints::default(),
            expires_at: Deadline::after(Duration::from_secs(30)),
        },
    )
    .unwrap();
    for id in ["resource-a", "resource-b", "resource-c"] {
        let write: ResourceWriteRequest = serde_json::from_value(serde_json::json!({
            "id":id,
            "payload":{"kind":"resource","iri":format!("urn:grpc:{id}"),"scope":"test"}
        }))
        .unwrap();
        let receipt = db.upsert_resource("tenant-a", id, &write).unwrap();
        db.update_object_labels(
            &label_principal,
            &format!("grpc-label-{id}"),
            &ObjectLabelUpdateRequest {
                target: ObjectLabelTarget {
                    kind: ObjectKind::Resource,
                    id: id.into(),
                },
                expected_object_version: 1,
                expected_object_commit: receipt.commit_seq,
                expected_revision: None,
                metadata: ObjectLabelMetadata {
                    workspace: Some("space-a".into()),
                    owner: Some("reader".into()),
                    classification: Some("internal".into()),
                    source: Some("fixture".into()),
                    labels: BTreeMap::new(),
                    denied: false,
                },
                deadline_ms: 30_000,
            },
        )
        .unwrap();
    }
    control
        .bind_tenant(&db, "tenant-a", "grpc-tls-bind")
        .unwrap();
    control
        .initialize_source(&db, &mut control.operation_budget())
        .unwrap();
    control
        .bootstrap_tenant(&db, "tenant-a", &mut control.operation_budget())
        .unwrap();
    assert_eq!(
        control
            .refresh(&db, &AtomicBool::new(false))
            .unwrap()
            .current,
        1
    );
    drop(control);
    drop(db);
    control_file
}

async fn wait_for_health(
    daemon: &mut Daemon,
    client: &reqwest::Client,
    address: std::net::SocketAddr,
    expected: reqwest::StatusCode,
) {
    let url = format!("https://localhost:{}/health/security", address.port());
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        daemon.assert_running();
        if let Ok(response) = client.get(&url).bearer_auth(HEALTH_KEY).send().await
            && response.status() == expected
        {
            return;
        }
        assert!(Instant::now() < deadline, "health did not reach {expected}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

fn request(key: &str) -> tonic::Request<StreamPagesRequest> {
    let mut request = tonic::Request::new(StreamPagesRequest {
        query_json: serde_json::to_vec(&serde_json::json!({
            "cypher":"MATCH (r:Resource) RETURN r.id ORDER BY r.id LIMIT 4",
            "deadline_ms":30000
        }))
        .unwrap(),
        page_rows: 1,
        execution: Execution::Materialized as i32,
    });
    request
        .metadata_mut()
        .insert("authorization", format!("Bearer {key}").parse().unwrap());
    request
        .metadata_mut()
        .insert("x-cognivium-purpose", "research".parse().unwrap());
    request
        .metadata_mut()
        .insert("x-cognivium-workspace", "space-a".parse().unwrap());
    request
}

async fn stream_pages(
    channel: Channel,
    key: &str,
) -> Result<tonic::Streaming<StreamPage>, tonic::Status> {
    let mut client = tonic::client::Grpc::new(channel);
    client.ready().await.map_err(|error| {
        tonic::Status::unavailable(format!("gRPC channel unavailable: {error}"))
    })?;
    client
        .server_streaming(
            request(key),
            http::uri::PathAndQuery::from_static(STREAM_PATH),
            tonic_prost::ProstCodec::default(),
        )
        .await
        .map(tonic::Response::into_inner)
}

async fn collect_ids(channel: Channel) -> Result<Vec<String>, tonic::Status> {
    let mut stream = stream_pages(channel, READER_KEY).await?;
    let mut ids = Vec::new();
    let mut pages = 0;
    loop {
        let page = stream.message().await.map_err(|status| {
            tonic::Status::new(
                status.code(),
                format!("after {pages} data pages: {}", status.message()),
            )
        })?;
        let Some(page) = page else {
            break;
        };
        pages += 1;
        let value: serde_json::Value = serde_json::from_slice(&page.page_json).unwrap();
        for row in value["rows"].as_array().unwrap() {
            ids.push(row["id"].as_str().unwrap().to_owned());
        }
    }
    ids.sort();
    Ok(ids)
}

async fn diagnostic_http_query_code(
    client: &reqwest::Client,
    address: std::net::SocketAddr,
) -> String {
    let query: serde_json::Value =
        serde_json::from_slice(&request(READER_KEY).into_inner().query_json).unwrap();
    let result = client
        .post(format!(
            "https://localhost:{}/v1/query/pages",
            address.port()
        ))
        .bearer_auth(READER_KEY)
        .header("x-cognivium-purpose", "research")
        .header("x-cognivium-workspace", "space-a")
        .json(&serde_json::json!({
            "query":query,
            "page_rows":1,
            "execution":"materialized"
        }))
        .send()
        .await;
    match result {
        Ok(response) => {
            let status = response.status();
            match response.json::<serde_json::Value>().await {
                Ok(body) => format!("HTTP {status}, code {}", body["code"]),
                Err(_) => format!("HTTP {status}, invalid diagnostic body"),
            }
        }
        Err(_) => "HTTP diagnostic request failed".to_owned(),
    }
}

fn diagnostic_grpc_backpressure_code(log: &str) -> String {
    diagnostic_grpc_backpressure_codes(log)
        .into_iter()
        .next_back()
        .unwrap_or_else(|| "none".to_owned())
}

fn diagnostic_grpc_backpressure_codes(log: &str) -> Vec<String> {
    log.lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .filter_map(|record| record["fields"]["error_code"].as_str().map(str::to_owned))
        .filter(|code| {
            !code.is_empty()
                && code.len() <= 64
                && code
                    .bytes()
                    .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'_')
        })
        .collect()
}

async fn rejected_before_data(channel: Channel, key: &str) -> tonic::Code {
    match stream_pages(channel, key).await {
        Err(status) => status.code(),
        Ok(mut stream) => match stream.message().await {
            Err(status) => status.code(),
            Ok(Some(_)) => panic!("denied gRPC stream returned a data page"),
            Ok(None) => panic!("denied gRPC stream ended without a status"),
        },
    }
}

fn mtls_configuration(root: &Path, generation: u64) -> Vec<u8> {
    mtls_configuration_with_limits(root, generation, 32, 16, 8, 8)
}

fn mtls_configuration_with_limits(
    root: &Path,
    generation: u64,
    maximum_connections: usize,
    maximum_connections_per_ip: usize,
    maximum_handshakes: usize,
    accepted_queue: usize,
) -> Vec<u8> {
    serde_json::to_vec_pretty(&serde_json::json!({
        "format":"cognivium.transport-tls.v1",
        "generation":generation,
        "mode":"mutual-spiffe",
        "certificateChainFile":root.join("server.pem"),
        "privateKeyFile":root.join("server.key"),
        "clientCaFile":root.join("client-ca.pem"),
        "trustDomains":["example.org"],
        "bindings":[{
            "identity":"spiffe://example.org/agents/reader",
            "tenants":["tenant-a"],
            "subjects":["reader","ops"],
            "actions":["query.execute","resource.read","metrics.read"]
        }],
        "connections":{
            "maximumConcurrent":maximum_connections,
            "maximumPerIp":maximum_connections_per_ip
        },
        "handshake":{
            "timeoutMillis":1000,
            "maximumConcurrent":maximum_handshakes,
            "acceptedQueue":accepted_queue
        }
    }))
    .unwrap()
}

async fn wait_for_tls_generation(
    daemon: &mut Daemon,
    root_pem: &[u8],
    identity_pem: &[u8],
    address: std::net::SocketAddr,
    expected: u64,
) {
    let url = format!("https://localhost:{}/metrics", address.port());
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        daemon.assert_running();
        // A pooled connection may retain the previous transport generation.
        let client = build_client(root_pem, Some(identity_pem), None);
        if let Ok(response) = client.get(&url).bearer_auth(HEALTH_KEY).send().await
            && response.status().is_success()
            && let Ok(metrics) = response.json::<serde_json::Value>().await
            && metrics["transport"]["configurationGeneration"] == expected
            && metrics["transport"]["configurationAvailable"] == true
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "TLS generation {expected} did not activate"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn wait_for_ready_unavailable(
    daemon: &mut Daemon,
    client: &reqwest::Client,
    address: std::net::SocketAddr,
) {
    let url = format!("https://localhost:{}/health/ready", address.port());
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut last_status = None;
    let mut transport_failures = 0_u64;
    loop {
        daemon.assert_running();
        match client.get(&url).send().await {
            Ok(response) => {
                last_status = Some(response.status());
                if response.status() == reqwest::StatusCode::SERVICE_UNAVAILABLE {
                    return;
                }
            }
            Err(_) => transport_failures = transport_failures.saturating_add(1),
        }
        assert!(
            Instant::now() < deadline,
            "TLS failure did not close readiness: last_status={last_status:?}, transport_failures={transport_failures}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn mtls_channel(
    address: std::net::SocketAddr,
    root_pem: &[u8],
    identity_pem: Option<&[u8]>,
) -> Result<Channel, tonic::transport::Error> {
    let mut tls = ClientTlsConfig::new()
        .domain_name("localhost")
        .ca_certificate(Certificate::from_pem(root_pem));
    if let Some(pem) = identity_pem {
        tls = tls.identity(Identity::from_pem(pem, pem));
    }
    Endpoint::from_shared(format!("https://localhost:{}", address.port()))
        .unwrap()
        .tls_config(tls)?
        .connect_timeout(Duration::from_secs(3))
        .timeout(Duration::from_secs(5))
        .connect()
        .await
}

async fn cannot_read_mtls_pages(
    address: std::net::SocketAddr,
    root_pem: &[u8],
    identity_pem: Option<&[u8]>,
) {
    let Ok(channel) = mtls_channel(address, root_pem, identity_pem).await else {
        return;
    };
    match stream_pages(channel, READER_KEY).await {
        Err(_) => {}
        Ok(mut stream) => assert!(
            !matches!(stream.message().await, Ok(Some(_))),
            "untrusted mTLS connection returned a gRPC data page"
        ),
    }
}

fn assert_first_slow_page(page: &StreamPage) {
    let value: serde_json::Value = serde_json::from_slice(&page.page_json).unwrap();
    let rows = value["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["id"], "resource-a");
}

fn assert_source_revocation_terminal(terminal: StreamTerminal) {
    assert!(
        matches!(
            terminal,
            StreamTerminal::Grpc(14) | StreamTerminal::Transport
        ),
        "security-source revocation returned {terminal:?}"
    );
}

fn assert_tls_revocation_terminal(terminal: StreamTerminal) {
    assert!(
        matches!(
            terminal,
            StreamTerminal::Grpc(7 | 14) | StreamTerminal::Transport
        ),
        "TLS generation revocation returned {terminal:?}"
    );
}

#[derive(Debug, Clone, Copy)]
struct QueryResourceSnapshot {
    result_used: u64,
    result_limit: u64,
    wire_used: u64,
    wire_limit: u64,
    active_sessions: u64,
    active_tokens: u64,
    issued_sessions: u64,
    active_connections: u64,
    connections_overloaded: u64,
    connections_per_peer_rejected: u64,
}

fn metric_u64(body: &serde_json::Value, path: &[&str]) -> Result<u64, String> {
    let mut value = body;
    for name in path {
        value = value
            .get(*name)
            .ok_or_else(|| format!("metrics omitted {}", path.join(".")))?;
    }
    value
        .as_u64()
        .ok_or_else(|| format!("metrics field {} is not u64", path.join(".")))
}

impl QueryResourceSnapshot {
    fn from_body(body: &serde_json::Value) -> Result<Self, String> {
        Ok(Self {
            result_used: metric_u64(body, &["query_result_memory", "used"])?,
            result_limit: metric_u64(body, &["query_result_memory", "limit"])?,
            wire_used: metric_u64(body, &["query_wire_memory", "used"])?,
            wire_limit: metric_u64(body, &["query_wire_memory", "limit"])?,
            active_sessions: metric_u64(body, &["query_page_active_sessions"])?,
            active_tokens: metric_u64(body, &["query_page_active_tokens"])?,
            issued_sessions: metric_u64(body, &["query_page_issued_sessions_total"])?,
            active_connections: metric_u64(body, &["transport", "activeConnections"])?,
            connections_overloaded: metric_u64(body, &["transport", "connectionsOverloaded"])?,
            connections_per_peer_rejected: metric_u64(
                body,
                &["transport", "connectionsPerPeerRejected"],
            )?,
        })
    }
}

async fn query_resource_snapshot(
    client: &reqwest::Client,
    address: std::net::SocketAddr,
) -> Result<QueryResourceSnapshot, String> {
    let response = client
        .get(format!("https://localhost:{}/metrics", address.port()))
        .bearer_auth(HEALTH_KEY)
        .send()
        .await
        .map_err(|_| "query resource metrics request failed".to_owned())?;
    if !response.status().is_success() {
        return Err(format!(
            "query resource metrics returned {}",
            response.status()
        ));
    }
    let body = response
        .json::<serde_json::Value>()
        .await
        .map_err(|_| "query resource metrics body is invalid".to_owned())?;
    QueryResourceSnapshot::from_body(&body)
}

async fn open_slow_grpc_streams(
    address: std::net::SocketAddr,
    certificates: &CertificateFixture,
    count: usize,
) -> Result<SlowGrpcOpenBatch, String> {
    let root = Arc::<[u8]>::from(certificates.root_der());
    let identity = Arc::<[u8]>::from(certificates.allowed_identity_der());
    let key = Arc::<[u8]>::from(certificates.allowed_identity_key_der());
    let mut tasks = tokio::task::JoinSet::new();
    for _ in 0..count {
        let root = root.clone();
        let identity = identity.clone();
        let key = key.clone();
        tasks.spawn(async move {
            SlowGrpcStream::connect_and_pause_after_first_page(address, &root, &identity, &key)
                .await
        });
    }
    let mut streams = Vec::with_capacity(count);
    let mut resource_exhausted = 0;
    let mut failure = None;
    while let Some(result) = tasks.join_next().await {
        match result {
            Ok(Ok((stream, page))) => {
                assert_first_slow_page(&page);
                streams.push(stream);
            }
            Ok(Err(error)) if error.status() == Some(8) => {
                resource_exhausted += 1;
            }
            Ok(Err(error)) => {
                failure.get_or_insert_with(|| error.to_string());
            }
            Err(_) => {
                failure.get_or_insert_with(|| "slow gRPC task failed to join".to_owned());
            }
        };
    }
    if let Some(error) = failure {
        return Err(error);
    }
    if streams.len().saturating_add(resource_exhausted) != count {
        return Err("slow gRPC stream count is incomplete".to_owned());
    }
    Ok(SlowGrpcOpenBatch {
        streams,
        resource_exhausted,
    })
}

struct SlowGrpcOpenBatch {
    streams: Vec<SlowGrpcStream>,
    resource_exhausted: usize,
}

async fn revoke_and_close_slow_grpc_streams(streams: Vec<SlowGrpcStream>) -> SlowGrpcDrainBatch {
    let expected = streams.len();
    let mut tasks = tokio::task::JoinSet::new();
    for mut stream in streams {
        tasks.spawn(async move {
            let outcome = stream.drain_after_revocation().await;
            let cleanup = stream.close().await;
            let (pages, terminal) = outcome?;
            cleanup?;
            Ok::<(usize, StreamTerminal), String>((pages, terminal))
        });
    }
    let mut completed = 0;
    let mut maximum_prefetched = 0;
    let mut resource_exhausted = 0;
    let mut unavailable = 0;
    let mut transport = 0;
    while let Some(result) = tasks.join_next().await {
        let (pages, terminal) = result.expect("slow gRPC drain task joined").unwrap();
        match terminal {
            StreamTerminal::Grpc(8) => resource_exhausted += 1,
            StreamTerminal::Grpc(14) => unavailable += 1,
            StreamTerminal::Transport => transport += 1,
            terminal => panic!("concurrent security-source revocation returned {terminal:?}"),
        }
        maximum_prefetched = maximum_prefetched.max(pages);
        completed += 1;
    }
    assert_eq!(completed, expected);
    SlowGrpcDrainBatch {
        maximum_prefetched,
        resource_exhausted,
        unavailable,
        transport,
    }
}

#[derive(Debug, Clone, Copy)]
struct SlowGrpcDrainBatch {
    maximum_prefetched: usize,
    resource_exhausted: usize,
    unavailable: usize,
    transport: usize,
}

async fn wait_for_query_resource_cleanup(
    daemon: &mut Daemon,
    client: &reqwest::Client,
    address: std::net::SocketAddr,
    baseline: QueryResourceSnapshot,
) -> QueryResourceSnapshot {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        daemon.assert_running();
        if let Ok(observed) = query_resource_snapshot(client, address).await
            && observed.result_used == baseline.result_used
            && observed.wire_used == baseline.wire_used
            && observed.active_sessions == baseline.active_sessions
            && observed.active_tokens == baseline.active_tokens
            && observed.active_connections <= baseline.active_connections.saturating_add(1)
        {
            return observed;
        }
        assert!(
            Instant::now() < deadline,
            "slow gRPC resources did not return to baseline"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

const EXTERNAL_CONSUMER_DEADLINE: Duration = Duration::from_secs(20);
const EXTERNAL_BUILD_DEADLINE: Duration = Duration::from_secs(30);
const EXTERNAL_GO_BUILD_DEADLINE: Duration = Duration::from_secs(60);
const EXTERNAL_RUST_BUILD_DEADLINE: Duration = Duration::from_secs(60);
const EXTERNAL_JAVA_BUILD_DEADLINE: Duration = Duration::from_secs(60);
const MAXIMUM_EXTERNAL_OUTPUT_BYTES: usize = 64 * 1024;
// Each top-level scenario keeps its own configured concurrency, but independent daemon and SDK
// process fixtures must not compete for host scheduling and turn a transport assertion into noise.
static GRPC_TLS_PROCESS_TEST_GATE: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(1);

async fn enter_grpc_tls_process_test() -> tokio::sync::SemaphorePermit<'static> {
    GRPC_TLS_PROCESS_TEST_GATE
        .acquire()
        .await
        .expect("gRPC TLS process test gate remains open")
}

fn run_python_grpc_consumer(
    root: &Path,
    address: std::net::SocketAddr,
    label: &str,
    mode: &str,
    bearer_token: &str,
    identity_file: &Path,
    expected_statuses: &[&str],
) {
    assert!(
        !label.is_empty()
            && label
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
    );
    let scenario = root.join(format!("python-grpc-{label}.json"));
    write_private(
        &scenario,
        &serde_json::to_vec(&serde_json::json!({
            "base_url":format!("https://localhost:{}", address.port()),
            "bearer_token":bearer_token,
            "client_identity_file":identity_file,
            "expected_statuses":expected_statuses,
            "mode":mode,
            "server_ca_file":root.join("client-ca.pem"),
        }))
        .unwrap(),
    );
    let repository = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut command = Command::new("python3");
    command
        .current_dir(repository)
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("PYTHONDONTWRITEBYTECODE", "1")
        .env("PYTHONNOUSERSITE", "1")
        .env("PYTHONPATH", repository.join("sdk/python/src"))
        .env("GRPC_VERBOSITY", "ERROR")
        .env("NO_PROXY", "*")
        .env("no_proxy", "*")
        .arg(repository.join("sdk/python/tests/grpc_query_live.py"))
        .arg(&scenario)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let output = run_bounded(
        &mut command,
        "Python gRPC consumer",
        EXTERNAL_CONSUMER_DEADLINE,
        MAXIMUM_EXTERNAL_OUTPUT_BYTES,
    );
    for secret in [
        READER_KEY,
        QUERY_ONLY_KEY,
        MISMATCH_KEY,
        HEALTH_KEY,
        "PRIVATE KEY",
    ] {
        assert!(!output.stdout.contains(secret));
        assert!(!output.stderr.contains(secret));
    }
    assert!(
        output.status.success(),
        "Python gRPC consumer {label} failed: stdout={:?}, stderr={:?}",
        output.stdout,
        output.stderr,
    );
    assert_eq!(
        output.stdout.trim(),
        format!("PYTHON GRPC LIVE PASS: {mode}")
    );
    assert!(output.stderr.trim().is_empty());
}

fn build_typescript_grpc_consumer() {
    let repository = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut command = Command::new("npm");
    command
        .current_dir(repository.join("sdk/typescript"))
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .arg("run")
        .arg("build")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let output = run_bounded(
        &mut command,
        "TypeScript gRPC SDK build",
        EXTERNAL_BUILD_DEADLINE,
        MAXIMUM_EXTERNAL_OUTPUT_BYTES,
    );
    assert!(
        output.status.success(),
        "TypeScript gRPC SDK build failed: stdout={:?}, stderr={:?}",
        output.stdout,
        output.stderr,
    );
}

fn build_go_grpc_consumer() -> PathBuf {
    let repository = Path::new(env!("CARGO_MANIFEST_DIR"));
    let output = repository.join("target/client-sdk/go-grpc-query-live");
    fs::create_dir_all(output.parent().unwrap()).expect("create Go gRPC build directory");
    let mut command = Command::new("go");
    command
        .current_dir(repository.join("sdk/go"))
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("CGO_ENABLED", "0")
        .env("GOCACHE", repository.join("target/client-sdk/go-cache"))
        .env("GOTOOLCHAIN", "local")
        .env("GOWORK", "off")
        .arg("build")
        .arg("-mod=readonly")
        .arg("-trimpath")
        .arg("-buildvcs=false")
        .arg("-o")
        .arg(&output)
        .arg("./cmd/grpc-query-live")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let result = run_bounded(
        &mut command,
        "Go gRPC SDK build",
        EXTERNAL_GO_BUILD_DEADLINE,
        MAXIMUM_EXTERNAL_OUTPUT_BYTES,
    );
    assert!(
        result.status.success(),
        "Go gRPC SDK build failed: stdout={:?}, stderr={:?}",
        result.stdout,
        result.stderr,
    );
    output
}

fn build_java_grpc_consumer() -> PathBuf {
    let repository = Path::new(env!("CARGO_MANIFEST_DIR"));
    let output = repository.join("target/client-sdk/java-grpc-live");
    if output.exists() {
        fs::remove_dir_all(&output).expect("remove previous Java gRPC build directory");
    }
    let mut command = Command::new(repository.join("scripts/compile-java-sdk.sh"));
    command
        .current_dir(repository)
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .arg(&output)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let result = run_bounded(
        &mut command,
        "Java gRPC SDK build",
        EXTERNAL_JAVA_BUILD_DEADLINE,
        MAXIMUM_EXTERNAL_OUTPUT_BYTES,
    );
    assert!(
        result.status.success(),
        "Java gRPC SDK build failed: stdout={:?}, stderr={:?}",
        result.stdout,
        result.stderr,
    );
    output
}

fn build_rust_grpc_consumer() -> PathBuf {
    let repository = Path::new(env!("CARGO_MANIFEST_DIR"));
    let executable = std::env::var_os("COGNIVIUM_GRPC_RUST_EXAMPLE");
    let digest = std::env::var_os("COGNIVIUM_GRPC_RUST_EXAMPLE_SHA256");
    match (executable, digest) {
        (Some(executable), Some(digest)) => {
            return checked_rust_grpc_consumer(
                repository,
                Path::new(&executable),
                &digest
                    .into_string()
                    .expect("Rust gRPC consumer SHA-256 is UTF-8"),
            )
            .expect("prebuilt Rust gRPC consumer failed validation");
        }
        (None, None) => {}
        _ => panic!("Rust gRPC consumer path and SHA-256 must be supplied together"),
    }
    let configured_target = std::env::var_os("CARGO_TARGET_DIR");
    let target_directory = cargo_target_directory(repository, configured_target.as_deref());
    let mut command = Command::new("cargo");
    command
        .current_dir(repository)
        .arg("build")
        .arg("--locked")
        .arg("--offline")
        .arg("-p")
        .arg("cognivium-client")
        .arg("--example")
        .arg("grpc_query_live")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let result = run_bounded(
        &mut command,
        "Rust gRPC SDK build",
        EXTERNAL_RUST_BUILD_DEADLINE,
        MAXIMUM_EXTERNAL_OUTPUT_BYTES,
    );
    assert!(
        result.status.success(),
        "Rust gRPC SDK build failed: stdout={:?}, stderr={:?}",
        result.stdout,
        result.stderr,
    );
    target_directory.join("debug/examples/grpc_query_live")
}

fn checked_rust_grpc_consumer(
    repository: &Path,
    executable: &Path,
    expected: &str,
) -> Result<PathBuf, &'static str> {
    use sha2::{Digest, Sha256};
    use std::fmt::Write as _;
    use std::io::Read;

    let location = repository
        .join("target/client-sdk")
        .canonicalize()
        .map_err(|_| "missing client SDK directory")?;
    let path = executable
        .canonicalize()
        .map_err(|_| "missing Rust gRPC consumer")?;
    if !executable.is_absolute()
        || path != executable
        || !path.starts_with(location)
        || path.file_name() != Some(std::ffi::OsStr::new("grpc_query_live"))
    {
        return Err("Rust gRPC consumer is outside its validated location");
    }
    let mut file = fs::File::open(&path).map_err(|_| "cannot open Rust gRPC consumer")?;
    let metadata = file
        .metadata()
        .map_err(|_| "cannot inspect Rust gRPC consumer")?;
    if !metadata.is_file() || metadata.permissions().mode() & 0o111 == 0 {
        return Err("Rust gRPC consumer must be executable");
    }
    let mut hash = Sha256::new();
    let mut buffer = [0_u8; 65536];
    loop {
        let count = file
            .read(&mut buffer)
            .map_err(|_| "cannot read Rust gRPC consumer")?;
        if count == 0 {
            break;
        }
        hash.update(&buffer[..count]);
    }
    let mut actual = String::with_capacity(64);
    for byte in hash.finalize() {
        write!(&mut actual, "{byte:02x}").expect("writing to a String cannot fail");
    }
    if actual != expected {
        return Err("Rust gRPC consumer SHA-256 differs");
    }
    Ok(path)
}

#[test]
fn checked_rust_grpc_consumer_requires_location_and_digest() {
    let root = persistent_temp();
    let dir = root.path().join("target/client-sdk/prebuilt");
    fs::create_dir_all(&dir).unwrap();
    let executable = dir.join("grpc_query_live");
    fs::write(&executable, b"sample").unwrap();
    fs::set_permissions(&executable, fs::Permissions::from_mode(0o500)).unwrap();
    let digest = "af2bdbe1aa9b6ec1e2ade1d694f41fc71a831d0268e9891562113d8a62add1bf";
    let path = executable.canonicalize().unwrap();
    assert_eq!(
        checked_rust_grpc_consumer(root.path(), &path, digest),
        Ok(path.clone())
    );
    assert!(checked_rust_grpc_consumer(root.path(), &path, &"0".repeat(64)).is_err());
    let outside = root.path().join("grpc_query_live");
    fs::copy(&path, &outside).unwrap();
    assert!(checked_rust_grpc_consumer(root.path(), &outside, digest).is_err());
    fs::remove_file(&executable).unwrap();
    assert!(checked_rust_grpc_consumer(root.path(), &path, digest).is_err());
}

fn cargo_target_directory(repository: &Path, configured: Option<&std::ffi::OsStr>) -> PathBuf {
    let Some(configured) = configured else {
        return repository.join("target");
    };
    let configured = Path::new(configured);
    if configured.is_absolute() {
        configured.to_path_buf()
    } else {
        repository.join(configured)
    }
}

#[test]
fn rust_grpc_consumer_target_directory_follows_cargo_configuration() {
    let repository = Path::new("/workspace/cogniviumdb");
    assert_eq!(
        cargo_target_directory(repository, None),
        repository.join("target")
    );
    assert_eq!(
        cargo_target_directory(repository, Some(std::ffi::OsStr::new("build/cargo"))),
        repository.join("build/cargo")
    );
    assert_eq!(
        cargo_target_directory(
            repository,
            Some(std::ffi::OsStr::new("/var/tmp/cognivium-target")),
        ),
        PathBuf::from("/var/tmp/cognivium-target")
    );
}

fn write_typescript_identity(root: &Path, label: &str, combined: &[u8]) -> (PathBuf, PathBuf) {
    let marker = b"-----BEGIN PRIVATE KEY-----";
    let split = combined
        .windows(marker.len())
        .position(|window| window == marker)
        .expect("combined identity contains a private key");
    assert!(split > 0, "combined identity contains a certificate");
    let certificate = root.join(format!("typescript-{label}.pem"));
    let private_key = root.join(format!("typescript-{label}.key"));
    write_private(&certificate, &combined[..split]);
    write_private(&private_key, &combined[split..]);
    (certificate, private_key)
}

#[allow(clippy::too_many_arguments)]
fn run_typescript_grpc_consumer(
    root: &Path,
    address: std::net::SocketAddr,
    label: &str,
    mode: &str,
    bearer_token: &str,
    certificate_file: &Path,
    private_key_file: &Path,
    expected_statuses: &[&str],
) {
    assert!(
        !label.is_empty()
            && label
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
    );
    let scenario = root.join(format!("typescript-grpc-{label}.json"));
    write_private(
        &scenario,
        &serde_json::to_vec(&serde_json::json!({
            "base_url":format!("https://localhost:{}", address.port()),
            "bearer_token":bearer_token,
            "client_certificate_file":certificate_file,
            "client_private_key_file":private_key_file,
            "expected_statuses":expected_statuses,
            "mode":mode,
            "server_ca_file":root.join("client-ca.pem"),
        }))
        .unwrap(),
    );
    let repository = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut command = Command::new("node");
    command
        .current_dir(repository)
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("NO_PROXY", "*")
        .env("no_proxy", "*")
        .arg(repository.join("sdk/typescript/tests/grpc_query_live.mjs"))
        .arg(&scenario)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let output = run_bounded(
        &mut command,
        "TypeScript gRPC consumer",
        EXTERNAL_CONSUMER_DEADLINE,
        MAXIMUM_EXTERNAL_OUTPUT_BYTES,
    );
    for secret in [
        READER_KEY,
        QUERY_ONLY_KEY,
        MISMATCH_KEY,
        HEALTH_KEY,
        "PRIVATE KEY",
    ] {
        assert!(!output.stdout.contains(secret));
        assert!(!output.stderr.contains(secret));
    }
    assert!(
        output.status.success(),
        "TypeScript gRPC consumer {label} failed: stdout={:?}, stderr={:?}",
        output.stdout,
        output.stderr,
    );
    assert_eq!(
        output.stdout.trim(),
        format!("TYPESCRIPT GRPC LIVE PASS: {mode}")
    );
    assert!(output.stderr.trim().is_empty());
}

#[allow(clippy::too_many_arguments)]
fn run_go_grpc_consumer(
    binary: &Path,
    root: &Path,
    address: std::net::SocketAddr,
    label: &str,
    mode: &str,
    bearer_token: &str,
    certificate_file: &Path,
    private_key_file: &Path,
    expected_statuses: &[&str],
) {
    assert!(
        !label.is_empty()
            && label
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
    );
    let scenario = root.join(format!("go-grpc-{label}.json"));
    write_private(
        &scenario,
        &serde_json::to_vec(&serde_json::json!({
            "base_url":format!("https://localhost:{}", address.port()),
            "bearer_token":bearer_token,
            "client_certificate_file":certificate_file,
            "client_private_key_file":private_key_file,
            "expected_statuses":expected_statuses,
            "mode":mode,
            "server_ca_file":root.join("client-ca.pem"),
        }))
        .unwrap(),
    );
    let mut command = Command::new(binary);
    command
        .current_dir(Path::new(env!("CARGO_MANIFEST_DIR")))
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("NO_PROXY", "*")
        .env("no_proxy", "*")
        .arg(&scenario)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let output = run_bounded(
        &mut command,
        "Go gRPC consumer",
        EXTERNAL_CONSUMER_DEADLINE,
        MAXIMUM_EXTERNAL_OUTPUT_BYTES,
    );
    for secret in [
        READER_KEY,
        QUERY_ONLY_KEY,
        MISMATCH_KEY,
        HEALTH_KEY,
        "PRIVATE KEY",
    ] {
        assert!(!output.stdout.contains(secret));
        assert!(!output.stderr.contains(secret));
    }
    assert!(
        output.status.success(),
        "Go gRPC consumer {label} failed: stdout={:?}, stderr={:?}",
        output.stdout,
        output.stderr,
    );
    assert_eq!(output.stdout.trim(), format!("GO GRPC LIVE PASS: {mode}"));
    assert!(output.stderr.trim().is_empty());
}

#[allow(clippy::too_many_arguments)]
fn run_java_grpc_consumer(
    classes: &Path,
    root: &Path,
    address: std::net::SocketAddr,
    label: &str,
    mode: &str,
    bearer_token: &str,
    certificate_file: &Path,
    private_key_file: &Path,
    expected_statuses: &[&str],
) {
    assert!(
        !label.is_empty()
            && label
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
    );
    let scenario = root.join(format!("java-grpc-{label}.json"));
    write_private(
        &scenario,
        &serde_json::to_vec(&serde_json::json!({
            "base_url":format!("https://localhost:{}", address.port()),
            "bearer_token":bearer_token,
            "client_certificate_file":certificate_file,
            "client_private_key_file":private_key_file,
            "expected_statuses":expected_statuses,
            "mode":mode,
            "server_ca_file":root.join("client-ca.pem"),
        }))
        .unwrap(),
    );
    let repository = Path::new(env!("CARGO_MANIFEST_DIR"));
    let classpath = format!(
        "{}:{}/target/client-sdk/java-deps/*",
        classes.display(),
        repository.display()
    );
    let mut command = Command::new("java");
    command
        .current_dir(repository)
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("NO_PROXY", "*")
        .env("no_proxy", "*")
        .arg("-cp")
        .arg(classpath)
        .arg("io.cogniviumdb.GrpcQueryLiveTest")
        .arg(&scenario)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let output = run_bounded(
        &mut command,
        "Java gRPC consumer",
        EXTERNAL_CONSUMER_DEADLINE,
        MAXIMUM_EXTERNAL_OUTPUT_BYTES,
    );
    for secret in [
        READER_KEY,
        QUERY_ONLY_KEY,
        MISMATCH_KEY,
        HEALTH_KEY,
        "PRIVATE KEY",
    ] {
        assert!(!output.stdout.contains(secret));
        assert!(!output.stderr.contains(secret));
    }
    assert!(
        output.status.success(),
        "Java gRPC consumer {label} failed: stdout={:?}, stderr={:?}",
        output.stdout,
        output.stderr,
    );
    assert_eq!(output.stdout.trim(), format!("JAVA GRPC LIVE PASS: {mode}"));
    assert!(output.stderr.trim().is_empty());
}

#[allow(clippy::too_many_arguments)]
fn run_rust_grpc_consumer(
    consumer: &Path,
    root: &Path,
    address: std::net::SocketAddr,
    label: &str,
    mode: &str,
    bearer_token: &str,
    certificate_file: &Path,
    private_key_file: &Path,
    expected_statuses: &[&str],
) {
    assert!(
        !label.is_empty()
            && label
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
    );
    let scenario = root.join(format!("rust-grpc-{label}.json"));
    write_private(
        &scenario,
        &serde_json::to_vec(&serde_json::json!({
            "base_url":format!("https://localhost:{}", address.port()),
            "bearer_token":bearer_token,
            "client_certificate_file":certificate_file,
            "client_private_key_file":private_key_file,
            "expected_statuses":expected_statuses,
            "mode":mode,
            "server_ca_file":root.join("client-ca.pem"),
        }))
        .unwrap(),
    );
    let repository = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut command = Command::new(consumer);
    command
        .current_dir(repository)
        .env_clear()
        .env("NO_PROXY", "*")
        .env("no_proxy", "*")
        .arg(&scenario)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let output = run_bounded(
        &mut command,
        "Rust gRPC consumer",
        EXTERNAL_CONSUMER_DEADLINE,
        MAXIMUM_EXTERNAL_OUTPUT_BYTES,
    );
    for secret in [
        READER_KEY,
        QUERY_ONLY_KEY,
        MISMATCH_KEY,
        HEALTH_KEY,
        "PRIVATE KEY",
    ] {
        assert!(!output.stdout.contains(secret));
        assert!(!output.stderr.contains(secret));
    }
    assert!(
        output.status.success(),
        "Rust gRPC consumer {label} failed: stdout={:?}, stderr={:?}",
        output.stdout,
        output.stderr,
    );
    assert_eq!(output.stdout.trim(), format!("RUST GRPC LIVE PASS: {mode}"));
    assert!(output.stderr.trim().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn five_sdks_consume_production_mtls_grpc_and_clean_cancelled_streams() {
    let _test_gate = enter_grpc_tls_process_test().await;
    build_typescript_grpc_consumer();
    let go_consumer = build_go_grpc_consumer();
    let java_consumer = build_java_grpc_consumer();
    let rust_consumer = build_rust_grpc_consumer();
    let root = persistent_temp();
    let root_path = root.path().canonicalize().unwrap();
    let certificates = CertificateFixture::new();
    certificates.write_to(&root_path);
    let allowed_identity = root_path.join("python-client.pem");
    let wrong_identity = root_path.join("python-wrong-client.pem");
    write_private(&allowed_identity, certificates.allowed_identity_pem());
    write_private(&wrong_identity, certificates.wrong_identity_pem());
    let (typescript_certificate, typescript_private_key) =
        write_typescript_identity(&root_path, "client", certificates.allowed_identity_pem());
    let (typescript_wrong_certificate, typescript_wrong_private_key) = write_typescript_identity(
        &root_path,
        "wrong-client",
        certificates.wrong_identity_pem(),
    );
    let control_file = prepare_security(&root_path);
    let tls_file = root_path.join("transport-tls.json");
    write_private(&tls_file, &mtls_configuration(&root_path, 1));
    let api_keys_file = root_path.join("api-keys.txt");
    write_private(&api_keys_file, MTLS_API_KEYS);
    let address = available_address();
    let mut daemon = Daemon::start_secured(
        &root_path,
        address,
        &tls_file,
        &api_keys_file,
        &control_file,
    );
    let health_client = build_client(
        certificates.root_pem(),
        Some(certificates.allowed_identity_pem()),
        None,
    );
    wait_for_health(
        &mut daemon,
        &health_client,
        address,
        reqwest::StatusCode::OK,
    )
    .await;
    let baseline = query_resource_snapshot(&health_client, address)
        .await
        .unwrap();

    run_python_grpc_consumer(
        &root_path,
        address,
        "sync-positive",
        "sync-positive",
        READER_KEY,
        &allowed_identity,
        &[],
    );
    wait_for_query_resource_cleanup(&mut daemon, &health_client, address, baseline).await;
    run_python_grpc_consumer(
        &root_path,
        address,
        "async-positive",
        "async-positive",
        READER_KEY,
        &allowed_identity,
        &[],
    );
    wait_for_query_resource_cleanup(&mut daemon, &health_client, address, baseline).await;
    run_typescript_grpc_consumer(
        &root_path,
        address,
        "positive",
        "positive",
        READER_KEY,
        &typescript_certificate,
        &typescript_private_key,
        &[],
    );
    wait_for_query_resource_cleanup(&mut daemon, &health_client, address, baseline).await;
    run_go_grpc_consumer(
        &go_consumer,
        &root_path,
        address,
        "positive",
        "positive",
        READER_KEY,
        &typescript_certificate,
        &typescript_private_key,
        &[],
    );
    wait_for_query_resource_cleanup(&mut daemon, &health_client, address, baseline).await;
    run_java_grpc_consumer(
        &java_consumer,
        &root_path,
        address,
        "positive",
        "positive",
        READER_KEY,
        &typescript_certificate,
        &typescript_private_key,
        &[],
    );
    wait_for_query_resource_cleanup(&mut daemon, &health_client, address, baseline).await;
    run_rust_grpc_consumer(
        &rust_consumer,
        &root_path,
        address,
        "positive",
        "positive",
        READER_KEY,
        &typescript_certificate,
        &typescript_private_key,
        &[],
    );
    wait_for_query_resource_cleanup(&mut daemon, &health_client, address, baseline).await;

    run_python_grpc_consumer(
        &root_path,
        address,
        "query-only-denied",
        "reject",
        QUERY_ONLY_KEY,
        &allowed_identity,
        &["PERMISSION_DENIED"],
    );
    run_python_grpc_consumer(
        &root_path,
        address,
        "identity-mismatch-denied",
        "reject",
        MISMATCH_KEY,
        &allowed_identity,
        &["PERMISSION_DENIED"],
    );
    run_python_grpc_consumer(
        &root_path,
        address,
        "wrong-spiffe-denied",
        "reject",
        READER_KEY,
        &wrong_identity,
        &["PERMISSION_DENIED", "UNAVAILABLE"],
    );
    run_typescript_grpc_consumer(
        &root_path,
        address,
        "query-only-denied",
        "reject",
        QUERY_ONLY_KEY,
        &typescript_certificate,
        &typescript_private_key,
        &["PERMISSION_DENIED"],
    );
    run_typescript_grpc_consumer(
        &root_path,
        address,
        "identity-mismatch-denied",
        "reject",
        MISMATCH_KEY,
        &typescript_certificate,
        &typescript_private_key,
        &["PERMISSION_DENIED"],
    );
    run_typescript_grpc_consumer(
        &root_path,
        address,
        "wrong-spiffe-denied",
        "reject",
        READER_KEY,
        &typescript_wrong_certificate,
        &typescript_wrong_private_key,
        &["PERMISSION_DENIED", "TRANSPORT_UNAVAILABLE"],
    );
    run_go_grpc_consumer(
        &go_consumer,
        &root_path,
        address,
        "query-only-denied",
        "reject",
        QUERY_ONLY_KEY,
        &typescript_certificate,
        &typescript_private_key,
        &["PERMISSION_DENIED"],
    );
    run_go_grpc_consumer(
        &go_consumer,
        &root_path,
        address,
        "identity-mismatch-denied",
        "reject",
        MISMATCH_KEY,
        &typescript_certificate,
        &typescript_private_key,
        &["PERMISSION_DENIED"],
    );
    run_go_grpc_consumer(
        &go_consumer,
        &root_path,
        address,
        "wrong-spiffe-denied",
        "reject",
        READER_KEY,
        &typescript_wrong_certificate,
        &typescript_wrong_private_key,
        &["PERMISSION_DENIED", "TRANSPORT_UNAVAILABLE"],
    );
    run_java_grpc_consumer(
        &java_consumer,
        &root_path,
        address,
        "query-only-denied",
        "reject",
        QUERY_ONLY_KEY,
        &typescript_certificate,
        &typescript_private_key,
        &["PERMISSION_DENIED"],
    );
    run_java_grpc_consumer(
        &java_consumer,
        &root_path,
        address,
        "identity-mismatch-denied",
        "reject",
        MISMATCH_KEY,
        &typescript_certificate,
        &typescript_private_key,
        &["PERMISSION_DENIED"],
    );
    run_java_grpc_consumer(
        &java_consumer,
        &root_path,
        address,
        "wrong-spiffe-denied",
        "reject",
        READER_KEY,
        &typescript_wrong_certificate,
        &typescript_wrong_private_key,
        &["PERMISSION_DENIED", "TRANSPORT_UNAVAILABLE"],
    );
    run_rust_grpc_consumer(
        &rust_consumer,
        &root_path,
        address,
        "query-only-denied",
        "reject",
        QUERY_ONLY_KEY,
        &typescript_certificate,
        &typescript_private_key,
        &["PERMISSION_DENIED"],
    );
    run_rust_grpc_consumer(
        &rust_consumer,
        &root_path,
        address,
        "identity-mismatch-denied",
        "reject",
        MISMATCH_KEY,
        &typescript_certificate,
        &typescript_private_key,
        &["PERMISSION_DENIED"],
    );
    run_rust_grpc_consumer(
        &rust_consumer,
        &root_path,
        address,
        "wrong-spiffe-denied",
        "reject",
        READER_KEY,
        &typescript_wrong_certificate,
        &typescript_wrong_private_key,
        &["PERMISSION_DENIED", "TRANSPORT_UNAVAILABLE"],
    );

    run_python_grpc_consumer(
        &root_path,
        address,
        "sync-cancel",
        "sync-cancel",
        READER_KEY,
        &allowed_identity,
        &[],
    );
    wait_for_query_resource_cleanup(&mut daemon, &health_client, address, baseline).await;
    run_typescript_grpc_consumer(
        &root_path,
        address,
        "cancel",
        "cancel",
        READER_KEY,
        &typescript_certificate,
        &typescript_private_key,
        &[],
    );
    wait_for_query_resource_cleanup(&mut daemon, &health_client, address, baseline).await;
    run_go_grpc_consumer(
        &go_consumer,
        &root_path,
        address,
        "cancel",
        "cancel",
        READER_KEY,
        &typescript_certificate,
        &typescript_private_key,
        &[],
    );
    wait_for_query_resource_cleanup(&mut daemon, &health_client, address, baseline).await;
    run_java_grpc_consumer(
        &java_consumer,
        &root_path,
        address,
        "cancel",
        "cancel",
        READER_KEY,
        &typescript_certificate,
        &typescript_private_key,
        &[],
    );
    wait_for_query_resource_cleanup(&mut daemon, &health_client, address, baseline).await;
    run_rust_grpc_consumer(
        &rust_consumer,
        &root_path,
        address,
        "cancel",
        "cancel",
        READER_KEY,
        &typescript_certificate,
        &typescript_private_key,
        &[],
    );
    wait_for_query_resource_cleanup(&mut daemon, &health_client, address, baseline).await;
    run_python_grpc_consumer(
        &root_path,
        address,
        "async-cancel",
        "async-cancel",
        READER_KEY,
        &allowed_identity,
        &[],
    );
    wait_for_query_resource_cleanup(&mut daemon, &health_client, address, baseline).await;

    let tenant_source = fs::read_dir(root_path.join("source"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.is_dir())
        .unwrap();
    let head = tenant_source.join("HEAD");
    let hidden_head = tenant_source.join("HEAD.saved-by-python-grpc-test");
    fs::rename(&head, &hidden_head).unwrap();
    wait_for_health(
        &mut daemon,
        &health_client,
        address,
        reqwest::StatusCode::SERVICE_UNAVAILABLE,
    )
    .await;
    run_python_grpc_consumer(
        &root_path,
        address,
        "source-unavailable",
        "reject",
        READER_KEY,
        &allowed_identity,
        &["UNAVAILABLE"],
    );
    run_typescript_grpc_consumer(
        &root_path,
        address,
        "source-unavailable",
        "reject",
        READER_KEY,
        &typescript_certificate,
        &typescript_private_key,
        &["UNAVAILABLE"],
    );
    run_go_grpc_consumer(
        &go_consumer,
        &root_path,
        address,
        "source-unavailable",
        "reject",
        READER_KEY,
        &typescript_certificate,
        &typescript_private_key,
        &["UNAVAILABLE"],
    );
    run_java_grpc_consumer(
        &java_consumer,
        &root_path,
        address,
        "source-unavailable",
        "reject",
        READER_KEY,
        &typescript_certificate,
        &typescript_private_key,
        &["UNAVAILABLE"],
    );
    run_rust_grpc_consumer(
        &rust_consumer,
        &root_path,
        address,
        "source-unavailable",
        "reject",
        READER_KEY,
        &typescript_certificate,
        &typescript_private_key,
        &["UNAVAILABLE"],
    );
    fs::rename(&hidden_head, &head).unwrap();
    wait_for_health(
        &mut daemon,
        &health_client,
        address,
        reqwest::StatusCode::OK,
    )
    .await;
    wait_for_query_resource_cleanup(&mut daemon, &health_client, address, baseline).await;
    run_python_grpc_consumer(
        &root_path,
        address,
        "fresh-positive",
        "sync-positive",
        READER_KEY,
        &allowed_identity,
        &[],
    );
    wait_for_query_resource_cleanup(&mut daemon, &health_client, address, baseline).await;
    run_typescript_grpc_consumer(
        &root_path,
        address,
        "fresh-positive",
        "positive",
        READER_KEY,
        &typescript_certificate,
        &typescript_private_key,
        &[],
    );
    wait_for_query_resource_cleanup(&mut daemon, &health_client, address, baseline).await;
    run_go_grpc_consumer(
        &go_consumer,
        &root_path,
        address,
        "fresh-positive",
        "positive",
        READER_KEY,
        &typescript_certificate,
        &typescript_private_key,
        &[],
    );
    wait_for_query_resource_cleanup(&mut daemon, &health_client, address, baseline).await;
    run_java_grpc_consumer(
        &java_consumer,
        &root_path,
        address,
        "fresh-positive",
        "positive",
        READER_KEY,
        &typescript_certificate,
        &typescript_private_key,
        &[],
    );
    wait_for_query_resource_cleanup(&mut daemon, &health_client, address, baseline).await;
    run_rust_grpc_consumer(
        &rust_consumer,
        &root_path,
        address,
        "fresh-positive",
        "positive",
        READER_KEY,
        &typescript_certificate,
        &typescript_private_key,
        &[],
    );
    wait_for_query_resource_cleanup(&mut daemon, &health_client, address, baseline).await;

    daemon.stop();
    let log = daemon.log_text();
    for secret in [
        READER_KEY,
        QUERY_ONLY_KEY,
        MISMATCH_KEY,
        HEALTH_KEY,
        "PRIVATE KEY",
    ] {
        assert!(!log.contains(secret), "daemon log exposed a secret");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_daemon_binds_governed_grpc_to_mtls_identity() {
    let _test_gate = enter_grpc_tls_process_test().await;
    let root = persistent_temp();
    let certificates = CertificateFixture::new();
    certificates.write_to(root.path());
    let control_file = prepare_security(root.path());
    let tls_file = root.path().join("transport-tls.json");
    write_private(&tls_file, &mtls_configuration(root.path(), 1));
    let api_keys_file = root.path().join("api-keys.txt");
    write_private(&api_keys_file, MTLS_API_KEYS);
    let address = available_address();
    let mut daemon = Daemon::start_secured(
        root.path(),
        address,
        &tls_file,
        &api_keys_file,
        &control_file,
    );
    let health_client = build_client(
        certificates.root_pem(),
        Some(certificates.allowed_identity_pem()),
        None,
    );
    wait_for_health(
        &mut daemon,
        &health_client,
        address,
        reqwest::StatusCode::OK,
    )
    .await;
    let channel = mtls_channel(
        address,
        certificates.root_pem(),
        Some(certificates.allowed_identity_pem()),
    )
    .await
    .unwrap();
    assert_eq!(
        collect_ids(channel.clone()).await.unwrap(),
        ["resource-a", "resource-b", "resource-c"]
    );
    assert_eq!(
        rejected_before_data(channel.clone(), QUERY_ONLY_KEY).await,
        tonic::Code::PermissionDenied
    );
    assert_eq!(
        rejected_before_data(channel, MISMATCH_KEY).await,
        tonic::Code::PermissionDenied
    );
    cannot_read_mtls_pages(address, certificates.root_pem(), None).await;
    cannot_read_mtls_pages(
        address,
        certificates.root_pem(),
        Some(certificates.wrong_identity_pem()),
    )
    .await;
    cannot_read_mtls_pages(
        address,
        certificates.root_pem(),
        Some(certificates.untrusted_identity_pem()),
    )
    .await;
    daemon.stop();
    let log = daemon.log_text();
    for secret in [
        READER_KEY,
        QUERY_ONLY_KEY,
        MISMATCH_KEY,
        HEALTH_KEY,
        "PRIVATE KEY",
    ] {
        assert!(!log.contains(secret), "daemon log exposed a secret");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_daemon_rotates_mtls_identity_for_governed_grpc() {
    let _test_gate = enter_grpc_tls_process_test().await;
    let root = persistent_temp();
    let certificates = CertificateFixture::new();
    certificates.write_to(root.path());
    let control_file = prepare_security(root.path());
    let tls_file = root.path().join("transport-tls.json");
    write_private(&tls_file, &mtls_configuration(root.path(), 1));
    let api_keys_file = root.path().join("api-keys.txt");
    write_private(&api_keys_file, MTLS_API_KEYS);
    let address = available_address();
    let mut daemon = Daemon::start_secured(
        root.path(),
        address,
        &tls_file,
        &api_keys_file,
        &control_file,
    );
    let health_client = build_client(
        certificates.root_pem(),
        Some(certificates.allowed_identity_pem()),
        None,
    );
    wait_for_tls_generation(
        &mut daemon,
        certificates.root_pem(),
        certificates.allowed_identity_pem(),
        address,
        1,
    )
    .await;
    wait_for_health(
        &mut daemon,
        &health_client,
        address,
        reqwest::StatusCode::OK,
    )
    .await;
    let old_channel = mtls_channel(
        address,
        certificates.root_pem(),
        Some(certificates.allowed_identity_pem()),
    )
    .await
    .unwrap();
    let initial = collect_ids(old_channel.clone()).await;
    if let Err(status) = &initial {
        let diagnostic = diagnostic_http_query_code(&health_client, address).await;
        let backpressure = diagnostic_grpc_backpressure_code(&daemon.log_text());
        panic!(
            "generation-one gRPC pages failed: {status:?}; {diagnostic}; gRPC backpressure {backpressure}"
        );
    }
    assert_eq!(initial.unwrap(), ["resource-a", "resource-b", "resource-c"]);

    let generation_two = mtls_configuration(root.path(), 2);
    write_private(&tls_file, &generation_two);
    wait_for_tls_generation(
        &mut daemon,
        certificates.root_pem(),
        certificates.allowed_identity_pem(),
        address,
        2,
    )
    .await;
    let stale_status = rejected_before_data(old_channel, READER_KEY).await;
    assert!(
        matches!(
            stale_status,
            tonic::Code::PermissionDenied | tonic::Code::Unavailable
        ),
        "old gRPC Channel returned {stale_status:?}"
    );
    let new_channel = mtls_channel(
        address,
        certificates.root_pem(),
        Some(certificates.allowed_identity_pem()),
    )
    .await
    .unwrap();
    let generation_two_ids = collect_ids(new_channel).await;
    if let Err(status) = &generation_two_ids {
        let diagnostic = diagnostic_http_query_code(&health_client, address).await;
        let backpressure = diagnostic_grpc_backpressure_code(&daemon.log_text());
        panic!(
            "generation-two gRPC pages failed: {status:?}; {diagnostic}; gRPC backpressure {backpressure}"
        );
    }
    assert_eq!(
        generation_two_ids.unwrap(),
        ["resource-a", "resource-b", "resource-c"]
    );

    let fresh_health_client = build_client(
        certificates.root_pem(),
        Some(certificates.allowed_identity_pem()),
        None,
    );
    let ready = fresh_health_client
        .get(format!("https://localhost:{}/health/ready", address.port()))
        .send()
        .await
        .expect("prewarm TLS-failure health connection");
    assert_eq!(ready.status(), reqwest::StatusCode::OK);
    write_private(&tls_file, b"{invalid-transport-configuration}");
    wait_for_ready_unavailable(&mut daemon, &fresh_health_client, address).await;
    cannot_read_mtls_pages(
        address,
        certificates.root_pem(),
        Some(certificates.allowed_identity_pem()),
    )
    .await;
    write_private(&tls_file, &generation_two);
    let recovered_health_client = build_client(
        certificates.root_pem(),
        Some(certificates.allowed_identity_pem()),
        None,
    );
    wait_for_tls_generation(
        &mut daemon,
        certificates.root_pem(),
        certificates.allowed_identity_pem(),
        address,
        2,
    )
    .await;
    wait_for_health(
        &mut daemon,
        &recovered_health_client,
        address,
        reqwest::StatusCode::OK,
    )
    .await;
    let recovered_channel = mtls_channel(
        address,
        certificates.root_pem(),
        Some(certificates.allowed_identity_pem()),
    )
    .await
    .unwrap();
    let recovered_ids = collect_ids(recovered_channel).await;
    if let Err(status) = &recovered_ids {
        let diagnostic = diagnostic_http_query_code(&recovered_health_client, address).await;
        let backpressure = diagnostic_grpc_backpressure_code(&daemon.log_text());
        panic!(
            "recovered gRPC pages failed: {status:?}; {diagnostic}; gRPC backpressure {backpressure}"
        );
    }
    assert_eq!(
        recovered_ids.unwrap(),
        ["resource-a", "resource-b", "resource-c"]
    );
    daemon.stop();
    let log = daemon.log_text();
    for secret in [READER_KEY, HEALTH_KEY, "PRIVATE KEY"] {
        assert!(!log.contains(secret), "daemon log exposed a secret");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_daemon_bounds_slow_grpc_prefetch_across_source_and_tls_revocation() {
    let _test_gate = enter_grpc_tls_process_test().await;
    let root = persistent_temp();
    let certificates = CertificateFixture::new();
    certificates.write_to(root.path());
    let control_file = prepare_security(root.path());
    let tls_file = root.path().join("transport-tls.json");
    write_private(&tls_file, &mtls_configuration(root.path(), 1));
    let api_keys_file = root.path().join("api-keys.txt");
    write_private(&api_keys_file, MTLS_API_KEYS);
    let address = available_address();
    let mut daemon = Daemon::start_secured(
        root.path(),
        address,
        &tls_file,
        &api_keys_file,
        &control_file,
    );
    let health_client = build_client(
        certificates.root_pem(),
        Some(certificates.allowed_identity_pem()),
        None,
    );
    wait_for_tls_generation(
        &mut daemon,
        certificates.root_pem(),
        certificates.allowed_identity_pem(),
        address,
        1,
    )
    .await;
    wait_for_health(
        &mut daemon,
        &health_client,
        address,
        reqwest::StatusCode::OK,
    )
    .await;

    let (mut source_stream, first_page) = SlowGrpcStream::connect_and_pause_after_first_page(
        address,
        certificates.root_der(),
        certificates.allowed_identity_der(),
        certificates.allowed_identity_key_der(),
    )
    .await
    .unwrap();
    assert_first_slow_page(&first_page);
    let tenant_source = fs::read_dir(root.path().join("source"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.is_dir())
        .unwrap();
    let head = tenant_source.join("HEAD");
    let hidden_head = tenant_source.join("HEAD.saved-by-slow-grpc-test");
    fs::rename(&head, &hidden_head).unwrap();
    wait_for_health(
        &mut daemon,
        &health_client,
        address,
        reqwest::StatusCode::SERVICE_UNAVAILABLE,
    )
    .await;
    let (_, source_terminal) = source_stream.drain_after_revocation().await.unwrap();
    assert_source_revocation_terminal(source_terminal);
    source_stream.close().await.unwrap();
    fs::rename(&hidden_head, &head).unwrap();
    wait_for_health(
        &mut daemon,
        &health_client,
        address,
        reqwest::StatusCode::OK,
    )
    .await;

    let (mut tls_stream, first_page) = SlowGrpcStream::connect_and_pause_after_first_page(
        address,
        certificates.root_der(),
        certificates.allowed_identity_der(),
        certificates.allowed_identity_key_der(),
    )
    .await
    .unwrap();
    assert_first_slow_page(&first_page);
    write_private(&tls_file, &mtls_configuration(root.path(), 2));
    wait_for_tls_generation(
        &mut daemon,
        certificates.root_pem(),
        certificates.allowed_identity_pem(),
        address,
        2,
    )
    .await;
    let (_, tls_terminal) = tls_stream.drain_after_revocation().await.unwrap();
    assert_tls_revocation_terminal(tls_terminal);
    tls_stream.close().await.unwrap();

    let current_channel = mtls_channel(
        address,
        certificates.root_pem(),
        Some(certificates.allowed_identity_pem()),
    )
    .await
    .unwrap();
    assert_eq!(
        collect_ids(current_channel).await.unwrap(),
        ["resource-a", "resource-b", "resource-c"]
    );
    daemon.stop();
    let log = daemon.log_text();
    for secret in [READER_KEY, HEALTH_KEY, "PRIVATE KEY"] {
        assert!(!log.contains(secret), "daemon log exposed a secret");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn production_daemon_bounds_concurrent_slow_grpc_resources_and_cleans_up() {
    const CONCURRENT_STREAMS: usize = 32;
    const FIXTURE_RESULT_MEMORY_BOUND: u64 = 224 * 1024 * 1024;
    const FIXTURE_WIRE_MEMORY_BOUND: u64 = 8 * 1024 * 1024;

    let _test_gate = enter_grpc_tls_process_test().await;
    let root = persistent_temp();
    let certificates = CertificateFixture::new();
    certificates.write_to(root.path());
    let control_file = prepare_security(root.path());
    let tls_file = root.path().join("transport-tls.json");
    write_private(
        &tls_file,
        &mtls_configuration_with_limits(root.path(), 1, 64, 64, 32, 64),
    );
    let api_keys_file = root.path().join("api-keys.txt");
    write_private(&api_keys_file, MTLS_API_KEYS);
    let address = available_address();
    let mut daemon = Daemon::start_secured(
        root.path(),
        address,
        &tls_file,
        &api_keys_file,
        &control_file,
    );
    let health_client = build_client(
        certificates.root_pem(),
        Some(certificates.allowed_identity_pem()),
        None,
    );
    wait_for_health(
        &mut daemon,
        &health_client,
        address,
        reqwest::StatusCode::OK,
    )
    .await;
    let baseline = query_resource_snapshot(&health_client, address)
        .await
        .unwrap();
    assert_eq!(baseline.result_used, 0);
    assert_eq!(baseline.wire_used, 0);
    assert_eq!(baseline.active_sessions, 0);
    assert_eq!(baseline.active_tokens, 0);
    let monitor = ResourceMonitor::start(daemon.pid(), Duration::from_millis(5)).unwrap();

    let opened = open_slow_grpc_streams(address, &certificates, CONCURRENT_STREAMS)
        .await
        .unwrap_or_else(|error| {
            panic!(
                "open concurrent slow gRPC streams: {error}; terminal code {}",
                diagnostic_grpc_backpressure_code(&daemon.log_text())
            )
        });
    let admitted_streams = opened.streams.len();
    assert!(admitted_streams >= 16);
    assert_eq!(
        admitted_streams + opened.resource_exhausted,
        CONCURRENT_STREAMS
    );
    if opened.resource_exhausted > 0 {
        let terminal_codes = diagnostic_grpc_backpressure_codes(&daemon.log_text());
        assert!(!terminal_codes.is_empty());
        assert!(
            terminal_codes.iter().all(|code| matches!(
                code.as_str(),
                "MEMORY_BUDGET_EXCEEDED"
                    | "OBJECT_LABEL_BUDGET"
                    | "OBJECT_LABEL_MEMORY"
                    | "QUERY_RESULT_MEMORY"
                    | "SECURITY_QUERY_BUDGET"
            )),
            "unexpected concurrent gRPC terminal codes: {terminal_codes:?}"
        );
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    let loaded = query_resource_snapshot(&health_client, address)
        .await
        .unwrap();
    let issued_sessions = loaded.issued_sessions - baseline.issued_sessions;
    assert!(issued_sessions >= admitted_streams as u64);
    assert!(issued_sessions <= CONCURRENT_STREAMS as u64);
    assert!(loaded.active_sessions > 0);
    assert!(loaded.active_sessions <= admitted_streams as u64);
    assert!(loaded.active_tokens > 0);
    assert!(loaded.active_tokens <= (admitted_streams * 2) as u64);
    assert!(loaded.result_used > baseline.result_used);
    assert!(loaded.wire_used > baseline.wire_used);
    assert!(loaded.result_used <= loaded.result_limit);
    assert!(loaded.wire_used <= loaded.wire_limit);
    assert!(
        loaded.result_used <= FIXTURE_RESULT_MEMORY_BOUND,
        "concurrent result memory {} exceeded fixture bound {}",
        loaded.result_used,
        FIXTURE_RESULT_MEMORY_BOUND
    );
    assert!(
        loaded.wire_used <= FIXTURE_WIRE_MEMORY_BOUND,
        "concurrent wire memory {} exceeded fixture bound {}",
        loaded.wire_used,
        FIXTURE_WIRE_MEMORY_BOUND
    );
    assert!(loaded.active_connections >= admitted_streams as u64);
    assert_eq!(
        loaded.connections_overloaded,
        baseline.connections_overloaded
    );
    assert_eq!(
        loaded.connections_per_peer_rejected,
        baseline.connections_per_peer_rejected
    );

    let tenant_source = fs::read_dir(root.path().join("source"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.is_dir())
        .unwrap();
    let head = tenant_source.join("HEAD");
    let hidden_head = tenant_source.join("HEAD.saved-by-concurrent-slow-grpc-test");
    fs::rename(&head, &hidden_head).unwrap();
    wait_for_health(
        &mut daemon,
        &health_client,
        address,
        reqwest::StatusCode::SERVICE_UNAVAILABLE,
    )
    .await;
    let drained = revoke_and_close_slow_grpc_streams(opened.streams).await;
    assert!(drained.maximum_prefetched <= 1);
    assert_eq!(
        drained.resource_exhausted + drained.unavailable + drained.transport,
        admitted_streams
    );
    assert!(
        drained.unavailable > 0,
        "concurrent revocation omitted a source-unavailable terminal: {drained:?}"
    );
    let terminal_codes = diagnostic_grpc_backpressure_codes(&daemon.log_text());
    assert!(
        terminal_codes.iter().all(|code| matches!(
            code.as_str(),
            "MEMORY_BUDGET_EXCEEDED"
                | "OBJECT_LABEL_BUDGET"
                | "OBJECT_LABEL_MEMORY"
                | "OBJECT_POLICY_FLOOR_UNAVAILABLE"
                | "QUERY_RESULT_MEMORY"
                | "SECURITY_QUERY_BUDGET"
        )),
        "unexpected concurrent gRPC terminal codes: {terminal_codes:?}"
    );
    assert!(
        terminal_codes
            .iter()
            .any(|code| code == "OBJECT_POLICY_FLOOR_UNAVAILABLE"),
        "concurrent revocation omitted the source-unavailable stable code"
    );
    fs::rename(&hidden_head, &head).unwrap();
    wait_for_health(
        &mut daemon,
        &health_client,
        address,
        reqwest::StatusCode::OK,
    )
    .await;
    wait_for_query_resource_cleanup(&mut daemon, &health_client, address, baseline).await;

    let current_channel = mtls_channel(
        address,
        certificates.root_pem(),
        Some(certificates.allowed_identity_pem()),
    )
    .await
    .unwrap();
    assert_eq!(
        collect_ids(current_channel).await.unwrap(),
        ["resource-a", "resource-b", "resource-c"]
    );
    wait_for_query_resource_cleanup(&mut daemon, &health_client, address, baseline).await;
    let resources = monitor.finish_unchecked().unwrap();
    assert_eq!(resources.final_sample.pid, resources.baseline.pid);
    assert_eq!(
        resources.final_sample.start_ticks,
        resources.baseline.start_ticks
    );
    assert!(
        resources.final_sample.file_descriptors
            <= resources.baseline.file_descriptors.saturating_add(4)
    );
    assert!(
        resources.final_sample.threads
            <= resources
                .baseline
                .threads
                .saturating_add(CONCURRENT_STREAMS as u64 + 2),
        "daemon final threads {} exceeds baseline {} plus {}",
        resources.final_sample.threads,
        resources.baseline.threads,
        CONCURRENT_STREAMS + 2
    );
    assert!(
        resources.final_sample.rss_bytes
            <= resources
                .baseline
                .rss_bytes
                .saturating_add(16 * 1024 * 1024),
        "daemon final RSS {} exceeds baseline {} plus 16 MiB; peak {}",
        resources.final_sample.rss_bytes,
        resources.baseline.rss_bytes,
        resources.peak_high_water_bytes
    );
    assert!(
        resources.peak_high_water_bytes
            <= resources
                .baseline
                .high_water_bytes
                .saturating_add(128 * 1024 * 1024)
    );
    assert!(
        resources.peak_file_descriptors
            >= resources
                .baseline
                .file_descriptors
                .saturating_add(admitted_streams as u64)
    );
    eprintln!(
        "concurrent slow gRPC evidence: admitted={admitted_streams}, pre_first_resource_exhausted={}, issued_sessions={issued_sessions}, result_used={}, wire_used={}, drained={drained:?}, rss_baseline={}, rss_final={}, hwm_peak={}, fd_baseline={}, fd_peak={}, fd_final={}, threads_baseline={}, threads_final={}",
        opened.resource_exhausted,
        loaded.result_used,
        loaded.wire_used,
        resources.baseline.rss_bytes,
        resources.final_sample.rss_bytes,
        resources.peak_high_water_bytes,
        resources.baseline.file_descriptors,
        resources.peak_file_descriptors,
        resources.final_sample.file_descriptors,
        resources.baseline.threads,
        resources.final_sample.threads,
    );

    daemon.stop();
    let log = daemon.log_text();
    for secret in [READER_KEY, HEALTH_KEY, "PRIVATE KEY"] {
        assert!(!log.contains(secret), "daemon log exposed a secret");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_daemon_serves_governed_grpc_pages_over_tls() {
    let _test_gate = enter_grpc_tls_process_test().await;
    let root = persistent_temp();
    let certificates = CertificateFixture::new();
    certificates.write_to(root.path());
    let control_file = prepare_security(root.path());
    let tls_file = root.path().join("transport-tls.json");
    write_private(&tls_file, &server_tls_configuration(root.path(), 1));
    let api_keys_file = root.path().join("api-keys.txt");
    write_private(
        &api_keys_file,
        b"grpc-reader-key=tenant-a|subject=reader|allow=resource.read+query.execute|workspaces=space-a|purposes=research|resources=resource+query|policy_generation=7,grpc-query-only-key=tenant-a|subject=reader|allow=query.execute|workspaces=space-a|purposes=research|resources=query|policy_generation=7,grpc-health-key=tenant-a|subject=ops|allow=metrics.read|policy_generation=7",
    );
    let address = available_address();
    let mut daemon = Daemon::start_secured(
        root.path(),
        address,
        &tls_file,
        &api_keys_file,
        &control_file,
    );
    let health_client = build_client(certificates.root_pem(), None, None);
    wait_for_health(
        &mut daemon,
        &health_client,
        address,
        reqwest::StatusCode::OK,
    )
    .await;
    let channel = Endpoint::from_shared(format!("https://localhost:{}", address.port()))
        .unwrap()
        .tls_config(
            ClientTlsConfig::new()
                .domain_name("localhost")
                .ca_certificate(Certificate::from_pem(certificates.root_pem())),
        )
        .unwrap()
        .connect_timeout(Duration::from_secs(3))
        .timeout(Duration::from_secs(5))
        .connect()
        .await
        .unwrap();
    let mut stream = stream_pages(channel.clone(), READER_KEY).await.unwrap();
    let mut ids = Vec::new();
    while let Some(page) = stream.message().await.unwrap() {
        let value: serde_json::Value = serde_json::from_slice(&page.page_json).unwrap();
        for row in value["rows"].as_array().unwrap() {
            ids.push(row["id"].as_str().unwrap().to_owned());
        }
    }
    ids.sort();
    assert_eq!(ids, ["resource-a", "resource-b", "resource-c"]);
    assert_eq!(
        rejected_before_data(channel.clone(), QUERY_ONLY_KEY).await,
        tonic::Code::PermissionDenied
    );

    let tenant_source = fs::read_dir(root.path().join("source"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.is_dir())
        .unwrap();
    let head = tenant_source.join("HEAD");
    let hidden_head = tenant_source.join("HEAD.saved-by-grpc-tls-test");
    fs::rename(&head, &hidden_head).unwrap();
    wait_for_health(
        &mut daemon,
        &health_client,
        address,
        reqwest::StatusCode::SERVICE_UNAVAILABLE,
    )
    .await;
    assert_eq!(
        rejected_before_data(channel.clone(), READER_KEY).await,
        tonic::Code::Unavailable
    );
    fs::rename(&hidden_head, &head).unwrap();
    wait_for_health(
        &mut daemon,
        &health_client,
        address,
        reqwest::StatusCode::OK,
    )
    .await;
    let mut recovered = stream_pages(channel, READER_KEY).await.unwrap();
    assert!(recovered.message().await.unwrap().is_some());
    drop(recovered);
    daemon.stop();
    let log = daemon.log_text();
    for secret in [READER_KEY, QUERY_ONLY_KEY, HEALTH_KEY, "PRIVATE KEY"] {
        assert!(!log.contains(secret), "daemon log exposed a secret");
    }
}
