use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use cognivium_client::{
    Client, ClientConfig, PROTOCOL_VERSION, PROTOCOL_VERSION_HEADER, Transport, TransportFuture,
    TransportRequest, TransportResponse,
};
use cognivium_mcp::approval::ApprovalBroker;
use cognivium_mcp::{
    BoundedLineReader, CogniviumAdapter, CogniviumMcpServer, McpConfig, StrictJsonLineReader,
};
use rmcp::ServiceExt;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::Semaphore;

#[derive(Debug)]
struct EchoTransport;

impl Transport for EchoTransport {
    fn execute(&self, request: TransportRequest) -> TransportFuture<'_> {
        Box::pin(async move {
            let body: Value = serde_json::from_slice(request.body.as_deref().unwrap_or(b"null"))?;
            Ok(TransportResponse::new(
                200,
                [
                    ("content-type".into(), "application/json".into()),
                    (PROTOCOL_VERSION_HEADER.into(), PROTOCOL_VERSION.into()),
                    ("x-request-id".into(), "trace-test".into()),
                ],
                serde_json::to_vec(&json!({
                    "path": request.url,
                    "request": body
                }))?,
            ))
        })
    }
}

#[derive(Debug)]
struct FirstBlockingTransport {
    calls: AtomicUsize,
    started: Arc<AtomicBool>,
    dropped: Arc<AtomicBool>,
}

#[derive(Debug)]
struct DropSignal(Arc<AtomicBool>);

impl Drop for DropSignal {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

impl Transport for FirstBlockingTransport {
    fn execute(&self, _request: TransportRequest) -> TransportFuture<'_> {
        if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            let started = Arc::clone(&self.started);
            let dropped = Arc::clone(&self.dropped);
            Box::pin(async move {
                started.store(true, Ordering::SeqCst);
                let _drop_signal = DropSignal(dropped);
                std::future::pending().await
            })
        } else {
            Box::pin(async move {
                Ok(TransportResponse::new(
                    200,
                    [
                        ("content-type".into(), "application/json".into()),
                        (PROTOCOL_VERSION_HEADER.into(), PROTOCOL_VERSION.into()),
                    ],
                    b"{}".to_vec(),
                ))
            })
        }
    }
}

#[derive(Debug)]
struct CountingTransport {
    active: Arc<AtomicUsize>,
    peak: Arc<AtomicUsize>,
}

#[derive(Debug)]
struct GateTransport {
    active: Arc<AtomicUsize>,
    peak: Arc<AtomicUsize>,
    gate: Arc<Semaphore>,
}

#[derive(Debug)]
struct ActiveCall {
    active: Arc<AtomicUsize>,
}

impl Drop for ActiveCall {
    fn drop(&mut self) {
        self.active.fetch_sub(1, Ordering::SeqCst);
    }
}

impl Transport for GateTransport {
    fn execute(&self, _request: TransportRequest) -> TransportFuture<'_> {
        let active = Arc::clone(&self.active);
        let peak = Arc::clone(&self.peak);
        let gate = Arc::clone(&self.gate);
        Box::pin(async move {
            let current = active.fetch_add(1, Ordering::SeqCst) + 1;
            peak.fetch_max(current, Ordering::SeqCst);
            let _active = ActiveCall { active };
            gate.acquire().await.unwrap().forget();
            Ok(TransportResponse::new(
                200,
                [
                    ("content-type".into(), "application/json".into()),
                    (PROTOCOL_VERSION_HEADER.into(), PROTOCOL_VERSION.into()),
                ],
                b"{}".to_vec(),
            ))
        })
    }
}

impl Transport for CountingTransport {
    fn execute(&self, _request: TransportRequest) -> TransportFuture<'_> {
        let active = Arc::clone(&self.active);
        let peak = Arc::clone(&self.peak);
        Box::pin(async move {
            let current = active.fetch_add(1, Ordering::SeqCst) + 1;
            peak.fetch_max(current, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(25)).await;
            active.fetch_sub(1, Ordering::SeqCst);
            Ok(TransportResponse::new(
                200,
                [
                    ("content-type".into(), "application/json".into()),
                    (PROTOCOL_VERSION_HEADER.into(), PROTOCOL_VERSION.into()),
                ],
                b"{}".to_vec(),
            ))
        })
    }
}

fn server() -> CogniviumMcpServer {
    server_with_transport(Arc::new(EchoTransport), Duration::from_secs(1))
}

fn server_with_transport(
    transport: Arc<dyn Transport>,
    request_timeout: Duration,
) -> CogniviumMcpServer {
    server_with_limits(transport, request_timeout, 4)
}

fn server_with_limits(
    transport: Arc<dyn Transport>,
    request_timeout: Duration,
    max_concurrent_requests: usize,
) -> CogniviumMcpServer {
    server_with_result_limit(
        transport,
        request_timeout,
        max_concurrent_requests,
        64 * 1024,
    )
}

fn server_with_result_limit(
    transport: Arc<dyn Transport>,
    request_timeout: Duration,
    max_concurrent_requests: usize,
    max_result_bytes: usize,
) -> CogniviumMcpServer {
    let client_config = ClientConfig::builder("http://127.0.0.1:8080", "secret-token")
        .allow_insecure_loopback(true)
        .build()
        .unwrap();
    let config = McpConfig {
        client: client_config.clone(),
        enabled_tools: BTreeSet::from([
            "cognivium_query".to_owned(),
            "cognivium_ingest".to_owned(),
        ]),
        request_timeout,
        eof_drain_timeout: Duration::from_millis(100),
        max_result_bytes,
        max_message_bytes: 64 * 1024,
        max_json_depth: 16,
        max_json_nodes: 1024,
        max_concurrent_requests,
        approval_broker: ApprovalBroker::deny(),
    };
    let client = Client::with_transport(client_config, transport).unwrap();
    CogniviumMcpServer::new(CogniviumAdapter::new(client), &config)
}

async fn serve_stdio(io: tokio::io::DuplexStream, server: CogniviumMcpServer) {
    let (read, write) = tokio::io::split(io);
    let connection = server.connection_lifetime();
    server
        .serve((
            StrictJsonLineReader::new(read, 64 * 1024, 16, 1024, connection),
            write,
        ))
        .await
        .unwrap()
        .waiting()
        .await
        .unwrap();
}

// Preserve the historical plain-byte reader's recovery contract. Production
// now uses strict predecode and cancels malformed frames; these two legacy
// tests do not certify the production strict entry point.
async fn serve_byte_stdio(io: tokio::io::DuplexStream, server: CogniviumMcpServer) {
    let (read, write) = tokio::io::split(io);
    let connection = server.connection_lifetime();
    server
        .serve((BoundedLineReader::new(read, 64 * 1024, connection), write))
        .await
        .unwrap()
        .waiting()
        .await
        .unwrap();
}

#[tokio::test]
async fn result_limit_applies_to_the_complete_mcp_tool_result() {
    let request_body = json!({"cypher": "RETURN 1"});
    let upstream_value = json!({
        "path": "http://127.0.0.1:8080/v1/query",
        "request": request_body
    });
    let business_json_bytes = serde_json::to_vec(&upstream_value).unwrap().len();
    let (server_io, client_io) = tokio::io::duplex(32 * 1024);
    let task = tokio::spawn(async move {
        serve_stdio(
            server_io,
            server_with_result_limit(
                Arc::new(EchoTransport),
                Duration::from_secs(1),
                1,
                business_json_bytes,
            ),
        )
        .await;
    });
    let (read, mut write) = tokio::io::split(client_io);
    let mut read = BufReader::new(read);
    let response = exchange(
        &mut write,
        &mut read,
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "_meta": meta(),
                "name": "cognivium_query",
                "arguments": {"request": request_body}
            }
        }),
    )
    .await;
    assert_eq!(
        response["result"]["structuredContent"]["error"]["code"],
        "RESULT_TOO_LARGE"
    );
    drop(write);
    drop(read);
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("server did not stop after result limit test")
        .unwrap();
}

fn meta() -> Value {
    json!({
        "io.modelcontextprotocol/protocolVersion": "2026-07-28",
        "io.modelcontextprotocol/clientCapabilities": {},
        "io.modelcontextprotocol/clientInfo": {
            "name": "cognivium-test-client",
            "version": "1.0.0"
        }
    })
}

async fn exchange(
    writer: &mut tokio::io::WriteHalf<tokio::io::DuplexStream>,
    reader: &mut BufReader<tokio::io::ReadHalf<tokio::io::DuplexStream>>,
    request: Value,
) -> Value {
    let mut encoded = serde_json::to_vec(&request).unwrap();
    encoded.push(b'\n');
    writer.write_all(&encoded).await.unwrap();
    writer.flush().await.unwrap();
    let mut line = String::new();
    tokio::time::timeout(Duration::from_secs(2), reader.read_line(&mut line))
        .await
        .expect("server response deadline exceeded")
        .unwrap();
    assert!(
        !line.is_empty(),
        "server closed before returning a response"
    );
    serde_json::from_str(&line).unwrap()
}

async fn send(writer: &mut tokio::io::WriteHalf<tokio::io::DuplexStream>, request: Value) {
    let mut encoded = serde_json::to_vec(&request).unwrap();
    encoded.push(b'\n');
    writer.write_all(&encoded).await.unwrap();
    writer.flush().await.unwrap();
}

const fn next_random(state: u64) -> u64 {
    state
        .wrapping_mul(6_364_136_223_846_793_005)
        .wrapping_add(1_442_695_040_888_963_407)
}

async fn wait_for_signal(signal: &AtomicBool, description: &str) {
    tokio::time::timeout(Duration::from_secs(2), async {
        while !signal.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect(description);
}

#[tokio::test]
async fn stdio_supports_discover_lists_reads_calls_and_rejects_missing_metadata() {
    let (server_io, client_io) = tokio::io::duplex(128 * 1024);
    let task = tokio::spawn(async move {
        serve_stdio(server_io, server()).await;
    });
    let (read, mut write) = tokio::io::split(client_io);
    let mut read = BufReader::new(read);

    let discover = exchange(
        &mut write,
        &mut read,
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "server/discover",
            "params": {"_meta": meta()}
        }),
    )
    .await;
    assert_eq!(discover["result"]["supportedVersions"][0], "2026-07-28");
    assert_eq!(
        discover["result"]["_meta"]["io.modelcontextprotocol/serverInfo"]["name"],
        "cognivium-mcp"
    );

    let tools = exchange(
        &mut write,
        &mut read,
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/list",
            "params": {"_meta": meta()}
        }),
    )
    .await;
    let names: Vec<&str> = tools["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["cognivium_query", "cognivium_ingest"]);

    let call = exchange(
        &mut write,
        &mut read,
        json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "_meta": meta(),
                "name": "cognivium_query",
                "arguments": {"request": {"cypher": "MATCH (n) RETURN n LIMIT 1"}}
            }
        }),
    )
    .await;
    assert_eq!(call["result"]["isError"], false);
    assert!(
        call["result"]["structuredContent"]["path"]
            .as_str()
            .unwrap()
            .ends_with("/v1/query")
    );

    let resource = exchange(
        &mut write,
        &mut read,
        json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "resources/read",
            "params": {
                "_meta": meta(),
                "uri": "cognivium://server/capabilities"
            }
        }),
    )
    .await;
    assert_eq!(
        resource["result"]["contents"][0]["mimeType"],
        "application/json"
    );

    let missing_meta = exchange(
        &mut write,
        &mut read,
        json!({"jsonrpc": "2.0", "id": 5, "method": "tools/list", "params": {}}),
    )
    .await;
    assert_eq!(missing_meta["error"]["code"], -32602);

    let disabled = exchange(
        &mut write,
        &mut read,
        json!({
            "jsonrpc": "2.0",
            "id": 6,
            "method": "tools/call",
            "params": {
                "_meta": meta(),
                "name": "cognivium_memory_search",
                "arguments": {"request": {}}
            }
        }),
    )
    .await;
    assert_eq!(disabled["error"]["code"], -32602);

    let missing_idempotency = exchange(
        &mut write,
        &mut read,
        json!({
            "jsonrpc": "2.0",
            "id": 7,
            "method": "tools/call",
            "params": {
                "_meta": meta(),
                "name": "cognivium_ingest",
                "arguments": {"request": {}}
            }
        }),
    )
    .await;
    assert_eq!(
        missing_idempotency["result"]["structuredContent"]["error"]["code"],
        "INVALID_REQUEST"
    );

    let health = exchange(
        &mut write,
        &mut read,
        json!({
            "jsonrpc": "2.0",
            "id": 8,
            "method": "resources/read",
            "params": {"_meta": meta(), "uri": "cognivium://server/health"}
        }),
    )
    .await;
    let health_text = health["result"]["contents"][0]["text"].as_str().unwrap();
    assert!(health_text.contains("/health/ready"));

    let schemas = exchange(
        &mut write,
        &mut read,
        json!({
            "jsonrpc": "2.0",
            "id": 9,
            "method": "resources/read",
            "params": {"_meta": meta(), "uri": "cognivium://server/tool-schemas"}
        }),
    )
    .await;
    let schemas_text = schemas["result"]["contents"][0]["text"].as_str().unwrap();
    assert!(schemas_text.contains("cognivium_query"));
    assert!(!schemas_text.contains("cognivium_memory_search"));

    drop(write);
    drop(read);
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("server did not stop after stdio EOF")
        .unwrap();
}

#[tokio::test]
async fn graph_rag_adapter_preserves_explicit_shared_work_budget() {
    let config = ClientConfig::builder("http://127.0.0.1:8080", "secret-token")
        .allow_insecure_loopback(true)
        .build()
        .unwrap();
    let adapter =
        CogniviumAdapter::new(Client::with_transport(config, Arc::new(EchoTransport)).unwrap());
    let request = json!({"query": "indexed", "max_candidates": 100, "max_index_work": 4096});
    let result = adapter.graph_rag(&request).await.unwrap();
    assert_eq!(result["request"], request);
    assert!(
        result["path"]
            .as_str()
            .unwrap()
            .ends_with("/v1/retrieval/graph-rag")
    );
}

#[tokio::test]
async fn tool_deadline_cancels_slow_upstream_without_partial_success() {
    let started = Arc::new(AtomicBool::new(false));
    let dropped = Arc::new(AtomicBool::new(false));
    let transport = Arc::new(FirstBlockingTransport {
        calls: AtomicUsize::new(0),
        started: Arc::clone(&started),
        dropped: Arc::clone(&dropped),
    });
    let (server_io, client_io) = tokio::io::duplex(32 * 1024);
    let task = tokio::spawn(async move {
        serve_stdio(
            server_io,
            server_with_limits(transport, Duration::from_millis(20), 1),
        )
        .await;
    });
    let (read, mut write) = tokio::io::split(client_io);
    let mut read = BufReader::new(read);
    let response = exchange(
        &mut write,
        &mut read,
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "_meta": meta(),
                "name": "cognivium_query",
                "arguments": {"request": {"cypher": "RETURN 1"}}
            }
        }),
    )
    .await;
    assert_eq!(
        response["result"]["structuredContent"]["error"]["code"],
        "DEADLINE_EXCEEDED"
    );
    assert_eq!(response["result"]["isError"], true);
    assert!(started.load(Ordering::SeqCst));
    assert!(dropped.load(Ordering::SeqCst));
    let probe = exchange(
        &mut write,
        &mut read,
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "_meta": meta(),
                "name": "cognivium_query",
                "arguments": {"request": {"cypher": "RETURN 1"}}
            }
        }),
    )
    .await;
    assert_eq!(probe["result"]["isError"], false);
    drop(write);
    drop(read);
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("server did not stop after deadline test")
        .unwrap();
}

#[tokio::test]
async fn explicit_cancel_stops_upstream_and_suppresses_cancelled_response() {
    let started = Arc::new(AtomicBool::new(false));
    let dropped = Arc::new(AtomicBool::new(false));
    let transport = Arc::new(FirstBlockingTransport {
        calls: AtomicUsize::new(0),
        started: Arc::clone(&started),
        dropped: Arc::clone(&dropped),
    });
    let (server_io, client_io) = tokio::io::duplex(32 * 1024);
    let task = tokio::spawn(async move {
        serve_stdio(
            server_io,
            server_with_limits(transport, Duration::from_secs(5), 1),
        )
        .await;
    });
    let (read, mut write) = tokio::io::split(client_io);
    let mut read = BufReader::new(read);
    send(
        &mut write,
        json!({
            "jsonrpc": "2.0",
            "id": 42,
            "method": "tools/call",
            "params": {
                "_meta": meta(),
                "name": "cognivium_query",
                "arguments": {"request": {"cypher": "RETURN 1"}}
            }
        }),
    )
    .await;
    wait_for_signal(&started, "upstream did not start before cancellation").await;
    send(
        &mut write,
        json!({
            "jsonrpc": "2.0",
            "method": "notifications/cancelled",
            "params": {"requestId": 42, "reason": "test cancellation"}
        }),
    )
    .await;
    wait_for_signal(&dropped, "cancel did not drop the upstream future").await;
    let response = exchange(
        &mut write,
        &mut read,
        json!({
            "jsonrpc": "2.0",
            "id": 43,
            "method": "tools/call",
            "params": {
                "_meta": meta(),
                "name": "cognivium_query",
                "arguments": {"request": {"cypher": "RETURN 1"}}
            }
        }),
    )
    .await;
    assert_eq!(response["id"], 43);
    assert_eq!(response["result"]["isError"], false);
    drop(write);
    drop(read);
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("server did not stop after cancellation test")
        .unwrap();
}

#[tokio::test]
async fn hard_admission_rejects_excess_and_recovers_all_capacity() {
    let active = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let gate = Arc::new(Semaphore::new(0));
    let transport = Arc::new(GateTransport {
        active: Arc::clone(&active),
        peak: Arc::clone(&peak),
        gate: Arc::clone(&gate),
    });
    let (server_io, client_io) = tokio::io::duplex(128 * 1024);
    let task = tokio::spawn(async move {
        serve_stdio(
            server_io,
            server_with_limits(transport, Duration::from_secs(2), 2),
        )
        .await;
    });
    let (read, mut write) = tokio::io::split(client_io);
    let mut read = BufReader::new(read);
    for id in 1..=8 {
        send(
            &mut write,
            json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": "tools/call",
                "params": {
                    "_meta": meta(),
                    "name": "cognivium_query",
                    "arguments": {"request": {"cypher": "RETURN 1"}}
                }
            }),
        )
        .await;
    }
    let mut ids = BTreeSet::new();
    for _ in 0..6 {
        let mut line = String::new();
        tokio::time::timeout(Duration::from_secs(2), read.read_line(&mut line))
            .await
            .expect("busy response deadline exceeded")
            .unwrap();
        let response: Value = serde_json::from_str(&line).unwrap();
        assert!(ids.insert(response["id"].as_u64().unwrap()));
        assert_eq!(response["result"]["isError"], true);
        assert_eq!(
            response["result"]["structuredContent"]["error"]["code"],
            "SERVER_BUSY"
        );
        assert_eq!(
            response["result"]["structuredContent"]["error"]["retryable"],
            true
        );
    }
    assert_eq!(active.load(Ordering::SeqCst), 2);
    assert_eq!(peak.load(Ordering::SeqCst), 2);
    gate.add_permits(2);
    for _ in 0..2 {
        let mut line = String::new();
        tokio::time::timeout(Duration::from_secs(2), read.read_line(&mut line))
            .await
            .expect("admitted response deadline exceeded")
            .unwrap();
        let response: Value = serde_json::from_str(&line).unwrap();
        assert!(ids.insert(response["id"].as_u64().unwrap()));
        assert_eq!(response["result"]["isError"], false);
    }
    assert_eq!(ids, (1..=8).collect());
    assert_eq!(active.load(Ordering::SeqCst), 0);

    gate.add_permits(1);
    let probe = exchange(
        &mut write,
        &mut read,
        json!({
            "jsonrpc": "2.0",
            "id": 9,
            "method": "tools/call",
            "params": {
                "_meta": meta(),
                "name": "cognivium_query",
                "arguments": {"request": {"cypher": "RETURN 1"}}
            }
        }),
    )
    .await;
    assert_eq!(probe["result"]["isError"], false);
    assert_eq!(active.load(Ordering::SeqCst), 0);
    drop(write);
    drop(read);
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("server did not stop after concurrency test")
        .unwrap();
}

#[tokio::test]
async fn dynamic_health_uses_the_same_hard_admission_slots() {
    let active = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let gate = Arc::new(Semaphore::new(0));
    let transport = Arc::new(GateTransport {
        active: Arc::clone(&active),
        peak: Arc::clone(&peak),
        gate: Arc::clone(&gate),
    });
    let (server_io, client_io) = tokio::io::duplex(64 * 1024);
    let task = tokio::spawn(async move {
        serve_stdio(
            server_io,
            server_with_limits(transport, Duration::from_secs(2), 1),
        )
        .await;
    });
    let (read, mut write) = tokio::io::split(client_io);
    let mut read = BufReader::new(read);
    send(
        &mut write,
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "_meta": meta(),
                "name": "cognivium_query",
                "arguments": {"request": {"cypher": "RETURN 1"}}
            }
        }),
    )
    .await;
    tokio::time::timeout(Duration::from_secs(2), async {
        while active.load(Ordering::SeqCst) != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("tool did not acquire the health admission slot");
    let busy = exchange(
        &mut write,
        &mut read,
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "resources/read",
            "params": {"_meta": meta(), "uri": "cognivium://server/health"}
        }),
    )
    .await;
    assert_eq!(busy["id"], 2);
    assert!(
        busy["error"]["message"]
            .as_str()
            .unwrap()
            .contains("server is busy")
    );

    gate.add_permits(1);
    let mut first = String::new();
    tokio::time::timeout(Duration::from_secs(2), read.read_line(&mut first))
        .await
        .expect("blocked tool response deadline exceeded")
        .unwrap();
    assert_eq!(serde_json::from_str::<Value>(&first).unwrap()["id"], 1);
    assert_eq!(active.load(Ordering::SeqCst), 0);

    gate.add_permits(1);
    let health = exchange(
        &mut write,
        &mut read,
        json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "resources/read",
            "params": {"_meta": meta(), "uri": "cognivium://server/health"}
        }),
    )
    .await;
    assert_eq!(health["id"], 3);
    assert_eq!(health["result"]["contents"][0]["text"], "{}");
    assert_eq!(peak.load(Ordering::SeqCst), 1);
    drop(write);
    drop(read);
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("server did not stop after health admission test")
        .unwrap();
}

#[tokio::test]
async fn malformed_json_and_utf8_are_ignored_without_poisoning_next_frame() {
    let (server_io, client_io) = tokio::io::duplex(32 * 1024);
    let task = tokio::spawn(async move {
        serve_byte_stdio(server_io, server()).await;
    });
    let (read, mut write) = tokio::io::split(client_io);
    let mut read = BufReader::new(read);
    write.write_all(b"{broken\n\xff\n").await.unwrap();
    write.flush().await.unwrap();
    let response = exchange(
        &mut write,
        &mut read,
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/list",
            "params": {"_meta": meta()}
        }),
    )
    .await;
    assert_eq!(response["id"], 1);
    assert!(response["result"]["tools"].is_array());
    drop(write);
    drop(read);
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("server did not stop after malformed frame test")
        .unwrap();
}

#[tokio::test]
async fn fragmented_adversarial_frames_preserve_every_valid_request() {
    const REQUESTS: u64 = 256;
    let (server_io, client_io) = tokio::io::duplex(64 * 1024);
    let task = tokio::spawn(async move {
        serve_byte_stdio(server_io, server()).await;
    });
    let (read, mut write) = tokio::io::split(client_io);
    let mut read = BufReader::new(read);
    let mut stream = Vec::new();
    for id in 1..=REQUESTS {
        match id % 4 {
            0 => stream.extend_from_slice(b"{broken\n"),
            1 => stream.extend_from_slice(b"\xff\n"),
            2 => stream.extend_from_slice(b"{\"jsonrpc\":\n"),
            _ => stream.extend_from_slice(b"not-json\n"),
        }
        serde_json::to_writer(
            &mut stream,
            &json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": "tools/list",
                "params": {"_meta": meta()}
            }),
        )
        .unwrap();
        stream.push(b'\n');
    }
    let writer = tokio::spawn(async move {
        let mut state = 0x6d63_702d_7374_6469_u64;
        let mut offset = 0usize;
        while offset < stream.len() {
            state = next_random(state);
            let chunk = usize::try_from((state >> 32) % 31 + 1).unwrap();
            let end = (offset + chunk).min(stream.len());
            write.write_all(&stream[offset..end]).await.unwrap();
            offset = end;
            if state & 7 == 0 {
                tokio::task::yield_now().await;
            }
        }
        write.flush().await.unwrap();
        write
    });

    let ids = tokio::time::timeout(Duration::from_secs(10), async {
        let mut ids = BTreeSet::new();
        for _ in 0..REQUESTS {
            let mut line = String::new();
            read.read_line(&mut line).await.unwrap();
            assert!(!line.is_empty());
            let response: Value = serde_json::from_str(&line).unwrap();
            assert!(response["result"]["tools"].is_array());
            assert!(ids.insert(response["id"].as_u64().unwrap()));
        }
        ids
    })
    .await
    .expect("fragmentation corpus response deadline exceeded");
    assert_eq!(ids, (1..=REQUESTS).collect());
    drop(writer.await.unwrap());
    drop(read);
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("server did not stop after fragmentation corpus")
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn burst_pressure_is_bounded_and_the_connection_recovers() {
    const REQUESTS: u64 = 2_048;
    const MAX_CONCURRENT: usize = 8;
    let active = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let transport = Arc::new(CountingTransport {
        active: Arc::clone(&active),
        peak: Arc::clone(&peak),
    });
    let (server_io, client_io) = tokio::io::duplex(64 * 1024);
    let task = tokio::spawn(async move {
        serve_stdio(
            server_io,
            server_with_limits(transport, Duration::from_secs(2), MAX_CONCURRENT),
        )
        .await;
    });
    let (read, mut write) = tokio::io::split(client_io);
    let mut read = BufReader::new(read);
    let writer = tokio::spawn(async move {
        for id in 1..=REQUESTS {
            send(
                &mut write,
                json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "method": "tools/call",
                    "params": {
                        "_meta": meta(),
                        "name": "cognivium_query",
                        "arguments": {"request": {"cypher": "RETURN 1"}}
                    }
                }),
            )
            .await;
        }
        write
    });

    let (ids, succeeded, busy) = tokio::time::timeout(Duration::from_secs(15), async {
        let mut ids = BTreeSet::new();
        let mut succeeded = 0usize;
        let mut busy = 0usize;
        for _ in 0..REQUESTS {
            let mut line = String::new();
            read.read_line(&mut line).await.unwrap();
            assert!(!line.is_empty());
            let response: Value = serde_json::from_str(&line).unwrap();
            assert!(ids.insert(response["id"].as_u64().unwrap()));
            if response["result"]["isError"] == false {
                succeeded += 1;
            } else {
                assert_eq!(
                    response["result"]["structuredContent"]["error"]["code"],
                    "SERVER_BUSY"
                );
                busy += 1;
            }
        }
        (ids, succeeded, busy)
    })
    .await
    .expect("burst pressure response deadline exceeded");
    let mut write = writer.await.unwrap();
    assert_eq!(ids, (1..=REQUESTS).collect());
    assert!(succeeded > 0);
    assert!(busy > 0);
    assert!(peak.load(Ordering::SeqCst) <= MAX_CONCURRENT);
    assert_eq!(active.load(Ordering::SeqCst), 0);

    tokio::time::sleep(Duration::from_millis(10)).await;
    let probe = exchange(
        &mut write,
        &mut read,
        json!({
            "jsonrpc": "2.0",
            "id": REQUESTS + 1,
            "method": "tools/call",
            "params": {
                "_meta": meta(),
                "name": "cognivium_query",
                "arguments": {"request": {"cypher": "RETURN 1"}}
            }
        }),
    )
    .await;
    assert_eq!(probe["result"]["isError"], false);
    drop(write);
    drop(read);
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("server did not stop after burst pressure")
        .unwrap();
}

#[tokio::test]
async fn normal_input_eof_drains_an_inflight_response_within_grace() {
    let active = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let transport = Arc::new(CountingTransport {
        active: Arc::clone(&active),
        peak: Arc::clone(&peak),
    });
    let (server_io, client_io) = tokio::io::duplex(32 * 1024);
    let task = tokio::spawn(async move {
        serve_stdio(
            server_io,
            server_with_limits(transport, Duration::from_secs(1), 1),
        )
        .await;
    });
    let (read, mut write) = tokio::io::split(client_io);
    let mut read = BufReader::new(read);
    send(
        &mut write,
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "_meta": meta(),
                "name": "cognivium_query",
                "arguments": {"request": {"cypher": "RETURN 1"}}
            }
        }),
    )
    .await;
    tokio::time::timeout(Duration::from_secs(2), async {
        while active.load(Ordering::SeqCst) != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("upstream did not start before normal input EOF");

    drop(write);
    let mut line = String::new();
    tokio::time::timeout(Duration::from_secs(2), read.read_line(&mut line))
        .await
        .expect("normal EOF drain did not return the in-flight response")
        .unwrap();
    let response: Value = serde_json::from_str(&line).unwrap();
    assert_eq!(response["id"], 1);
    assert_eq!(response["result"]["isError"], false);
    assert_eq!(active.load(Ordering::SeqCst), 0);
    assert_eq!(peak.load(Ordering::SeqCst), 1);

    drop(read);
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("server did not stop after normal EOF drain")
        .unwrap();
}

#[tokio::test]
async fn slow_nonreading_client_disconnect_does_not_hang_server() {
    let started = Arc::new(AtomicBool::new(false));
    let dropped = Arc::new(AtomicBool::new(false));
    let transport = Arc::new(FirstBlockingTransport {
        calls: AtomicUsize::new(0),
        started: Arc::clone(&started),
        dropped: Arc::clone(&dropped),
    });
    let (server_io, client_io) = tokio::io::duplex(512);
    let task = tokio::spawn(async move {
        serve_stdio(
            server_io,
            server_with_limits(transport, Duration::from_secs(5), 1),
        )
        .await;
    });
    let (unread_responses, mut write) = tokio::io::split(client_io);
    send(
        &mut write,
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "_meta": meta(),
                "name": "cognivium_query",
                "arguments": {"request": {"cypher": "RETURN 1"}}
            }
        }),
    )
    .await;
    wait_for_signal(&started, "upstream did not start before disconnect").await;
    for id in 1..=20 {
        send(
            &mut write,
            json!({
                "jsonrpc": "2.0",
                "id": id + 1,
                "method": "tools/list",
                "params": {"_meta": meta()}
            }),
        )
        .await;
    }
    tokio::time::sleep(Duration::from_millis(20)).await;
    drop(write);
    drop(unread_responses);
    wait_for_signal(&dropped, "disconnect did not drop the upstream future").await;
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("server hung after slow client disconnected")
        .unwrap();
}
