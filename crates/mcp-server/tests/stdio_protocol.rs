use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use cognivium_client::{
    Client, ClientConfig, PROTOCOL_VERSION, PROTOCOL_VERSION_HEADER, Transport, TransportFuture,
    TransportRequest, TransportResponse,
};
use cognivium_mcp::{BoundedLineReader, CogniviumAdapter, CogniviumMcpServer, McpConfig};
use rmcp::ServiceExt;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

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
struct SlowTransport;

impl Transport for SlowTransport {
    fn execute(&self, _request: TransportRequest) -> TransportFuture<'_> {
        Box::pin(async move {
            tokio::time::sleep(Duration::from_secs(10)).await;
            unreachable!("the MCP deadline must cancel the upstream future")
        })
    }
}

#[derive(Debug)]
struct CountingTransport {
    active: Arc<AtomicUsize>,
    peak: Arc<AtomicUsize>,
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
        max_result_bytes,
        max_message_bytes: 64 * 1024,
        max_json_depth: 16,
        max_json_nodes: 1024,
        max_concurrent_requests,
    };
    let client = Client::with_transport(client_config, transport);
    CogniviumMcpServer::new(CogniviumAdapter::new(client), &config)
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
        let (read, write) = tokio::io::split(server_io);
        server_with_result_limit(
            Arc::new(EchoTransport),
            Duration::from_secs(1),
            1,
            business_json_bytes,
        )
        .serve((BoundedLineReader::new(read, 64 * 1024), write))
        .await
        .unwrap()
        .waiting()
        .await
        .unwrap();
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

#[tokio::test]
async fn stdio_supports_discover_lists_reads_calls_and_rejects_missing_metadata() {
    let (server_io, client_io) = tokio::io::duplex(128 * 1024);
    let task = tokio::spawn(async move {
        let (read, write) = tokio::io::split(server_io);
        server()
            .serve((BoundedLineReader::new(read, 64 * 1024), write))
            .await
            .unwrap()
            .waiting()
            .await
            .unwrap();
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
async fn tool_deadline_cancels_slow_upstream_without_partial_success() {
    let (server_io, client_io) = tokio::io::duplex(32 * 1024);
    let task = tokio::spawn(async move {
        let (read, write) = tokio::io::split(server_io);
        server_with_transport(Arc::new(SlowTransport), Duration::from_millis(20))
            .serve((BoundedLineReader::new(read, 64 * 1024), write))
            .await
            .unwrap()
            .waiting()
            .await
            .unwrap();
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
    drop(write);
    drop(read);
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("server did not stop after deadline test")
        .unwrap();
}

#[tokio::test]
async fn explicit_cancel_stops_upstream_and_suppresses_cancelled_response() {
    let (server_io, client_io) = tokio::io::duplex(32 * 1024);
    let task = tokio::spawn(async move {
        let (read, write) = tokio::io::split(server_io);
        server_with_transport(Arc::new(SlowTransport), Duration::from_secs(5))
            .serve((BoundedLineReader::new(read, 64 * 1024), write))
            .await
            .unwrap()
            .waiting()
            .await
            .unwrap();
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
    send(
        &mut write,
        json!({
            "jsonrpc": "2.0",
            "method": "notifications/cancelled",
            "params": {"requestId": 42, "reason": "test cancellation"}
        }),
    )
    .await;
    send(
        &mut write,
        json!({
            "jsonrpc": "2.0",
            "id": 43,
            "method": "tools/list",
            "params": {"_meta": meta()}
        }),
    )
    .await;

    let mut ids = Vec::new();
    while !ids.contains(&Some(43)) {
        let mut line = String::new();
        tokio::time::timeout(Duration::from_secs(2), read.read_line(&mut line))
            .await
            .expect("server response deadline exceeded")
            .unwrap();
        assert!(!line.is_empty());
        let response: Value = serde_json::from_str(&line).unwrap();
        ids.push(response["id"].as_u64());
    }
    assert!(!ids.contains(&Some(42)));
    drop(write);
    drop(read);
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("server did not stop after cancellation test")
        .unwrap();
}

#[tokio::test]
async fn concurrency_governor_bounds_parallel_upstream_calls() {
    let active = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let transport = Arc::new(CountingTransport {
        active: Arc::clone(&active),
        peak: Arc::clone(&peak),
    });
    let (server_io, client_io) = tokio::io::duplex(128 * 1024);
    let task = tokio::spawn(async move {
        let (read, write) = tokio::io::split(server_io);
        server_with_limits(transport, Duration::from_secs(2), 2)
            .serve((BoundedLineReader::new(read, 64 * 1024), write))
            .await
            .unwrap()
            .waiting()
            .await
            .unwrap();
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
    let mut completed = 0;
    while completed < 8 {
        let mut line = String::new();
        tokio::time::timeout(Duration::from_secs(2), read.read_line(&mut line))
            .await
            .expect("concurrent response deadline exceeded")
            .unwrap();
        let response: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(response["result"]["isError"], false);
        completed += 1;
    }
    assert_eq!(active.load(Ordering::SeqCst), 0);
    assert_eq!(peak.load(Ordering::SeqCst), 2);
    drop(write);
    drop(read);
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("server did not stop after concurrency test")
        .unwrap();
}

#[tokio::test]
async fn malformed_json_and_utf8_are_ignored_without_poisoning_next_frame() {
    let (server_io, client_io) = tokio::io::duplex(32 * 1024);
    let task = tokio::spawn(async move {
        let (read, write) = tokio::io::split(server_io);
        server()
            .serve((BoundedLineReader::new(read, 64 * 1024), write))
            .await
            .unwrap()
            .waiting()
            .await
            .unwrap();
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
async fn slow_nonreading_client_disconnect_does_not_hang_server() {
    let (server_io, client_io) = tokio::io::duplex(512);
    let task = tokio::spawn(async move {
        let (read, write) = tokio::io::split(server_io);
        server()
            .serve((BoundedLineReader::new(read, 64 * 1024), write))
            .await
            .unwrap()
            .waiting()
            .await
            .unwrap();
    });
    let (unread_responses, mut write) = tokio::io::split(client_io);
    for id in 1..=20 {
        send(
            &mut write,
            json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": "tools/list",
                "params": {"_meta": meta()}
            }),
        )
        .await;
    }
    tokio::time::sleep(Duration::from_millis(20)).await;
    drop(write);
    drop(unread_responses);
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("server hung after slow client disconnected")
        .unwrap();
}
