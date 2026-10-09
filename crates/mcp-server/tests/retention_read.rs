use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use cognivium_client::{
    Client, ClientConfig, Transport, TransportFuture, TransportRequest, TransportResponse,
};
use cognivium_mcp::capabilities::{
    DEFAULT_TOOLS, RETENTION_GENERATION_TOOL, RETENTION_GENERATIONS_TOOL, RETENTION_HEALTH_TOOL,
};
use cognivium_mcp::{BoundedLineReader, CogniviumAdapter, CogniviumMcpServer, McpConfig};
use rmcp::ServiceExt;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

fn fixture() -> Value {
    serde_json::from_str(include_str!("../../../sdk/contract/v1-retention-read.json")).unwrap()
}

#[derive(Debug)]
struct Recording {
    status: u16,
    body: Value,
    requests: Mutex<Vec<TransportRequest>>,
}

impl Transport for Recording {
    fn execute(&self, request: TransportRequest) -> TransportFuture<'_> {
        self.requests.lock().unwrap().push(request);
        Box::pin(async move {
            Ok(TransportResponse::new(
                self.status,
                [
                    ("content-type".to_owned(), "application/json".to_owned()),
                    ("x-cognivium-protocol-version".to_owned(), "1".to_owned()),
                ],
                serde_json::to_vec(&self.body)?,
            ))
        })
    }
}

fn server(
    body: Value,
    status: u16,
    tools: &[&str],
    result_limit: usize,
) -> (CogniviumMcpServer, Arc<Recording>) {
    let observed = Arc::new(Recording {
        status,
        body,
        requests: Mutex::new(Vec::new()),
    });
    let client = ClientConfig::builder("https://db.example", "secret-token")
        .max_response_bytes(65536)
        .build()
        .unwrap();
    let config = McpConfig {
        client: client.clone(),
        enabled_tools: tools
            .iter()
            .map(ToString::to_string)
            .collect::<BTreeSet<_>>(),
        request_timeout: Duration::from_secs(1),
        eof_drain_timeout: Duration::from_millis(100),
        max_result_bytes: result_limit,
        max_message_bytes: 64 * 1024,
        max_json_depth: 16,
        max_json_nodes: 1024,
        max_concurrent_requests: 4,
    };
    (
        CogniviumMcpServer::new(
            CogniviumAdapter::new(Client::with_transport(client, observed.clone())),
            &config,
        ),
        observed,
    )
}

async fn call(server: CogniviumMcpServer, name: &str, arguments: Value) -> Value {
    let (server_io, client_io) = tokio::io::duplex(32 * 1024);
    let task = tokio::spawn(async move {
        let (read, write) = tokio::io::split(server_io);
        let connection = server.connection_lifetime();
        server
            .serve((BoundedLineReader::new(read, 64 * 1024, connection), write))
            .await
            .unwrap()
            .waiting()
            .await
            .unwrap();
    });
    let (read, mut write) = tokio::io::split(client_io);
    let request = json!({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {
        "name": name, "arguments": arguments,
        "_meta": {
            "io.modelcontextprotocol/protocolVersion": "2026-07-28",
            "io.modelcontextprotocol/clientCapabilities": {},
            "io.modelcontextprotocol/clientInfo": {"name": "retention-contract-client", "version": "1"}
        }
    }});
    let mut encoded = serde_json::to_vec(&request).unwrap();
    encoded.push(b'\n');
    write.write_all(&encoded).await.unwrap();
    write.flush().await.unwrap();
    let mut read = BufReader::new(read);
    let mut line = String::new();
    tokio::time::timeout(Duration::from_secs(2), read.read_line(&mut line))
        .await
        .unwrap()
        .unwrap();
    assert!(!line.is_empty());
    let response = serde_json::from_str(&line).unwrap();
    drop(write);
    drop(read);
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap();
    response
}

#[tokio::test]
async fn default_off_admin_tool_never_calls_upstream() {
    for name in [
        RETENTION_GENERATION_TOOL,
        RETENTION_GENERATIONS_TOOL,
        RETENTION_HEALTH_TOOL,
    ] {
        let (server, observed) = server(json!({}), 200, DEFAULT_TOOLS, 65536);
        let value = call(server, name, json!({})).await;
        assert_eq!(value["error"]["code"], -32602);
        assert!(observed.requests.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn exact_u64_generation_and_health_are_decimal_strings() {
    let (get, observed) = server(
        fixture()["metadata"].clone(),
        200,
        &[RETENTION_GENERATION_TOOL],
        65536,
    );
    let value = call(
        get,
        RETENTION_GENERATION_TOOL,
        json!({"generation": u64::MAX.to_string()}),
    )
    .await;
    let value = &value["result"]["structuredContent"];
    assert_eq!(value["generation"], u64::MAX.to_string());
    assert_eq!(value["target_seq"], u64::MAX.to_string());
    assert_eq!(value["artifact_bytes"], Value::Null);
    assert_eq!(value["has_failure"], false);
    {
        let requests = observed.requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert!(
            requests[0]
                .url
                .contains("/18446744073709551615?deadline_ms=1000")
        );
        assert!(requests[0].body.is_none());
        assert_eq!(requests[0].max_response_bytes, 2048);
    }
    let (health, _) = server(
        fixture()["health"].clone(),
        200,
        &[RETENTION_HEALTH_TOOL],
        65536,
    );
    let value = call(health, RETENTION_HEALTH_TOOL, json!({})).await;
    assert_eq!(
        value["result"]["structuredContent"]["catalog_revision"],
        u64::MAX.to_string()
    );
    assert_eq!(
        value["result"]["structuredContent"]["runtime_phase"],
        "unavailable"
    );
}

#[tokio::test]
async fn empty_page_keeps_continuation_opaque_and_preserves_exact_revision() {
    let (server, observed) = server(
        fixture()["empty_filtered_page"].clone(),
        200,
        &[RETENTION_GENERATIONS_TOOL],
        65536,
    );
    let value = call(
        server,
        RETENTION_GENERATIONS_TOOL,
        json!({"state": "retired", "maximum_examined": 1}),
    )
    .await;
    let value = &value["result"]["structuredContent"];
    assert_eq!(value["rows"], json!([]));
    assert_eq!(value["revision"], u64::MAX.to_string());
    assert_eq!(value["examined"], 1);
    let token = value["continuation"].as_str().unwrap();
    assert!(token.len() <= 512);
    let token: Value = serde_json::from_str(token).unwrap();
    assert_eq!(token["revision"].as_u64(), Some(u64::MAX));
    assert_eq!(token["after_generation"], 7);
    assert_eq!(observed.requests.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn invalid_arguments_cannot_inject_scope_or_origin_and_have_no_upstream_effect() {
    let invalid_get = [
        json!({"generation": 1}),
        json!({"generation": "01"}),
        json!({"generation": "0"}),
        json!({"generation": "1", "tenant": "system"}),
        json!({"generation": "1", "base_url": "https://other.example"}),
        json!({"generation": "18446744073709551616"}),
        json!({"generation": "1", "deadline_ms": 30001}),
    ];
    for args in invalid_get {
        let (server, observed) = server(json!({}), 200, &[RETENTION_GENERATION_TOOL], 65536);
        let value = call(server, RETENTION_GENERATION_TOOL, args).await;
        assert_eq!(
            value["result"]["structuredContent"]["error"]["code"],
            "INVALID_REQUEST"
        );
        assert!(observed.requests.lock().unwrap().is_empty());
    }
    for args in [
        json!({"limit": 0}),
        json!({"maximum_examined": 4097}),
        json!({"state": "invented"}),
        json!({"continuation": "x".repeat(513)}),
        json!({"subject": "admin"}),
    ] {
        let (server, observed) = server(json!({}), 200, &[RETENTION_GENERATIONS_TOOL], 65536);
        let value = call(server, RETENTION_GENERATIONS_TOOL, args).await;
        assert_eq!(
            value["result"]["structuredContent"]["error"]["code"],
            "INVALID_REQUEST"
        );
        assert!(observed.requests.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn upstream_cursor_conflict_is_safe_and_not_retried() {
    let mut error = fixture()["cursor_error"].clone();
    error["message"] = json!("sensitive physical database details");
    let (server, observed) = server(error, 409, &[RETENTION_GENERATIONS_TOOL], 65536);
    let response = call(server, RETENTION_GENERATIONS_TOOL, json!({})).await;
    let error = &response["result"]["structuredContent"]["error"];
    assert_eq!(error["code"], "RETENTION_CATALOG_CURSOR");
    assert_eq!(error["retryable"], false);
    assert_eq!(error["trace_id"], "retention-contract-trace");
    assert!(!response.to_string().contains("sensitive physical"));
    assert_eq!(observed.requests.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn malformed_typed_upstream_is_protocol_not_caller_error() {
    let (server, _) = server(
        json!({"runtime_phase": "invented"}),
        200,
        &[RETENTION_HEALTH_TOOL],
        65536,
    );
    let value = call(server, RETENTION_HEALTH_TOOL, json!({})).await;
    assert_eq!(
        value["result"]["structuredContent"]["error"]["code"],
        "UPSTREAM_PROTOCOL"
    );
}

#[tokio::test]
async fn complete_mcp_result_limit_still_covers_decimal_and_content_envelopes() {
    let (server, observed) = server(
        fixture()["metadata"].clone(),
        200,
        &[RETENTION_GENERATION_TOOL],
        128,
    );
    let value = call(
        server,
        RETENTION_GENERATION_TOOL,
        json!({"generation": u64::MAX.to_string()}),
    )
    .await;
    assert_eq!(
        value["result"]["structuredContent"]["error"]["code"],
        "RESULT_TOO_LARGE"
    );
    // The injected transport received a 2048-byte HTTP bound, not 128. The
    // refusal is after typed decode and complete MCP envelope construction.
    assert_eq!(
        observed.requests.lock().unwrap()[0].max_response_bytes,
        2048
    );
}
