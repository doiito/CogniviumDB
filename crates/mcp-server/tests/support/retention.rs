use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use cognivium_client::{
    Client, ClientConfig, Transport, TransportFuture, TransportRequest, TransportResponse,
};
use cognivium_mcp::approval::ApprovalBroker;
use cognivium_mcp::{CogniviumAdapter, CogniviumMcpServer, McpConfig, StrictJsonLineReader};
use rmcp::ServiceExt;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

#[derive(Debug)]
pub(crate) struct Recording {
    status: u16,
    body: Value,
    pub(crate) requests: Mutex<Vec<TransportRequest>>,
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

pub(crate) fn server(
    body: Value,
    status: u16,
    tools: &[&str],
    result_limit: usize,
) -> (CogniviumMcpServer, Arc<Recording>) {
    server_with_message_limit(body, status, tools, result_limit, 64 * 1024)
}

pub(crate) fn server_with_message_limit(
    body: Value,
    status: u16,
    tools: &[&str],
    result_limit: usize,
    message_limit: usize,
) -> (CogniviumMcpServer, Arc<Recording>) {
    server_with_approval(
        body,
        status,
        tools,
        result_limit,
        message_limit,
        ApprovalBroker::deny(),
    )
}

pub(crate) fn server_with_approval(
    body: Value,
    status: u16,
    tools: &[&str],
    result_limit: usize,
    message_limit: usize,
    approval_broker: ApprovalBroker,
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
        max_message_bytes: message_limit,
        max_json_depth: 16,
        max_json_nodes: 1024,
        max_concurrent_requests: 4,
        approval_broker,
    };
    (
        CogniviumMcpServer::new(
            CogniviumAdapter::new(Client::with_transport(client, observed.clone()).unwrap()),
            &config,
        ),
        observed,
    )
}

pub(crate) async fn call(server: CogniviumMcpServer, name: &str, arguments: Value) -> Value {
    call_with_message_limit(server, name, arguments, 64 * 1024).await
}

pub(crate) async fn call_with_message_limit(
    server: CogniviumMcpServer,
    name: &str,
    arguments: Value,
    message_limit: usize,
) -> Value {
    let (server_io, client_io) = tokio::io::duplex(32 * 1024);
    let task = tokio::spawn(async move {
        let (read, write) = tokio::io::split(server_io);
        let connection = server.connection_lifetime();
        server
            .serve((
                StrictJsonLineReader::new(read, message_limit, 16, 1024, connection),
                write,
            ))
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
