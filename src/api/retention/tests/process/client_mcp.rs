//! Explicit actual Rust Client -> HTTP and MCP process -> Client -> daemon E2E.
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

use cognivium_client::{
    Client, ClientConfig, RetentionGenerationsRequest, RetentionLifecycleState,
    RetentionReadRequest, encode_retention_continuation,
};
use serde_json::{Value, json};

use super::{Daemon, fixture};

mod catch_up;
mod reclamation;
mod scrub;
mod switch;
mod write;

fn client(base: &str, token: &str) -> Client {
    Client::new(
        ClientConfig::builder(base, token)
            .allow_insecure_loopback(true)
            .request_timeout(Duration::from_secs(5))
            .max_response_bytes(131072)
            .build()
            .unwrap(),
    )
    .unwrap()
}

fn call(id: u64, name: &str, arguments: Value) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "method": "tools/call", "params": {
        "name": name, "arguments": arguments,
        "_meta": {"io.modelcontextprotocol/protocolVersion": "2026-07-28",
                  "io.modelcontextprotocol/clientCapabilities": {},
                  "io.modelcontextprotocol/clientInfo": {"name": "actual-retention-read-client", "version": "1"}}
    }})
}

async fn mcp(
    program: &Path,
    root: &Path,
    base: &str,
    token: &str,
    tools: Option<&str>,
    requests: &[Value],
    ordinal: u8,
) -> Vec<Value> {
    let frames = requests
        .iter()
        .map(|request| serde_json::to_vec(request).unwrap())
        .collect::<Vec<_>>();
    let (success, responses) =
        mcp_frames(program, root, base, token, tools, &frames, ordinal).await;
    assert!(
        success,
        "MCP process failed; inspect retained process evidence"
    );
    assert_eq!(responses.len(), requests.len());
    responses
}

async fn mcp_frames(
    program: &Path,
    root: &Path,
    base: &str,
    token: &str,
    tools: Option<&str>,
    frames: &[Vec<u8>],
    ordinal: u8,
) -> (bool, Vec<Value>) {
    let input = root.join(format!("mcp-read-{ordinal}.input.jsonl"));
    let output = root.join(format!("mcp-read-{ordinal}.output.jsonl"));
    let log = root.join(format!("mcp-read-{ordinal}.log"));
    let mut file = std::fs::File::create(&input).unwrap();
    for frame in frames {
        file.write_all(frame).unwrap();
        file.write_all(b"\n").unwrap();
    }
    file.sync_all().unwrap();
    drop(file);
    let mut command = Command::new(program);
    command.args(["--base-url", base, "--allow-insecure-loopback"]);
    if let Some(tools) = tools {
        command.args(["--tools", tools]);
    }
    let child = command
        .env("COGNIVIUM_API_TOKEN", token)
        .stdin(std::fs::File::open(&input).unwrap())
        .stdout(std::fs::File::create(&output).unwrap())
        .stderr(std::fs::File::create(&log).unwrap())
        .spawn()
        .unwrap();
    let mut child = Daemon {
        child,
        log,
        log_handle: None,
    };
    let started = Instant::now();
    let success = loop {
        if let Some(status) = child.child.try_wait().unwrap() {
            break status.success();
        }
        assert!(
            started.elapsed() < Duration::from_secs(15),
            "MCP failed to drain: {}",
            child.log.display()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert!(std::fs::metadata(&output).unwrap().len() <= 64 * 1024);
    let bytes = std::fs::read(&output).unwrap();
    let mut responses = bytes
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
        .map(|line| serde_json::from_slice::<Value>(line).unwrap())
        .collect::<Vec<_>>();
    responses.sort_by_key(|value| value["id"].as_u64().unwrap());
    (success, responses)
}

#[tokio::test]
#[ignore = "requires source-bound daemon and MCP binaries in explicit COGNIVIUM_RETENTION_READ_* environment"]
async fn actual_rust_client_and_mcp_read_replayed_catalog_and_fail_closed_after_restart() {
    let daemon = PathBuf::from(
        std::env::var_os("COGNIVIUM_RETENTION_READ_DAEMON").expect("source-bound daemon"),
    );
    let mcp_program =
        PathBuf::from(std::env::var_os("COGNIVIUM_RETENTION_READ_MCP").expect("source-bound MCP"));
    assert!(
        daemon.is_absolute()
            && daemon.is_file()
            && mcp_program.is_absolute()
            && mcp_program.is_file()
    );
    let (root, db) = fixture(3);
    drop(db);
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let base = format!("http://{address}");
    let readiness = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let mut first = Daemon::start(&daemon, root.path(), address, 3);
    first.ready(&readiness, &base).await;
    let sdk = client(&base, "read-key");
    let page = sdk
        .retention_generations(&RetentionGenerationsRequest {
            limit: 1,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(page.rows[0].generation, 1);
    assert_eq!(page.revision, 3);
    let token = encode_retention_continuation(&page.continuation.unwrap()).unwrap();
    let next = sdk
        .retention_generations(&RetentionGenerationsRequest {
            continuation: Some(token.clone()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(
        next.rows
            .iter()
            .map(|row| row.generation)
            .collect::<Vec<_>>(),
        [2, 3]
    );
    assert!(next.continuation.is_none());
    assert_eq!(
        sdk.retention_generation(3, RetentionReadRequest::default())
            .await
            .unwrap()
            .generation,
        3
    );
    assert_eq!(
        sdk.retention_health(RetentionReadRequest::default())
            .await
            .unwrap()
            .total_generations,
        3
    );
    assert_eq!(
        client(&base, "tenant-owner")
            .retention_health(RetentionReadRequest::default())
            .await
            .unwrap_err()
            .server()
            .unwrap()
            .status,
        403
    );
    let empty = sdk
        .retention_generations(&RetentionGenerationsRequest {
            state: Some(RetentionLifecycleState::Retired),
            maximum_examined: 1,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(empty.rows.is_empty() && empty.continuation.is_some());

    let tools =
        "cognivium_retention_generations,cognivium_retention_generation,cognivium_retention_health";
    let responses = mcp(
        &mcp_program,
        root.path(),
        &base,
        "read-key",
        Some(tools),
        &[
            call(
                1,
                "cognivium_retention_generations",
                json!({"continuation": token.clone()}),
            ),
            call(
                2,
                "cognivium_retention_generation",
                json!({"generation": "3"}),
            ),
            call(3, "cognivium_retention_health", json!({})),
        ],
        1,
    )
    .await;
    assert_eq!(
        responses[0]["result"]["structuredContent"]["rows"][0]["generation"],
        "2"
    );
    assert_eq!(
        responses[0]["result"]["structuredContent"]["rows"][1]["generation"],
        "3"
    );
    assert_eq!(
        responses[1]["result"]["structuredContent"]["generation"],
        "3"
    );
    assert_eq!(
        responses[2]["result"]["structuredContent"]["catalog_revision"],
        "3"
    );
    let disabled = mcp(
        &mcp_program,
        root.path(),
        &base,
        "read-key",
        None,
        &[call(4, "cognivium_retention_health", json!({}))],
        2,
    )
    .await;
    assert_eq!(disabled[0]["error"]["code"], -32602);
    let denied = mcp(
        &mcp_program,
        root.path(),
        &base,
        "tenant-owner",
        Some(tools),
        &[call(5, "cognivium_retention_health", json!({}))],
        3,
    )
    .await;
    assert_eq!(
        denied[0]["result"]["structuredContent"]["error"]["code"],
        "FORBIDDEN"
    );
    first.stop().await;
    drop(first);
    let mut second = Daemon::start(&daemon, root.path(), address, 4);
    second.ready(&readiness, &base).await;
    let stale = sdk
        .retention_generations(&RetentionGenerationsRequest {
            continuation: Some(token.clone()),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(stale.server().unwrap().code, "RETENTION_CATALOG_CURSOR");
    let stale = mcp(
        &mcp_program,
        root.path(),
        &base,
        "read-key",
        Some(tools),
        &[call(
            6,
            "cognivium_retention_generations",
            json!({"continuation": token}),
        )],
        4,
    )
    .await;
    assert_eq!(
        stale[0]["result"]["structuredContent"]["error"]["code"],
        "RETENTION_CATALOG_CURSOR"
    );
    assert_eq!(
        stale[0]["result"]["structuredContent"]["error"]["retryable"],
        false
    );
    assert_eq!(
        sdk.retention_health(RetentionReadRequest::default())
            .await
            .unwrap()
            .catalog_revision,
        3
    );
    second.stop().await;
}
