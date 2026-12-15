use std::fs;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::os::unix::fs::{PermissionsExt, symlink};
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, SystemTime};

use cognivium_mcp::approval::{ApprovalRequestDigest, DELETION_HOLD_ESTABLISH_TOOL};
use serde_json::{Value, json};

const MAIN_TOKEN: &str = "process-main-private-token";
const APPROVAL_TOKEN: &str = "process-approval-private-token";
const REFERENCE: &str = "cogap_0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const DELETION_ID: &str = "deletion:00000000000000000001:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const PRIVATE_REASON: &str = "private-process-legal-reason";

fn binary() -> std::path::PathBuf {
    std::env::var_os("COGNIVIUM_MCP_PROCESS_BIN")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| std::path::PathBuf::from(env!("CARGO_BIN_EXE_cognivium-mcp")))
}

fn persistent_root() -> tempfile::TempDir {
    fs::create_dir_all("target/mcp-approval-process").unwrap();
    tempfile::Builder::new()
        .prefix("run.")
        .tempdir_in("target/mcp-approval-process")
        .unwrap()
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

fn read_http_request(mut stream: &TcpStream) -> Vec<u8> {
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut request = Vec::new();
    let mut buffer = [0_u8; 4096];
    let header_end = loop {
        let read = stream.read(&mut buffer).unwrap();
        assert!(read > 0, "HTTP request ended before its header");
        request.extend_from_slice(&buffer[..read]);
        assert!(
            request.len() <= 64 * 1024,
            "HTTP request header is oversized"
        );
        if let Some(position) = request.windows(4).position(|window| window == b"\r\n\r\n") {
            break position + 4;
        }
    };
    let headers = std::str::from_utf8(&request[..header_end]).unwrap();
    let content_length = headers
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse::<usize>().unwrap())
        })
        .unwrap_or(0);
    assert!(content_length <= 64 * 1024);
    while request.len() - header_end < content_length {
        let read = stream.read(&mut buffer).unwrap();
        assert!(read > 0, "HTTP request ended before its body");
        request.extend_from_slice(&buffer[..read]);
    }
    request
}

fn serve_once(listener: TcpListener) -> thread::JoinHandle<Vec<u8>> {
    thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let request = read_http_request(&stream);
        let body = br#"{"id":"hold-transition","version":2,"commit_seq":9,"trace_id":"trace","idempotent_replay":false}"#;
        write!(
            stream,
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\nx-cognivium-protocol-version: 1\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
            body.len()
        )
        .unwrap();
        stream.write_all(body).unwrap();
        request
    })
}

fn write_grant(root: &std::path::Path, request: &Value) -> std::path::PathBuf {
    let timestamp = now();
    let path = root.join("approval-grants.json");
    let grant = json!({
        "schema": "cognivium.mcp-approval-grants.v1",
        "grants": [{
            "reference": REFERENCE,
            "tool": DELETION_HOLD_ESTABLISH_TOOL,
            "deletion_id": DELETION_ID,
            "request_digest": ApprovalRequestDigest::for_value(request).unwrap().encode(),
            "not_before_unix_seconds": timestamp.saturating_sub(1),
            "expires_at_unix_seconds": timestamp + 60,
            "approval_bearer_token": APPROVAL_TOKEN,
        }]
    });
    fs::write(&path, serde_json::to_vec(&grant).unwrap()).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
    path.canonicalize().unwrap()
}

fn check_config(grant: &std::path::Path) -> std::process::Output {
    Command::new(binary())
        .args([
            "--base-url",
            "https://db.example",
            "--tools",
            DELETION_HOLD_ESTABLISH_TOOL,
            "--approval-grants-file",
        ])
        .arg(grant)
        .arg("--check-config")
        .env("COGNIVIUM_API_TOKEN", MAIN_TOKEN)
        .output()
        .unwrap()
}

#[test]
fn actual_mcp_process_loads_private_grant_and_sends_two_distinct_bearers() {
    let root = persistent_root();
    let request = json!({
        "source": "legal.case.v1",
        "reason": PRIVATE_REASON,
        "expected_revision": 1,
        "expected_revision_commit_seq": 8
    });
    let grant = write_grant(root.path(), &request);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let oracle = serve_once(listener);
    let call = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {
            "name": DELETION_HOLD_ESTABLISH_TOOL,
            "arguments": {
                "deletion_id": DELETION_ID,
                "request": request,
                "approval_reference": REFERENCE
            },
            "_meta": {
                "io.modelcontextprotocol/protocolVersion": "2026-07-28",
                "io.modelcontextprotocol/clientCapabilities": {},
                "io.modelcontextprotocol/clientInfo": {"name": "approval-process", "version": "1"}
            }
        }
    });
    let mut child = Command::new(binary())
        .args([
            "--base-url",
            &format!("http://{address}"),
            "--allow-insecure-loopback",
            "--tools",
            DELETION_HOLD_ESTABLISH_TOOL,
            "--approval-grants-file",
        ])
        .arg(&grant)
        .env("COGNIVIUM_API_TOKEN", MAIN_TOKEN)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut encoded = serde_json::to_vec(&call).unwrap();
    encoded.push(b'\n');
    child.stdin.take().unwrap().write_all(&encoded).unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success());

    let response: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(response["result"]["structuredContent"]["commit_seq"], 9);
    let observed = oracle.join().unwrap();
    let observed_text = String::from_utf8(observed.clone()).unwrap();
    let lower = observed_text.to_ascii_lowercase();
    assert!(lower.contains(&format!("authorization: bearer {MAIN_TOKEN}")));
    assert!(lower.contains(&format!(
        "x-cognivium-approval-authorization: bearer {APPROVAL_TOKEN}"
    )));
    assert!(observed_text.starts_with(
        "POST /v1/resources/deletions/deletion:00000000000000000001:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/hold/establish "
    ));
    let body = observed
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .map(|position| &observed[position + 4..])
        .unwrap();
    assert_eq!(serde_json::from_slice::<Value>(body).unwrap(), request);

    let public_output = [output.stdout, output.stderr].concat();
    let public_output = String::from_utf8(public_output).unwrap();
    for private in [
        MAIN_TOKEN,
        APPROVAL_TOKEN,
        REFERENCE,
        PRIVATE_REASON,
        grant.to_str().unwrap(),
    ] {
        assert!(!public_output.contains(private));
    }
}

#[test]
fn actual_mcp_process_rejects_non_private_and_linked_grants_without_disclosure() {
    let root = persistent_root();
    let request = json!({
        "source": "legal.case.v1",
        "reason": PRIVATE_REASON,
        "expected_revision": 1,
        "expected_revision_commit_seq": 8
    });
    let grant = write_grant(root.path(), &request);
    fs::set_permissions(&grant, fs::Permissions::from_mode(0o644)).unwrap();
    let wrong_mode = check_config(&grant);
    assert!(!wrong_mode.status.success());
    assert!(wrong_mode.stdout.is_empty());

    fs::set_permissions(&grant, fs::Permissions::from_mode(0o600)).unwrap();
    let link = root.path().join("linked-grants.json");
    symlink(&grant, &link).unwrap();
    let linked = check_config(&link);
    assert!(!linked.status.success());
    assert!(linked.stdout.is_empty());

    let public_output = [wrong_mode.stderr, linked.stderr].concat();
    let public_output = String::from_utf8(public_output).unwrap();
    assert!(public_output.contains("ApprovalConfigurationError"));
    assert!(public_output.contains("Source"));
    for private in [
        MAIN_TOKEN,
        APPROVAL_TOKEN,
        REFERENCE,
        PRIVATE_REASON,
        grant.to_str().unwrap(),
        link.to_str().unwrap(),
    ] {
        assert!(!public_output.contains(private));
    }
}
