use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use cognivium_credentials::BearerCredential;
use serde_json::{Value, json};

use super::http::Http;

const MAXIMUM_PROCESS_OUTPUT_BYTES: usize = 2 * 1024 * 1024;

#[derive(Debug)]
pub(crate) struct Programs {
    pub(crate) daemon: PathBuf,
    pub(crate) mcp: PathBuf,
}

impl Programs {
    pub(crate) fn from_environment() -> Self {
        Self {
            daemon: executable("COGNIVIUM_SIGNED_E2E_DAEMON_BIN"),
            mcp: executable("COGNIVIUM_SIGNED_E2E_MCP_BIN"),
        }
    }
}

fn executable(variable: &str) -> PathBuf {
    let path = PathBuf::from(std::env::var_os(variable).expect("explicit production executable"));
    assert!(path.is_absolute() && !path.is_symlink() && path.is_file());
    assert_ne!(
        fs::metadata(&path)
            .expect("production executable metadata")
            .permissions()
            .mode()
            & 0o111,
        0
    );
    assert_eq!(path.canonicalize().expect("canonical executable"), path);
    path
}

#[derive(Debug)]
pub(crate) struct Daemon {
    child: Child,
    log_path: PathBuf,
}

impl Daemon {
    pub(crate) fn start(
        program: &Path,
        data_dir: &Path,
        trust_file: &Path,
        address: std::net::SocketAddr,
        log_path: PathBuf,
    ) -> Self {
        let output = private_output(&log_path);
        let child = Command::new(program)
            .args(["serve", "--data-dir"])
            .arg(data_dir)
            .arg("--listen")
            .arg(address.to_string())
            .arg("--signed-token-trust-file")
            .arg(trust_file)
            .args([
                "--authorization-reload-interval-ms",
                "250",
                "--index-maintenance-interval-ms",
                "0",
            ])
            .env_remove("COGNIVIUM_API_KEYS")
            .env_remove("COGNIVIUM_API_KEYS_FILE")
            .env_remove("COGNIVIUM_SIGNED_TOKEN_TRUST_FILE")
            .stdout(output.try_clone().expect("clone private daemon log"))
            .stderr(output)
            .spawn()
            .expect("start production daemon");
        Self { child, log_path }
    }

    pub(crate) async fn ready(&mut self, http: &Http) {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            assert!(
                self.child.try_wait().expect("poll daemon").is_none(),
                "production daemon exited before readiness"
            );
            if http.health_status().await == Some(reqwest::StatusCode::OK) {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "production daemon readiness deadline"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    pub(crate) async fn stop(mut self) -> String {
        let status = Command::new("kill")
            .arg("-TERM")
            .arg(self.child.id().to_string())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .expect("signal production daemon");
        assert!(status.success());
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if let Some(status) = self.child.try_wait().expect("wait for production daemon") {
                assert!(status.success(), "production daemon shutdown failed");
                break;
            }
            assert!(
                Instant::now() < deadline,
                "production daemon shutdown deadline"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        read_capped(File::open(&self.log_path).expect("open daemon log"))
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        if self.child.try_wait().ok().flatten().is_none() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

#[derive(Debug)]
pub(crate) struct McpOutput {
    pub(crate) response: Value,
    pub(crate) public_output: String,
}

pub(crate) fn run_mcp(
    program: &Path,
    base_url: &str,
    tool: &str,
    grant_file: &Path,
    main_token: &BearerCredential,
    arguments: Value,
) -> McpOutput {
    let request = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {
            "name": tool,
            "arguments": arguments,
            "_meta": {
                "io.modelcontextprotocol/protocolVersion": "2026-07-28",
                "io.modelcontextprotocol/clientCapabilities": {},
                "io.modelcontextprotocol/clientInfo": {
                    "name": "signed-governance-production-e2e",
                    "version": "1"
                }
            }
        }
    });
    let mut child = Command::new(program)
        .args([
            "--base-url",
            base_url,
            "--allow-insecure-loopback",
            "--tools",
            tool,
            "--approval-grants-file",
        ])
        .arg(grant_file)
        .args([
            "--request-timeout-ms",
            "10000",
            "--eof-drain-timeout-ms",
            "2000",
            "--max-result-bytes",
            "2097152",
        ])
        .env("COGNIVIUM_API_TOKEN", main_token.expose())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("start production MCP process");
    let mut encoded = serde_json::to_vec(&request).expect("serialize MCP call");
    encoded.push(b'\n');
    child
        .stdin
        .take()
        .expect("MCP stdin")
        .write_all(&encoded)
        .expect("write MCP request");
    encoded.fill(0);

    let stdout = child.stdout.take().expect("MCP stdout");
    let stderr = child.stderr.take().expect("MCP stderr");
    let stdout = thread::spawn(move || read_capped(stdout));
    let stderr = thread::spawn(move || read_capped(stderr));
    let deadline = Instant::now() + Duration::from_secs(30);
    let status = loop {
        if let Some(status) = child.try_wait().expect("poll MCP process") {
            break status;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("production MCP process deadline");
        }
        thread::sleep(Duration::from_millis(10));
    };
    assert!(status.success(), "production MCP process failed");
    let stdout = stdout.join().expect("MCP stdout reader");
    let stderr = stderr.join().expect("MCP stderr reader");
    let response: Value = serde_json::from_str(stdout.trim()).expect("single MCP JSON response");
    let public_output = format!("{stdout}\n{stderr}");
    McpOutput {
        response,
        public_output,
    }
}

fn private_output(path: &Path) -> File {
    OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .expect("create private process log")
}

fn read_capped(mut input: impl Read) -> String {
    let mut bytes = Vec::new();
    input
        .by_ref()
        .take((MAXIMUM_PROCESS_OUTPUT_BYTES + 1) as u64)
        .read_to_end(&mut bytes)
        .expect("read process output");
    assert!(
        bytes.len() <= MAXIMUM_PROCESS_OUTPUT_BYTES,
        "process output exceeded its byte boundary"
    );
    String::from_utf8(bytes).expect("process output is UTF-8")
}
