//! Real process and bounded loopback transport helpers for the opt-in model gate.
use std::fs::{self, File};
use std::io::Read;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use cognivium_client::{Client, ClientConfig};
use cognivium_learned_sparse_fastembed::NATIVE_TELEMETRY_OPT_OUT;
use reqwest::{Method, StatusCode};
use rustix::process::{Pid, Signal, kill_process};
use serde::Serialize;
use serde_json::Value;

use super::fixture_config::PARENT_MEMORY_BYTES;

const STARTUP_LIMIT: Duration = Duration::from_secs(180);
const RESPONSE_LIMIT: usize = 4 * 1024 * 1024;
pub const OWNER_A: &str = "sparse-http-tenant-a-test-token";
pub const OWNER_B: &str = "sparse-http-tenant-b-test-token";
pub const SYSTEM: &str = "sparse-http-system-test-token";

pub fn command(action: &str) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_cogniviumd"));
    command
        .env_clear()
        .env(NATIVE_TELEMETRY_OPT_OUT, "1")
        .arg(action)
        .stdin(Stdio::null());
    for key in ["LD_LIBRARY_PATH", "TMPDIR"] {
        if let Some(value) = std::env::var_os(key) {
            command.env(key, value);
        }
    }
    command
}

#[test]
fn isolated_daemon_commands_explicitly_disable_native_telemetry() {
    use std::ffi::OsStr;

    for action in [
        "serve",
        "verify",
        "checkpoint",
        "checkpoint-range",
        "backup",
    ] {
        let command = command(action);
        let environment: Vec<_> = command.get_envs().collect();
        assert!(
            environment.contains(&(OsStr::new(NATIVE_TELEMETRY_OPT_OUT), Some(OsStr::new("1"))))
        );
        assert!(environment.iter().all(|(name, _)| {
            [NATIVE_TELEMETRY_OPT_OUT, "LD_LIBRARY_PATH", "TMPDIR"]
                .iter()
                .any(|allowed| *name == OsStr::new(allowed))
        }));
    }
}

pub fn configured_command(action: &str, database: &Path, configuration: &Path) -> Command {
    let mut command = command(action);
    command
        .arg("--data-dir")
        .arg(database)
        .arg("--process-retained-memory-bytes")
        .arg(PARENT_MEMORY_BYTES.to_string())
        .arg("--learned-sparse-config")
        .arg(configuration);
    command
}

fn read_bounded(path: &Path) -> Vec<u8> {
    let mut bytes = Vec::new();
    File::open(path)
        .unwrap()
        .take((RESPONSE_LIMIT + 1) as u64)
        .read_to_end(&mut bytes)
        .unwrap();
    assert!(bytes.len() <= RESPONSE_LIMIT, "oversized command output");
    bytes
}

fn listening_event(bytes: &[u8], address: &str) -> bool {
    bytes.split(|byte| *byte == b'\n').any(|line| {
        serde_json::from_slice::<Value>(line).is_ok_and(|value| {
            value["target"] == "cogniviumd"
                && value["fields"]["message"] == "CogniviumDB is listening"
                && value["fields"]["address"] == address
        })
    })
}

#[test]
fn listener_requires_the_owned_process_event_and_exact_address() {
    let valid = br#"{"target":"cogniviumd","fields":{"message":"CogniviumDB is listening","address":"127.0.0.1:18001"}}"#;
    assert!(listening_event(valid, "127.0.0.1:18001"));
    assert!(!listening_event(valid, "127.0.0.1:18002"));
    assert!(!listening_event(
        &valid[..valid.len() - 1],
        "127.0.0.1:18001"
    ));
    assert!(!listening_event(
        br#"{"status":"ready"}"#,
        "127.0.0.1:18001"
    ));
    assert!(!listening_event(br#"{"target":"other","fields":{"message":"CogniviumDB is listening","address":"127.0.0.1:18001"}}"#, "127.0.0.1:18001"));
}

pub struct Process {
    child: Child,
    output: PathBuf,
    errors: PathBuf,
}

impl Process {
    pub fn spawn(mut command: Command, root: &Path, name: &str) -> Self {
        let output = root.join(format!("{name}.stdout.log"));
        let errors = root.join(format!("{name}.stderr.log"));
        let child = command
            .stdout(File::create_new(&output).unwrap())
            .stderr(File::create_new(&errors).unwrap())
            .spawn()
            .unwrap();
        Self {
            child,
            output,
            errors,
        }
    }

    fn require_alive(&mut self) {
        assert!(
            self.child.try_wait().unwrap().is_none(),
            "daemon exited before readiness"
        );
    }

    pub fn success(mut self, limit: Duration) -> Vec<u8> {
        let deadline = Instant::now() + limit;
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                assert!(status.success(), "daemon command failed: {status}");
                return read_bounded(&self.output);
            }
            assert!(
                Instant::now() < deadline,
                "daemon command deadline exceeded"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    pub fn stop(mut self) {
        self.require_alive();
        kill_process(Pid::from_child(&self.child), Signal::TERM).unwrap();
        self.success(Duration::from_secs(30));
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        if !matches!(self.child.try_wait(), Ok(Some(_))) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
        if std::thread::panicking() {
            // The owning fixture retains the full logs. Limit diagnostics during unwind.
            for path in [&self.output, &self.errors] {
                let mut bytes = Vec::new();
                if let Ok(file) = File::open(path) {
                    let _ = file.take(64 * 1024).read_to_end(&mut bytes);
                }
                eprintln!("{}: {}", path.display(), String::from_utf8_lossy(&bytes));
            }
        }
    }
}

pub fn maintenance(command: Command, root: &Path, name: &str) -> Value {
    serde_json::from_slice(&Process::spawn(command, root, name).success(STARTUP_LIMIT)).unwrap()
}

pub struct Daemon {
    process: Process,
    http: reqwest::Client,
    base: String,
}

impl Daemon {
    pub async fn start(
        root: &Path,
        database: &Path,
        config: &Path,
        name: &str,
        env_config: bool,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let mut command = if env_config {
            let mut command = command("serve");
            command
                .arg("--data-dir")
                .arg(database)
                .arg("--process-retained-memory-bytes")
                .arg(PARENT_MEMORY_BYTES.to_string())
                .env("COGNIVIUM_LEARNED_SPARSE_CONFIG", config);
            command
        } else {
            let mut command = configured_command("serve", database, config);
            // A valid explicit path must win over a deliberately unusable environment path.
            command.env(
                "COGNIVIUM_LEARNED_SPARSE_CONFIG",
                root.join("missing-env.json"),
            );
            command
        };
        command.args(["--listen", &address.to_string()])
            .env("COGNIVIUM_INDEX_MAINTENANCE_INTERVAL_MS", "0")
            .env("COGNIVIUM_API_KEYS", format!(
                "{OWNER_A}=tenant-a|subject=sparse-a|roles=owner,{OWNER_B}=tenant-b|subject=sparse-b|roles=owner,{SYSTEM}=system|subject=sparse-system|roles=owner"
            ));
        drop(listener);
        let mut daemon = Self {
            process: Process::spawn(command, root, name),
            http: reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .connect_timeout(Duration::from_secs(2))
                .timeout(Duration::from_secs(30))
                .build()
                .unwrap(),
            base: format!("http://{address}"),
        };
        let deadline = Instant::now() + STARTUP_LIMIT;
        loop {
            daemon.process.require_alive();
            if listening_event(&read_bounded(&daemon.process.output), &address.to_string())
                && let Ok(response) = daemon
                    .http
                    .get(format!("{}/health/ready", daemon.base))
                    .timeout(Duration::from_secs(2))
                    .send()
                    .await
                && response.status() == StatusCode::OK
            {
                daemon.process.require_alive();
                break;
            }
            assert!(
                Instant::now() < deadline,
                "real-model daemon readiness deadline exceeded"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        daemon
    }

    pub fn sdk(&self, token: &str) -> Client {
        Client::new(
            ClientConfig::builder(&self.base, token)
                .allow_insecure_loopback(true)
                .request_timeout(Duration::from_secs(30))
                .max_response_bytes(RESPONSE_LIMIT)
                .build()
                .unwrap(),
        )
        .unwrap()
    }

    pub async fn post(
        &self,
        path: &str,
        token: &str,
        key: &str,
        body: &impl Serialize,
        status: u16,
    ) -> Value {
        let response = self
            .http
            .request(Method::POST, format!("{}{path}", self.base))
            .bearer_auth(token)
            .header("idempotency-key", key)
            .json(body)
            .send()
            .await
            .unwrap();
        response_json(response, path, status).await
    }

    pub async fn get(&self, path: &str, token: &str) -> Value {
        let response = self
            .http
            .get(format!("{}{path}", self.base))
            .bearer_auth(token)
            .send()
            .await
            .unwrap();
        response_json(response, path, 200).await
    }

    pub fn stop(self) {
        self.process.stop();
    }
}

async fn response_json(mut response: reqwest::Response, path: &str, status: u16) -> Value {
    let actual = response.status().as_u16();
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.unwrap() {
        assert!(
            chunk.len() <= RESPONSE_LIMIT - bytes.len(),
            "HTTP response exceeds fixture bound"
        );
        bytes.extend_from_slice(&chunk);
    }
    assert_eq!(
        actual,
        status,
        "HTTP {path}: {}",
        String::from_utf8_lossy(&bytes)
    );
    serde_json::from_slice(&bytes).unwrap()
}

pub fn write_configuration(path: &Path, bytes: &[u8]) {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    let mut file = fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(path)
        .unwrap();
    file.write_all(bytes).unwrap();
    file.sync_all().unwrap();
    File::open(path.parent().unwrap())
        .unwrap()
        .sync_all()
        .unwrap();
}
