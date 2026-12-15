//! Actual daemon, loopback authorization, opt-in configuration and restart.
use std::fs::{self, File};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use cognivium_file_lock::{FileLockMode, OwnedFileLock};
use cogniviumdb::{Database, DatabaseConfig};
use rustix::process::{Pid, Signal, kill_process};
use serde_json::Value;

fn command(action: &str, database: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_cogniviumd"));
    command
        .env_clear()
        .env("ORT_DISABLE_TELEMETRY", "1")
        .args([action, "--data-dir"])
        .arg(database)
        .stdin(Stdio::null());
    for name in ["TMPDIR", "LD_LIBRARY_PATH"] {
        if let Some(value) = std::env::var_os(name) {
            command.env(name, value);
        }
    }
    command
}

fn fixture() -> PathBuf {
    // Keep process logs and exact on-disk outputs, including on test failure.
    // TMPDIR is the caller's persistent evidence directory.
    let root = tempfile::tempdir().unwrap().keep();
    drop(Database::open(DatabaseConfig::new(root.join("data"))).unwrap());
    println!("background purge E2E evidence: {}", root.display());
    root
}

fn tree(root: &Path, id: u64, age: u64) -> PathBuf {
    let path = root.join("data/index-artifacts/quarantine").join(format!(
        "q-{}-g-{id:020}-{}-t-{age:020}",
        "a".repeat(64),
        "b".repeat(16)
    ));
    fs::create_dir(&path).unwrap();
    fs::write(path.join("data"), b"bytes").unwrap();
    path
}

struct Server {
    child: Child,
    address: SocketAddr,
    log: PathBuf,
}

impl Server {
    fn start(root: &Path, label: &str, automatic: bool, shorter_grace: bool) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        let log = root.join(format!("{label}.log"));
        let output = File::create_new(&log).unwrap();
        let mut command = command("serve", &root.join("data"));
        command.args([
            "--listen",
            &address.to_string(),
            "--api-keys",
            "purge-system=system,purge-tenant=tenant",
            "--index-maintenance-interval-ms",
            if automatic { "10" } else { "0" },
        ]);
        command
            .env("COGNIVIUM_ARTIFACT_PURGE_ENABLED", "true")
            .env("COGNIVIUM_ARTIFACT_PURGE_WINDOW_CANDIDATES", "7")
            .env("COGNIVIUM_ARTIFACT_PURGE_BATCH_LIMIT", "2")
            .env("COGNIVIUM_ARTIFACT_PURGE_CYCLE_INTERVAL_MILLIS", "1000");
        if shorter_grace {
            command.args(["--artifact-purge-grace-seconds", "3600"]);
        }
        let child = command
            .stdout(output.try_clone().unwrap())
            .stderr(output)
            .spawn()
            .unwrap();
        let mut server = Self {
            child,
            address,
            log,
        };
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            assert!(
                server.child.try_wait().unwrap().is_none(),
                "daemon exited; log {}",
                server.log.display()
            );
            let mut bytes = Vec::new();
            File::open(&server.log)
                .unwrap()
                .take(2 * 1024 * 1024)
                .read_to_end(&mut bytes)
                .unwrap();
            let own_listener = bytes.split(|byte| *byte == b'\n').any(|line| {
                serde_json::from_slice::<Value>(line).is_ok_and(|event| {
                    event["target"] == "cogniviumd"
                        && event["fields"]["message"] == "CogniviumDB is listening"
                        && event["fields"]["address"] == address.to_string()
                })
            });
            if own_listener
                && server
                    .request("GET", "/health/ready", "purge-system")
                    .is_some_and(|(status, _)| status == 200)
            {
                break;
            }
            assert!(Instant::now() < deadline, "owned daemon readiness timeout");
            std::thread::sleep(Duration::from_millis(20));
        }
        server
    }

    fn request(&self, method: &str, path: &str, token: &str) -> Option<(u16, Value)> {
        let mut stream =
            TcpStream::connect_timeout(&self.address, Duration::from_millis(500)).ok()?;
        stream.set_read_timeout(Some(Duration::from_secs(5))).ok()?;
        stream
            .set_write_timeout(Some(Duration::from_secs(5)))
            .ok()?;
        write!(stream, "{method} {path} HTTP/1.1\r\nHost: {}\r\nAuthorization: Bearer {token}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n", self.address).ok()?;
        let mut bytes = Vec::new();
        stream
            .take(2 * 1024 * 1024 + 1)
            .read_to_end(&mut bytes)
            .ok()?;
        if bytes.len() > 2 * 1024 * 1024 {
            return None;
        }
        let output = std::str::from_utf8(&bytes).ok()?;
        let (head, body) = output.split_once("\r\n\r\n")?;
        let status = head.split_whitespace().nth(1)?.parse().ok()?;
        Some((status, serde_json::from_str(body).ok()?))
    }

    fn stop(mut self) {
        kill_process(Pid::from_child(&self.child), Signal::TERM).unwrap();
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                assert!(status.success(), "daemon shutdown failed: {status}");
                return;
            }
            assert!(Instant::now() < deadline, "daemon shutdown timeout");
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[test]
fn real_http_maintenance_enforces_auth_preserves_default_grace_and_restarts_with_explicit_policy() {
    let root = fixture();
    let old = tree(&root, 1, 100);
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let recent = tree(&root, 2, now - 2 * 86_400_000);
    let server = Server::start(&root, "default-grace", false, false);
    assert_eq!(
        server
            .request("POST", "/v1/indexes/maintenance/run", "missing")
            .unwrap()
            .0,
        401
    );
    assert_eq!(
        server
            .request("POST", "/v1/indexes/maintenance/run", "purge-tenant")
            .unwrap()
            .0,
        403
    );
    assert!(old.join("data").is_file());
    for _ in 0..500 {
        let (status, response) = server
            .request("POST", "/v1/indexes/maintenance/run", "purge-system")
            .unwrap();
        assert_eq!(status, 200, "{response}");
        assert_eq!(response["attempted"], false);
        assert_eq!(response["success"], true);
        if server.request("GET", "/metrics", "purge-system").unwrap().1["index_quarantine_purged_total"]
            == 1
        {
            break;
        }
    }
    assert!(!old.exists());
    assert_eq!(fs::read(recent.join("data")).unwrap(), b"bytes");
    let (_, metrics) = server.request("GET", "/metrics", "purge-system").unwrap();
    assert_eq!(metrics["commit_seq"], 0);
    assert_eq!(metrics["index_quarantine_purged_total"], 1);
    assert_eq!(metrics["index_quarantine_purged_bytes_total"], 5);
    server.stop();
    let server = Server::start(&root, "explicit-grace-restart", false, true);
    for _ in 0..500 {
        let (status, response) = server
            .request("POST", "/v1/indexes/maintenance/run", "purge-system")
            .unwrap();
        assert_eq!(status, 200, "{response}");
        if server.request("GET", "/metrics", "purge-system").unwrap().1["index_quarantine_purged_total"]
            == 1
        {
            break;
        }
    }
    assert!(!recent.exists());
    let (_, metrics) = server.request("GET", "/metrics", "purge-system").unwrap();
    assert_eq!(metrics["commit_seq"], 0);
    assert_eq!(metrics["index_quarantine_purged_total"], 1);
    assert_eq!(metrics["index_quarantine_purged_bytes_total"], 5);
    server.stop();
}

#[test]
fn actual_serial_daemon_worker_defers_busy_candidates_and_retries_after_release() {
    let root = fixture();
    let paths = (1..=30).map(|id| tree(&root, id, 100)).collect::<Vec<_>>();
    let lease =
        OwnedFileLock::try_acquire(File::open(&paths[0]).unwrap(), FileLockMode::Shared).unwrap();
    let server = Server::start(&root, "automatic-busy", true, false);
    let deadline = Instant::now() + Duration::from_secs(30);
    while paths[1..].iter().any(|path| path.exists()) {
        assert!(
            Instant::now() < deadline,
            "busy candidate blocked later daemon batches"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(paths[0].join("data").is_file());
    drop(lease);
    while paths[0].exists() {
        assert!(
            Instant::now() < deadline,
            "next cycle did not retry released generation"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    // Physical rmdir precedes the final receipt; poll actual metrics, not existence.
    loop {
        let (_, metrics) = server.request("GET", "/metrics", "purge-system").unwrap();
        if metrics["index_quarantine_purged_total"] == 30 {
            assert_eq!(metrics["index_quarantine_purged_bytes_total"], 150);
            assert!(
                metrics["index_artifact_physical_pending_total"]
                    .as_u64()
                    .unwrap()
                    >= 1
            );
            assert_eq!(metrics["commit_seq"], 0);
            break;
        }
        assert!(Instant::now() < deadline, "final receipt not credited");
        std::thread::sleep(Duration::from_millis(20));
    }
    server.stop();
}

#[test]
fn invalid_environment_policy_fails_before_creating_a_database() {
    let root = tempfile::tempdir().unwrap().keep();
    let database = root.join("must-not-exist");
    let output = command("verify", &database)
        .env("COGNIVIUM_ARTIFACT_PURGE_GRACE_SECONDS", "3599")
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("background artifact purge policy"));
    assert!(!database.exists());
}
