//! Real daemon process, HTTP and restart verification. Not a performance gate.
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use reqwest::Client;

use super::{KEYS, fixture, token_uri};

mod build;
mod catch_up;
mod client_mcp;
mod diagnostics;
mod reclamation;
mod scrub;
mod sdk_languages;
mod sdk_native_languages;
mod switch;
mod write;

struct Daemon {
    child: Child,
    log: PathBuf,
    log_handle: Option<std::fs::File>,
}

impl Daemon {
    fn start(program: &Path, root: &Path, address: std::net::SocketAddr, run: u8) -> Self {
        Self::start_with_keys(program, root, address, run, KEYS)
    }

    fn start_with_keys(
        program: &Path,
        root: &Path,
        address: std::net::SocketAddr,
        run: u8,
        keys: &str,
    ) -> Self {
        let log = root.join(format!("retention-read-daemon-{run}.log"));
        use std::os::unix::fs::OpenOptionsExt;
        let stdout = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&log)
            .unwrap();
        let log_handle = stdout.try_clone().unwrap();
        let child = Command::new(program)
            .args(["serve", "--data-dir"])
            .arg(root)
            .arg("--listen")
            .arg(address.to_string())
            .env("COGNIVIUM_API_KEYS", keys)
            .env("COGNIVIUM_INDEX_MAINTENANCE_INTERVAL_MS", "0")
            .stdout(stdout.try_clone().unwrap())
            .stderr(stdout)
            .spawn()
            .unwrap();
        Self {
            child,
            log,
            log_handle: Some(log_handle),
        }
    }

    async fn ready(&mut self, client: &Client, base: &str) {
        let started = std::time::Instant::now();
        loop {
            assert!(
                self.child.try_wait().unwrap().is_none(),
                "daemon stopped before readiness: {}",
                self.log.display()
            );
            if let Ok(response) = client.get(format!("{base}/health/ready")).send().await
                && response.status() == reqwest::StatusCode::OK
            {
                return;
            }
            assert!(
                started.elapsed() < Duration::from_secs(60),
                "daemon not ready: {}",
                self.log.display()
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn stop(&mut self) {
        assert!(
            Command::new("kill")
                .arg("-TERM")
                .arg(self.child.id().to_string())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .unwrap()
                .success()
        );
        let started = std::time::Instant::now();
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                assert!(
                    status.success(),
                    "daemon shutdown failed: {}",
                    self.log.display()
                );
                return;
            }
            assert!(
                started.elapsed() < Duration::from_secs(30),
                "daemon shutdown deadline"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        if self.child.try_wait().ok().flatten().is_none() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
        if std::thread::panicking()
            && let Some(log) = &self.log_handle
        {
            diagnostics::preserve_daemon_log(log);
        }
    }
}

async fn read(client: &Client, base: &str, path: &str) -> serde_json::Value {
    let response = client
        .get(format!("{base}{path}"))
        .bearer_auth("read-key")
        .send()
        .await;
    diagnostics::json(response, "read", 131072).await
}

#[tokio::test]
#[ignore = "requires a Cargo-source-bound daemon in COGNIVIUM_RETENTION_READ_DAEMON"]
async fn actual_daemon_serves_replayed_catalog_and_rejects_prior_process_cursor() {
    let program = PathBuf::from(
        std::env::var_os("COGNIVIUM_RETENTION_READ_DAEMON").expect("explicit source-bound daemon"),
    );
    assert!(program.is_absolute() && program.is_file());
    let (root, db) = fixture(3);
    drop(db);
    // Ephemeral port selected locally; bind failure remains a failure, no
    // hidden reruns or fixed public port/server reuse.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let base = format!("http://{address}");
    let client = Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let mut first = Daemon::start(&program, root.path(), address, 1);
    first.ready(&client, &base).await;
    let page = read(&client, &base, "/v1/retention/generations?limit=1").await;
    assert_eq!(page["rows"][0]["generation"], 1);
    assert_eq!(page["revision"], 3);
    let next_uri = token_uri(&page["continuation"], "&limit=2");
    let next = client
        .get(format!("{base}{next_uri}"))
        .bearer_auth("read-key")
        .send()
        .await
        .unwrap();
    assert_eq!(next.status(), reqwest::StatusCode::OK);
    let next: serde_json::Value = next.json().await.unwrap();
    assert_eq!(next["rows"][0]["generation"], 2);
    assert_eq!(next["rows"][1]["generation"], 3);
    assert_eq!(next["continuation"], serde_json::Value::Null);
    let metadata = read(&client, &base, "/v1/retention/generations/3").await;
    assert_eq!(metadata["generation"], 3);
    assert!(metadata.get("provider_config").is_none());
    let health = read(&client, &base, "/v1/retention/health").await;
    assert_eq!(health["total_generations"], 3);
    assert_eq!(health["building"], 3);
    let denied = client
        .get(format!("{base}/v1/retention/generations/not-an-id"))
        .bearer_auth("tenant-owner")
        .send()
        .await
        .unwrap();
    assert_eq!(denied.status(), reqwest::StatusCode::FORBIDDEN);
    first.stop().await;
    drop(first);
    let mut second = Daemon::start(&program, root.path(), address, 2);
    second.ready(&client, &base).await;
    let stale = client
        .get(format!("{base}{}", token_uri(&page["continuation"], "")))
        .bearer_auth("read-key")
        .send()
        .await
        .unwrap();
    assert_eq!(stale.status(), reqwest::StatusCode::CONFLICT);
    let stale: serde_json::Value = stale.json().await.unwrap();
    assert_eq!(stale["code"], "RETENTION_CATALOG_CURSOR");
    assert_eq!(
        read(&client, &base, "/v1/retention/health").await["catalog_revision"],
        3
    );
    second.stop().await;
}
