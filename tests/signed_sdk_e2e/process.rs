use std::fs::{self, File, OpenOptions};
use std::io::Read;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use super::http::Http;

const MAXIMUM_PROCESS_OUTPUT_BYTES: usize = 2 * 1024 * 1024;
const RUNNER_DEADLINE: Duration = Duration::from_secs(30);

#[derive(Debug)]
pub(crate) struct Programs {
    pub(crate) daemon: PathBuf,
    pub(crate) repository: PathBuf,
}

impl Programs {
    pub(crate) fn from_environment() -> Self {
        let daemon = executable("COGNIVIUM_SIGNED_SDK_E2E_DAEMON_BIN");
        let repository = PathBuf::from(".")
            .canonicalize()
            .expect("canonical repository root");
        Self { daemon, repository }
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
pub(crate) struct RunnerOutput {
    pub(crate) status: ExitStatus,
    pub(crate) stdout: String,
    pub(crate) stderr: String,
}

pub(crate) fn run_bounded(mut command: Command) -> RunnerOutput {
    command
        .env_remove("COGNIVIUM_CLIENT_E2E_TOKEN")
        .env_remove("COGNIVIUM_API_KEY")
        .env_remove("COGNIVIUM_API_TOKEN")
        .env_remove("COGNIVIUM_API_KEYS")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = command.spawn().expect("start signed SDK runner");
    let stdout = child.stdout.take().expect("runner stdout");
    let stderr = child.stderr.take().expect("runner stderr");
    let stdout = thread::spawn(move || read_capped(stdout));
    let stderr = thread::spawn(move || read_capped(stderr));
    let deadline = Instant::now() + RUNNER_DEADLINE;
    let status = loop {
        if let Some(status) = child.try_wait().expect("poll signed SDK runner") {
            break status;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("signed SDK runner exceeded its 30 second deadline");
        }
        thread::sleep(Duration::from_millis(10));
    };
    RunnerOutput {
        status,
        stdout: stdout.join().expect("runner stdout reader"),
        stderr: stderr.join().expect("runner stderr reader"),
    }
}

fn private_output(path: &Path) -> File {
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .expect("create private process output")
}

fn read_capped(mut reader: impl Read) -> String {
    let mut bytes = Vec::new();
    reader
        .by_ref()
        .take((MAXIMUM_PROCESS_OUTPUT_BYTES + 1) as u64)
        .read_to_end(&mut bytes)
        .expect("read bounded process output");
    assert!(
        bytes.len() <= MAXIMUM_PROCESS_OUTPUT_BYTES,
        "process output exceeded its byte boundary"
    );
    String::from_utf8(bytes).expect("process output is UTF-8")
}
