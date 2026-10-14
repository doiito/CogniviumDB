use std::ffi::OsString;
use std::fs::{File, OpenOptions};
use std::io::Read as _;
use std::net::{SocketAddr, TcpListener};
use std::os::unix::fs::OpenOptionsExt as _;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use rustix::process::{Pid, Signal, kill_process};

pub struct Daemon {
    child: Child,
    address: SocketAddr,
    log: PathBuf,
}

impl Daemon {
    pub fn start(root: &Path, address: SocketAddr, configuration: &Path, label: &str) -> Self {
        Self::start_with_paths(&root.join("data"), root, address, configuration, label)
    }

    pub fn start_with_paths(
        data_directory: &Path,
        log_directory: &Path,
        address: SocketAddr,
        configuration: &Path,
        label: &str,
    ) -> Self {
        let log = log_directory.join(format!("{label}.log"));
        let output = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&log)
            .expect("create daemon log");
        let mut command = Command::new(daemon_binary());
        command
            .env_clear()
            .env("ORT_DISABLE_TELEMETRY", "1")
            .args(["serve", "--data-dir"])
            .arg(data_directory)
            .args(["--listen", &address.to_string()])
            .args(["--oidc-authorization-file"])
            .arg(configuration)
            .args(["--authorization-reload-interval-ms", "250"])
            .args(["--index-maintenance-interval-ms", "0"])
            .stdin(Stdio::null())
            .stdout(output.try_clone().expect("clone daemon log"))
            .stderr(output);
        for name in ["LD_LIBRARY_PATH", "PATH"] {
            if let Some(value) = std::env::var_os(name) {
                command.env(name, value);
            }
        }
        let child = command.spawn().expect("start production daemon");
        Self {
            child,
            address,
            log,
        }
    }

    pub const fn address(&self) -> SocketAddr {
        self.address
    }

    pub fn log_path(&self) -> &Path {
        &self.log
    }

    pub fn pid(&self) -> u32 {
        self.child.id()
    }

    pub async fn wait_for_exit_check(&mut self) {
        assert!(
            self.child.try_wait().expect("inspect daemon").is_none(),
            "daemon exited early: {}",
            bounded_file(&self.log)
        );
    }

    pub fn stop(mut self) {
        kill_process(Pid::from_child(&self.child), Signal::TERM).expect("signal daemon");
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if let Some(status) = self.child.try_wait().expect("wait for daemon") {
                assert!(
                    status.success(),
                    "daemon shutdown failed: {status}; {}",
                    bounded_file(&self.log)
                );
                return;
            }
            assert!(Instant::now() < deadline, "daemon shutdown timed out");
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

pub fn available_address() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").expect("reserve loopback address");
    let address = listener.local_addr().expect("loopback address");
    drop(listener);
    address
}

pub fn bounded_file(path: &Path) -> String {
    let mut output = Vec::new();
    let _ = File::open(path).and_then(|file| file.take(2 * 1024 * 1024).read_to_end(&mut output));
    String::from_utf8_lossy(&output).into_owned()
}

fn daemon_binary() -> OsString {
    match std::env::var_os("COGNIVIUMD_BIN") {
        Some(path) => {
            let path = PathBuf::from(path);
            assert!(
                path.is_absolute() && path.is_file(),
                "invalid COGNIVIUMD_BIN"
            );
            path.into_os_string()
        }
        None => OsString::from(env!("CARGO_BIN_EXE_cogniviumd")),
    }
}
