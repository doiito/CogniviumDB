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
    child: Option<Child>,
    log: PathBuf,
}

impl Daemon {
    pub fn start(
        root: &Path,
        address: SocketAddr,
        tls_configuration: &Path,
        api_keys: &Path,
    ) -> Self {
        Self::start_named(root, address, tls_configuration, api_keys, "cogniviumd.log")
    }

    pub fn start_named(
        root: &Path,
        address: SocketAddr,
        tls_configuration: &Path,
        api_keys: &Path,
        log_name: &str,
    ) -> Self {
        Self::start_configured(root, address, tls_configuration, api_keys, None, log_name)
    }

    #[allow(dead_code)] // This shared helper is used by grpc_tls_process only.
    pub fn start_secured(
        root: &Path,
        address: SocketAddr,
        tls_configuration: &Path,
        api_keys: &Path,
        security_anchor_control: &Path,
    ) -> Self {
        Self::start_configured(
            root,
            address,
            tls_configuration,
            api_keys,
            Some(security_anchor_control),
            "cogniviumd.log",
        )
    }

    fn start_configured(
        root: &Path,
        address: SocketAddr,
        tls_configuration: &Path,
        api_keys: &Path,
        security_anchor_control: Option<&Path>,
        log_name: &str,
    ) -> Self {
        assert!(!log_name.is_empty() && !log_name.contains('/'));
        let log = root.join(log_name);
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
            .arg(root.join("data"))
            .args(["--listen", &address.to_string()])
            .args(["--api-keys-file"])
            .arg(api_keys)
            .args(["--authorization-reload-interval-ms", "250"])
            .args(["--tls-config-file"])
            .arg(tls_configuration)
            .args(["--tls-reload-interval-ms", "250"])
            .args(["--index-maintenance-interval-ms", "0"])
            .stdin(Stdio::null())
            .stdout(output.try_clone().expect("clone daemon log"))
            .stderr(output);
        if let Some(path) = security_anchor_control {
            command.arg("--security-anchor-control-file").arg(path);
        }
        for name in ["LD_LIBRARY_PATH", "PATH"] {
            if let Some(value) = std::env::var_os(name) {
                command.env(name, value);
            }
        }
        let child = command.spawn().expect("start CogniviumDB daemon");
        Self {
            child: Some(child),
            log,
        }
    }

    pub fn assert_running(&mut self) {
        let child = self.child.as_mut().expect("daemon has not been stopped");
        assert!(
            child.try_wait().expect("inspect daemon").is_none(),
            "daemon exited early: {}",
            self.log_text()
        );
    }

    #[allow(dead_code)]
    pub fn check_running(&mut self) -> Result<(), String> {
        let child = self
            .child
            .as_mut()
            .ok_or_else(|| "daemon has already stopped".to_owned())?;
        match child.try_wait() {
            Ok(None) => Ok(()),
            Ok(Some(status)) => Err(format!(
                "daemon exited early with {status}: {}",
                self.log_text()
            )),
            Err(error) => Err(format!("inspect daemon process: {error}")),
        }
    }

    #[allow(dead_code)]
    pub fn pid(&self) -> u32 {
        self.child
            .as_ref()
            .expect("daemon has not been stopped")
            .id()
    }

    pub fn stop(&mut self) {
        let result = self.try_stop();
        assert!(
            result.is_ok(),
            "daemon shutdown failed: {result:?}; {}",
            self.log_text()
        );
    }

    /// Keep ownership until successful wait, including signal/deadline errors.
    /// Drop then reaps a failed child and callers can publish a failed terminal.
    pub fn try_stop(&mut self) -> Result<(), String> {
        let child = self.child.as_mut().ok_or("daemon has already stopped")?;
        kill_process(Pid::from_child(child), Signal::TERM)
            .map_err(|_| "signal daemon during shutdown")?;
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if let Some(status) = child.try_wait().map_err(|_| "wait for daemon shutdown")? {
                if !status.success() {
                    return Err("daemon shutdown returned an unsuccessful status".into());
                }
                self.child.take();
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err("daemon shutdown timed out".into());
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    pub fn log_text(&self) -> String {
        let mut output = Vec::new();
        let _ = File::open(&self.log)
            .and_then(|file| file.take(2 * 1024 * 1024).read_to_end(&mut output));
        String::from_utf8_lossy(&output).into_owned()
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        if let Some(child) = &mut self.child {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

pub fn available_address() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").expect("reserve loopback address");
    let address = listener.local_addr().expect("loopback address");
    drop(listener);
    address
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failed_stop_retains_child_ownership_for_cleanup() {
        let mut child = Command::new("sh").args(["-c", "exit 7"]).spawn().unwrap();
        assert_eq!(child.wait().unwrap().code(), Some(7));
        let mut daemon = Daemon {
            child: Some(child),
            log: PathBuf::new(),
        };
        assert!(daemon.try_stop().is_err());
        assert!(
            daemon.child.is_some(),
            "failed stop discarded its owned child"
        );
    }
}
