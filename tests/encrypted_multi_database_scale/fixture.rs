use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ffi::OsStr;
use std::fs::{File, OpenOptions};
use std::io::{Read as _, Write as _};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::os::unix::fs::{OpenOptionsExt as _, PermissionsExt as _};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use rustix::process::{Pid, Signal, kill_process};
use serde::Serialize;
use serde_json::Value;
use uuid::Uuid;

use super::evidence::evidence_digest;
use super::plan::RuntimePlan;

const KEY_ARN: &str = "arn:aws:kms:us-east-1:123456789012:key/multi-scale-test";
const MAXIMUM_KMS_REQUEST_BYTES: usize = 64 * 1024;
const LOG_LIMIT_BYTES: u64 = 8 * 1024 * 1024;

#[derive(Clone)]
pub struct DatabaseEndpoint {
    pub ordinal: usize,
    pub address: SocketAddr,
    pub token: String,
    pub marker: String,
}

pub struct CaseFixture {
    root: PathBuf,
    catalog: PathBuf,
    pub databases: Vec<DatabaseEndpoint>,
    kms: FakeKms,
    private_needles: Vec<String>,
}

impl std::fmt::Debug for DatabaseEndpoint {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("DatabaseEndpoint")
            .field("ordinal", &self.ordinal)
            .field("address", &self.address)
            .field("credentials_and_marker", &"[REDACTED]")
            .finish()
    }
}

impl std::fmt::Debug for CaseFixture {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("CaseFixture")
            .field("root", &"[REDACTED]")
            .field("databases", &self.databases.len())
            .field("kms", &"[REDACTED]")
            .finish()
    }
}

impl CaseFixture {
    pub fn create(root: &Path, databases: usize) -> Result<Self, String> {
        if !(1..=32).contains(&databases) {
            return Err("fixture database count must be in 1..=32".into());
        }
        std::fs::create_dir(root).map_err(|error| format!("create case root: {error}"))?;
        std::fs::set_permissions(root, std::fs::Permissions::from_mode(0o700))
            .map_err(|error| format!("protect case root: {error}"))?;
        let config_root = root.join("config");
        let log_root = root.join("logs");
        let data_root = root.join("databases");
        for directory in [&config_root, &log_root, &data_root] {
            std::fs::create_dir(directory)
                .map_err(|error| format!("create case directory: {error}"))?;
            std::fs::set_permissions(directory, std::fs::Permissions::from_mode(0o700))
                .map_err(|error| format!("protect case directory: {error}"))?;
        }
        let kms = FakeKms::start()?;
        let (addresses, listener_reservations) = reserve_listener_addresses(databases)?;
        let mut endpoints = Vec::with_capacity(databases);
        let mut catalog_entries = Vec::with_capacity(databases);
        let mut private_needles = vec![KEY_ARN.to_owned()];
        for ordinal in 0..databases {
            let name = format!("scale-db-{ordinal:02}");
            let address = addresses
                .get(ordinal)
                .copied()
                .ok_or_else(|| "listener reservation count changed".to_owned())?;
            let token = format!("multi-scale-credential-{ordinal:02}-bounded");
            let marker = format!("multi-scale-marker-{ordinal:02}");
            let profile = config_root.join(format!("profile-{ordinal:02}.json"));
            let authorization = config_root.join(format!("authorization-{ordinal:02}.txt"));
            let data_dir = data_root.join(format!("database-{ordinal:02}"));
            let database_id = Uuid::from_u128(
                0x7100_0000_0000_4000_8000_0000_0000_0000_u128
                    .checked_add(u128::try_from(ordinal).map_err(|_| "ordinal overflow")?)
                    .ok_or_else(|| "database identity overflow".to_owned())?,
            );
            let security_domain = Uuid::from_u128(
                0x7200_0000_0000_4000_8000_0000_0000_0000_u128
                    .checked_add(u128::try_from(ordinal).map_err(|_| "ordinal overflow")?)
                    .ok_or_else(|| "security identity overflow".to_owned())?,
            );
            private_needles.push(database_id.to_string());
            private_needles.push(database_id.simple().to_string());
            private_needles.push(security_domain.to_string());
            private_needles.push(security_domain.simple().to_string());
            private_needles.push(token.clone());
            private_needles.push(marker.clone());
            write_private_json(
                &profile,
                &serde_json::json!({
                    "format_version": 1,
                    "database_id": database_id,
                    "security_domain": security_domain,
                    "aws_region": "us-east-1",
                    "active_key_arn": KEY_ARN,
                    "historical_key_arns": [],
                    "kms_timeout_millis": 5_000
                }),
            )?;
            write_private(
                &authorization,
                format!(
                    "{token}=multi-scale-tenant|subject=multi-scale-db-{ordinal:02}|allow=memory.read+memory.write+metrics.read\n"
                )
                .as_bytes(),
            )?;
            catalog_entries.push(serde_json::json!({
                "name": name,
                "listen": address,
                "data_dir": data_dir,
                "encryption_profile_file": profile,
                "authorization": {
                    "kind": "api-keys-file",
                    "file": authorization
                }
            }));
            endpoints.push(DatabaseEndpoint {
                ordinal,
                address,
                token,
                marker,
            });
        }
        let catalog = config_root.join("catalog.json");
        write_private_json(
            &catalog,
            &serde_json::json!({
                "format_version": 1,
                "databases": catalog_entries
            }),
        )?;
        drop(listener_reservations);
        Ok(Self {
            root: root.to_path_buf(),
            catalog,
            databases: endpoints,
            kms,
            private_needles,
        })
    }

    pub fn start_daemon(
        &self,
        runtime: &RuntimePlan,
        phase: &'static str,
    ) -> Result<Daemon, String> {
        let aggregate = runtime
            .plan
            .aggregate_retained_memory_bytes(self.databases.len())?;
        let log = self.root.join("logs").join(format!("{phase}.log"));
        Daemon::start(
            &runtime.daemon_binary,
            &self.catalog,
            aggregate,
            self.kms.address,
            log,
        )
    }

    pub fn kms_snapshot(&self) -> Result<KmsSnapshot, String> {
        self.kms.snapshot()
    }

    pub fn assert_logs_redacted(&self) -> Result<(), String> {
        let mut needles = self.private_needles.clone();
        needles.extend(self.kms.private_contexts()?);
        for path in [&self.root, &self.catalog] {
            needles.push(path.display().to_string());
        }
        let logs = self.root.join("logs");
        for entry in std::fs::read_dir(&logs).map_err(|error| format!("read logs: {error}"))? {
            let path = entry
                .map_err(|error| format!("read log entry: {error}"))?
                .path();
            let text = bounded_text(&path, LOG_LIMIT_BYTES)?;
            if needles.iter().any(|needle| text.contains(needle)) {
                return Err("daemon logs exposed a private multi-database value".into());
            }
        }
        Ok(())
    }
}

pub struct Daemon {
    child: Option<Child>,
    log: PathBuf,
}

impl std::fmt::Debug for Daemon {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Daemon")
            .field("running", &self.child.is_some())
            .field("log", &"[REDACTED]")
            .finish()
    }
}

impl Daemon {
    fn start(
        binary: &Path,
        catalog: &Path,
        aggregate_retained_memory_bytes: u64,
        kms_address: SocketAddr,
        log: PathBuf,
    ) -> Result<Self, String> {
        let output = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&log)
            .map_err(|error| format!("create daemon log: {error}"))?;
        let aggregate_text = aggregate_retained_memory_bytes.to_string();
        let mut command = Command::new(binary);
        command
            .env_clear()
            .env("AWS_ACCESS_KEY_ID", "multi-scale-access")
            .env("AWS_SECRET_ACCESS_KEY", "multi-scale-secret")
            .env("AWS_EC2_METADATA_DISABLED", "true")
            .env("AWS_ENDPOINT_URL", format!("http://{kms_address}"))
            .env("ORT_DISABLE_TELEMETRY", "1")
            .env("RUST_LOG", "info")
            .args(["serve-encrypted-multi", "--catalog-file"])
            .arg(catalog)
            .args([
                "--aggregate-retained-memory-hard-bytes",
                &aggregate_text,
                "--authorization-reload-interval-ms",
                "300000",
                "--encrypted-maintenance-interval-ms",
                "300000",
            ])
            .stdin(Stdio::null())
            .stdout(
                output
                    .try_clone()
                    .map_err(|error| format!("clone log: {error}"))?,
            )
            .stderr(output);
        copy_environment(&mut command, "PATH");
        copy_environment(&mut command, "LD_LIBRARY_PATH");
        let child = command
            .spawn()
            .map_err(|error| format!("start encrypted multi-database daemon: {error}"))?;
        Ok(Self {
            child: Some(child),
            log,
        })
    }

    pub fn pid(&self) -> Result<u32, String> {
        self.child
            .as_ref()
            .map(std::process::Child::id)
            .ok_or_else(|| "daemon has already stopped".to_owned())
    }

    pub fn check_running(&mut self) -> Result<(), String> {
        let child = self
            .child
            .as_mut()
            .ok_or_else(|| "daemon has already stopped".to_owned())?;
        match child
            .try_wait()
            .map_err(|error| format!("inspect daemon: {error}"))?
        {
            None => Ok(()),
            Some(status) => Err(format!(
                "daemon exited early with {status}; private log digest={}",
                blake3::hash(self.log_text()?.as_bytes()).to_hex()
            )),
        }
    }

    pub fn force_stop(&mut self, deadline: Duration) -> Result<ExitStatus, String> {
        self.stop_with_signal(Signal::KILL, deadline, false)
    }

    pub fn graceful_stop(&mut self, deadline: Duration) -> Result<ExitStatus, String> {
        self.stop_with_signal(Signal::TERM, deadline, true)
    }

    fn stop_with_signal(
        &mut self,
        signal: Signal,
        deadline: Duration,
        expect_success: bool,
    ) -> Result<ExitStatus, String> {
        let child = self
            .child
            .as_mut()
            .ok_or_else(|| "daemon has already stopped".to_owned())?;
        kill_process(Pid::from_child(child), signal)
            .map_err(|error| format!("signal daemon: {error}"))?;
        let end = Instant::now() + deadline;
        loop {
            if let Some(status) = child
                .try_wait()
                .map_err(|error| format!("wait for daemon: {error}"))?
            {
                if status.success() != expect_success {
                    return Err("daemon exit status did not match shutdown mode".into());
                }
                self.child.take();
                return Ok(status);
            }
            if Instant::now() >= end {
                return Err("daemon shutdown timed out".into());
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    pub fn log_text(&self) -> Result<String, String> {
        bounded_text(&self.log, LOG_LIMIT_BYTES)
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

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct KmsSnapshot {
    pub generated: u64,
    pub decrypted: u64,
    pub contexts: BTreeMap<String, KmsContextActivity>,
}

#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct KmsContextActivity {
    pub generated: u64,
    pub decrypted: u64,
}

struct KmsState {
    keys: HashMap<String, (String, [u8; 32])>,
    contexts: BTreeMap<String, KmsContextActivity>,
    error: Option<String>,
}

struct FakeKms {
    address: SocketAddr,
    stop: Arc<AtomicBool>,
    state: Arc<Mutex<KmsState>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl FakeKms {
    fn start() -> Result<Self, String> {
        let listener = TcpListener::bind("127.0.0.1:0")
            .map_err(|error| format!("bind loopback KMS fixture: {error}"))?;
        listener
            .set_nonblocking(true)
            .map_err(|error| format!("configure KMS listener: {error}"))?;
        let address = listener
            .local_addr()
            .map_err(|error| format!("inspect KMS listener: {error}"))?;
        let stop = Arc::new(AtomicBool::new(false));
        let sequence = Arc::new(AtomicU64::new(0));
        let state = Arc::new(Mutex::new(KmsState {
            keys: HashMap::new(),
            contexts: BTreeMap::new(),
            error: None,
        }));
        let thread_stop = stop.clone();
        let thread_sequence = sequence;
        let thread_state = state.clone();
        let thread = std::thread::spawn(move || {
            while !thread_stop.load(Ordering::Acquire) {
                let Some(mut stream) = accept(&listener, &thread_stop) else {
                    continue;
                };
                if thread_stop.load(Ordering::Acquire) {
                    break;
                }
                if let Err(error) = handle_kms_request(&mut stream, &thread_sequence, &thread_state)
                {
                    let mut state = thread_state
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    if state.error.is_none() {
                        state.error = Some(error);
                    }
                    let _ = respond_error(&mut stream);
                }
            }
        });
        Ok(Self {
            address,
            stop,
            state,
            thread: Some(thread),
        })
    }

    fn snapshot(&self) -> Result<KmsSnapshot, String> {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(error) = &state.error {
            return Err(error.clone());
        }
        Ok(KmsSnapshot {
            generated: state.contexts.values().map(|value| value.generated).sum(),
            decrypted: state.contexts.values().map(|value| value.decrypted).sum(),
            contexts: state.contexts.clone(),
        })
    }

    fn private_contexts(&self) -> Result<Vec<String>, String> {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(error) = &state.error {
            return Err(error.clone());
        }
        Ok(state
            .keys
            .values()
            .map(|(context, _)| context.clone())
            .collect())
    }
}

impl Drop for FakeKms {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        let _ = TcpStream::connect(self.address);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

fn handle_kms_request(
    stream: &mut TcpStream,
    sequence: &AtomicU64,
    shared: &Mutex<KmsState>,
) -> Result<(), String> {
    let (headers, body) = read_request(stream)?;
    let lower = headers.to_ascii_lowercase();
    if lower.matches("authorization:").count() != 1 || !lower.contains("aws4-hmac-sha256") {
        return Err("KMS request is not uniquely SigV4 authorized".into());
    }
    let target = unique_header(&headers, "x-amz-target")?;
    if body.get("KeyId").and_then(Value::as_str) != Some(KEY_ARN) {
        return Err("KMS request key policy is invalid".into());
    }
    let context = body
        .pointer("/EncryptionContext/cogniviumdb.context.v1")
        .and_then(Value::as_str)
        .ok_or_else(|| "KMS encryption context is missing".to_owned())?
        .to_owned();
    if context.len() != 130 || !context.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err("KMS encryption context is malformed".into());
    }
    let context_id = evidence_digest("kms-context", context.as_bytes());
    if target.ends_with("GenerateDataKey") {
        let ordinal = sequence.fetch_add(1, Ordering::SeqCst).saturating_add(1);
        let mut key_material = Vec::with_capacity(context.len() + 8);
        key_material.extend_from_slice(context.as_bytes());
        key_material.extend_from_slice(&ordinal.to_be_bytes());
        let ciphertext_bytes = *blake3::hash(&key_material).as_bytes();
        key_material.extend_from_slice(b"plaintext");
        let plaintext = *blake3::hash(&key_material).as_bytes();
        let ciphertext = STANDARD.encode(ciphertext_bytes);
        let mut state = shared
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if state
            .keys
            .insert(ciphertext.clone(), (context, plaintext))
            .is_some()
        {
            return Err("KMS fixture generated duplicate ciphertext".into());
        }
        state.contexts.entry(context_id).or_default().generated += 1;
        drop(state);
        respond(
            stream,
            &serde_json::json!({
                "KeyId": KEY_ARN,
                "CiphertextBlob": ciphertext,
                "Plaintext": STANDARD.encode(plaintext)
            })
            .to_string(),
        )
    } else if target.ends_with("Decrypt") {
        let ciphertext = body
            .get("CiphertextBlob")
            .and_then(Value::as_str)
            .ok_or_else(|| "KMS decrypt ciphertext is missing".to_owned())?;
        let mut state = shared
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (expected_context, plaintext) = state
            .keys
            .get(ciphertext)
            .ok_or_else(|| "KMS decrypt ciphertext is unknown".to_owned())?;
        if expected_context != &context {
            return Err("KMS decrypt context changed".into());
        }
        let plaintext = *plaintext;
        state.contexts.entry(context_id).or_default().decrypted += 1;
        drop(state);
        respond(
            stream,
            &serde_json::json!({
                "KeyId": KEY_ARN,
                "EncryptionAlgorithm": "SYMMETRIC_DEFAULT",
                "Plaintext": STANDARD.encode(plaintext)
            })
            .to_string(),
        )
    } else {
        Err("KMS target is unsupported".into())
    }
}

fn accept(listener: &TcpListener, stop: &AtomicBool) -> Option<TcpStream> {
    loop {
        match listener.accept() {
            Ok((stream, _)) => {
                let _ = stream.set_read_timeout(Some(Duration::from_secs(10)));
                let _ = stream.set_write_timeout(Some(Duration::from_secs(10)));
                return Some(stream);
            }
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                if stop.load(Ordering::Acquire) {
                    return None;
                }
                std::thread::sleep(Duration::from_millis(5));
            }
            Err(_) => return None,
        }
    }
}

fn read_request(stream: &mut TcpStream) -> Result<(String, Value), String> {
    let mut bytes = Vec::new();
    let mut block = [0_u8; 4096];
    let (head_end, body_len) = loop {
        let count = stream
            .read(&mut block)
            .map_err(|error| format!("read KMS request: {error}"))?;
        if count == 0 || bytes.len() + count > MAXIMUM_KMS_REQUEST_BYTES {
            return Err("KMS request header is truncated or oversized".into());
        }
        bytes.extend_from_slice(&block[..count]);
        if let Some(end) = bytes.windows(4).position(|part| part == b"\r\n\r\n") {
            let end = end + 4;
            let head =
                std::str::from_utf8(&bytes[..end]).map_err(|_| "KMS headers are not UTF-8")?;
            let length = unique_header(head, "content-length")?
                .parse::<usize>()
                .map_err(|_| "KMS content length is invalid")?;
            if end + length > MAXIMUM_KMS_REQUEST_BYTES {
                return Err("KMS request body is oversized".into());
            }
            break (end, length);
        }
    };
    while bytes.len() < head_end + body_len {
        let count = stream
            .read(&mut block)
            .map_err(|error| format!("read KMS request body: {error}"))?;
        if count == 0 || bytes.len() + count > MAXIMUM_KMS_REQUEST_BYTES {
            return Err("KMS request body is truncated or oversized".into());
        }
        bytes.extend_from_slice(&block[..count]);
    }
    let head = std::str::from_utf8(&bytes[..head_end])
        .map_err(|_| "KMS headers are not UTF-8")?
        .to_owned();
    let body = serde_json::from_slice(&bytes[head_end..head_end + body_len])
        .map_err(|_| "KMS request JSON is invalid")?;
    Ok((head, body))
}

fn unique_header<'a>(headers: &'a str, name: &str) -> Result<&'a str, String> {
    let mut values = headers.lines().filter_map(|line| {
        let (candidate, value) = line.split_once(':')?;
        candidate.eq_ignore_ascii_case(name).then_some(value.trim())
    });
    let value = values
        .next()
        .ok_or_else(|| format!("KMS {name} header is missing"))?;
    if values.next().is_some() {
        return Err(format!("KMS {name} header is duplicated"));
    }
    Ok(value)
}

fn respond(stream: &mut TcpStream, body: &str) -> Result<(), String> {
    write!(
        stream,
        "HTTP/1.1 200 OK\r\ncontent-type: application/x-amz-json-1.1\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    )
    .and_then(|()| stream.flush())
    .map_err(|error| format!("write KMS response: {error}"))
}

fn respond_error(stream: &mut TcpStream) -> std::io::Result<()> {
    let body = r#"{"__type":"InvalidCiphertextException","message":"request rejected"}"#;
    write!(
        stream,
        "HTTP/1.1 400 Bad Request\r\ncontent-type: application/x-amz-json-1.1\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    )?;
    stream.flush()
}

fn write_private_json(path: &Path, value: &Value) -> Result<(), String> {
    let mut bytes = serde_json::to_vec_pretty(value)
        .map_err(|error| format!("serialize private JSON: {error}"))?;
    bytes.push(b'\n');
    write_private(path, &bytes)
}

fn write_private(path: &Path, bytes: &[u8]) -> Result<(), String> {
    let mut file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(path)
        .map_err(|error| format!("create private fixture file: {error}"))?;
    file.write_all(bytes)
        .and_then(|()| file.sync_all())
        .map_err(|error| format!("persist private fixture file: {error}"))
}

fn reserve_listener_addresses(count: usize) -> Result<(Vec<SocketAddr>, Vec<TcpListener>), String> {
    let mut addresses = Vec::with_capacity(count);
    let mut listeners = Vec::with_capacity(count);
    let mut unique = BTreeSet::new();
    for _ in 0..count {
        let listener = TcpListener::bind("127.0.0.1:0")
            .map_err(|error| format!("reserve loopback listener: {error}"))?;
        let address = listener
            .local_addr()
            .map_err(|error| format!("inspect loopback listener: {error}"))?;
        if !unique.insert(address) {
            return Err("loopback listener reservation returned a duplicate address".into());
        }
        addresses.push(address);
        listeners.push(listener);
    }
    Ok((addresses, listeners))
}

fn bounded_text(path: &Path, maximum: u64) -> Result<String, String> {
    let mut bytes = Vec::new();
    File::open(path)
        .and_then(|file| file.take(maximum.saturating_add(1)).read_to_end(&mut bytes))
        .map_err(|error| format!("read bounded daemon log: {error}"))?;
    if u64::try_from(bytes.len()).map_err(|_| "log length overflows")? > maximum {
        return Err("daemon log exceeds bounded evidence limit".into());
    }
    String::from_utf8(bytes).map_err(|_| "daemon log is not UTF-8".into())
}

fn copy_environment(command: &mut Command, name: &str) {
    if let Some(value) = std::env::var_os(name) {
        command.env(OsStr::new(name), value);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn duplicate_and_missing_kms_headers_are_rejected() {
        assert_eq!(unique_header("X-Test: one\r\n", "x-test").unwrap(), "one");
        assert!(unique_header("X-Test: one\r\nX-Test: two\r\n", "x-test").is_err());
        assert!(unique_header("Other: one\r\n", "x-test").is_err());
    }

    #[test]
    fn listener_addresses_remain_unique_and_reserved_as_a_group() {
        let (addresses, reservations) = reserve_listener_addresses(32).unwrap();
        assert_eq!(addresses.len(), 32);
        assert_eq!(reservations.len(), 32);
        assert_eq!(addresses.iter().copied().collect::<BTreeSet<_>>().len(), 32);
        for address in addresses {
            assert_eq!(
                TcpListener::bind(address).unwrap_err().kind(),
                std::io::ErrorKind::AddrInUse
            );
        }
    }
}
