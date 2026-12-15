#![cfg(feature = "fault-injection")]
//! Exit(86) bypasses Rust Drop; namespace rollback is a model, not a power cut.
use std::{
    fs,
    io::{BufRead, BufReader, Read, Write},
    net::TcpStream,
    path::Path,
    process::{Child, Command, Stdio},
    sync::Mutex,
    time::Duration,
};

static PROCESS_MATRIX_LOCK: Mutex<()> = Mutex::new(());
const SERVER_START_TIMEOUT: Duration = Duration::from_secs(120);

fn command(
    path: &Path,
    mode: &str,
    operation: &str,
    point: &str,
    adaptive: bool,
    filtered: bool,
) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_cognivium-publication-probe"));
    command.arg("--directory").arg(path).args([
        "--mode",
        mode,
        "--operation",
        operation,
        "--point",
        point,
    ]);
    if adaptive {
        command.arg("--adaptive");
    }
    if filtered {
        command.arg("--filtered");
    }
    command
}

fn checked(command: &mut Command) -> Vec<u8> {
    let output = command.output().unwrap();
    assert!(
        output.status.success(),
        "process failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    output.stdout
}

fn copy_tree(source: &Path, target: &Path) {
    fs::create_dir_all(target).unwrap();
    for entry in fs::read_dir(source).unwrap() {
        let entry = entry.unwrap();
        if entry.file_type().unwrap().is_dir() {
            copy_tree(&entry.path(), &target.join(entry.file_name()));
        } else {
            fs::copy(entry.path(), target.join(entry.file_name())).unwrap();
        }
    }
}

#[test]
fn publication_independent_process_exit_and_old_new_namespace_recovery_matrix() {
    let _serial = PROCESS_MATRIX_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    for adaptive in [false, true] {
        for filtered in [false, true] {
            for operation in ["checkpoint", "range", "freeze", "compact", "history"] {
                for point in [
                    "file_synced",
                    "before_replace",
                    "manifest_replaced",
                    "before_install",
                    "installed",
                ] {
                    let directory = tempfile::tempdir().unwrap();
                    let path = directory.path().join("original");
                    checked(&mut command(
                        &path, "seed", operation, point, adaptive, filtered,
                    ));
                    let old_manifest = fs::read(path.join("base/MANIFEST.json")).unwrap();
                    let output = command(&path, "crash", operation, point, adaptive, filtered)
                        .output()
                        .unwrap();
                    assert_eq!(
                        output.status.code(),
                        Some(86),
                        "{operation} {point}: {}",
                        String::from_utf8_lossy(&output.stderr)
                    );
                    let rollback = directory.path().join("modeled-old-namespace");
                    copy_tree(&path, &rollback);
                    fs::write(rollback.join("base/MANIFEST.json"), &old_manifest).unwrap();
                    let new: serde_json::Value = serde_json::from_slice(&checked(&mut command(
                        &path, "verify", operation, point, adaptive, filtered,
                    )))
                    .unwrap();
                    let old: serde_json::Value = serde_json::from_slice(&checked(&mut command(
                        &rollback, "verify", operation, point, adaptive, filtered,
                    )))
                    .unwrap();
                    let renamed = !matches!(point, "file_synced" | "before_replace");
                    assert_eq!(
                        new["head"],
                        if operation == "freeze" && !renamed {
                            2
                        } else {
                            3
                        }
                    );
                    assert_eq!(old["head"], if operation == "freeze" { 2 } else { 3 });
                    assert_eq!(new["history_verified"], true);
                    assert_eq!(old["history_verified"], true);
                }
            }
        }
    }
}

struct Server(Child);
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn server_address(server: &mut Server) -> String {
    let stdout = server.0.stdout.take().expect("server stdout unavailable");
    let (sender, receiver) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut line = String::new();
        let result = BufReader::new(stdout)
            .read_line(&mut line)
            .and_then(|count| {
                if count == 0 {
                    Err(std::io::ErrorKind::UnexpectedEof.into())
                } else {
                    Ok(line)
                }
            });
        let _ = sender.send(result);
    });
    match receiver.recv_timeout(SERVER_START_TIMEOUT) {
        Ok(Ok(address)) => address,
        Ok(Err(error)) => panic!("server did not publish its address: {error}"),
        Err(error) => {
            let status = server
                .0
                .try_wait()
                .expect("failed to inspect server after startup timeout");
            panic!(
                "server did not publish its address within {SERVER_START_TIMEOUT:?}: {error}; child status: {status:?}"
            );
        }
    }
}

fn http(
    address: &str,
    method: &str,
    path: &str,
    key: &str,
    body: &str,
) -> (u16, serde_json::Value) {
    let mut stream =
        TcpStream::connect_timeout(&address.parse().unwrap(), Duration::from_secs(5)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    stream
        .set_write_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    write!(stream, "{method} {path} HTTP/1.1\r\nHost: {address}\r\nAuthorization: Bearer test-key-publication\r\nIdempotency-Key: {key}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
    let mut output = String::new();
    stream.read_to_string(&mut output).unwrap();
    let (head, body) = output.split_once("\r\n\r\n").unwrap();
    let status = head.split_whitespace().nth(1).unwrap().parse().unwrap();
    (status, serde_json::from_str(body).unwrap())
}

#[test]
fn publication_real_http_process_preserves_success_and_rejects_next_write() {
    let _serial = PROCESS_MATRIX_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    for adaptive in [false, true] {
        for filtered in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            let mut server = Server(
                command(
                    directory.path(),
                    "serve",
                    "checkpoint",
                    "before_install",
                    adaptive,
                    filtered,
                )
                .stdout(Stdio::piped())
                .stderr(Stdio::inherit())
                .spawn()
                .unwrap(),
            );
            let address = server_address(&mut server);
            let address = address.trim();
            assert_eq!(http(address, "GET", "/health/ready", "", "").0, 200);
            let body = r#"{"id":"publication","payload":{"kind":"resource","iri":"urn:publication","scope":"test"}}"#;
            assert_eq!(http(address, "POST", "/v1/resources", "first", body).0, 201);
            assert_eq!(http(address, "GET", "/health/ready", "", "").0, 503);
            assert_eq!(http(address, "GET", "/health/live", "", "").0, 200);
            assert_eq!(
                http(address, "GET", "/v1/resources/publication", "", "").0,
                200
            );
            let (status, error) = http(address, "POST", "/v1/resources", "second", body);
            assert_eq!(status, 503);
            assert_eq!(error["code"], "STORAGE_RECOVERY_REQUIRED");
            assert_eq!(error["retryable"], false);
            drop(server);
            let db = cogniviumdb::engine::Database::open(cogniviumdb::engine::DatabaseConfig::new(
                directory.path(),
            ))
            .unwrap();
            assert!(db.is_ready());
            let request = serde_json::from_str(body).unwrap();
            assert!(
                db.upsert_resource("tenant", "first", &request)
                    .unwrap()
                    .idempotent_replay
            );
            assert_eq!(db.metrics().unwrap().commit_seq, 1);
        }
    }
}
