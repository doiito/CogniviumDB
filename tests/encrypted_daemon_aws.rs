#![cfg(unix)]

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::os::unix::fs::PermissionsExt;
use std::process::{Child, Command, Output, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use base64::{Engine, engine::general_purpose::STANDARD};
use rustix::process::{Pid, Signal, kill_process};

const KEY_ARN: &str = "arn:aws:kms:us-east-1:123456789012:key/daemon-test";

struct FakeKms {
    address: SocketAddr,
    stop: Arc<AtomicBool>,
    generates: Arc<AtomicUsize>,
    decrypts: Arc<AtomicUsize>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl FakeKms {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let generates = Arc::new(AtomicUsize::new(0));
        let decrypts = Arc::new(AtomicUsize::new(0));
        let thread_stop = stop.clone();
        let thread_generates = generates.clone();
        let thread_decrypts = decrypts.clone();
        let thread = std::thread::spawn(move || {
            let mut keys = HashMap::<String, (String, [u8; 32])>::new();
            while !thread_stop.load(Ordering::Acquire) {
                let Some(mut stream) = accept(&listener, &thread_stop) else {
                    continue;
                };
                if thread_stop.load(Ordering::Acquire) {
                    break;
                }
                let (headers, body) = read_request(&mut stream);
                let target = headers
                    .lines()
                    .find_map(|line| {
                        line.to_ascii_lowercase()
                            .strip_prefix("x-amz-target: ")
                            .map(str::to_owned)
                    })
                    .expect("signed KMS target");
                assert!(headers.to_ascii_lowercase().contains("aws4-hmac-sha256"));
                assert_eq!(body["KeyId"], KEY_ARN);
                let context = body["EncryptionContext"]["cogniviumdb.context.v1"]
                    .as_str()
                    .expect("canonical encryption context")
                    .to_owned();
                assert_eq!(context.len(), 130);
                assert!(context.bytes().all(|byte| byte.is_ascii_hexdigit()));
                if target.ends_with("generatedatakey") {
                    let ordinal = u8::try_from(keys.len() + 1).expect("bounded bootstrap keys");
                    let ciphertext = STANDARD.encode([ordinal; 32]);
                    let plaintext = [ordinal.wrapping_add(64); 32];
                    keys.insert(ciphertext.clone(), (context, plaintext));
                    thread_generates.fetch_add(1, Ordering::SeqCst);
                    respond(
                        &mut stream,
                        &serde_json::json!({
                            "KeyId": KEY_ARN,
                            "CiphertextBlob": ciphertext,
                            "Plaintext": STANDARD.encode(plaintext),
                        })
                        .to_string(),
                    );
                } else if target.ends_with("decrypt") {
                    let ciphertext = body["CiphertextBlob"].as_str().expect("ciphertext blob");
                    let (expected_context, plaintext) =
                        keys.get(ciphertext).expect("known data key");
                    assert_eq!(expected_context, &context);
                    thread_decrypts.fetch_add(1, Ordering::SeqCst);
                    respond(
                        &mut stream,
                        &serde_json::json!({
                            "KeyId": KEY_ARN,
                            "EncryptionAlgorithm": "SYMMETRIC_DEFAULT",
                            "Plaintext": STANDARD.encode(plaintext),
                        })
                        .to_string(),
                    );
                } else {
                    panic!("unexpected KMS target");
                }
            }
        });
        Self {
            address,
            stop,
            generates,
            decrypts,
            thread: Some(thread),
        }
    }
}

impl Drop for FakeKms {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        let _ = TcpStream::connect(self.address);
        if let Some(thread) = self.thread.take() {
            thread.join().unwrap();
        }
    }
}

struct Daemon(Option<Child>);

impl Daemon {
    fn shutdown(mut self) -> Output {
        let mut child = self.0.take().unwrap();
        kill_process(Pid::from_child(&child), Signal::TERM).unwrap();
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            if child.try_wait().unwrap().is_some() {
                return child.wait_with_output().unwrap();
            }
            assert!(Instant::now() < deadline, "encrypted daemon did not stop");
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        if let Some(child) = &mut self.0 {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn accept(listener: &TcpListener, stop: &AtomicBool) -> Option<TcpStream> {
    loop {
        match listener.accept() {
            Ok((stream, _)) => {
                stream
                    .set_read_timeout(Some(Duration::from_secs(10)))
                    .unwrap();
                stream
                    .set_write_timeout(Some(Duration::from_secs(10)))
                    .unwrap();
                return Some(stream);
            }
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                if stop.load(Ordering::Acquire) {
                    return None;
                }
                std::thread::sleep(Duration::from_millis(5));
            }
            Err(error) => panic!("KMS listener failed: {error}"),
        }
    }
}

fn read_request(stream: &mut TcpStream) -> (String, serde_json::Value) {
    let mut bytes = Vec::new();
    let mut block = [0_u8; 4096];
    let (head_end, body_len) = loop {
        let count = stream.read(&mut block).unwrap();
        assert!(count > 0 && bytes.len() + count <= 64 * 1024);
        bytes.extend_from_slice(&block[..count]);
        if let Some(end) = bytes.windows(4).position(|part| part == b"\r\n\r\n") {
            let end = end + 4;
            let head = std::str::from_utf8(&bytes[..end]).unwrap();
            let length = head
                .lines()
                .find_map(|line| {
                    line.to_ascii_lowercase()
                        .strip_prefix("content-length: ")
                        .and_then(|value| value.trim().parse::<usize>().ok())
                })
                .unwrap();
            break (end, length);
        }
    };
    while bytes.len() < head_end + body_len {
        let count = stream.read(&mut block).unwrap();
        assert!(count > 0 && bytes.len() + count <= 64 * 1024);
        bytes.extend_from_slice(&block[..count]);
    }
    (
        std::str::from_utf8(&bytes[..head_end]).unwrap().to_owned(),
        serde_json::from_slice(&bytes[head_end..head_end + body_len]).unwrap(),
    )
}

fn respond(stream: &mut TcpStream, body: &str) {
    write!(
        stream,
        "HTTP/1.1 200 OK\r\ncontent-type: application/x-amz-json-1.1\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    )
    .unwrap();
    stream.flush().unwrap();
}

fn write_profile(root: &std::path::Path, key_arn: &str) -> std::path::PathBuf {
    let profile = root.join("encrypted-profile.json");
    std::fs::write(
        &profile,
        format!(
            r#"{{
                "format_version": 1,
                "database_id": "51515151-5151-5151-5151-515151515151",
                "security_domain": "52525252-5252-5252-5252-525252525252",
                "aws_region": "us-east-1",
                "active_key_arn": "{key_arn}",
                "historical_key_arns": [],
                "kms_timeout_millis": 5000
            }}"#
        ),
    )
    .unwrap();
    std::fs::set_permissions(&profile, std::fs::Permissions::from_mode(0o600)).unwrap();
    profile
}

fn run_encrypted_checkpoint(
    data_dir: &std::path::Path,
    profile: &std::path::Path,
    kms: &FakeKms,
    mode: &str,
) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_cogniviumd"))
        .args([
            "checkpoint-encrypted",
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--encryption-profile-file",
            profile.to_str().unwrap(),
            "--mode",
            mode,
            "--checkpoint-deadline-millis",
            "60000",
        ])
        .env("AWS_ACCESS_KEY_ID", "test-access")
        .env("AWS_SECRET_ACCESS_KEY", "test-secret")
        .env("AWS_EC2_METADATA_DISABLED", "true")
        .env("AWS_ENDPOINT_URL", format!("http://{}", kms.address))
        .output()
        .unwrap()
}

fn run_encrypted_key_audit(
    data_dir: &std::path::Path,
    profile: &std::path::Path,
    kms: &FakeKms,
) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_cogniviumd"))
        .args([
            "audit-encrypted-key-dependencies",
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--encryption-profile-file",
            profile.to_str().unwrap(),
        ])
        .env("AWS_ACCESS_KEY_ID", "test-access")
        .env("AWS_SECRET_ACCESS_KEY", "test-secret")
        .env("AWS_EC2_METADATA_DISABLED", "true")
        .env("AWS_ENDPOINT_URL", format!("http://{}", kms.address))
        .output()
        .unwrap()
}

#[test]
fn encrypted_daemon_rejects_wrong_key_region_before_database_side_effects() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let profile = write_profile(
        root.path(),
        "arn:aws:kms:eu-west-1:123456789012:key/wrong-region",
    );
    let data_dir = root.path().join("must-not-exist");
    let output = Command::new(env!("CARGO_BIN_EXE_cogniviumd"))
        .args([
            "serve-encrypted",
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--encryption-profile-file",
            profile.to_str().unwrap(),
            "--api-keys",
            "metrics-key=system|allow=metrics.read",
        ])
        .env("AWS_EC2_METADATA_DISABLED", "true")
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(!data_dir.exists());
    let logs = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(!logs.contains("wrong-region"));
    assert!(!logs.contains("51515151-5151"));
    assert!(!logs.contains(profile.to_str().unwrap()));

    let audit = Command::new(env!("CARGO_BIN_EXE_cogniviumd"))
        .args([
            "audit-encrypted-key-dependencies",
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--encryption-profile-file",
            profile.to_str().unwrap(),
        ])
        .env("AWS_EC2_METADATA_DISABLED", "true")
        .output()
        .unwrap();
    assert!(!audit.status.success());
    assert!(!data_dir.exists());
    let logs = format!(
        "{}{}",
        String::from_utf8_lossy(&audit.stdout),
        String::from_utf8_lossy(&audit.stderr)
    );
    assert!(!logs.contains("wrong-region"));
    assert!(!logs.contains("51515151-5151"));
    assert!(!logs.contains(profile.to_str().unwrap()));
    assert!(!logs.contains(data_dir.to_str().unwrap()));

    let checkpoint = Command::new(env!("CARGO_BIN_EXE_cogniviumd"))
        .args([
            "checkpoint-encrypted",
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--encryption-profile-file",
            profile.to_str().unwrap(),
        ])
        .env("AWS_EC2_METADATA_DISABLED", "true")
        .output()
        .unwrap();
    assert!(!checkpoint.status.success());
    assert!(!data_dir.exists());
    let logs = format!(
        "{}{}",
        String::from_utf8_lossy(&checkpoint.stdout),
        String::from_utf8_lossy(&checkpoint.stderr)
    );
    assert!(!logs.contains("wrong-region"));
    assert!(!logs.contains("51515151-5151"));
    assert!(!logs.contains(profile.to_str().unwrap()));
}

#[tokio::test]
async fn encrypted_daemon_uses_aws_provider_for_authenticated_knowledge_and_index_http() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let profile = write_profile(root.path(), KEY_ARN);
    let kms = FakeKms::start();
    let reservation = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = reservation.local_addr().unwrap();
    drop(reservation);
    let data_dir = root.path().join("database");
    let address_text = address.to_string();
    let child = Command::new(env!("CARGO_BIN_EXE_cogniviumd"))
        .args([
            "serve-encrypted",
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--listen",
            &address_text,
            "--encryption-profile-file",
            profile.to_str().unwrap(),
            "--api-keys",
            "metrics-key=system|allow=metrics.read+knowledge.read+knowledge.write+retrieval.execute+index.read+index.manage",
            "--artifact-purge-enabled",
            "true",
            "--artifact-purge-grace-seconds",
            "3600",
            "--artifact-purge-window-candidates",
            "1",
            "--artifact-purge-batch-limit",
            "1",
            "--artifact-purge-cycle-interval-millis",
            "1000",
            "--encrypted-maintenance-interval-ms",
            "250",
        ])
        .env("AWS_ACCESS_KEY_ID", "test-access")
        .env("AWS_SECRET_ACCESS_KEY", "test-secret")
        .env("AWS_EC2_METADATA_DISABLED", "true")
        .env("AWS_ENDPOINT_URL", format!("http://{}", kms.address))
        .env("COGNIVIUM_STORAGE_REENCRYPTION_ENABLED", "true")
        .env("RUST_LOG", "info")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut daemon = Daemon(Some(child));
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let base = format!("http://{address}");
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if let Some(status) = daemon.0.as_mut().unwrap().try_wait().unwrap() {
            panic!("encrypted daemon exited during startup: {status}");
        }
        match client.get(format!("{base}/health/ready")).send().await {
            Ok(response) if response.status().is_success() => break,
            _ => {
                assert!(Instant::now() < deadline, "encrypted daemon was not ready");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }
    let metrics = client
        .get(format!("{base}/metrics"))
        .bearer_auth("metrics-key")
        .send()
        .await
        .unwrap();
    assert!(metrics.status().is_success());
    let metrics: serde_json::Value = metrics.json().await.unwrap();
    assert_eq!(metrics["ready"], true);
    assert_eq!(metrics["wal_head"], 0);
    assert_eq!(metrics["authorization"]["authorized"], 1);
    let ingest = client
        .post(format!("{base}/v1/knowledge/external-observations"))
        .bearer_auth("metrics-key")
        .header("idempotency-key", "daemon-knowledge-ingest")
        .json(&serde_json::json!({
            "subject": "entity:daemon-knowledge",
            "predicate": "describes",
            "object": {"type": "string", "value": "encrypted daemon knowledge"},
            "valid_from": 1,
            "confidence": 0.99,
            "evidence": {
                "artifact_uri": "urn:daemon:knowledge",
                "content_hash": "sha256:daemon-knowledge",
                "locator": "row:1",
                "trust": 0.99
            },
            "text": "encrypted daemon knowledge",
            "embedding": [0.25, 0.75]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(ingest.status(), reqwest::StatusCode::CREATED);
    let ingest: serde_json::Value = ingest.json().await.unwrap();
    assert_eq!(ingest["commitSeq"], 1);
    let build = client
        .post(format!("{base}/v1/indexes/generations"))
        .bearer_auth("metrics-key")
        .header("idempotency-key", "daemon-index-build")
        .json(&serde_json::json!({
            "index_id": "claim-fulltext",
            "provider": "builtin.bm25.paged",
            "config": {
                "data_page_bytes": 16384,
                "directory_leaf_bytes": 16384,
                "max_document_metadata_bytes": 1048576,
                "compression": "adaptive_lz4_fast",
                "max_query_io_bytes": 67108864,
                "max_query_candidates": 100000,
                "max_apply_io_bytes": 4194304,
                "max_buffered_build_bytes": 67108864,
                "max_documents": 100000,
                "max_positions_per_document": 100000
            }
        }))
        .send()
        .await
        .unwrap();
    let build_status = build.status();
    let build_body = build.bytes().await.unwrap();
    assert_eq!(
        build_status,
        reqwest::StatusCode::CREATED,
        "{}",
        String::from_utf8_lossy(&build_body)
    );
    let build: serde_json::Value = serde_json::from_slice(&build_body).unwrap();
    assert_eq!(build["commit_seq"], 2);
    assert_eq!(build["version"], 2);
    let generation = client
        .get(format!("{base}/v1/indexes/claim-fulltext/generations/2"))
        .bearer_auth("metrics-key")
        .send()
        .await
        .unwrap();
    assert_eq!(generation.status(), reqwest::StatusCode::OK);
    let generation: serde_json::Value = generation.json().await.unwrap();
    assert_eq!(generation["index_id"], "claim-fulltext");
    assert_eq!(generation["generation"], 2);
    assert_eq!(generation["state"], "ready");
    let metrics = client
        .get(format!("{base}/metrics"))
        .bearer_auth("metrics-key")
        .send()
        .await
        .unwrap();
    assert!(metrics.status().is_success());
    let metrics: serde_json::Value = metrics.json().await.unwrap();
    assert_eq!(metrics["ready"], true);
    assert_eq!(metrics["wal_head"], 2);
    assert_eq!(
        client
            .get(format!("{base}/v1/indexes/claim-fulltext/generations"))
            .bearer_auth("metrics-key")
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::NOT_FOUND
    );
    let locked_checkpoint = run_encrypted_checkpoint(&data_dir, &profile, &kms, "advance");
    assert!(!locked_checkpoint.status.success());
    let locked_output = format!(
        "{}{}",
        String::from_utf8_lossy(&locked_checkpoint.stdout),
        String::from_utf8_lossy(&locked_checkpoint.stderr)
    );
    assert!(!locked_output.contains(KEY_ARN));
    assert!(!locked_output.contains("51515151-5151"));
    assert!(!locked_output.contains(profile.to_str().unwrap()));
    assert!(!locked_output.contains(data_dir.to_str().unwrap()));
    let locked_audit = run_encrypted_key_audit(&data_dir, &profile, &kms);
    assert!(!locked_audit.status.success());
    let locked_audit_output = format!(
        "{}{}",
        String::from_utf8_lossy(&locked_audit.stdout),
        String::from_utf8_lossy(&locked_audit.stderr)
    );
    assert!(!locked_audit_output.contains(KEY_ARN));
    assert!(!locked_audit_output.contains("51515151-5151"));
    assert!(!locked_audit_output.contains(profile.to_str().unwrap()));
    assert!(!locked_audit_output.contains(data_dir.to_str().unwrap()));
    let output = daemon.shutdown();
    assert!(output.status.success());
    let logs = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(!logs.contains(KEY_ARN));
    assert!(!logs.contains("51515151-5151"));
    assert!(!logs.contains(profile.to_str().unwrap()));
    assert!(logs.contains(r#""maintenance_enabled":true"#));
    assert!(logs.contains(r#""storage_reencryption_enabled":true"#));
    assert!(logs.contains(r#""maintenance_interval_ms":250"#));
    assert!(kms.generates.load(Ordering::SeqCst) > 0);
    assert!(kms.decrypts.load(Ordering::SeqCst) > 0);

    let generates_before_checkpoint = kms.generates.load(Ordering::SeqCst);
    let decrypts_before_checkpoint = kms.decrypts.load(Ordering::SeqCst);
    let advance = run_encrypted_checkpoint(&data_dir, &profile, &kms, "advance");
    assert!(
        advance.status.success(),
        "encrypted advance checkpoint failed: {}",
        String::from_utf8_lossy(&advance.stderr)
    );
    let advance_report: serde_json::Value = serde_json::from_slice(&advance.stdout).unwrap();
    assert_eq!(advance_report["disposition"], "advanced");
    assert_eq!(advance_report["checkpoint_seq"], 2);
    assert_eq!(advance_report["interruption"], "none");
    assert_eq!(advance_report["wal"]["state"], "complete");
    assert_eq!(advance_report["recovery_pack"]["state"], "complete");
    assert!(kms.generates.load(Ordering::SeqCst) > generates_before_checkpoint);
    assert!(kms.decrypts.load(Ordering::SeqCst) > decrypts_before_checkpoint);

    let generates_before_refresh = kms.generates.load(Ordering::SeqCst);
    let decrypts_before_refresh = kms.decrypts.load(Ordering::SeqCst);
    let refresh = run_encrypted_checkpoint(&data_dir, &profile, &kms, "refresh");
    assert!(
        refresh.status.success(),
        "encrypted refresh checkpoint failed: {}",
        String::from_utf8_lossy(&refresh.stderr)
    );
    let refresh_report: serde_json::Value = serde_json::from_slice(&refresh.stdout).unwrap();
    assert_eq!(refresh_report["disposition"], "refreshed");
    assert_eq!(refresh_report["checkpoint_seq"], 2);
    assert_eq!(refresh_report["interruption"], "none");
    assert!(kms.generates.load(Ordering::SeqCst) > generates_before_refresh);
    assert!(kms.decrypts.load(Ordering::SeqCst) > decrypts_before_refresh);

    let generates_before_audit = kms.generates.load(Ordering::SeqCst);
    let decrypts_before_audit = kms.decrypts.load(Ordering::SeqCst);
    let audit = run_encrypted_key_audit(&data_dir, &profile, &kms);
    assert!(
        audit.status.success(),
        "encrypted key audit failed: {}",
        String::from_utf8_lossy(&audit.stderr)
    );
    let audit_report: serde_json::Value = serde_json::from_slice(&audit.stdout).unwrap();
    assert_eq!(audit_report["snapshot_seq"], 2);
    assert_eq!(audit_report["storage_historical_files"], 0);
    assert_eq!(audit_report["storage_control_uses_historical_key"], false);
    assert_eq!(audit_report["wal_historical_objects"], 0);
    assert_eq!(audit_report["recovery_pack_uses_historical_key"], false);
    assert_eq!(audit_report["index_historical_generations"], 0);
    assert_eq!(audit_report["index_historical_files"], 0);
    assert_eq!(audit_report["local_retirement_ready"], true);
    assert_eq!(audit_report["external_backup_attestation_required"], true);
    assert_eq!(
        kms.generates.load(Ordering::SeqCst),
        generates_before_audit,
        "read-only encrypted key audit must not generate data keys"
    );
    assert!(kms.decrypts.load(Ordering::SeqCst) > decrypts_before_audit);
    let operator_output = format!(
        "{}{}{}{}{}{}",
        String::from_utf8_lossy(&advance.stdout),
        String::from_utf8_lossy(&advance.stderr),
        String::from_utf8_lossy(&refresh.stdout),
        String::from_utf8_lossy(&refresh.stderr),
        String::from_utf8_lossy(&audit.stdout),
        String::from_utf8_lossy(&audit.stderr)
    );
    assert!(!operator_output.contains(KEY_ARN));
    assert!(!operator_output.contains("51515151-5151"));
    assert!(!operator_output.contains(profile.to_str().unwrap()));
    assert!(!operator_output.contains(data_dir.to_str().unwrap()));

    let pack_directory = data_dir.join("recovery-encrypted");
    let names: Vec<_> = std::fs::read_dir(pack_directory)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(
        names
            .iter()
            .filter(|name| name.starts_with("PACK-") && name.ends_with(".cvpack.enc"))
            .count(),
        1
    );
    assert!(names.iter().all(|name| !name.starts_with(".PACK-")));
}
