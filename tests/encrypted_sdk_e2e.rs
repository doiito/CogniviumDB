#![cfg(unix)]

#[path = "../src/engine/test_tempdir.rs"]
mod tempfile;

use std::fs;
use std::net::TcpListener;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use cognivium_client::{Client, ClientConfig};
use rustix::process::{Pid, Signal, kill_process};
use serde_json::{Value, json};

#[path = "support/encrypted_kms.rs"]
mod encrypted_kms;
#[path = "support/encrypted_semantic_http.rs"]
mod semantic_http;
use encrypted_kms::{FakeKms, KEY_ARN};

const TOKEN: &str = "five-sdk-encrypted-token";
const REVIEWER_TOKEN: &str = "five-sdk-encrypted-reviewer-token";
const DATABASE_ID_TEXT: &str = "61616161-6161-6161-6161-616161616161";
const PLAINTEXT_MARKER: &str = "five sdk encrypted index production marker";
const MEMORY_PLAINTEXT_MARKER: &str = "rust sdk encrypted memory production marker";
const PROVENANCE_PLAINTEXT_MARKER: &str = "rust sdk encrypted provenance production marker";
const ADJUDICATION_PLAINTEXT_MARKER: &str =
    "rust sdk encrypted feedback adjudication production marker";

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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the compiled Java and TypeScript SDK candidates"]
async fn five_language_sdks_execute_one_encrypted_index_lifecycle() {
    let repository = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let java_classes = std::env::var_os("COGNIVIUM_ENCRYPTED_SDK_JAVA_CLASSES")
        .map(PathBuf::from)
        .unwrap_or_else(|| repository.join("target/client-sdk/java"));
    let typescript_test =
        repository.join("sdk/typescript/dist-tests/tests/encrypted-index-live.test.js");
    assert!(
        java_classes.is_dir(),
        "compile the Java SDK candidate first"
    );
    assert!(
        typescript_test.is_file(),
        "compile the TypeScript SDK candidate first"
    );

    let root = tempfile::tempdir_in(&repository).unwrap();
    let profile = write_profile(root.path());
    let data_dir = root.path().join("database");
    let kms = FakeKms::start();
    let (daemon, base_url) = start_daemon(&data_dir, &profile, &kms).await;
    let client = sdk_client(&base_url, TOKEN);
    let ingest: Value = client
        .ingest(
            "rust-encrypted-sdk-ingest",
            &json!({
                "subject": "entity:five-sdk-encrypted",
                "predicate": "describes",
                "object": {"type": "string", "value": PLAINTEXT_MARKER},
                "valid_from": 1,
                "confidence": 0.99,
                "evidence": {
                    "artifact_uri": "urn:five-sdk:encrypted-index",
                    "content_hash": "sha256:five-sdk-encrypted-index",
                    "locator": "row:1",
                    "trust": 0.99
                },
                "text": PLAINTEXT_MARKER,
                "embedding": [0.5, 0.5]
            }),
        )
        .await
        .unwrap();
    assert_eq!(ingest["commitSeq"], 1);
    let build_request = json!({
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
    });
    let built: Value = client
        .build_index_generation("rust-build-2", &build_request)
        .await
        .unwrap();
    assert_eq!(
        (built["version"].as_u64(), built["commit_seq"].as_u64()),
        (Some(2), Some(2))
    );
    let replay: Value = client
        .build_index_generation("rust-build-2", &build_request)
        .await
        .unwrap();
    assert_eq!(replay["idempotent_replay"], true);
    let exact: Value = client.index_generation("claim-fulltext", 2).await.unwrap();
    assert_eq!(
        (exact["generation"].as_u64(), exact["state"].as_str()),
        (Some(2), Some("ready"))
    );
    drop(client);

    run_candidate(
        Command::new("go")
            .current_dir(repository.join("sdk/go"))
            .args([
                "test",
                "./cogniviumdb",
                "-run",
                "^TestEncryptedIndexLive$",
                "-count=1",
            ]),
        &base_url,
        "Go",
    );
    run_candidate(
        Command::new("java").current_dir(&repository).args([
            "-cp",
            java_classes.to_str().unwrap(),
            "io.cogniviumdb.EncryptedIndexE2eTest",
            &base_url,
            TOKEN,
        ]),
        &base_url,
        "Java",
    );
    run_candidate(
        Command::new("python3")
            .current_dir(repository.join("sdk/python"))
            .env("PYTHONPATH", "src")
            .args(["-m", "pytest", "-q", "tests/test_encrypted_index_live.py"]),
        &base_url,
        "Python",
    );
    run_candidate(
        Command::new("node")
            .current_dir(repository.join("sdk/typescript"))
            .args([
                "--test",
                "--test-name-pattern=encrypted index",
                "dist-tests/tests/encrypted-index-live.test.js",
            ]),
        &base_url,
        "TypeScript",
    );

    let first = daemon.shutdown();
    assert!(
        first.status.success(),
        "first daemon failed: {}",
        combined(&first)
    );
    assert_logs_redacted(&combined(&first), &profile);
    let (restarted, restarted_base) = start_daemon(&data_dir, &profile, &kms).await;
    let client = sdk_client(&restarted_base, TOKEN);
    let active: Value = client
        .active_index_generation("claim-fulltext")
        .await
        .unwrap();
    assert_eq!(
        (active["generation"].as_u64(), active["state"].as_str()),
        (Some(2), Some("active"))
    );
    let ready: Value = client.readiness().await.unwrap();
    assert_eq!(
        (ready["status"].as_str(), ready["commit_seq"].as_u64()),
        (Some("ready"), Some(7))
    );
    drop(client);
    let second = restarted.shutdown();
    assert!(
        second.status.success(),
        "restarted daemon failed: {}",
        combined(&second)
    );
    assert_logs_redacted(&combined(&second), &profile);
    assert_tree_omits(&data_dir, PLAINTEXT_MARKER.as_bytes());
    assert!(kms.generates.load(Ordering::SeqCst) > 0);
    assert!(kms.decrypts.load(Ordering::SeqCst) > 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "starts the production daemon and local signed KMS fixture"]
async fn rust_sdk_executes_encrypted_memory_lifecycle() {
    let repository = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let root = tempfile::tempdir_in(&repository).unwrap();
    let profile = write_profile(root.path());
    let data_dir = root.path().join("database");
    let kms = FakeKms::start();
    let (daemon, base_url) = start_daemon(&data_dir, &profile, &kms).await;
    let client = sdk_client(&base_url, TOKEN);
    let request = json!({
        "id": "rust-sdk-encrypted-memory",
        "kind": "episodic",
        "agent_id": "rust-sdk-encrypted-agent",
        "content": {"result": MEMORY_PLAINTEXT_MARKER},
        "text": MEMORY_PLAINTEXT_MARKER,
        "source_digest": "sha256:rust-sdk-encrypted-memory"
    });
    let created: Value = client
        .upsert_memory("rust-memory-create", &request)
        .await
        .unwrap();
    assert_eq!(
        (created["version"].as_u64(), created["commit_seq"].as_u64()),
        (Some(1), Some(1))
    );
    let replay: Value = client
        .upsert_memory("rust-memory-create", &request)
        .await
        .unwrap();
    assert_eq!(replay["idempotent_replay"], true);
    let listed: Value = client
        .list_memories(Some("rust-sdk-encrypted-agent"))
        .await
        .unwrap();
    assert_eq!(listed.as_array().unwrap().len(), 1);
    assert_eq!(listed[0]["id"], "rust-sdk-encrypted-memory");
    let searched: Value = client
        .search_memories(&json!({
            "agent_id": "rust-sdk-encrypted-agent",
            "text": "encrypted memory production",
            "trace": true
        }))
        .await
        .unwrap();
    assert_eq!(searched["records"][0]["id"], "rust-sdk-encrypted-memory");
    assert_eq!(
        searched["trace"]["access_operator"],
        "authority_version_scan"
    );
    assert_eq!(
        searched["trace"]["fallback_reason"],
        "MEMORY_FULLTEXT_INDEX_UNAVAILABLE"
    );
    let feedback_request = json!({
        "target": {
            "target_type": "memory",
            "memory_id": "rust-sdk-encrypted-memory",
            "version": 1
        },
        "actor_kind": "user",
        "signal": "helpful",
        "reason": "rust SDK encrypted feedback"
    });
    let feedback: Value = client
        .record_memory_feedback("rust-memory-feedback", &feedback_request)
        .await
        .unwrap();
    assert_eq!(feedback["commit_seq"], 2);
    let feedback_id = feedback["id"].as_str().unwrap().to_owned();
    let stored: Value = client.get_memory_feedback(&feedback_id).await.unwrap();
    assert_eq!(stored["authority"], "authenticated");
    let searched_feedback: Value = client
        .search_memory_feedback(&json!({
            "target": feedback_request["target"],
            "limit": 10
        }))
        .await
        .unwrap();
    assert_eq!(searched_feedback["records"].as_array().unwrap().len(), 1);
    let second_request = json!({
        "id": "rust-sdk-encrypted-memory-second",
        "kind": "episodic",
        "agent_id": "rust-sdk-encrypted-agent",
        "content": {"result": format!("{MEMORY_PLAINTEXT_MARKER} second")},
        "text": format!("{MEMORY_PLAINTEXT_MARKER} second"),
        "source_digest": "sha256:rust-sdk-encrypted-memory-second"
    });
    let second_created: Value = client
        .upsert_memory("rust-memory-create-second", &second_request)
        .await
        .unwrap();
    assert_eq!(second_created["commit_seq"], 3);
    let consolidation_request = json!({
        "id": "rust-sdk-encrypted-derived-lesson",
        "mode": "derive_lesson",
        "source_memories": [
            {"memory_id": "rust-sdk-encrypted-memory-second", "version": 1},
            {"memory_id": "rust-sdk-encrypted-memory", "version": 1}
        ],
        "agent_id": "rust-sdk-encrypted-agent",
        "content": {"lesson": format!("{MEMORY_PLAINTEXT_MARKER} derived")},
        "text": format!("{MEMORY_PLAINTEXT_MARKER} derived"),
        "event_time": 100
    });
    let consolidated: Value = client
        .consolidate_memory("rust-memory-consolidate", &consolidation_request)
        .await
        .unwrap();
    assert_eq!(consolidated["commit_seq"], 4);
    let consolidation_id = consolidated["id"].as_str().unwrap().to_owned();
    let proof: Value = client
        .get_memory_consolidation(&consolidation_id)
        .await
        .unwrap();
    assert_eq!(
        proof["target_memory_id"],
        "rust-sdk-encrypted-derived-lesson"
    );
    assert_eq!(proof["feedback_ids"].as_array().unwrap().len(), 1);
    let derived: Value = client
        .search_memories(&json!({
            "agent_id": "rust-sdk-encrypted-agent",
            "text": "encrypted memory production marker derived"
        }))
        .await
        .unwrap();
    assert_eq!(
        derived["records"][0]["id"],
        "rust-sdk-encrypted-derived-lesson"
    );
    let reviewed_request = json!({
        "target": {
            "target_type": "query_answer",
            "query_digest": "sha256:11111111",
            "answer_digest": "sha256:22222222",
            "snapshot_seq": 1
        },
        "actor_kind": "reviewer",
        "signal": "correct",
        "reason": "rust SDK encrypted reviewed feedback"
    });
    let reviewed: Value = client
        .record_reviewed_memory_feedback("rust-memory-feedback-reviewed", &reviewed_request)
        .await
        .unwrap();
    assert_eq!(reviewed["commit_seq"], 5);
    let reviewed_id = reviewed["id"].as_str().unwrap().to_owned();
    let stored_reviewed: Value = client.get_memory_feedback(&reviewed_id).await.unwrap();
    assert_eq!(stored_reviewed["authority"], "reviewed");
    let expiry = epoch_millis() + 5_000;
    let ttl_request = json!({
        "id": "rust-sdk-encrypted-working-memory",
        "kind": "working",
        "agent_id": "rust-sdk-encrypted-agent",
        "content": {"result": format!("{MEMORY_PLAINTEXT_MARKER} ttl")},
        "text": format!("{MEMORY_PLAINTEXT_MARKER} ttl"),
        "expires_at": expiry
    });
    let ttl_created: Value = client
        .upsert_memory("rust-memory-ttl-create", &ttl_request)
        .await
        .unwrap();
    assert_eq!(ttl_created["commit_seq"], 6);
    while epoch_millis() < expiry {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let reap_request = json!({"cutoff": expiry, "max_items": 10});
    let reaped: Value = client
        .reap_expired_memories("rust-memory-ttl-reap", &reap_request)
        .await
        .unwrap();
    assert_eq!(
        (reaped["reaped"].as_u64(), reaped["commit_seq"].as_u64()),
        (Some(1), Some(7))
    );
    let ttl_replay: Value = client
        .reap_expired_memories("rust-memory-ttl-reap", &reap_request)
        .await
        .unwrap();
    assert_eq!(ttl_replay["idempotent_replay"], true);
    let deleted: Value = client
        .delete_memory(
            "rust-sdk-encrypted-memory",
            "rust-memory-delete",
            &json!({"expected_version": 1}),
        )
        .await
        .unwrap();
    assert_eq!(
        (deleted["version"].as_u64(), deleted["commit_seq"].as_u64()),
        (Some(2), Some(8))
    );
    let provenance_request = json!({
        "id": "rust-sdk-encrypted-provenance",
        "kind": "tool",
        "external_id": PROVENANCE_PLAINTEXT_MARKER,
        "version": "1",
        "digest": "sha256:12345678",
        "uri": "urn:rust-sdk:encrypted-provenance",
        "producer_system": "rust-sdk-encrypted-runtime"
    });
    let provenance_created: Value = client
        .register_provenance("rust-provenance-create", &provenance_request)
        .await
        .unwrap();
    assert_eq!(provenance_created["commit_seq"], 9);
    let provenance_id = provenance_created["id"].as_str().unwrap().to_owned();
    let stored_provenance: Value = client.get_provenance(&provenance_id).await.unwrap();
    assert_eq!(
        stored_provenance["external_id"],
        PROVENANCE_PLAINTEXT_MARKER
    );
    let receipt_request = json!({
        "id": "rust-sdk-encrypted-execution",
        "invocation_id": "rust-sdk-encrypted-invocation",
        "producer_system": "rust-sdk-encrypted-runtime",
        "started_at": 100,
        "finished_at": 200,
        "input_digest": "sha256:11111111",
        "output_digest": "sha256:22222222",
        "external_provenance_ids": [provenance_id],
        "knowledge_snapshot": 9,
        "status": "succeeded",
        "signature": "rust-sdk-encrypted-signature"
    });
    let receipt_created: Value = client
        .record_execution("rust-execution-create", &receipt_request)
        .await
        .unwrap();
    assert_eq!(receipt_created["commit_seq"], 10);
    let receipt_id = receipt_created["id"].as_str().unwrap().to_owned();
    let stored_receipt: Value = client.get_execution(&receipt_id).await.unwrap();
    assert_eq!(stored_receipt["status"], "succeeded");
    let adjudication_request = json!({
        "disposition": "invalidated",
        "expected_revision": 0,
        "expected_revision_commit_seq": 2,
        "reason": ADJUDICATION_PLAINTEXT_MARKER,
        "deadline_ms": 5_000
    });
    let reviewer = sdk_client(&base_url, REVIEWER_TOKEN);
    let adjudication: Value = reviewer
        .adjudicate_memory_feedback(
            &feedback_id,
            "rust-memory-feedback-adjudicate",
            &adjudication_request,
        )
        .await
        .unwrap();
    assert_eq!(adjudication["commit_seq"], 11);
    let adjudication_id = adjudication["id"].as_str().unwrap().to_owned();
    let current: Value = client
        .get_memory_feedback_adjudication(&feedback_id)
        .await
        .unwrap();
    assert_eq!(current["disposition"], "invalidated");
    assert_eq!(current["adjudication_id"], adjudication_id);
    let history: Value = client
        .search_memory_feedback_adjudications(
            &feedback_id,
            &json!({"limit": 1, "deadline_ms": 5_000}),
        )
        .await
        .unwrap();
    assert_eq!(history["records"][0]["id"], adjudication_id);
    drop(reviewer);
    drop(client);

    let first = daemon.shutdown();
    assert!(
        first.status.success(),
        "daemon failed: {}",
        combined(&first)
    );
    assert_logs_redacted(&combined(&first), &profile);
    let (restarted, restarted_base) = start_daemon(&data_dir, &profile, &kms).await;
    let client = sdk_client(&restarted_base, TOKEN);
    let listed: Value = client
        .list_memories(Some("rust-sdk-encrypted-agent"))
        .await
        .unwrap();
    let mut listed_ids = listed
        .as_array()
        .unwrap()
        .iter()
        .map(|record| record["id"].as_str().unwrap())
        .collect::<Vec<_>>();
    listed_ids.sort_unstable();
    assert_eq!(
        listed_ids,
        vec![
            "rust-sdk-encrypted-derived-lesson",
            "rust-sdk-encrypted-memory-second"
        ]
    );
    let replayed_delete: Value = client
        .delete_memory(
            "rust-sdk-encrypted-memory",
            "rust-memory-delete",
            &json!({"expected_version": 1}),
        )
        .await
        .unwrap();
    assert_eq!(replayed_delete["idempotent_replay"], true);
    let replayed_ttl: Value = client
        .reap_expired_memories("rust-memory-ttl-reap", &reap_request)
        .await
        .unwrap();
    assert_eq!(replayed_ttl["idempotent_replay"], true);
    let replayed_feedback: Value = client
        .record_memory_feedback("rust-memory-feedback", &feedback_request)
        .await
        .unwrap();
    assert_eq!(replayed_feedback["idempotent_replay"], true);
    let replayed_consolidation: Value = client
        .consolidate_memory("rust-memory-consolidate", &consolidation_request)
        .await
        .unwrap();
    assert_eq!(replayed_consolidation["idempotent_replay"], true);
    assert_eq!(replayed_consolidation["commit_seq"], 4);
    let durable_proof: Value = client
        .get_memory_consolidation(&consolidation_id)
        .await
        .unwrap();
    assert_eq!(durable_proof["proof_digest"], proof["proof_digest"]);
    let stored_feedback: Value = client.get_memory_feedback(&feedback_id).await.unwrap();
    assert_eq!(stored_feedback["commit_seq"], 2);
    let stored_reviewed: Value = client.get_memory_feedback(&reviewed_id).await.unwrap();
    assert_eq!(stored_reviewed["commit_seq"], 5);
    let replayed_provenance: Value = client
        .register_provenance("rust-provenance-create", &provenance_request)
        .await
        .unwrap();
    assert_eq!(replayed_provenance["idempotent_replay"], true);
    assert_eq!(replayed_provenance["commit_seq"], 9);
    let durable_provenance: Value = client.get_provenance(&provenance_id).await.unwrap();
    assert_eq!(
        durable_provenance["external_id"],
        PROVENANCE_PLAINTEXT_MARKER
    );
    let replayed_receipt: Value = client
        .record_execution("rust-execution-create", &receipt_request)
        .await
        .unwrap();
    assert_eq!(replayed_receipt["idempotent_replay"], true);
    assert_eq!(replayed_receipt["commit_seq"], 10);
    let durable_receipt: Value = client.get_execution(&receipt_id).await.unwrap();
    assert_eq!(durable_receipt["external_provenance_ids"][0], provenance_id);
    let reviewer = sdk_client(&restarted_base, REVIEWER_TOKEN);
    let replayed_adjudication: Value = reviewer
        .adjudicate_memory_feedback(
            &feedback_id,
            "rust-memory-feedback-adjudicate",
            &adjudication_request,
        )
        .await
        .unwrap();
    assert_eq!(replayed_adjudication["idempotent_replay"], true);
    assert_eq!(replayed_adjudication["id"], adjudication_id);
    assert_eq!(replayed_adjudication["commit_seq"], 11);
    let durable_adjudication: Value = client
        .get_memory_feedback_adjudication(&feedback_id)
        .await
        .unwrap();
    assert_eq!(durable_adjudication["revision"], 1);
    assert_eq!(durable_adjudication["adjudication_id"], adjudication_id);
    drop(reviewer);
    let ready: Value = client.readiness().await.unwrap();
    assert_eq!(ready["commit_seq"], 11);
    drop(client);
    let second = restarted.shutdown();
    assert!(
        second.status.success(),
        "restarted daemon failed: {}",
        combined(&second)
    );
    assert_logs_redacted(&combined(&second), &profile);
    assert_tree_omits(&data_dir, MEMORY_PLAINTEXT_MARKER.as_bytes());
    assert_tree_omits(&data_dir, PROVENANCE_PLAINTEXT_MARKER.as_bytes());
    assert_tree_omits(&data_dir, ADJUDICATION_PLAINTEXT_MARKER.as_bytes());
    assert!(kms.generates.load(Ordering::SeqCst) > 0);
    assert!(kms.decrypts.load(Ordering::SeqCst) > 0);
}

fn sdk_client(base_url: &str, token: &str) -> Client {
    Client::new(
        ClientConfig::builder(base_url, token)
            .allow_insecure_loopback(true)
            .request_timeout(Duration::from_secs(30))
            .build()
            .unwrap(),
    )
    .unwrap()
}

fn epoch_millis() -> i64 {
    i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap()
}

async fn start_daemon(data_dir: &Path, profile: &Path, kms: &FakeKms) -> (Daemon, String) {
    let keys = format!(
        "{TOKEN}=system|allow=metrics.read+knowledge.read+knowledge.write+retrieval.execute+index.read+index.manage+memory.read+memory.write+memory.manage+provenance.read+provenance.write+receipt.read+receipt.write,{REVIEWER_TOKEN}=system|allow=memory.read+memory.manage"
    );
    start_daemon_with_keys(data_dir, profile, kms, &keys).await
}

async fn start_daemon_with_keys(
    data_dir: &Path,
    profile: &Path,
    kms: &FakeKms,
    api_keys: &str,
) -> (Daemon, String) {
    let reservation = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = reservation.local_addr().unwrap();
    drop(reservation);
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
            api_keys,
        ])
        .env("AWS_ACCESS_KEY_ID", "test-access")
        .env("AWS_SECRET_ACCESS_KEY", "test-secret")
        .env("AWS_EC2_METADATA_DISABLED", "true")
        .env("AWS_ENDPOINT_URL", format!("http://{}", kms.address))
        .env("RUST_LOG", "info")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut daemon = Daemon(Some(child));
    let base_url = format!("http://{address}");
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if let Some(status) = daemon.0.as_mut().unwrap().try_wait().unwrap() {
            panic!("encrypted daemon exited during startup: {status}");
        }
        let result: Result<Value, _> = sdk_client(&base_url, TOKEN).readiness().await;
        if result.is_ok() {
            break;
        }
        assert!(Instant::now() < deadline, "encrypted daemon was not ready");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    (daemon, base_url)
}

fn run_candidate(command: &mut Command, base_url: &str, language: &str) {
    let output = command
        .env("COGNIVIUM_ENCRYPTED_INDEX_E2E_BASE_URL", base_url)
        .env("COGNIVIUM_ENCRYPTED_INDEX_E2E_TOKEN", TOKEN)
        .env("NO_PROXY", "127.0.0.1,localhost")
        .env("no_proxy", "127.0.0.1,localhost")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{language} encrypted SDK candidate failed: {}",
        combined(&output)
    );
}

fn write_profile(root: &Path) -> PathBuf {
    let profile = root.join("encrypted-profile.json");
    fs::write(
        &profile,
        format!(
            r#"{{
                "format_version": 1,
                "database_id": "{DATABASE_ID_TEXT}",
                "security_domain": "62626262-6262-6262-6262-626262626262",
                "aws_region": "us-east-1",
                "active_key_arn": "{KEY_ARN}",
                "historical_key_arns": [],
                "kms_timeout_millis": 5000
            }}"#
        ),
    )
    .unwrap();
    fs::set_permissions(&profile, fs::Permissions::from_mode(0o600)).unwrap();
    profile
}

fn assert_logs_redacted(logs: &str, profile: &Path) {
    for secret in [
        KEY_ARN,
        TOKEN,
        REVIEWER_TOKEN,
        DATABASE_ID_TEXT,
        profile.to_str().unwrap(),
    ] {
        assert!(
            !logs.contains(secret),
            "encrypted daemon log leaked protected input"
        );
    }
}

fn assert_tree_omits(path: &Path, needle: &[u8]) {
    for entry in fs::read_dir(path).unwrap() {
        let entry = entry.unwrap();
        let metadata = fs::symlink_metadata(entry.path()).unwrap();
        if metadata.file_type().is_dir() {
            assert_tree_omits(&entry.path(), needle);
        } else if metadata.file_type().is_file() {
            let bytes = fs::read(entry.path()).unwrap();
            assert!(
                !bytes.windows(needle.len()).any(|window| window == needle),
                "database tree contains known business plaintext"
            );
        }
    }
}

fn combined(output: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}
