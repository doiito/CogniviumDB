//! Actual loopback service processes and existing clients, including a hard restart.
use super::*;
use std::path::{Path, PathBuf};
use std::time::Duration;

mod mcp;
mod service;

async fn command(mut command: tokio::process::Command, evidence: &Path, name: &str) {
    let invocation = format!("{command:?}");
    std::fs::write(evidence.join(format!("{name}.command")), invocation).unwrap();
    command
        .kill_on_drop(true)
        .stdout(std::fs::File::create(evidence.join(format!("{name}.stdout"))).unwrap())
        .stderr(std::fs::File::create(evidence.join(format!("{name}.stderr"))).unwrap());
    let status = tokio::time::timeout(Duration::from_secs(15), command.status())
        .await
        .expect("actual SDK/MCP process must drain within 15 seconds")
        .unwrap();
    std::fs::write(evidence.join(format!("{name}.exit")), status.to_string()).unwrap();
    assert!(status.success(), "{name}: inspect {}", evidence.display());
}

async fn external(manifest: &Value, evidence: &Path, base: &str, phase: &str) {
    for entry in manifest["commands"].as_array().unwrap() {
        let name = entry["name"].as_str().unwrap();
        let argv = entry["argv"].as_array().unwrap();
        let mut cmd = tokio::process::Command::new(argv[0].as_str().unwrap());
        for arg in &argv[1..] {
            cmd.arg(arg.as_str().unwrap());
        }
        for (key, value) in entry["env"].as_object().unwrap() {
            cmd.env(key, value.as_str().unwrap());
        }
        cmd.args([phase, base])
            .arg(evidence.join(format!("{name}.receipts")));
        command(cmd, evidence, &format!("{name}-{phase}")).await;
    }
}

fn verify_inputs(manifest: &Value) {
    use sha2::{Digest, Sha256};
    use std::fmt::Write as _;
    for (path, digest) in manifest["inputs"].as_object().unwrap() {
        let mut actual = String::with_capacity(64);
        for byte in Sha256::digest(std::fs::read(path).unwrap()) {
            write!(&mut actual, "{byte:02x}").unwrap();
        }
        assert_eq!(
            &actual,
            digest.as_str().unwrap(),
            "compiled SDK input changed: {path}"
        );
    }
    assert_eq!(manifest["commands"].as_array().unwrap().len(), 4);
}

fn rust_client(base: &str, token: &str) -> cognivium_client::Client {
    use cognivium_client::{Client, ClientConfig};
    Client::new(
        ClientConfig::builder(base, token)
            .allow_insecure_loopback(true)
            .request_timeout(Duration::from_secs(5))
            .max_response_bytes(131072)
            .build()
            .unwrap(),
    )
    .unwrap()
}

async fn rust(base: &str, before: bool, original: Option<Value>) -> Value {
    let request = super::super::register();
    if before {
        for token in ["read-only-key", "tenant-admin"] {
            let error = rust_client(base, token)
                .register_retention_generation("encrypted-rust-denied", &request)
                .await
                .unwrap_err();
            assert_eq!(error.server().unwrap().code, "FORBIDDEN");
        }
    }
    let sdk = rust_client(base, "retention-admin");
    let registered = sdk
        .register_retention_generation("encrypted-rust-register", &request)
        .await
        .unwrap();
    let build = super::super::build();
    if before {
        let short = crate::RetentionBuildRequest {
            maximum_metadata_operations: 1,
            ..build
        };
        let error = sdk
            .build_retention_generation(registered.generation, "encrypted-rust-build", &short)
            .await
            .unwrap_err();
        assert_eq!(error.server().unwrap().code, "IO_OPERATION_LIMIT");
        assert_eq!(
            error
                .server()
                .unwrap()
                .retention_build_progress()
                .unwrap()
                .unwrap()
                .io
                .unwrap()
                .metadata_operations,
            1
        );
    }
    let ready = sdk
        .build_retention_generation(registered.generation, "encrypted-rust-build", &build)
        .await
        .unwrap();
    assert_eq!(
        ready.state,
        cognivium_client::RetentionLifecycleState::Ready
    );
    let actual = serde_json::json!([registered, ready]);
    if let Some(mut expected) = original {
        for item in expected.as_array_mut().unwrap() {
            item["idempotent_replay"] = true.into();
        }
        assert_eq!(actual, expected);
    }
    actual
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires source-bound compiled Python/TypeScript/Go/Java/MCP programs"]
async fn actual_existing_sdks_and_mcp_replay_encrypted_receipts_after_service_process_restart() {
    let _physical = physical();
    let evidence = PathBuf::from(
        std::env::var_os("COGNIVIUM_ENCRYPTED_RETENTION_LIVE_EVIDENCE")
            .expect("explicit evidence directory"),
    );
    assert!(evidence.is_dir());
    let manifest_path = std::env::var_os("COGNIVIUM_ENCRYPTED_RETENTION_LIVE_MANIFEST")
        .expect("explicit SDK manifest");
    let manifest: Value = serde_json::from_slice(&std::fs::read(manifest_path).unwrap()).unwrap();
    verify_inputs(&manifest);
    let f = Fixture::new(false, None, false);
    let db_root = f.config.data_dir.clone();
    assert!(!evidence.starts_with(&db_root));
    let head = f.head;
    drop(f.db);
    let mut first = service::Server::start(&db_root, &evidence, false).await;
    let rust_receipts = rust(&first.base, true, None).await;
    std::fs::write(
        evidence.join("rust.receipts"),
        serde_json::to_vec_pretty(&rust_receipts).unwrap(),
    )
    .unwrap();
    external(&manifest, &evidence, &first.base, "before").await;
    let mcp_receipts = mcp::exercise(&manifest, &evidence, &first.base, true, None).await;
    first.stop().await;
    let mut second = service::Server::start(&db_root, &evidence, true).await;
    rust(&second.base, false, Some(rust_receipts)).await;
    external(&manifest, &evidence, &second.base, "after").await;
    mcp::exercise(
        &manifest,
        &evidence,
        &second.base,
        false,
        Some(mcp_receipts),
    )
    .await;
    second.stop().await;
    verify_inputs(&manifest);
    let db = EncryptedDatabase::open(f.config, f.runtime).unwrap();
    assert_eq!(db.commit_seq().unwrap(), head + 14);
    db.ready().unwrap();
    for seq in head + 1..=head + 14 {
        assert_eq!(
            super::super::actual_subject(&db, seq),
            "http-retention-admin"
        );
    }
    std::fs::write(evidence.join("actual-result.json"), serde_json::to_vec_pretty(&serde_json::json!({
        "rust": 1, "python_sync_async": 2, "typescript": 1, "go": 1, "java": 1, "mcp": 1,
        "new_durable_commits": 14, "replayed_after_process_restart": true,
        "restart_rejects_new_index_and_scratch_keys": true, "physical_progress_metadata_operations": 1
    })).unwrap()).unwrap();
}
