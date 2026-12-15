//! Existing Rust SDK, actual product router and a hard-restarted Some Active service.
use super::*;
use serde_json::{Value, json};
use std::{
    path::Path,
    process::{Child, Command, Stdio},
    time::Instant,
};

const ROOT: &str = "COGNIVIUM_ACTIVE_HTTP_ROOT";
const READY: &str = "COGNIVIUM_ACTIVE_HTTP_READY";
const ENTRY: &str = "engine::initialization::encrypted_bootstrap::tests::retention_restore::online::http::actual_some_active_http_sdk_commits_ready_and_replays_after_service_process_restart";

async fn serve(root: &Path, ready: &Path) {
    let config = DatabaseConfig::new(root).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    let resources = DatabaseRuntime::default()
        .with_encryption_key_provider(Arc::new(ControlledProvider::default()))
        .unwrap();
    let db = Arc::new(EncryptedDatabase::open(config, resources).unwrap());
    assert_eq!(db.active_retention_generation_for_test(), Some(7));
    db.ready().unwrap();
    let keys = crate::api::ApiKeys::parse(
        "active-writer=tenant|roles=writer,active-admin=system|subject=active-http-admin|allow=retention.manage,active-reader=system|allow=retention.read,active-tenant-admin=tenant|allow=retention.manage",
    ).unwrap();
    let router = crate::api::encrypted_database_router(db, keys, 128 * 1024);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    // Publish the complete controller address; readers must never observe the
    // transient empty file produced by create-before-write on a busy device.
    let pending = ready.with_extension("pending");
    std::fs::write(
        &pending,
        format!("http://{}", listener.local_addr().unwrap()),
    )
    .unwrap();
    std::fs::rename(pending, ready).unwrap();
    axum::serve(listener, router).await.unwrap();
}

struct Server {
    child: Child,
    base: String,
    exit: std::path::PathBuf,
}
impl Server {
    async fn start(root: &Path, evidence: &Path, phase: &str) -> Self {
        let ready = evidence.join(format!("{phase}.ready"));
        assert!(!ready.exists());
        let child = Command::new(std::env::current_exe().unwrap())
            .args([ENTRY, "--exact", "--nocapture"])
            .env(ROOT, root)
            .env(READY, &ready)
            .stdin(Stdio::null())
            .stdout(std::fs::File::create(evidence.join(format!("{phase}.stdout"))).unwrap())
            .stderr(std::fs::File::create(evidence.join(format!("{phase}.stderr"))).unwrap())
            .spawn()
            .unwrap();
        let mut server = Self {
            child,
            base: String::new(),
            exit: evidence.join(format!("{phase}.exit")),
        };
        let endpoint = Instant::now() + Duration::from_secs(30);
        loop {
            if ready.is_file() {
                server.base = std::fs::read_to_string(&ready).unwrap();
                break;
            }
            assert!(
                server.child.try_wait().unwrap().is_none(),
                "actual Active service failed before binding; inspect {}",
                evidence.display()
            );
            assert!(
                Instant::now() < endpoint,
                "actual service test controller expired"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        server
    }
    fn stop(mut self) {
        self.child.kill().unwrap();
        let status = self.child.wait().unwrap();
        std::fs::write(&self.exit, status.to_string()).unwrap();
        assert!(
            !status.success(),
            "service must actually terminate before authenticated restart"
        );
    }
}
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn client(base: &str, token: &str) -> cognivium_client::Client {
    cognivium_client::Client::new(
        cognivium_client::ClientConfig::builder(base, token)
            .allow_insecure_loopback(true)
            .request_timeout(Duration::from_secs(5))
            .max_response_bytes(131072)
            .build()
            .unwrap(),
    )
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn actual_some_active_http_sdk_commits_ready_and_replays_after_service_process_restart() {
    if let Some(root) = std::env::var_os(ROOT) {
        serve(
            Path::new(&root),
            Path::new(&std::env::var_os(READY).unwrap()),
        )
        .await;
        unreachable!();
    }
    let _physical = crate::engine::test_native_admission::physical_permit();
    let f = seed(true, 0);
    let output = captured_storage_prefix::Input::from(tempfile::tempdir().unwrap());
    let register: cognivium_client::RetentionRegisterRequest = serde_json::from_str(
        r#"{"provider":"retention.paged","options":{"version":1},"deadline_ms":30000}"#,
    )
    .unwrap();
    let build = cognivium_client::RetentionBuildRequest {
        deadline_ms: 30_000,
        ..Default::default()
    };
    let mut original: Option<Value> = None;
    for phase in ["before", "after"] {
        let server = Server::start(f.root.path(), output.path(), phase).await;
        let writer = client(&server.base, "active-writer");
        let admin = client(&server.base, "active-admin");
        if phase == "before" {
            for token in ["active-reader", "active-tenant-admin"] {
                let denied = client(&server.base, token)
                    .register_retention_generation("active-http-register", &register)
                    .await
                    .unwrap_err();
                assert_eq!(denied.server().unwrap().code, "FORBIDDEN");
            }
        }
        let ingested: crate::model::IngestResponse = writer
            .ingest("active-http-ingest", &crate::engine::tests::input())
            .await
            .unwrap();
        assert_eq!(ingested.commit_seq, 4);
        let registered = admin
            .register_retention_generation("active-http-register", &register)
            .await
            .unwrap();
        assert_eq!((registered.generation, registered.commit_seq), (8, 5));
        let built = admin
            .build_retention_generation(8, "active-http-ready", &build)
            .await
            .unwrap();
        assert_eq!(built.commit_seq, 6);
        assert_eq!(
            built.state,
            cognivium_client::RetentionLifecycleState::Ready
        );
        let replayed = phase == "after";
        assert_eq!(
            (
                ingested.idempotent_replay,
                registered.idempotent_replay,
                built.idempotent_replay,
            ),
            (replayed, replayed, replayed)
        );
        let actual = json!([ingested, registered, built]);
        if let Some(mut expected) = original.take() {
            // Knowledge uses its original camelCase wire contract; Retention
            // uses snake_case. Compare every other field of all three receipts.
            expected[0]["idempotentReplay"] = true.into();
            expected[1]["idempotent_replay"] = true.into();
            expected[2]["idempotent_replay"] = true.into();
            assert_eq!(actual, expected);
            let continued: crate::model::IngestResponse = writer
                .ingest("active-http-continued", &crate::engine::tests::input())
                .await
                .unwrap();
            assert_eq!(continued.commit_seq, 7);
        } else {
            original = Some(actual.clone());
        }
        let _: Value = writer.readiness().await.unwrap();
        std::fs::write(
            output.path().join(format!("{phase}.receipts.json")),
            serde_json::to_vec_pretty(&actual).unwrap(),
        )
        .unwrap();
        eprintln!("ACTIVE_HTTP_SDK phase={phase} receipts={actual}");
        server.stop();
    }
    let (reopened, _, _) = public(&f);
    reopened.ready().unwrap();
    assert_eq!(reopened.commit_seq().unwrap(), 7);
    assert_eq!(reopened.active_retention_generation_for_test(), Some(7));
    assert_eq!(reopened.metrics().unwrap().transaction_memory.used, 0);
    eprintln!("ACTIVE_HTTP_EVIDENCE_ROOT={:?}", output.keep());
}
