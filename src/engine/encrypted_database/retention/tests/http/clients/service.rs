use super::*;
use std::process::{Child, Command, Stdio};
use std::time::Instant;

pub(super) struct Server {
    child: Child,
    evidence: PathBuf,
    pub base: String,
}
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
impl Server {
    pub async fn start(root: &Path, evidence: &Path, replay: bool) -> Self {
        let label = if replay { "after" } else { "before" };
        let ready = evidence.join(format!("server-{label}.ready"));
        assert!(!ready.exists());
        let executable = std::env::current_exe().unwrap();
        let child = Command::new(executable)
            .args(["--ignored", "--exact", "engine::encrypted_database::retention::tests::http::clients::service::encrypted_retention_service_child", "--nocapture"])
            .env("COGNIVIUM_ENCRYPTED_RETENTION_CHILD_ROOT", root)
            .env("COGNIVIUM_ENCRYPTED_RETENTION_CHILD_READY", &ready)
            .env("COGNIVIUM_ENCRYPTED_RETENTION_CHILD_REPLAY", if replay { "1" } else { "0" })
            .stdin(Stdio::null())
            .stdout(std::fs::File::create(evidence.join(format!("server-{label}.stdout"))).unwrap())
            .stderr(std::fs::File::create(evidence.join(format!("server-{label}.stderr"))).unwrap())
            .spawn().unwrap();
        let mut server = Self {
            child,
            evidence: evidence.join(format!("server-{label}.exit")),
            base: String::new(),
        };
        let started = Instant::now();
        loop {
            if ready.is_file() {
                server.base = std::fs::read_to_string(&ready).unwrap();
                break;
            }
            assert!(
                server.child.try_wait().unwrap().is_none(),
                "service failed before readiness"
            );
            assert!(
                started.elapsed() < Duration::from_secs(5),
                "service startup original 5 second window"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        server
    }
    pub async fn stop(&mut self) {
        self.child.kill().unwrap();
        let status = self.child.wait().unwrap();
        std::fs::write(&self.evidence, status.to_string()).unwrap();
        assert!(
            !status.success(),
            "restart must actually terminate the service process"
        );
    }
}

#[tokio::test]
#[ignore = "internal process child; parent owns physical admission and fixture"]
async fn encrypted_retention_service_child() {
    let root =
        std::env::var_os("COGNIVIUM_ENCRYPTED_RETENTION_CHILD_ROOT").expect("parent fixture root");
    let ready = std::env::var_os("COGNIVIUM_ENCRYPTED_RETENTION_CHILD_READY")
        .expect("parent readiness file");
    let replay = std::env::var("COGNIVIUM_ENCRYPTED_RETENTION_CHILD_REPLAY").unwrap();
    assert!(replay == "0" || replay == "1");
    let provider = Arc::new(super::super::super::fixture::Provider::default());
    provider.deny_outputs.store(replay == "1", Ordering::SeqCst);
    // The interoperability matrix uses the product's default sort policy.
    // The separate HTTP L1 fixtures continue to stress one-record runs.
    let config = DatabaseConfig::new(root).with_encryption(
        DatabaseEncryptionConfig::new([51; 16], [52; 16], super::super::super::fixture::KEY)
            .unwrap(),
    );
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider)
        .unwrap();
    let db = Arc::new(EncryptedDatabase::open(config, runtime).unwrap());
    let router = encrypted_database_router(db, keys(), 128 * 1024).layer(
        axum::middleware::from_fn(|request: axum::extract::Request, next: axum::middleware::Next| async move {
            let path = request.uri().path().to_owned();
            let started = Instant::now();
            let response = next.run(request).await;
            eprintln!("ENCRYPTED_RETENTION_LIVE_REQUEST {}", serde_json::json!({
                "path": path, "status": response.status().as_u16(), "elapsed_millis": started.elapsed().as_millis()
            }));
            response
        })
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    std::fs::write(ready, format!("http://{}", listener.local_addr().unwrap())).unwrap();
    axum::serve(listener, router).await.unwrap();
}
