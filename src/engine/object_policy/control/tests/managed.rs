use super::*;
use cognivium_replication_api::{LineageId, SourceId};
use cognivium_replication_local::LocalPackageStore;
use cognivium_resource_governor::DeviceIoGovernor;

fn fixture() -> (
    tempfile::TempDir,
    Database,
    Arc<ObjectSecurityAnchorControl>,
    DatabaseConfig,
    PathBuf,
) {
    let (root, writer, control) = setup();
    let backup = root.path().join("backup");
    writer.checkpoint().unwrap();
    writer.backup(&backup).unwrap();
    writer
        .enable_replication_source(ReplicationSourceEnableRequest {
            backup_directory: backup.clone(),
            lineage_id: LineageId::parse("anchor-lineage").unwrap(),
            source_id: SourceId::parse("anchor-writer").unwrap(),
            term: 1,
        })
        .unwrap();
    let mut config = test_config::bounded_database_fixture(&root.path().join("managed"));
    config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    Database::initialize_managed_replica(
        config.clone(),
        ManagedReplicaSeedRequest {
            backup_directory: backup,
            lineage_id: LineageId::parse("anchor-lineage").unwrap(),
            source_id: SourceId::parse("anchor-writer").unwrap(),
            term: 1,
        },
    )
    .unwrap();
    let path = root.path().join("observe.json");
    private(&path, document(root.path(), "observe").to_string());
    (root, writer, control, config, path)
}
fn advance(
    root: &Path,
    writer: &Database,
    control: &ObjectSecurityAnchorControl,
    config: &DatabaseConfig,
) {
    publish(root, writer, control, 2, "admin");
    assert_eq!(
        control
            .refresh(writer, &AtomicBool::new(false))
            .unwrap()
            .current,
        1
    );
    install_current(writer, config);
}
fn install_current(writer: &Database, config: &DatabaseConfig) {
    writer
        .export_replication_package(
            ReplicationExportRequest {
                target_page_bytes: 16 * 1024,
                maximum_pages: 32,
                maximum_payload_bytes: 1024 * 1024,
                ..Default::default()
            },
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap()
        .unwrap();
    let packages = LocalPackageStore::open(
        writer.config.data_dir.join("replication"),
        DeviceIoGovernor::new(config.resources.io.clone()).unwrap(),
        config.replication,
    )
    .unwrap();
    Database::install_managed_replica(
        config.clone(),
        ManagedReplicaInstallRequest {
            source: &packages,
            target_head: 3,
            deadline: Deadline::after(Duration::from_secs(30)),
        },
    )
    .unwrap();
}

#[test]
fn actual_managed_replica_switch_checks_current_native_head_and_actual_retained_parent() {
    let (root, writer, control, config, path) = fixture();
    let service = ManagedReplicaService::open(config.clone()).unwrap();
    let before = service.acquire().unwrap();
    let observer = before
        .database()
        .prepare_object_security_anchor_control(
            &path,
            &mut ObjectSecurityAnchorControl::startup_budget(),
        )
        .unwrap();
    observer
        .validate_lifecycle_root(
            before.database(),
            &config.data_dir,
            &mut observer.operation_budget(),
        )
        .unwrap();
    assert_eq!(
        observer
            .refresh(before.database(), &AtomicBool::new(false))
            .unwrap()
            .current,
        1
    );
    advance(root.path(), &writer, &control, &config);
    assert_eq!(
        observer
            .refresh(before.database(), &AtomicBool::new(false))
            .unwrap()
            .failed,
        1
    );
    assert!(check(&observer, before.database()).is_err());
    assert!(service.refresh().unwrap().switched);
    let current = service.acquire().unwrap();
    assert_eq!(current.installed_head(), 3);
    assert_eq!(
        observer
            .refresh(current.database(), &AtomicBool::new(false))
            .unwrap()
            .current,
        1
    );
    check(&observer, current.database()).unwrap();
    assert!(
        observer
            .current_source()
            .unwrap()
            .shares_memory_account(current.database().resource_governor.retained_memory())
    );
    assert!(check(&observer, before.database()).is_err());
}

#[tokio::test]
#[ignore = "requires sealed actual cogniviumd and loopback sockets"]
async fn actual_daemon_managed_generation_switch_keeps_anchor_monitor_and_refuses_retired_native_head()
 {
    use std::process::{Child, Command};
    struct Guard(Child);
    impl Drop for Guard {
        fn drop(&mut self) {
            if self.0.try_wait().unwrap().is_none() {
                let _ = self.0.kill();
                let _ = self.0.wait();
            }
        }
    }
    let program =
        std::env::var_os("COGNIVIUM_SECURITY_ANCHOR_DAEMON").expect("sealed daemon path required");
    let (root, writer, control, config, path) = fixture();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let evidence = PathBuf::from(
        std::env::var_os("COGNIVIUM_SECURITY_ANCHOR_EVIDENCE")
            .expect("persistent evidence directory required"),
    );
    fs::create_dir_all(&evidence).unwrap();
    let log = evidence.join("managed-daemon.log");
    let stream = fs::File::create(&log).unwrap();
    let mut child = Guard(
        Command::new(program)
            .args(["serve", "--data-dir"])
            .arg(&config.data_dir)
            .args([
                "--listen",
                &address.to_string(),
                "--managed-replica",
                "--access-mode",
                "read-only-replica",
                "--security-anchor-control-file",
            ])
            .arg(&path)
            .args([
                "--index-maintenance-interval-ms",
                "0",
                "--replica-refresh-interval-ms",
                "100",
                "--replica-reclaim-interval-ms",
                "0",
            ])
            .env("COGNIVIUM_API_KEYS", "health-a=tenant-a|allow=metrics.read")
            .env_remove("COGNIVIUM_API_KEYS_FILE")
            .env_remove("COGNIVIUM_SIGNED_TOKEN_TRUST_FILE")
            .env_remove("COGNIVIUM_OIDC_AUTHORIZATION_FILE")
            .stdout(stream.try_clone().unwrap())
            .stderr(stream)
            .spawn()
            .unwrap(),
    );
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap();
    let base = format!("http://{address}");
    async fn ready(client: &reqwest::Client, base: &str, child: &mut Child) {
        let started = Instant::now();
        loop {
            assert!(
                child.try_wait().unwrap().is_none(),
                "actual daemon terminated"
            );
            if let Ok(response) = client
                .get(format!("{base}/health/security"))
                .bearer_auth("health-a")
                .send()
                .await
                && response.status() == reqwest::StatusCode::OK
            {
                return;
            }
            assert!(
                started.elapsed() < Duration::from_secs(60),
                "managed anchor did not become ready"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    ready(&client, &base, &mut child.0).await;
    publish(root.path(), &writer, &control, 2, "admin");
    assert_eq!(
        control
            .refresh(&writer, &AtomicBool::new(false))
            .unwrap()
            .current,
        1
    );
    let started = Instant::now();
    loop {
        assert!(child.0.try_wait().unwrap().is_none());
        if client
            .get(format!("{base}/health/security"))
            .bearer_auth("health-a")
            .send()
            .await
            .unwrap()
            .status()
            == reqwest::StatusCode::SERVICE_UNAVAILABLE
        {
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(60),
            "retired native head stayed ready"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    install_current(&writer, &config);
    let started = Instant::now();
    loop {
        assert!(child.0.try_wait().unwrap().is_none());
        let response = client
            .get(format!("{base}/metrics"))
            .bearer_auth("health-a")
            .send()
            .await
            .unwrap();
        let metrics: serde_json::Value = response.json().await.unwrap();
        private(&evidence.join("managed-metrics.json"), metrics.to_string());
        if metrics["commit_seq"] == serde_json::json!(3)
            && fs::read_to_string(&log)
                .unwrap()
                .contains("managed replica generation switched")
        {
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(60),
            "daemon did not switch to actual new generation"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    ready(&client, &base, &mut child.0).await;
    let text = fs::read_to_string(&log).unwrap();
    assert!(text.contains("managed replica generation switched"));
    assert!(
        client
            .get(format!("{base}/health/ready"))
            .send()
            .await
            .unwrap()
            .status()
            .is_success()
    );
    let code = std::process::Command::new("kill")
        .args(["-TERM", &child.0.id().to_string()])
        .status()
        .unwrap();
    assert!(code.success());
    let started = Instant::now();
    loop {
        if let Some(status) = child.0.try_wait().unwrap() {
            assert!(status.success());
            break;
        }
        assert!(started.elapsed() < Duration::from_secs(60));
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}
