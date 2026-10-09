//! Three actual language clients, no alternate server or transport.
use super::*;

#[tokio::test]
#[ignore = "requires source-bound daemon, Python/Node programs and SDK root in COGNIVIUM_RETENTION_WRITE_* environment"]
async fn actual_python_sync_async_typescript_management_progress_audit_and_replay_after_term() {
    let daemon = program("COGNIVIUM_RETENTION_WRITE_DAEMON");
    let sdk_root = PathBuf::from(
        std::env::var_os("COGNIVIUM_RETENTION_WRITE_SDK_ROOT").expect("source-bound SDK root"),
    );
    assert!(sdk_root.is_absolute() && sdk_root.is_dir());
    let runners = [
        Runner {
            program: program("COGNIVIUM_RETENTION_WRITE_PYTHON"),
            script: sdk_root.join("python/tests/retention_write_live.py"),
            python_path: Some(sdk_root.join("python/src")),
            name: "python-management",
        },
        Runner {
            program: program("COGNIVIUM_RETENTION_WRITE_NODE"),
            script: sdk_root.join("typescript/dist-tests/tests/retention-write-live.js"),
            python_path: None,
            name: "typescript-management",
        },
    ];
    for runner in &runners {
        assert!(runner.script.is_file());
    }
    let (root, db) = fixture(0);
    drop(db);
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let base = format!("http://{address}");
    let readiness = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let keys = format!(
        "{},language-manager=system|subject=python-ts-manager|allow=retention.manage,tenant-manager=tenant-a|allow=retention.manage",
        crate::api::retention::tests::KEYS
    );
    let mut first = Daemon::start_with_keys(&daemon, root.path(), address, 61, &keys);
    first.ready(&readiness, &base).await;
    for runner in &runners {
        runner.run(root.path(), &base, "before").await;
    }
    first.stop().await;
    drop(first);
    let mut second = Daemon::start_with_keys(&daemon, root.path(), address, 62, &keys);
    second.ready(&readiness, &base).await;
    for runner in &runners {
        runner.run(root.path(), &base, "after").await;
    }
    let health = super::super::read(&readiness, &base, "/v1/retention/health").await;
    assert_eq!(health["failed"], 3);
    let response = readiness
        .get(format!("{base}/v1/audit"))
        .bearer_auth("owner-key")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    let audit: Vec<crate::model::AuditEvent> = response.json().await.unwrap();
    for commit in 2..=10 {
        let entry = audit
            .iter()
            .find(|entry| entry.commit_seq == commit)
            .unwrap();
        assert_eq!(entry.subject, "python-ts-manager");
        assert_eq!(
            entry.action,
            format!(
                "retention.generation.{}",
                ["register", "build", "fail"][(commit as usize - 2) % 3]
            )
        );
    }
    second.stop().await;
    drop(second);
    let db = crate::engine::retention_control::tests::reopen(root.path());
    assert_eq!(db.metrics().unwrap().commit_seq, 10);
    db.verify().unwrap();
}
