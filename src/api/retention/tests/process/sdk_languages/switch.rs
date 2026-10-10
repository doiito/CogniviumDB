//! Actual synchronous Python, asynchronous Python and Node switch clients.
use super::*;

#[tokio::test]
#[ignore = "requires source-bound daemon, Python/Node programs and SDK root in COGNIVIUM_RETENTION_LANGUAGE_SWITCH_* environment"]
async fn actual_python_sync_async_typescript_switch_cas_audit_and_term_replay() {
    let daemon = program("COGNIVIUM_RETENTION_LANGUAGE_SWITCH_DAEMON");
    let sdk_root = PathBuf::from(
        std::env::var_os("COGNIVIUM_RETENTION_LANGUAGE_SWITCH_SDK_ROOT")
            .expect("source-bound SDK root"),
    );
    assert!(sdk_root.is_absolute() && sdk_root.is_dir());
    let runners = [
        Runner {
            program: program("COGNIVIUM_RETENTION_LANGUAGE_SWITCH_PYTHON"),
            script: sdk_root.join("python/tests/retention_switch_live.py"),
            python_path: Some(sdk_root.join("python/src")),
            name: "python-switch",
        },
        Runner {
            program: program("COGNIVIUM_RETENTION_LANGUAGE_SWITCH_NODE"),
            script: sdk_root.join("typescript/dist-tests/tests/retention-switch-live.js"),
            python_path: None,
            name: "typescript-switch",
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
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let keys = format!(
        "{},language-manager=system|subject=python-ts-switch-manager|allow=retention.manage,tenant-manager=tenant-a|allow=retention.manage",
        crate::api::retention::tests::KEYS
    );
    let mut first = Daemon::start_with_keys(&daemon, root.path(), address, 71, &keys);
    first.ready(&http, &base).await;
    for runner in &runners {
        runner.run(root.path(), &base, "before").await;
    }
    first.stop().await;
    drop(first);
    let mut second = Daemon::start_with_keys(&daemon, root.path(), address, 72, &keys);
    second.ready(&http, &base).await;
    for runner in &runners {
        runner.run(root.path(), &base, "after").await;
    }
    let health = super::super::read(&http, &base, "/v1/retention/health").await;
    assert_eq!(health["catalog_active_generation"], 5);
    assert_eq!(health["runtime_generation"], 5);
    assert_eq!(health["runtime_durable_head"], 22);
    assert_eq!(health["active"], 1);
    assert_eq!(health["retired"], 5);
    let response = http
        .get(format!("{base}/v1/audit"))
        .bearer_auth("owner-key")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    let audit: Vec<crate::model::AuditEvent> = response.json().await.unwrap();
    let actions = [
        "register", "build", "activate", "register", "build", "activate", "rollback",
    ];
    for commit in 2..=22 {
        let entry = audit
            .iter()
            .find(|entry| entry.commit_seq == commit)
            .unwrap();
        assert_eq!(entry.subject, "python-ts-switch-manager");
        assert_eq!(
            entry.action,
            format!(
                "retention.generation.{}",
                actions[(commit as usize - 2) % 7]
            )
        );
    }
    second.stop().await;
    drop(second);
    let db = crate::engine::retention_control::tests::reopen(root.path());
    assert_eq!(db.metrics().unwrap().commit_seq, 22);
    db.verify().unwrap();
}
