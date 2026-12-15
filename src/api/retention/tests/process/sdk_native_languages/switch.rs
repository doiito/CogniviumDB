//! Two actual compiled SDKs, caller-persisted requests and original receipts.
use super::*;

#[tokio::test]
#[ignore = "requires source-bound daemon, Go/Java switch programs and classpath in COGNIVIUM_RETENTION_NATIVE_SWITCH_* environment"]
async fn actual_go_java_switch_cas_persistence_audit_and_term_replay() {
    let daemon = program("COGNIVIUM_RETENTION_NATIVE_SWITCH_DAEMON");
    let classpath = PathBuf::from(
        std::env::var_os("COGNIVIUM_RETENTION_NATIVE_SWITCH_JAVA_CLASSES")
            .expect("explicit Java classes"),
    );
    assert!(classpath.is_absolute() && classpath.is_dir());
    assert!(
        classpath
            .join("io/cogniviumdb/RetentionSwitchLiveTest.class")
            .is_file()
    );
    let runners = [
        Runner {
            program: program("COGNIVIUM_RETENTION_NATIVE_SWITCH_GO"),
            arguments: Vec::new(),
            name: "go-switch",
        },
        Runner {
            program: program("COGNIVIUM_RETENTION_NATIVE_SWITCH_JAVA"),
            arguments: vec![
                "-cp".into(),
                classpath.to_str().unwrap().into(),
                "io.cogniviumdb.RetentionSwitchLiveTest".into(),
            ],
            name: "java-switch",
        },
    ];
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
        "{},native-manager=system|subject=go-java-switch-manager|allow=retention.manage,tenant-manager=tenant-a|allow=retention.manage",
        crate::api::retention::tests::KEYS
    );
    let mut first = Daemon::start_with_keys(&daemon, root.path(), address, 81, &keys);
    first.ready(&http, &base).await;
    for runner in &runners {
        runner.run(root.path(), &base, "before").await;
    }
    first.stop().await;
    drop(first);
    let mut second = Daemon::start_with_keys(&daemon, root.path(), address, 82, &keys);
    second.ready(&http, &base).await;
    for runner in &runners {
        runner.run(root.path(), &base, "after").await;
    }
    let health = super::super::read(&http, &base, "/v1/retention/health").await;
    assert_eq!(health["catalog_active_generation"], 3);
    assert_eq!(health["runtime_generation"], 3);
    assert_eq!(health["runtime_durable_head"], 15);
    assert_eq!(health["active"], 1);
    assert_eq!(health["retired"], 3);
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
    for commit in 2..=15 {
        let entry = audit
            .iter()
            .find(|entry| entry.commit_seq == commit)
            .unwrap();
        assert_eq!(entry.subject, "go-java-switch-manager");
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
    assert_eq!(db.metrics().unwrap().commit_seq, 15);
    db.verify().unwrap();
}
