//! Actual compiled clients reuse the original process runner and time/resource limits.
use super::*;

#[tokio::test]
#[ignore = "requires source-bound daemon, Go/Java management programs and classpath in COGNIVIUM_RETENTION_WRITE_* environment"]
async fn actual_go_java_management_progress_audit_and_replay_after_term() {
    let daemon = program("COGNIVIUM_RETENTION_WRITE_DAEMON");
    let classpath = PathBuf::from(
        std::env::var_os("COGNIVIUM_RETENTION_WRITE_JAVA_CLASSES").expect("explicit Java classes"),
    );
    assert!(classpath.is_absolute() && classpath.is_dir());
    assert!(
        classpath
            .join("io/cogniviumdb/RetentionWriteLiveTest.class")
            .is_file()
    );
    let runners = [
        Runner {
            program: program("COGNIVIUM_RETENTION_WRITE_GO"),
            arguments: Vec::new(),
            name: "go-management",
        },
        Runner {
            program: program("COGNIVIUM_RETENTION_WRITE_JAVA"),
            arguments: vec![
                "-cp".into(),
                classpath.to_str().unwrap().into(),
                "io.cogniviumdb.RetentionWriteLiveTest".into(),
            ],
            name: "java-management",
        },
    ];
    let (root, db) = fixture(0);
    drop(db);
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let base = format!("http://{address}");
    let ready = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let keys = format!(
        "{},native-manager=system|subject=go-java-manager|allow=retention.manage,tenant-manager=tenant-a|allow=retention.manage",
        crate::api::retention::tests::KEYS
    );
    let mut first = Daemon::start_with_keys(&daemon, root.path(), address, 71, &keys);
    first.ready(&ready, &base).await;
    for runner in &runners {
        runner.run(root.path(), &base, "before").await;
    }
    first.stop().await;
    drop(first);
    let mut second = Daemon::start_with_keys(&daemon, root.path(), address, 72, &keys);
    second.ready(&ready, &base).await;
    for runner in &runners {
        runner.run(root.path(), &base, "after").await;
    }
    let health = super::super::read(&ready, &base, "/v1/retention/health").await;
    assert_eq!(health["failed"], 2);
    let response = ready
        .get(format!("{base}/v1/audit"))
        .bearer_auth("owner-key")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    let audit: Vec<crate::model::AuditEvent> = response.json().await.unwrap();
    for commit in 2..=7 {
        let entry = audit
            .iter()
            .find(|entry| entry.commit_seq == commit)
            .unwrap();
        assert_eq!(entry.subject, "go-java-manager");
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
    assert_eq!(db.metrics().unwrap().commit_seq, 7);
    db.verify().unwrap();
}
