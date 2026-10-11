//! Actual native-language clients, durable complete commands and cross-client replay.
use super::*;
use crate::engine::retention_control::tests::fixture as physical;

async fn audit(http: &reqwest::Client, base: &str) -> serde_json::Value {
    super::super::diagnostics::ordinary_json(
        http.get(format!("{base}/v1/audit"))
            .bearer_auth("owner-key")
            .send()
            .await,
        "native terminal audit",
        131072,
    )
    .await
}

#[tokio::test]
#[ignore = "requires source-bound daemon and Go/Java programs in COGNIVIUM_RETENTION_NATIVE_TERMINAL_* environment"]
async fn actual_go_java_plan_reclaim_discard_audit_and_term_replay() {
    let daemon = program("COGNIVIUM_RETENTION_NATIVE_TERMINAL_DAEMON");
    let classpath = PathBuf::from(
        std::env::var_os("COGNIVIUM_RETENTION_NATIVE_TERMINAL_JAVA_CLASSES")
            .expect("source-bound Java classes"),
    );
    assert!(classpath.is_absolute() && classpath.is_dir());
    assert!(
        classpath
            .join("io/cogniviumdb/RetentionReclamationLiveTest.class")
            .is_file()
    );
    let runners = [
        Runner {
            program: program("COGNIVIUM_RETENTION_NATIVE_TERMINAL_GO"),
            arguments: Vec::new(),
            name: "go-terminal",
        },
        Runner {
            program: program("COGNIVIUM_RETENTION_NATIVE_TERMINAL_JAVA"),
            arguments: vec![
                "-cp".into(),
                classpath.to_str().unwrap().into(),
                "io.cogniviumdb.RetentionReclamationLiveTest".into(),
            ],
            name: "java-terminal",
        },
    ];
    let (root, db) = physical::ready(5, true);
    for generation in 1..=3 {
        physical::activate(&db, generation, (generation > 1).then(|| generation - 1));
    }
    for generation in 4..=7 {
        if generation > 5 {
            physical::register(&db, generation);
        }
        db.fail_retention_generation(
            "system",
            generation,
            &format!("native-prepare-fail-{generation}"),
            &crate::RetentionFailRequest {
                failure_code: "NATIVE_TERMINAL_TEST".into(),
                deadline_ms: 30000,
            },
            &physical::manage(),
            cognivium_common::Deadline::unbounded(),
        )
        .unwrap();
    }
    let head = db.metrics().unwrap().commit_seq;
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
        "{},native-terminal=system|subject=go-java-terminal|allow=retention.manage,tenant-manager=tenant-a|allow=retention.manage",
        crate::api::retention::tests::KEYS
    );
    let mut first = Daemon::start_with_keys(&daemon, root.path(), address, 161, &keys);
    first.ready(&http, &base).await;
    let initial = audit(&http, &base).await;
    for runner in &runners {
        runner.run(root.path(), &base, "before").await;
    }
    let committed = audit(&http, &base).await;
    assert_eq!(
        committed.as_array().unwrap().len(),
        initial.as_array().unwrap().len() + 4
    );
    for offset in 1..=4 {
        let events: Vec<_> = committed
            .as_array()
            .unwrap()
            .iter()
            .filter(|event| event["commit_seq"] == head + offset)
            .collect();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0]["subject"], "go-java-terminal");
        assert_eq!(
            events[0]["action"],
            if offset % 2 == 1 {
                "retention.generation.reclaim"
            } else {
                "retention.generation.discard_failed"
            }
        );
    }
    for runner in &runners {
        runner.run(root.path(), &base, "cross").await;
    }
    assert_eq!(audit(&http, &base).await, committed);
    let health = super::super::read(&http, &base, "/v1/retention/health").await;
    assert_eq!(health["catalog_active_generation"], 3);
    assert_eq!(health["runtime_durable_head"], head + 4);
    first.stop().await;
    drop(first);
    let mut second = Daemon::start_with_keys(&daemon, root.path(), address, 162, &keys);
    second.ready(&http, &base).await;
    for runner in &runners {
        runner.run(root.path(), &base, "after").await;
    }
    assert_eq!(audit(&http, &base).await, committed);
    assert_eq!(
        super::super::read(&http, &base, "/v1/retention/health").await,
        health
    );
    second.stop().await;
    drop(second);
    let db = crate::engine::retention_control::tests::reopen(root.path());
    assert_eq!(db.metrics().unwrap().commit_seq, head + 4);
    db.verify().unwrap();
}
