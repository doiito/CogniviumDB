//! Source-bound actual Go/Java share one finite server-owned catch-up candidate.
use super::*;
use crate::engine::retention_control::tests::fixture as physical;

async fn audit(http: &reqwest::Client, base: &str) -> serde_json::Value {
    super::super::diagnostics::ordinary_json(
        http.get(format!("{base}/v1/audit"))
            .bearer_auth("owner-key")
            .send()
            .await,
        "native catch-up audit",
        131072,
    )
    .await
}

#[tokio::test]
#[ignore = "requires source-bound ordinary daemon and Go/Java programs in COGNIVIUM_RETENTION_NATIVE_CATCH_UP_* environment"]
async fn actual_go_java_catch_up_suffix_handoff_cancel_audit_and_original_term_confirmation() {
    let daemon = program("COGNIVIUM_RETENTION_NATIVE_CATCH_UP_DAEMON");
    let classpath = PathBuf::from(
        std::env::var_os("COGNIVIUM_RETENTION_NATIVE_CATCH_UP_JAVA_CLASSES")
            .expect("source-bound Java classes"),
    );
    assert!(
        classpath.is_absolute()
            && classpath
                .join("io/cogniviumdb/RetentionCatchUpLiveTest.class")
                .is_file()
    );
    let go = Runner {
        program: program("COGNIVIUM_RETENTION_NATIVE_CATCH_UP_GO"),
        arguments: Vec::new(),
        name: "native-catch",
    };
    let java = Runner {
        program: program("COGNIVIUM_RETENTION_NATIVE_CATCH_UP_JAVA"),
        arguments: vec![
            "-cp".into(),
            classpath.to_str().unwrap().into(),
            "io.cogniviumdb.RetentionCatchUpLiveTest".into(),
        ],
        name: "native-catch",
    };
    let (root, db) = physical::ready(2, true);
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
        "{},native-catch=system|subject=go-java-catch|allow=retention.manage,foreign-catch=system|subject=foreign-catch|allow=retention.manage,tenant-manager=tenant-a|allow=retention.manage",
        crate::api::retention::tests::KEYS
    );
    let mut first = Daemon::start_with_keys(&daemon, root.path(), address, 171, &keys);
    first.ready(&http, &base).await;
    go.run(root.path(), &base, "prepare").await;
    java.run(root.path(), &base, "advance-activate").await;
    go.run(root.path(), &base, "activate").await;
    java.run(root.path(), &base, "rollback-refresh").await;
    let saved: serde_json::Value = serde_json::from_slice(
        &std::fs::read(root.path().join("native-catch-cursor.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(saved["head"], head + 4);
    assert_eq!(saved["receipts"].as_array().unwrap().len(), 3);
    let events = audit(&http, &base).await;
    let switches: Vec<_> = events
        .as_array()
        .unwrap()
        .iter()
        .filter(|event| {
            matches!(
                event["action"].as_str(),
                Some("retention.generation.activate" | "retention.generation.rollback")
            )
        })
        .collect();
    assert_eq!(switches.len(), 3);
    for record in saved["receipts"].as_array().unwrap() {
        assert!(switches.iter().any(|event| event["commit_seq"]
            == record["receipt"]["commit_seq"]
            && event["subject"] == "go-java-catch"));
    }
    first.stop().await;
    drop(first);
    let mut second = Daemon::start_with_keys(&daemon, root.path(), address, 172, &keys);
    second.ready(&http, &base).await;
    go.run(root.path(), &base, "after").await;
    java.run(root.path(), &base, "after").await;
    assert_eq!(audit(&http, &base).await, events);
    second.stop().await;
    drop(second);
    let db = crate::engine::retention_control::tests::reopen(root.path());
    assert_eq!(db.metrics().unwrap().commit_seq, head + 4);
    db.verify().unwrap();
}
