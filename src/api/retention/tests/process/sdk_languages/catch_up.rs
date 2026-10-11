//! Source-bound external Python sync/async and Node share one real daemon lease.
use super::*;
use crate::engine::retention_control::tests::fixture as physical;

async fn audit(http: &reqwest::Client, base: &str) -> serde_json::Value {
    super::super::diagnostics::ordinary_json(
        http.get(format!("{base}/v1/audit"))
            .bearer_auth("owner-key")
            .send()
            .await,
        "language catch-up audit",
        131072,
    )
    .await
}

#[tokio::test]
#[ignore = "requires source-bound ordinary daemon and Python/Node SDK root in COGNIVIUM_RETENTION_LANGUAGE_CATCH_UP_* environment"]
async fn actual_python_sync_async_typescript_catch_up_consumers_cancel_and_original_term_confirmation()
 {
    let daemon = program("COGNIVIUM_RETENTION_LANGUAGE_CATCH_UP_DAEMON");
    let sdk_root = PathBuf::from(
        std::env::var_os("COGNIVIUM_RETENTION_LANGUAGE_CATCH_UP_SDK_ROOT")
            .expect("source-bound SDK root"),
    );
    assert!(sdk_root.is_absolute() && sdk_root.is_dir());
    let python = Runner {
        program: program("COGNIVIUM_RETENTION_LANGUAGE_CATCH_UP_PYTHON"),
        script: sdk_root.join("python/tests/retention_catch_up_live.py"),
        python_path: Some(sdk_root.join("python/src")),
        name: "catch-languages",
    };
    let node = Runner {
        program: program("COGNIVIUM_RETENTION_LANGUAGE_CATCH_UP_NODE"),
        script: sdk_root.join("typescript/dist-tests/tests/retention-catch-up-live.js"),
        python_path: None,
        name: "catch-languages",
    };
    assert!(python.script.is_file() && node.script.is_file());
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
        "{},language-catch=system|subject=language-catch-subject|allow=retention.manage,foreign-catch=system|subject=foreign-catch|allow=retention.manage,tenant-manager=tenant-a|allow=retention.manage",
        crate::api::retention::tests::KEYS
    );
    let mut first = Daemon::start_with_keys(&daemon, root.path(), address, 161, &keys);
    first.ready(&http, &base).await;
    python.run(root.path(), &base, "sync-prepare").await;
    node.run(root.path(), &base, "advance-activate").await;
    python.run(root.path(), &base, "async-activate").await;
    node.run(root.path(), &base, "rollback-refresh").await;
    let saved: serde_json::Value = serde_json::from_slice(
        &std::fs::read(root.path().join("catch-languages-cursor.json")).unwrap(),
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
        let commit: u64 = record["receipt"]["commit_seq"]
            .as_str()
            .unwrap()
            .parse()
            .unwrap();
        assert!(switches.iter().any(|event| {
            event["commit_seq"] == commit && event["subject"] == "language-catch-subject"
        }));
    }
    first.stop().await;
    drop(first);
    let mut second = Daemon::start_with_keys(&daemon, root.path(), address, 162, &keys);
    second.ready(&http, &base).await;
    python.run(root.path(), &base, "after-sync").await;
    python.run(root.path(), &base, "after-async").await;
    node.run(root.path(), &base, "after").await;
    assert_eq!(audit(&http, &base).await, events);
    second.stop().await;
}
