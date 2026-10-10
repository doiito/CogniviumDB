//! Real Python sync/async and Node transports over physical base artifacts.
use super::*;
use crate::engine::retention_control::tests::fixture as physical;

async fn audit(http: &reqwest::Client, base: &str) -> serde_json::Value {
    super::super::diagnostics::ordinary_json(
        http.get(format!("{base}/v1/audit"))
            .bearer_auth("owner-key")
            .send()
            .await,
        "language scrub audit",
        131072,
    )
    .await
}

#[tokio::test]
#[ignore = "requires source-bound daemon, Python/Node and SDK root in COGNIVIUM_RETENTION_LANGUAGE_SCRUB_* environment"]
async fn actual_python_sync_async_typescript_fresh_scrub_limits_tamper_audit_and_term_restart() {
    let daemon = program("COGNIVIUM_RETENTION_LANGUAGE_SCRUB_DAEMON");
    let sdk_root = PathBuf::from(
        std::env::var_os("COGNIVIUM_RETENTION_LANGUAGE_SCRUB_SDK_ROOT")
            .expect("source-bound SDK root"),
    );
    assert!(sdk_root.is_absolute() && sdk_root.is_dir());
    let runners = [
        Runner {
            program: program("COGNIVIUM_RETENTION_LANGUAGE_SCRUB_PYTHON"),
            script: sdk_root.join("python/tests/retention_scrub_live.py"),
            python_path: Some(sdk_root.join("python/src")),
            name: "python-scrub",
        },
        Runner {
            program: program("COGNIVIUM_RETENTION_LANGUAGE_SCRUB_NODE"),
            script: sdk_root.join("typescript/dist-tests/tests/retention-scrub-live.js"),
            python_path: None,
            name: "typescript-scrub",
        },
    ];
    for runner in &runners {
        assert!(runner.script.is_file());
    }
    let (root, db) = physical::ready(1, true);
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
        "{},language-scrub=system|subject=python-ts-scrub|allow=retention.manage,tenant-manager=tenant-a|allow=retention.manage",
        crate::api::retention::tests::KEYS
    );
    let mut first = Daemon::start_with_keys(&daemon, root.path(), address, 101, &keys);
    first.ready(&http, &base).await;
    let original_audit = audit(&http, &base).await;
    let health = super::super::read(&http, &base, "/v1/retention/health").await;
    for runner in &runners {
        runner.run(root.path(), &base, "before").await;
    }
    let path = root
        .path()
        .join("index-artifacts/generations")
        .join(format!(
            "i-{}-g-{:020}",
            cognivium_common::Digest::blake3(b"retention").value,
            1
        ))
        .join("schedule.data");
    let original = std::fs::read(&path).unwrap();
    let mut damaged = original.clone();
    *damaged.last_mut().unwrap() ^= 1;
    std::fs::write(&path, damaged).unwrap();
    assert_eq!(
        super::super::read(&http, &base, "/v1/retention/health").await,
        health
    );
    for runner in &runners {
        runner.run(root.path(), &base, "damaged").await;
    }
    std::fs::write(&path, original).unwrap();
    for runner in &runners {
        runner.run(root.path(), &base, "restored").await;
    }
    assert_eq!(audit(&http, &base).await, original_audit);
    first.stop().await;
    drop(first);
    let mut second = Daemon::start_with_keys(&daemon, root.path(), address, 102, &keys);
    second.ready(&http, &base).await;
    for runner in &runners {
        runner.run(root.path(), &base, "after").await;
    }
    assert_eq!(audit(&http, &base).await, original_audit);
    assert_eq!(
        super::super::read(&http, &base, "/v1/retention/health").await,
        health
    );
    second.stop().await;
    drop(second);
    let db = crate::engine::retention_control::tests::reopen(root.path());
    assert_eq!(db.metrics().unwrap().commit_seq, head);
    db.verify().unwrap();
}
