//! Three actual language clients, durable complete commands and cross-client replays.
use super::*;
use crate::engine::retention_control::tests::fixture as physical;

async fn audit(http: &reqwest::Client, base: &str) -> serde_json::Value {
    super::super::diagnostics::ordinary_json(
        http.get(format!("{base}/v1/audit"))
            .bearer_auth("owner-key")
            .send()
            .await,
        "language terminal audit",
        131072,
    )
    .await
}

#[tokio::test]
#[ignore = "requires source-bound daemon, Python/Node and SDK root in COGNIVIUM_RETENTION_LANGUAGE_TERMINAL_* environment"]
async fn actual_python_sync_async_typescript_plan_reclaim_discard_audit_and_term_replay() {
    let daemon = program("COGNIVIUM_RETENTION_LANGUAGE_TERMINAL_DAEMON");
    let sdk_root = PathBuf::from(
        std::env::var_os("COGNIVIUM_RETENTION_LANGUAGE_TERMINAL_SDK_ROOT")
            .expect("source-bound SDK root"),
    );
    assert!(sdk_root.is_absolute() && sdk_root.is_dir());
    let runners = [
        Runner {
            program: program("COGNIVIUM_RETENTION_LANGUAGE_TERMINAL_PYTHON"),
            script: sdk_root.join("python/tests/retention_reclamation_live.py"),
            python_path: Some(sdk_root.join("python/src")),
            name: "python-terminal",
        },
        Runner {
            program: program("COGNIVIUM_RETENTION_LANGUAGE_TERMINAL_NODE"),
            script: sdk_root.join("typescript/dist-tests/tests/retention-reclamation-live.js"),
            python_path: None,
            name: "typescript-terminal",
        },
    ];
    for runner in &runners {
        assert!(runner.script.is_file());
    }
    let (root, db) = physical::ready(7, true);
    for generation in 1..=4 {
        physical::activate(&db, generation, (generation > 1).then(|| generation - 1));
    }
    for generation in 5..=10 {
        if generation > 7 {
            physical::register(&db, generation);
        }
        db.fail_retention_generation(
            "system",
            generation,
            &format!("language-prepare-fail-{generation}"),
            &crate::RetentionFailRequest {
                failure_code: "LANGUAGE_TERMINAL_TEST".into(),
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
        "{},language-terminal=system|subject=python-ts-terminal|allow=retention.manage,tenant-manager=tenant-a|allow=retention.manage",
        crate::api::retention::tests::KEYS
    );
    let mut first = Daemon::start_with_keys(&daemon, root.path(), address, 151, &keys);
    first.ready(&http, &base).await;
    let initial = audit(&http, &base).await;
    for runner in &runners {
        runner.run(root.path(), &base, "before").await;
    }
    let committed = audit(&http, &base).await;
    assert_eq!(
        committed.as_array().unwrap().len(),
        initial.as_array().unwrap().len() + 6
    );
    for offset in 1..=6 {
        let events: Vec<_> = committed
            .as_array()
            .unwrap()
            .iter()
            .filter(|event| event["commit_seq"] == head + offset)
            .collect();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0]["subject"], "python-ts-terminal");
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
    assert_eq!(health["catalog_active_generation"], 4);
    assert_eq!(health["runtime_durable_head"], head + 6);
    first.stop().await;
    drop(first);
    let mut second = Daemon::start_with_keys(&daemon, root.path(), address, 152, &keys);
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
    assert_eq!(db.metrics().unwrap().commit_seq, head + 6);
    db.verify().unwrap();
}
