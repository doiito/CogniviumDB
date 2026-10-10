//! Real compiled Go/Java transports over physical immutable-base artifacts.
use super::*;
use crate::engine::retention_control::tests::fixture as physical;

async fn audit(http: &reqwest::Client, base: &str) -> serde_json::Value {
    super::super::diagnostics::ordinary_json(
        http.get(format!("{base}/v1/audit"))
            .bearer_auth("owner-key")
            .send()
            .await,
        "native language scrub audit",
        131072,
    )
    .await
}

#[tokio::test]
#[ignore = "requires source-bound daemon and Go/Java programs in COGNIVIUM_RETENTION_NATIVE_SCRUB_* environment"]
async fn actual_go_java_fresh_scrub_limits_tamper_audit_and_term_restart() {
    let daemon = program("COGNIVIUM_RETENTION_NATIVE_SCRUB_DAEMON");
    let classpath = PathBuf::from(
        std::env::var_os("COGNIVIUM_RETENTION_NATIVE_SCRUB_JAVA_CLASSES")
            .expect("source-bound Java classes"),
    );
    assert!(classpath.is_absolute() && classpath.is_dir());
    assert!(
        classpath
            .join("io/cogniviumdb/RetentionScrubLiveTest.class")
            .is_file()
    );
    let runners = [
        Runner {
            program: program("COGNIVIUM_RETENTION_NATIVE_SCRUB_GO"),
            arguments: Vec::new(),
            name: "go-scrub",
        },
        Runner {
            program: program("COGNIVIUM_RETENTION_NATIVE_SCRUB_JAVA"),
            arguments: vec![
                "-cp".into(),
                classpath.to_str().unwrap().into(),
                "io.cogniviumdb.RetentionScrubLiveTest".into(),
            ],
            name: "java-scrub",
        },
    ];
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
        "{},native-scrub=system|subject=go-java-scrub|allow=retention.manage,tenant-manager=tenant-a|allow=retention.manage",
        crate::api::retention::tests::KEYS
    );
    let mut first = Daemon::start_with_keys(&daemon, root.path(), address, 111, &keys);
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
    let mut second = Daemon::start_with_keys(&daemon, root.path(), address, 112, &keys);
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
