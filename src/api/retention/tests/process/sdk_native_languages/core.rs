//! Actual original Java core client against the same source-bound daemon, isolated DB.
use super::*;

#[tokio::test]
#[ignore = "requires source-bound daemon, Java runtime and classpath in COGNIVIUM_RETENTION_WRITE_* environment"]
async fn actual_java_core_transport_and_durable_reads_after_term() {
    let daemon = program("COGNIVIUM_RETENTION_WRITE_DAEMON");
    let classpath = PathBuf::from(
        std::env::var_os("COGNIVIUM_RETENTION_WRITE_JAVA_CLASSES").expect("explicit Java classes"),
    );
    assert!(classpath.is_absolute() && classpath.is_dir());
    assert!(
        classpath
            .join("io/cogniviumdb/CoreTransportLiveTest.class")
            .is_file()
    );
    let runner = Runner {
        program: program("COGNIVIUM_RETENTION_WRITE_JAVA"),
        arguments: vec![
            "-cp".into(),
            classpath.to_str().unwrap().into(),
            "io.cogniviumdb.CoreTransportLiveTest".into(),
        ],
        name: "java-core",
    };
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
    let mut first = Daemon::start(&daemon, root.path(), address, 73);
    first.ready(&ready, &base).await;
    runner.run(root.path(), &base, "before").await;
    first.stop().await;
    drop(first);
    let mut second = Daemon::start(&daemon, root.path(), address, 74);
    second.ready(&ready, &base).await;
    runner.run(root.path(), &base, "after").await;
    second.stop().await;
    drop(second);
    let db = crate::engine::retention_control::tests::reopen(root.path());
    db.verify().unwrap();
}
