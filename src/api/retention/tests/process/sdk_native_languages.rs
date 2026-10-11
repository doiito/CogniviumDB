//! Actual compiled Go and Java SDK clients against the replayed daemon catalog.
use super::{Daemon, Duration, Path, PathBuf, fixture};
use std::process::Command;

mod catch_up;
mod core;
mod reclamation;
mod scrub;
mod switch;
mod write;

struct Runner {
    program: PathBuf,
    arguments: Vec<String>,
    name: &'static str,
}

impl Runner {
    async fn run(&self, root: &Path, base: &str, phase: &str) {
        let log = root.join(format!("{}-{phase}.log", self.name));
        let output = std::fs::File::create(&log).unwrap();
        let child = Command::new(&self.program)
            .args(&self.arguments)
            .args([phase, base])
            .arg(root.join(format!("{}-cursor.json", self.name)))
            .stdout(output.try_clone().unwrap())
            .stderr(output)
            .spawn()
            .unwrap();
        let mut process = Daemon {
            child,
            log,
            log_handle: None,
        };
        let started = std::time::Instant::now();
        loop {
            if let Some(status) = process.child.try_wait().unwrap() {
                let bytes = std::fs::read(&process.log).unwrap();
                assert!(bytes.len() <= 64 * 1024);
                let text = String::from_utf8(bytes).unwrap();
                println!("{text}");
                assert!(status.success(), "SDK failed: {}", process.log.display());
                assert!(text.contains("RETENTION") && text.contains("PASS"));
                return;
            }
            assert!(started.elapsed() < Duration::from_secs(30), "SDK deadline");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

fn program(name: &str) -> PathBuf {
    let path =
        PathBuf::from(std::env::var_os(name).expect("explicit source-bound SDK environment"));
    assert!(path.is_absolute() && path.is_file());
    path
}

#[tokio::test]
#[ignore = "requires source-bound daemon, Go and Java SDK programs in COGNIVIUM_RETENTION_READ_* environment"]
async fn actual_go_and_java_read_catalog_and_reject_restart_cursor() {
    let daemon = program("COGNIVIUM_RETENTION_READ_DAEMON");
    let classpath = PathBuf::from(
        std::env::var_os("COGNIVIUM_RETENTION_READ_JAVA_CLASSES").expect("explicit Java classes"),
    );
    assert!(classpath.is_absolute() && classpath.is_dir());
    assert!(
        classpath
            .join("io/cogniviumdb/RetentionLiveTest.class")
            .is_file()
    );
    let runners = [
        Runner {
            program: program("COGNIVIUM_RETENTION_READ_GO"),
            arguments: Vec::new(),
            name: "go",
        },
        Runner {
            program: program("COGNIVIUM_RETENTION_READ_JAVA"),
            arguments: vec![
                "-cp".into(),
                classpath.to_str().unwrap().into(),
                "io.cogniviumdb.RetentionLiveTest".into(),
            ],
            name: "java",
        },
    ];
    let (root, db) = fixture(3);
    drop(db);
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let base = format!("http://{address}");
    let ready = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let mut first = Daemon::start(&daemon, root.path(), address, 7);
    first.ready(&ready, &base).await;
    for runner in &runners {
        runner.run(root.path(), &base, "before").await;
    }
    first.stop().await;
    drop(first);
    let mut second = Daemon::start(&daemon, root.path(), address, 8);
    second.ready(&ready, &base).await;
    for runner in &runners {
        runner.run(root.path(), &base, "after").await;
    }
    second.stop().await;
}
