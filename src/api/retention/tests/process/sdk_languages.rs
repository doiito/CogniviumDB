//! Actual external Python sync/async and Node SDK clients, not protocol mocks.
use super::{Daemon, Duration, Path, PathBuf, fixture};
use std::process::Command;

mod catch_up;
mod reclamation;
mod scrub;
mod switch;
mod write;

struct Runner {
    program: PathBuf,
    script: PathBuf,
    python_path: Option<PathBuf>,
    name: &'static str,
}

impl Runner {
    async fn run(&self, root: &Path, base: &str, phase: &str) {
        let log = root.join(format!("{}-{phase}.log", self.name));
        let output = std::fs::File::create(&log).unwrap();
        let mut command = Command::new(&self.program);
        command
            .arg(&self.script)
            .args([phase, base])
            .arg(root.join(format!("{}-cursor.json", self.name)))
            .stdout(output.try_clone().unwrap())
            .stderr(output);
        if let Some(path) = &self.python_path {
            command.env("PYTHONPATH", path);
        }
        let child = command.spawn().unwrap();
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
#[ignore = "requires source-bound daemon, Python/Node SDK programs and SDK root in COGNIVIUM_RETENTION_READ_* environment"]
async fn actual_python_sync_async_and_typescript_read_catalog_and_reject_restart_cursor() {
    let daemon = program("COGNIVIUM_RETENTION_READ_DAEMON");
    let sdk_root = PathBuf::from(
        std::env::var_os("COGNIVIUM_RETENTION_READ_SDK_ROOT").expect("explicit SDK root"),
    );
    assert!(sdk_root.is_absolute() && sdk_root.is_dir());
    let runners = [
        Runner {
            program: program("COGNIVIUM_RETENTION_READ_PYTHON"),
            script: sdk_root.join("python/tests/retention_live.py"),
            python_path: Some(sdk_root.join("python/src")),
            name: "python",
        },
        Runner {
            program: program("COGNIVIUM_RETENTION_READ_NODE"),
            script: sdk_root.join("typescript/dist-tests/tests/retention-live.js"),
            python_path: None,
            name: "typescript",
        },
    ];
    for runner in &runners {
        assert!(runner.script.is_file());
    }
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
    let mut first = Daemon::start(&daemon, root.path(), address, 5);
    first.ready(&ready, &base).await;
    for runner in &runners {
        runner.run(root.path(), &base, "before").await;
    }
    first.stop().await;
    drop(first);
    let mut second = Daemon::start(&daemon, root.path(), address, 6);
    second.ready(&ready, &base).await;
    for runner in &runners {
        runner.run(root.path(), &base, "after").await;
    }
    second.stop().await;
}
