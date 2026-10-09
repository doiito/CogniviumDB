//! Source-bound executable required; no socket, cloud or external service.
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use super::*;

struct Process(Child);

impl Drop for Process {
    fn drop(&mut self) {
        if self.0.try_wait().ok().flatten().is_none() {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

fn verify(program: &Path, path: &Path, log: &Path, maximum: u64) -> (u32, bool, String) {
    let stderr = std::fs::File::create(log).unwrap();
    let mut child = Process(
        Command::new(program)
            .args(["verify", "--data-dir"])
            .arg(path)
            .args([
                "--retention-catalog-max-history-generations",
                &maximum.to_string(),
                "--retention-catalog-max-live-generations",
                &maximum.to_string(),
                "--retention-catalog-max-building-generations",
                &maximum.to_string(),
            ])
            .env("COGNIVIUM_RETENTION_CATALOG_MAX_CONFIG_BYTES", "1024")
            .stdout(Stdio::null())
            .stderr(stderr)
            .spawn()
            .unwrap(),
    );
    let started = Instant::now();
    let status = loop {
        if let Some(status) = child.0.try_wait().unwrap() {
            break status;
        }
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "daemon verify did not terminate: {}",
            log.display()
        );
        std::thread::sleep(Duration::from_millis(20));
    };
    (
        child.0.id(),
        status.success(),
        std::fs::read_to_string(log).unwrap(),
    )
}

fn assert_owner_and_durable_prefix(data: &Path, mut before: BTreeMap<PathBuf, Digest>, pid: u32) {
    let mut after = reclamation::disk_files(data);
    assert_eq!(
        before.remove(Path::new("LOCK")),
        Some(Digest::blake3(
            format!("{}\n", std::process::id()).as_bytes()
        ))
    );
    assert_eq!(
        after.remove(Path::new("LOCK")),
        Some(Digest::blake3(format!("{pid}\n").as_bytes()))
    );
    assert_eq!(after, before);
}

#[test]
#[ignore = "requires a Cargo-source-bound daemon in COGNIVIUM_RETENTION_LIMITS_DAEMON"]
fn actual_daemon_validates_cli_before_creation_and_replays_configured_limits() {
    let program = PathBuf::from(
        std::env::var_os("COGNIVIUM_RETENTION_LIMITS_DAEMON")
            .expect("explicit source-bound daemon"),
    );
    assert!(program.is_absolute() && program.is_file());
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let absent = root.path().join("absent");
    let (_, success, error) = verify(&program, &absent, &root.path().join("invalid.log"), 0);
    assert!(!success);
    assert!(
        error.contains("INVALID_RETENTION_CATALOG_LIMITS"),
        "{error}"
    );
    assert!(!absent.exists());
    let data = root.path().join("data");
    let db = Database::open(test_config::bounded_database_fixture(&data)).unwrap();
    seed(&db);
    register(&db, 1);
    register(&db, 2);
    drop(db);
    let before = reclamation::disk_files(&data);
    let (pid, success, error) = verify(&program, &data, &root.path().join("limited.log"), 1);
    assert!(!success);
    assert!(
        error.contains("RETENTION_CATALOG_LIMIT_EXCEEDED"),
        "{error}"
    );
    assert_owner_and_durable_prefix(&data, before.clone(), pid);
    let (pid, success, error) = verify(&program, &data, &root.path().join("exact.log"), 2);
    assert!(success, "{error}");
    assert_owner_and_durable_prefix(&data, before, pid);
}
