#![cfg(feature = "fault-injection")]
//! Exit(86) bypasses Drop and validates resumable download restart recovery.
use std::{fs, path::Path, process::Command};

use cognivium_replication_local::DownloadFaultPoint;

fn point_name(point: DownloadFaultPoint) -> String {
    serde_json::to_value(point)
        .unwrap()
        .as_str()
        .unwrap()
        .to_owned()
}

fn command(path: &Path, mode: &str, point: DownloadFaultPoint) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_cognivium-replication-download-probe"));
    command
        .arg("--directory")
        .arg(path)
        .args(["--mode", mode, "--point", &point_name(point)]);
    command
}

fn persistent_parent() -> std::path::PathBuf {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("target-test-data");
    fs::create_dir_all(&path).unwrap();
    path
}

fn verify(path: &Path, point: DownloadFaultPoint) {
    let output = command(path, "verify", point).output().unwrap();
    assert!(
        output.status.success(),
        "verify failed for {point:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(result["published"], true, "{point:?}");
    assert!(
        result["verified_before"].as_u64().unwrap() <= 2,
        "{point:?}"
    );
}

#[test]
fn resumable_download_exit_at_every_durable_boundary_recovers_and_publishes() {
    for (mode, points) in [
        ("initial-crash", DownloadFaultPoint::INITIAL.as_slice()),
        ("page-crash", DownloadFaultPoint::PAGE.as_slice()),
        ("final-crash", DownloadFaultPoint::FINAL.as_slice()),
    ] {
        for &point in points {
            let root = tempfile::Builder::new()
                .prefix("replication-download-")
                .tempdir_in(persistent_parent())
                .unwrap();
            let output = command(root.path(), mode, point).output().unwrap();
            assert_eq!(output.status.code(), Some(86), "{point:?}");
            verify(root.path(), point);
        }
    }
}
