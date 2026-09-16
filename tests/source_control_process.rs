#![cfg(feature = "fault-injection")]
//! Exit(86) bypasses Drop and validates source-control restart recovery.
use std::{
    fs,
    path::{Path, PathBuf},
    process::Command,
};

const INITIAL: [(&str, Option<u64>); 5] = [
    ("initial_created", None),
    ("initial_written", None),
    ("initial_synced", None),
    ("initial_renamed", Some(10)),
    ("initial_root_synced", Some(10)),
];
const REPLACE: [(&str, u64); 6] = [
    ("next_created", 10),
    ("next_written", 10),
    ("next_synced", 10),
    ("before_replace", 10),
    ("replaced", 11),
    ("replace_root_synced", 11),
];

fn command(path: &Path, mode: &str, point: &str, reconcile: bool) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_cognivium-source-control-probe"));
    command
        .arg("--directory")
        .arg(path)
        .args(["--mode", mode, "--point", point]);
    if reconcile {
        command.arg("--reconcile");
    }
    command
}

fn checked(command: &mut Command) -> serde_json::Value {
    let output = command.output().unwrap();
    assert!(
        output.status.success(),
        "process failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

fn persistent_parent() -> PathBuf {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("target-test-data");
    fs::create_dir_all(&path).unwrap();
    path
}

#[test]
fn source_control_initial_and_replace_exit_reopen_only_absent_old_or_complete_new() {
    for (point, expected_head) in INITIAL {
        let temporary = tempfile::Builder::new()
            .prefix("source-control-initial-")
            .tempdir_in(persistent_parent())
            .unwrap();
        let output = command(temporary.path(), "initial-crash", point, false)
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(86), "{point}");
        let verified = checked(&mut command(temporary.path(), "verify", point, false));
        match expected_head {
            Some(head) => assert_eq!(verified["head"], head, "{point}"),
            None => assert!(verified["head"].is_null(), "{point}"),
        }
        assert_eq!(verified["temporary"], false, "{point}");
    }

    for (point, expected_head) in REPLACE {
        let temporary = tempfile::Builder::new()
            .prefix("source-control-replace-")
            .tempdir_in(persistent_parent())
            .unwrap();
        let prepared = command(temporary.path(), "prepare", point, false)
            .output()
            .unwrap();
        assert!(prepared.status.success());
        let output = command(temporary.path(), "replace-crash", point, false)
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(86), "{point}");
        let verified = checked(&mut command(temporary.path(), "verify", point, false));
        assert_eq!(verified["head"], expected_head, "{point}");
        assert_eq!(verified["temporary"], false, "{point}");
        let reconciled = checked(&mut command(temporary.path(), "verify", point, true));
        assert_eq!(reconciled["head"], 11, "{point}");
    }
}
