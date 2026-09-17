#![cfg(feature = "fault-injection")]
//! Exit(86) bypasses Rust Drop and validates real process-restart recovery.
use std::{
    fs,
    path::{Path, PathBuf},
    process::Command,
};

const POINTS: [(&str, u64); 13] = [
    ("generation_manifest_created", 10),
    ("generation_manifest_written", 10),
    ("generation_manifest_synced", 10),
    ("generation_member_synced", 10),
    ("generation_directory_synced", 10),
    ("generation_renamed", 10),
    ("generations_directory_synced", 10),
    ("current_next_created", 10),
    ("current_next_written", 10),
    ("current_next_synced", 10),
    ("before_current_replace", 10),
    ("current_replaced", 11),
    ("root_directory_synced", 11),
];

const RECLAMATION_POINTS: [&str; 5] = [
    "renamed",
    "generations_directory_synced",
    "staging_directory_synced",
    "removed",
    "removal_directory_synced",
];

fn command(path: &Path, mode: &str, point: &str) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_cognivium-replica-generation-probe"));
    command
        .arg("--directory")
        .arg(path)
        .args(["--mode", mode, "--point", point]);
    command
}

fn checked(command: &mut Command) -> Vec<u8> {
    let output = command.output().unwrap();
    assert!(
        output.status.success(),
        "process failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    output.stdout
}

fn persistent_parent() -> PathBuf {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("target-test-data");
    fs::create_dir_all(&path).unwrap();
    path
}

#[test]
fn generation_publication_process_exit_reopens_only_complete_old_or_new_current() {
    for (point, expected_head) in POINTS {
        let temporary = tempfile::Builder::new()
            .prefix("replica-generation-process-")
            .tempdir_in(persistent_parent())
            .unwrap();
        let root = temporary.path().join("replica");
        checked(&mut command(&root, "seed", point));
        let output = command(&root, "crash", point).output().unwrap();
        assert_eq!(
            output.status.code(),
            Some(86),
            "{point}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let verified: serde_json::Value =
            serde_json::from_slice(&checked(&mut command(&root, "verify", point))).unwrap();
        assert_eq!(verified["head"], expected_head, "{point}");
        assert_eq!(verified["staging_entries"], 0, "{point}");
    }
}

#[test]
fn generation_reclamation_process_exit_preserves_current_and_converges() {
    for point in RECLAMATION_POINTS {
        let temporary = tempfile::Builder::new()
            .prefix("replica-generation-reclaim-process-")
            .tempdir_in(persistent_parent())
            .unwrap();
        let root = temporary.path().join("replica");
        checked(&mut command(&root, "reclaim-seed", point));
        let output = command(&root, "reclaim-crash", point).output().unwrap();
        assert_eq!(
            output.status.code(),
            Some(86),
            "{point}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let verified: serde_json::Value =
            serde_json::from_slice(&checked(&mut command(&root, "reclaim-verify", point))).unwrap();
        assert_eq!(verified["head"], 11, "{point}");
        assert_eq!(verified["staging_entries"], 0, "{point}");
        assert_eq!(verified["generation_entries"], 1, "{point}");
    }
}
