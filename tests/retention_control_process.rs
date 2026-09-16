#![cfg(feature = "fault-injection")]

use std::{path::Path, process::Command};

use cognivium_replication_local::{ReclamationFaultPoint, RetentionFaultPoint};

fn persistent_directory() -> tempfile::TempDir {
    tempfile::tempdir_in(std::env::current_dir().expect("current directory"))
        .expect("persistent process directory")
}

fn run(directory: &Path, mode: &str, point: Option<String>) -> std::process::Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_cognivium-retention-control-probe"));
    command
        .arg("--directory")
        .arg(directory)
        .arg("--mode")
        .arg(mode);
    if let Some(point) = point {
        command.arg("--point").arg(point);
    }
    command.output().expect("run retention process probe")
}

fn verify(directory: &Path) -> serde_json::Value {
    let output = run(directory, "verify", None);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).expect("valid verification JSON")
}

fn point_name(point: impl serde::Serialize) -> String {
    serde_json::to_value(point)
        .expect("serialize point")
        .as_str()
        .expect("string point")
        .to_owned()
}

#[test]
fn retention_control_exit_at_every_publication_boundary_recovers_old_or_complete_new() {
    for point in RetentionFaultPoint::INITIAL_PUBLICATION {
        let root = persistent_directory();
        let output = run(root.path(), "initial-crash", Some(point_name(point)));
        assert_eq!(output.status.code(), Some(86), "{point:?}");
        let state = verify(root.path());
        let expected = if matches!(
            point,
            RetentionFaultPoint::InitialRenamed | RetentionFaultPoint::InitialRootSynced
        ) {
            Some(0)
        } else {
            None
        };
        assert_eq!(state["replicas"].as_u64(), expected, "{point:?}");
        assert_eq!(state["temporary"], false, "{point:?}");
    }

    for point in RetentionFaultPoint::REPLACE_PUBLICATION {
        let root = persistent_directory();
        assert!(run(root.path(), "seed", None).status.success());
        let output = run(root.path(), "replace-crash", Some(point_name(point)));
        assert_eq!(output.status.code(), Some(86), "{point:?}");
        let state = verify(root.path());
        let expected = u64::from(matches!(
            point,
            RetentionFaultPoint::Replaced | RetentionFaultPoint::ReplaceRootSynced
        ));
        assert_eq!(state["replicas"].as_u64(), Some(expected), "{point:?}");
        assert_eq!(state["temporary"], false, "{point:?}");
    }
}

#[test]
fn package_reclamation_exit_at_every_boundary_keeps_anchor_and_reconciles_private_gc() {
    for point in ReclamationFaultPoint::PUBLICATION {
        let root = persistent_directory();
        assert!(run(root.path(), "prepare-reclaim", None).status.success());
        let output = run(root.path(), "reclaim-crash", Some(point_name(point)));
        assert_eq!(output.status.code(), Some(86), "{point:?}");
        let output = run(root.path(), "verify-reclaim", None);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let state: serde_json::Value =
            serde_json::from_slice(&output.stdout).expect("valid reclamation JSON");
        assert_eq!(state["second"], true, "source anchor {point:?}");
        assert_eq!(state["private"], false, "private GC {point:?}");
        assert!(state["first"].is_boolean(), "old package {point:?}");
    }
}
