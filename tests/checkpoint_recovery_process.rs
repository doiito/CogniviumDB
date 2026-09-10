#![cfg(feature = "fault-injection")]
//! Exit(86) bypasses destructors; modeled rollback is not a hardware power cut.
use cognivium_recovery_pack_local::FaultPoint as PackFaultPoint;
use cognivium_testkit::process::{copy_tree, run};
use cognivium_wal::FaultPoint as WalFaultPoint;
use std::{fs, path::Path, process::Command};

fn command(path: &Path, mode: &str, operation: &str, point: &str) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_cognivium-checkpoint-recovery-probe"));
    command.arg("--directory").arg(path).args([
        "--mode",
        mode,
        "--operation",
        operation,
        "--point",
        point,
    ]);
    command
}

fn point_name<T: serde::Serialize>(point: T) -> String {
    serde_json::to_value(point)
        .unwrap()
        .as_str()
        .unwrap()
        .into()
}

fn verified(path: &Path, operation: &str, point: &str) -> serde_json::Value {
    let output = command(path, "verify", operation, point).output().unwrap();
    assert!(
        output.status.success(),
        "{operation} {point}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

#[test]
fn checkpoint_recovery_root_survives_exit_at_every_pack_and_anchor_point() {
    let matrices = [
        (
            "pack",
            PackFaultPoint::ALL
                .into_iter()
                .map(point_name)
                .collect::<Vec<_>>(),
        ),
        (
            "anchor",
            WalFaultPoint::RETENTION
                .into_iter()
                .map(point_name)
                .collect::<Vec<_>>(),
        ),
    ];
    for (operation, points) in matrices {
        for point in points {
            let directory = tempfile::tempdir().unwrap();
            let source = directory.path().join("source");
            assert!(
                run(&mut command(&source, "seed", operation, &point))
                    .unwrap()
                    .success()
            );
            let old_manifest = fs::read(source.join("wal/MANIFEST.json")).unwrap();
            let crashed = run(&mut command(&source, "crash", operation, &point)).unwrap();
            assert_eq!(crashed.code(), Some(86), "{operation} {point}");

            let rollback = directory.path().join("modeled-old-manifest");
            copy_tree(&source, &rollback).unwrap();
            fs::write(rollback.join("wal/MANIFEST.json"), &old_manifest).unwrap();
            let actual = verified(&source, operation, &point);
            let old = verified(&rollback, operation, &point);
            assert_eq!(
                (actual["commit_seq"].as_u64(), old["commit_seq"].as_u64()),
                (Some(1), Some(1))
            );
            assert_eq!(
                (old["pack_records"].as_u64(), old["tail_records"].as_u64()),
                (Some(0), Some(1))
            );
            assert!(matches!(
                (
                    actual["pack_records"].as_u64(),
                    actual["tail_records"].as_u64()
                ),
                (Some(0), Some(1)) | (Some(1), Some(0))
            ));
        }
    }
}
