use super::*;
use serde_json::{Value, json};

fn mutate(root: &Path, change: impl FnOnce(&mut Value)) {
    let path = root.join(MANIFEST);
    let mut value: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    change(&mut value);
    fs::write(path, serde_json::to_vec(&value).unwrap()).unwrap();
}

#[test]
fn backup_manifest_invalid_matrix_and_extra_or_missing_files_are_readonly_errors() {
    for case in 0..19 {
        let root = tempfile::tempdir().unwrap();
        let output = root.path().join("backup");
        publish(plan(root.path()), &output, 7, 1, |_| Ok(())).unwrap();
        match case {
            0 => mutate(&output, |v| v["format_version"] = json!(2)),
            1 => mutate(&output, |v| v["unknown"] = json!(0)),
            2 => mutate(&output, |v| v["files"]["empty"]["unknown"] = json!(0)),
            3 => mutate(&output, |v| v["files"]["empty"]["bytes"] = json!(1)),
            4 => mutate(&output, |v| {
                v["files"]["empty"]["blake3"] = json!("0".repeat(64))
            }),
            5 => mutate(&output, |v| {
                v["files"]["empty"]["blake3"] = json!("A".repeat(64))
            }),
            6 => mutate(&output, |v| {
                v["files"]["empty"]["blake3"] = json!("a".repeat(63))
            }),
            7 => mutate(&output, |v| {
                v["files"] = json!({});
            }),
            8 => mutate(&output, |v| {
                let file = v["files"]["empty"].take();
                v["files"]["../outside"] = file;
            }),
            9 => mutate(&output, |v| {
                let file = v["files"]["empty"].clone();
                v["files"]["nested"] = file;
            }),
            10 => mutate(&output, |v| {
                v["files"]["empty"]["bytes"] = json!(u64::MAX);
            }),
            11 => {
                fs::remove_file(output.join("empty")).unwrap();
            }
            12 => {
                fs::write(output.join("unlisted"), b"x").unwrap();
            }
            13 => {
                fs::write(output.join(TEMPORARY), b"x").unwrap();
            }
            14 => {
                fs::write(output.join("LOCK"), b"not a runtime lock").unwrap();
            }
            15 => {
                let text = fs::read_to_string(output.join(MANIFEST)).unwrap();
                let duplicate = format!(
                    "\"empty\":{{\"bytes\":0,\"blake3\":\"{}\"}},\"empty\":",
                    Digest::blake3(b"").value
                );
                fs::write(
                    output.join(MANIFEST),
                    text.replacen("\"empty\":", &duplicate, 1),
                )
                .unwrap();
            }
            16 => {
                fs::write(output.join("empty"), b"trailing").unwrap();
            }
            17 => {
                fs::write(output.join("nested/deep/payload"), b"short").unwrap();
            }
            18 => {
                fs::remove_file(output.join(MANIFEST)).unwrap();
            }
            _ => unreachable!(),
        }
        let before = fs::read(output.join(MANIFEST)).ok();
        assert!(
            verify(&output, &BackupLimits::default()).is_err(),
            "case {case}"
        );
        assert_eq!(fs::read(output.join(MANIFEST)).ok(), before, "case {case}");
    }
}

#[test]
fn backup_paths_prefixes_and_metadata_limits_are_preflighted() {
    let root = tempfile::tempdir().unwrap();
    for name in [
        "",
        "/abs",
        "a//b",
        "a/./b",
        "a/../b",
        "a\\b",
        "a:b",
        "a\nb",
        MANIFEST,
        "BACKUP-MANIFEST.json/child",
        "LOCK/x",
    ] {
        let mut plan = plan(root.path());
        let source = plan.sources["empty"].clone();
        assert!(plan.add(name.into(), source).is_err(), "{name}");
    }
    for names in [["a", "a-b", "a/c"], ["a/c", "a-b", "a"]] {
        let mut plan = BackupPlan::new(BackupLimits::default()).unwrap();
        let source = BackupSource {
            source: root.path().join("unused"),
            bytes: 0,
            expected_digest: None,
        };
        plan.add(names[0].into(), source.clone()).unwrap();
        plan.add(names[1].into(), source.clone()).unwrap();
        assert!(plan.add(names[2].into(), source).is_err());
    }
    for case in 0..5 {
        let mut plan = plan(root.path());
        match case {
            0 => plan.limits.max_manifest_bytes = 1,
            1 => plan.limits.max_files = 1,
            2 => plan.limits.max_directory_entries = 1,
            3 => plan.limits.max_path_bytes = 1,
            4 => plan.limits.max_depth = 1,
            _ => unreachable!(),
        }
        let output = root.path().join(format!("limit-{case}"));
        assert!(publish(plan, &output, 7, 1, |_| Ok(())).is_err());
        assert!(!output.exists());
    }
}

#[test]
fn backup_verifier_budget_failures_and_bounded_runtime_lock_exception() {
    let root = tempfile::tempdir().unwrap();
    let output = root.path().join("backup");
    publish(plan(root.path()), &output, 7, 1, |_| Ok(())).unwrap();
    for case in 0..5 {
        let mut limits = BackupLimits::default();
        match case {
            0 => limits.max_manifest_bytes = 1,
            1 => limits.max_files = 1,
            2 => limits.max_directory_entries = 1,
            3 => limits.max_path_bytes = 1,
            4 => limits.max_depth = 1,
            _ => unreachable!(),
        }
        assert!(verify(&output, &limits).is_err());
    }
    fs::write(output.join("LOCK"), b"1234\n").unwrap();
    fs::create_dir(output.join("empty-directory")).unwrap();
    assert!(verify(&output, &BackupLimits::default()).is_ok());
    fs::write(output.join("LOCK"), vec![b'1'; 33]).unwrap();
    assert!(verify(&output, &BackupLimits::default()).is_err());
}

#[cfg(unix)]
#[test]
fn backup_rejects_source_destination_and_tree_symlinks_and_special_files() {
    use std::os::unix::fs::symlink;
    let root = tempfile::tempdir().unwrap();
    let output = root.path().join("backup");
    publish(plan(root.path()), &output, 7, 1, |_| Ok(())).unwrap();
    symlink(&output, root.path().join("linked")).unwrap();
    assert!(verify(&root.path().join("linked"), &BackupLimits::default()).is_err());
    assert!(
        publish(
            plan(root.path()),
            &root.path().join("linked/new"),
            0,
            0,
            |_| Ok(())
        )
        .is_err()
    );
    fs::remove_file(output.join("empty")).unwrap();
    symlink(root.path().join("empty"), output.join("empty")).unwrap();
    assert!(verify(&output, &BackupLimits::default()).is_err());
    fs::remove_file(output.join("empty")).unwrap();
    let status = std::process::Command::new("mkfifo")
        .arg(output.join("empty"))
        .status()
        .unwrap();
    assert!(status.success());
    assert!(verify(&output, &BackupLimits::default()).is_err());
    let mut source_plan = plan(root.path());
    let source = source_plan.sources.get_mut("empty").unwrap();
    source.source = output.join("empty");
    assert!(
        publish(source_plan, &root.path().join("fifo-source"), 0, 0, |_| Ok(
            ()
        ))
        .is_err()
    );
    assert!(!root.path().join("fifo-source").exists());
}
#[cfg(unix)]
#[test]
fn backup_data_directories_and_completion_marker_are_private_by_default() {
    use std::os::unix::fs::PermissionsExt;
    let root = tempfile::tempdir().unwrap();
    let output = root.path().join("backup");
    publish(plan(root.path()), &output, 7, 1, |_| Ok(())).unwrap();
    for path in [
        output.clone(),
        output.join("nested"),
        output.join("nested/deep"),
        output.join("empty"),
        output.join("nested/deep/payload"),
        output.join(MANIFEST),
    ] {
        assert_eq!(
            fs::metadata(&path).unwrap().permissions().mode() & 0o077,
            0,
            "{}",
            path.display()
        );
    }
}
