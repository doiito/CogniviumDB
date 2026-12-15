//! Requires the actual source-bound predecessor program, not a simulated enum.
use super::*;
use cognivium_common::Digest;
use cognivium_testkit::process::ChildGuard;
use std::{
    fs::File,
    io::Read,
    os::unix::fs::PermissionsExt,
    process::{Command, Stdio},
};

pub(super) fn file_digest(path: &Path) -> [u8; 32] {
    let mut file = File::open(path).unwrap();
    let mut hasher = blake3::Hasher::new();
    let mut buffer = [0; 64 * 1024];
    loop {
        let count = file.read(&mut buffer).unwrap();
        if count == 0 {
            break;
        }
        hasher.update(&buffer[..count]);
    }
    *hasher.finalize().as_bytes()
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Member {
    Directory(u32),
    File(u32, u64, [u8; 32]),
}

pub(super) fn data_tree(root: &Path) -> BTreeMap<PathBuf, Member> {
    fn visit(root: &Path, path: &Path, output: &mut BTreeMap<PathBuf, Member>) {
        for entry in fs::read_dir(path).unwrap() {
            let path = entry.unwrap().path();
            let relative = path.strip_prefix(root).unwrap().to_path_buf();
            // LOCK contains the current opener PID; it is not authoritative
            // data. All other names, modes, lengths and bytes must be stable.
            if relative == Path::new("LOCK") {
                continue;
            }
            let meta = fs::symlink_metadata(&path).unwrap();
            let member = if meta.is_dir() {
                visit(root, &path, output);
                Member::Directory(meta.permissions().mode())
            } else {
                assert!(meta.is_file());
                Member::File(meta.permissions().mode(), meta.len(), file_digest(&path))
            };
            assert!(output.insert(relative, member).is_none());
        }
    }
    let mut result = BTreeMap::new();
    visit(root, root, &mut result);
    result
}

pub(super) fn checkpoint(
    binary: &Path,
    root: &Path,
    log_root: &Path,
) -> (std::process::ExitStatus, String) {
    let stdout = log_root.join("stdout.log");
    let stderr = log_root.join("stderr.log");
    let mut child = ChildGuard(
        Command::new(binary)
            .args(["checkpoint", "--data-dir"])
            .arg(root)
            .stdout(Stdio::from(File::create(stdout).unwrap()))
            .stderr(Stdio::from(File::create(&stderr).unwrap()))
            .spawn()
            .unwrap(),
    );
    let status = child.wait().unwrap();
    let mut text = String::new();
    File::open(stderr)
        .unwrap()
        .take(2 * 1024 * 1024)
        .read_to_string(&mut text)
        .unwrap();
    (status, text)
}

#[test]
#[ignore = "requires the actual policy-capable pre-label daemon and expected BLAKE3"]
fn actual_prelabel_writer_accepts_policy_and_rejects_labels_before_mutation() {
    let binary = PathBuf::from(
        std::env::var_os("COGNIVIUM_LABEL_PREVIOUS_WRITER").expect("bound previous writer"),
    );
    let expected = std::env::var("COGNIVIUM_LABEL_PREVIOUS_BLAKE3").expect("bound previous digest");
    assert!(binary.is_absolute());
    assert!(fs::symlink_metadata(&binary).unwrap().is_file());
    assert!(fs::metadata(&binary).unwrap().len() <= 1024 * 1024 * 1024);
    assert_eq!(
        Digest::from_blake3_bytes(file_digest(&binary)).value,
        expected
    );
    let root = tempfile::tempdir().unwrap();
    let logs = tempfile::tempdir().unwrap();
    let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
    policy(&db, 1, None, true);
    resource(&db, None);
    drop(db);
    let (status, error) = checkpoint(&binary, root.path(), logs.path());
    assert!(
        status.success(),
        "policy+business positive control: {error}"
    );
    let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
    assert_eq!(db.verify().unwrap().commit_seq, 2);
    drop(db);
    for phase in ["wal-only", "checkpoint-pack", "pack-tail"] {
        let root = tempfile::tempdir().unwrap();
        let logs = tempfile::tempdir().unwrap();
        let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
        policy(&db, 1, None, true);
        resource(&db, None);
        if phase == "pack-tail" {
            db.checkpoint().unwrap();
        }
        db.update_object_labels(&admin(), "label", &request(1, 2, None, false))
            .unwrap();
        if phase == "checkpoint-pack" {
            db.checkpoint().unwrap();
        }
        drop(db);
        let before = data_tree(root.path());
        let (status, error) = checkpoint(&binary, root.path(), logs.path());
        assert!(
            !status.success(),
            "{phase}: pre-label writer accepted label record"
        );
        assert!(
            error.contains("DurableRecord"),
            "{phase}: rejection did not reach durable schema: {error}"
        );
        assert_eq!(
            before,
            data_tree(root.path()),
            "{phase}: rejected writer mutated authoritative data"
        );
        let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
        let lease = db
            .current_object_labels(&admin(), &request(1, 2, None, false).target, 30_000)
            .unwrap();
        assert_eq!(lease.labels(&db).unwrap().revision, 1);
        assert_eq!(db.verify().unwrap().security_labels_checked, 1);
    }
    assert_eq!(
        Digest::from_blake3_bytes(file_digest(&binary)).value,
        expected
    );
}

/// Run and seal this producer before changing the live security wire format.
/// Later compatibility tests copy its source-bound baseline instead of silently
/// constructing a newer format and calling that a predecessor positive control.
#[test]
#[ignore = "requires a source-bound post-label/pre-anchor daemon and an empty persistent fixture directory"]
fn emit_and_qualify_postlabel_preanchor_baseline() {
    let binary = PathBuf::from(
        std::env::var_os("COGNIVIUM_ANCHOR_PREVIOUS_WRITER").expect("bound previous daemon"),
    );
    let expected = std::env::var("COGNIVIUM_ANCHOR_PREVIOUS_BLAKE3").expect("bound digest");
    assert!(binary.is_absolute());
    assert_eq!(
        Digest::from_blake3_bytes(file_digest(&binary)).value,
        expected
    );
    let root =
        PathBuf::from(std::env::var_os("COGNIVIUM_ANCHOR_BASELINE").expect("persistent baseline"));
    assert!(root.is_absolute());
    assert_eq!(fs::read_dir(&root).unwrap().count(), 0);
    let config = test_config::bounded_database_fixture(&root);
    let db = Database::open(config.clone()).unwrap();
    policy(&db, 1, None, true);
    resource(&db, None);
    db.update_object_labels(&admin(), "label", &request(1, 2, None, false))
        .unwrap();
    let security = db
        .current_object_labels(&admin(), &request(1, 2, None, false).target, 30_000)
        .unwrap()
        .security_state(&db)
        .unwrap();
    assert_eq!((security.generation(), security.commit_seq()), (2, 3));
    db.checkpoint().unwrap();
    drop(db);
    let logs = tempfile::tempdir().unwrap();
    let (status, error) = checkpoint(&binary, &root, logs.path());
    assert!(
        status.success(),
        "post-label daemon positive control: {error}"
    );
    let db = Database::open(config).unwrap();
    let labels = db
        .current_object_labels(&admin(), &request(1, 2, None, false).target, 30_000)
        .unwrap();
    assert_eq!(labels.security_state(&db).unwrap(), security);
    assert_eq!(labels.labels(&db).unwrap().revision, 1);
    assert_eq!(db.verify().unwrap().security_labels_checked, 1);
    assert_eq!(
        Digest::from_blake3_bytes(file_digest(&binary)).value,
        expected
    );
}
