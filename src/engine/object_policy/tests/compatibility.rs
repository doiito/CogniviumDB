//! Requires the actual source-bound predecessor program, not a simulated enum.
use super::*;
use cognivium_testkit::process::ChildGuard;
use std::{
    fs::File,
    io::Read,
    os::unix::fs::PermissionsExt,
    process::{Command, Stdio},
};

fn file_digest(path: &Path) -> [u8; 32] {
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
enum Member {
    Directory(u32),
    File(u32, u64, [u8; 32]),
}

fn data_tree(root: &Path) -> BTreeMap<PathBuf, Member> {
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

fn checkpoint(binary: &Path, root: &Path, log_root: &Path) -> (std::process::ExitStatus, String) {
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
#[ignore = "requires an actual source-bound previous daemon and its expected BLAKE3"]
fn actual_previous_writer_accepts_old_data_and_rejects_policy_before_mutation() {
    let binary = PathBuf::from(
        std::env::var_os("COGNIVIUM_OBJECT_POLICY_PREVIOUS_WRITER").expect("bound previous writer"),
    );
    let expected = std::env::var("COGNIVIUM_OBJECT_POLICY_PREVIOUS_BLAKE3")
        .expect("bound previous writer digest");
    assert!(binary.is_absolute());
    assert!(fs::symlink_metadata(&binary).unwrap().is_file());
    assert!(fs::metadata(&binary).unwrap().len() <= 1024 * 1024 * 1024);
    let digest = Digest::from_blake3_bytes(file_digest(&binary));
    assert_eq!(digest.value, expected);

    let baseline = tempfile::tempdir().unwrap();
    let logs = tempfile::tempdir().unwrap();
    let db = Database::open(test_config::bounded_database_fixture(baseline.path())).unwrap();
    let old_request=serde_json::from_value(json!({"id":"old-resource","payload":{"kind":"resource","iri":"urn:old-compatible","scope":"compatibility"}})).unwrap();
    db.upsert_resource("tenant-a", "old-data", &old_request)
        .unwrap();
    drop(db);
    let (status, error) = checkpoint(&binary, baseline.path(), logs.path());
    assert!(status.success(), "old data qualification: {error}");
    let db = Database::open(test_config::bounded_database_fixture(baseline.path())).unwrap();
    assert_eq!(db.verify().unwrap().commit_seq, 1);
    drop(db);

    for phase in ["wal-only", "checkpoint-pack", "pack-tail"] {
        let root = tempfile::tempdir().unwrap();
        let logs = tempfile::tempdir().unwrap();
        let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
        let admin = principal("tenant-a", "admin-a", true);
        db.publish_object_policy(&admin, "first", &request("tenant-a", 1, None, "admin-a"))
            .unwrap();
        if phase != "wal-only" {
            db.checkpoint().unwrap();
        }
        if phase == "pack-tail" {
            db.publish_object_policy(&admin, "next", &request("tenant-a", 2, Some(1), "admin-a"))
                .unwrap();
        }
        let generation = if phase == "pack-tail" { 2 } else { 1 };
        drop(db);
        let before = data_tree(root.path());
        let (status, error) = checkpoint(&binary, root.path(), logs.path());
        assert!(
            !status.success(),
            "{phase}: predecessor unexpectedly accepted a security record"
        );
        assert!(
            error.contains("DurableRecord"),
            "{phase}: rejection did not reach the new durable schema: {error}"
        );
        assert_eq!(
            before,
            data_tree(root.path()),
            "{phase}: rejected predecessor mutated authoritative data"
        );
        let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
        assert_eq!(
            db.current_object_policy(&admin, 30_000)
                .unwrap()
                .generation(),
            generation
        );
        assert_eq!(db.verify().unwrap().commit_seq, generation);
    }
    assert_eq!(
        Digest::from_blake3_bytes(file_digest(&binary)).value,
        expected
    );
}
