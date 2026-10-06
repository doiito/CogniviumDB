use super::*;
use std::collections::BTreeMap;
use std::path::PathBuf;

fn legacy_format_digest() -> [u8; 32] {
    let mut hash = blake3::Hasher::new();
    hash.update(b"cognivium-soak-expected-format-set-v1");
    hash.update(b"database-root\0major=1\0paged-vector\0");
    hash.update(&1_u16.to_le_bytes());
    hash.update(&3_u16.to_le_bytes());
    hash.update(b"\0soak-plan=1.0\0soak-workload=1.0\0soak-event=1.1\0");
    *hash.finalize().as_bytes()
}

pub(super) fn snapshot(root: &Path) -> BTreeMap<PathBuf, (bool, u32, Vec<u8>)> {
    fn visit(root: &Path, path: &Path, files: &mut BTreeMap<PathBuf, (bool, u32, Vec<u8>)>) {
        let metadata = fs::symlink_metadata(path).unwrap();
        assert!(!metadata.is_symlink());
        let directory = metadata.is_dir();
        files.insert(
            path.strip_prefix(root).unwrap().to_path_buf(),
            (
                directory,
                metadata.permissions().mode(),
                if directory {
                    Vec::new()
                } else {
                    fs::read(path).unwrap()
                },
            ),
        );
        if directory {
            for entry in fs::read_dir(path).unwrap() {
                visit(root, &entry.unwrap().path(), files);
            }
        }
    }
    let mut files = BTreeMap::new();
    visit(root, root, &mut files);
    files
}

#[test]
fn legacy_identity_rejects_supervisor_and_worker_before_any_recovery_write() {
    let binary = fs::canonicalize(env!("CARGO_BIN_EXE_cognivium-soak")).unwrap();
    let parent = std::env::current_dir()
        .unwrap()
        .join("target/soak-product-e2e");
    fs::create_dir_all(&parent).unwrap();
    let temporary = tempfile::Builder::new()
        .prefix("format-admission.")
        .tempdir_in(parent)
        .unwrap();
    let seed = temporary.path().join("seed-control");
    let control = temporary.path().join("legacy-control");
    let database = temporary.path().join("database");
    let backups = temporary.path().join("backups");
    let restores = temporary.path().join("restores");
    for path in [&database, &backups, &restores] {
        fs::create_dir(path).unwrap();
    }
    run(
        &binary,
        &[
            "init",
            "--control-root",
            text(&seed),
            "--database-root",
            text(&database),
            "--backup-root",
            text(&backups),
            "--restore-root",
            text(&restores),
            "--revision",
            "5555555555555555555555555555555555555555",
        ],
    );
    let identity = SoakStore::inspect(&seed).unwrap();
    let mut plan = identity.plan;
    assert_ne!(plan.expected_formats_digest, legacy_format_digest());
    plan.expected_formats_digest = legacy_format_digest();
    // Construct a separate immutable old-identity plan. Never rewrite PLAN/OWNER.
    drop(SoakStore::initialize(&control, plan.clone(), identity.workload).unwrap());
    let slot = control.join("state/authority/slot-0.bin");
    fs::write(&slot, b"damaged accelerator requiring recovery").unwrap();
    let before = snapshot(temporary.path());
    let missing_worker = temporary.path().join("must-not-start");
    let rejected = run_failure(
        &binary,
        &[
            "run",
            "--control-root",
            text(&control),
            "--database-root",
            text(&database),
            "--backup-root",
            text(&backups),
            "--restore-root",
            text(&restores),
            "--worker-program",
            text(&missing_worker),
        ],
    );
    assert!(String::from_utf8_lossy(&rejected.stderr).contains("SOAK_UNSUPPORTED_FORMAT"));
    assert_eq!(snapshot(temporary.path()), before);
    let missing_request = control.join("state/requests/not-published.request");
    let rejected = run_failure(
        &binary,
        &[
            "worker",
            "--control-root",
            text(&control),
            "--database-root",
            text(&database),
            "--backup-root",
            text(&backups),
            "--restore-root",
            text(&restores),
            "--soak-request",
            text(&missing_request),
        ],
    );
    assert!(String::from_utf8_lossy(&rejected.stderr).contains("SOAK_UNSUPPORTED_FORMAT"));
    assert_eq!(snapshot(temporary.path()), before);
    // Historical read-only inspection remains available and releases its lock.
    run(&binary, &["inspect", "--control-root", text(&control)]);
    assert_eq!(snapshot(temporary.path()), before);
    assert_eq!(SoakStore::inspect(&control).unwrap().plan, plan);
    assert!(fs::read_dir(&database).unwrap().next().is_none());
}
