use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::time::{Duration, UNIX_EPOCH};

use super::*;

fn staged(root: &std::path::Path) -> (std::path::PathBuf, ImmutableSyncReceipt) {
    let mut output = crate::publisher::stage_immutable(root, "receipt.data").unwrap();
    output.write_all(b"original").unwrap();
    output.commit_with_sync_receipt().unwrap()
}

#[test]
fn strong_commit_receipt_matches_its_open_file_and_preserves_completed_path() {
    let root = tempfile::tempdir().unwrap();
    let (path, receipt) = staged(root.path());
    let file = File::open(&path).unwrap();
    assert_eq!(fs::read(&path).unwrap(), b"original");
    assert_eq!(receipt.matches(&file.metadata().unwrap()), cfg!(unix));
    drop(file);
    assert!(path.exists());
}

#[test]
fn same_length_replacement_never_inherits_the_original_inode_receipt() {
    let root = tempfile::tempdir().unwrap();
    let (path, receipt) = staged(root.path());
    let original = File::open(&path).unwrap();
    let replacement = root.path().join("replacement");
    fs::write(&replacement, b"original").unwrap();
    fs::rename(replacement, &path).unwrap();
    assert!(!receipt.matches(&File::open(&path).unwrap().metadata().unwrap()));
    assert!(!receipt.matches(&original.metadata().unwrap()));
}

#[test]
fn changed_length_and_same_length_new_version_reject_prior_sync_fact() {
    let root = tempfile::tempdir().unwrap();
    let (path, receipt) = staged(root.path());
    let mut file = OpenOptions::new().write(true).open(&path).unwrap();
    file.write_all(b"modified").unwrap();
    // Explicitly change the filesystem version; no timing/granularity assumption.
    file.set_modified(UNIX_EPOCH + Duration::from_secs(10))
        .unwrap();
    assert!(!receipt.matches(&file.metadata().unwrap()));
    file.set_len(1).unwrap();
    assert!(!receipt.matches(&file.metadata().unwrap()));
}

#[cfg(unix)]
#[test]
fn changed_permissions_reject_prior_full_metadata_sync() {
    use std::os::unix::fs::PermissionsExt;
    let root = tempfile::tempdir().unwrap();
    let (path, receipt) = staged(root.path());
    let mut permissions = fs::metadata(&path).unwrap().permissions();
    permissions.set_mode(permissions.mode() ^ 0o100);
    fs::set_permissions(&path, permissions).unwrap();
    assert!(!receipt.matches(&fs::metadata(path).unwrap()));
}

#[test]
fn linked_control_data_preserves_bytes_and_never_claims_abandoned_staging() {
    use crate::publisher::staging_cleanup::CleanupReceipt;
    let root = tempfile::tempdir().unwrap();
    let budget = cognivium_common::SharedMemoryBudget::new(4096);
    let (cleanup, tracker) = CleanupReceipt::new(&budget).unwrap();
    {
        let mut output = crate::publisher::stage_immutable(root.path(), "pending-data")
            .unwrap()
            .with_cleanup(Some(tracker));
        output.write_all(b"pending-control-contents").unwrap();
        let (path, receipt) = output.link_for_control().unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"pending-control-contents");
        assert_eq!(
            receipt.matches(&std::fs::metadata(&path).unwrap()),
            cfg!(unix)
        );
        assert!(!cleanup.abandoned());
        assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 1);
    }
    assert!(!cleanup.abandoned());
    drop(cleanup);
    assert_eq!(budget.usage().used, 0);

    let (cleanup, tracker) = CleanupReceipt::new(&budget).unwrap();
    let mut collision = crate::publisher::stage_immutable(root.path(), "collision")
        .unwrap()
        .with_cleanup(Some(tracker));
    collision.write_all(b"candidate").unwrap();
    std::fs::write(root.path().join("collision"), b"authority").unwrap();
    assert_eq!(
        collision.link_for_control().unwrap_err().code,
        "STORAGE_CONFLICT"
    );
    assert_eq!(
        std::fs::read(root.path().join("collision")).unwrap(),
        b"authority"
    );
    assert!(!cleanup.abandoned());
}
