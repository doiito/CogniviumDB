use std::fs;
use std::panic::{AssertUnwindSafe, catch_unwind};

use cognivium_index_api::ArtifactStore;
use cognivium_resource_governor::tree_cleanup::TreeCleanupEvent as Event;
use cognivium_testkit::fault::FaultAction;

use crate::{LocalArtifactStore, MANIFEST_FILE};

#[cfg(unix)]
mod process;

fn fixture(files: usize) -> (tempfile::TempDir, LocalArtifactStore, std::path::PathBuf) {
    let root = tempfile::tempdir().unwrap();
    let store = LocalArtifactStore::open(root.path()).unwrap();
    let tree = root.path().join("quarantine").join(format!(
        "q-{}-g-00000000000000000001-{}-t-00000000000001000000",
        "a".repeat(64),
        "b".repeat(16),
    ));
    fs::create_dir_all(tree.join("nested/deep")).unwrap();
    fs::write(tree.join(MANIFEST_FILE), b"owner").unwrap();
    for id in 0..files {
        fs::write(
            tree.join("nested/deep").join(format!("f-{id:04}")),
            b"bytes",
        )
        .unwrap();
    }
    fs::write(root.path().join("generations/sentinel"), b"keep").unwrap();
    (root, store, tree)
}

#[test]
fn actual_sweep_preserves_nested_tree_contract_and_certifies_removed_bytes() {
    let (root, store, tree) = fixture(130);
    let report = store.sweep_quarantine(1_000_000, 1).unwrap();
    assert_eq!(
        (report.scanned, report.purged, report.purged_bytes),
        (1, 1, 655)
    );
    assert!(!tree.exists());
    assert_eq!(
        fs::read(root.path().join("generations/sentinel")).unwrap(),
        b"keep"
    );
    assert_eq!(store.load_memory_snapshot().memory.used, 0);
}

#[cfg(unix)]
#[test]
fn actual_sweep_rejects_deep_symlink_without_deleting_any_valid_member() {
    let (root, store, tree) = fixture(130);
    std::os::unix::fs::symlink(
        root.path().join("generations/sentinel"),
        tree.join("nested/deep/link"),
    )
    .unwrap();
    assert_eq!(
        store.sweep_quarantine(1_000_000, 1).unwrap_err().code,
        "ARTIFACT_CORRUPT"
    );
    assert_eq!(fs::read_dir(tree.join("nested/deep")).unwrap().count(), 131);
    assert!(tree.join(MANIFEST_FILE).is_file());
    assert_eq!(store.load_memory_snapshot().memory.used, 0);
}

#[test]
fn actual_sweep_error_or_unwind_preserves_marker_and_new_owner_reclaims_remainder() {
    for action in [FaultAction::Error, FaultAction::Panic] {
        let (root, store, tree) = fixture(130);
        store
            .tree_cleanup_fault
            .arm(Event::MemberRemoved, 65, action)
            .unwrap();
        let result = catch_unwind(AssertUnwindSafe(|| store.sweep_quarantine(1_000_000, 1)));
        match action {
            FaultAction::Error => assert_eq!(result.unwrap().unwrap_err().code, "ARTIFACT_IO"),
            FaultAction::Panic => assert!(result.is_err()),
            _ => unreachable!(),
        }
        assert!(store.tree_cleanup_fault.was_triggered());
        assert_eq!(fs::read_dir(tree.join("nested/deep")).unwrap().count(), 65);
        assert!(tree.join(MANIFEST_FILE).is_file());
        assert_eq!(store.load_memory_snapshot().memory.used, 0);
        drop(store);
        let reopened = LocalArtifactStore::open(root.path()).unwrap();
        let report = reopened.sweep_quarantine(1_000_000, 1).unwrap();
        assert_eq!((report.purged, report.purged_bytes), (1, 330));
        assert!(!tree.exists());
        assert_eq!(
            fs::read(root.path().join("generations/sentinel")).unwrap(),
            b"keep"
        );
        assert_eq!(reopened.load_memory_snapshot().memory.used, 0);
    }
}

#[test]
fn zero_original_parent_headroom_rejects_before_mutation_then_recovers() {
    let (_root, store, tree) = fixture(2);
    let parent = store.load_memory.budget();
    let pressure = parent.reserve(parent.usage().limit).unwrap();
    assert_eq!(
        store.sweep_quarantine(1_000_000, 1).unwrap_err().code,
        "ARTIFACT_MEMORY"
    );
    assert!(tree.join(MANIFEST_FILE).is_file());
    assert_eq!(fs::read_dir(tree.join("nested/deep")).unwrap().count(), 2);
    drop(pressure);
    assert_eq!(
        store.sweep_quarantine(1_000_000, 1).unwrap().purged_bytes,
        15
    );
    assert_eq!(store.load_memory_snapshot().memory.used, 0);
}
