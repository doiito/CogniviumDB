use super::*;
use crate::ArtifactLoadMemory;
use cognivium_common::SharedMemoryBudget;

fn fixture() -> (tempfile::TempDir, LocalArtifactStore, SharedMemoryBudget) {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let parent = SharedMemoryBudget::new(8 * 1024 * 1024);
    let store = LocalArtifactStore::open_with_resources(
        root.path(),
        cognivium_resource_governor::DeviceIoGovernor::new(Default::default()).unwrap(),
        ArtifactLoadMemory::new(parent.clone()),
    )
    .unwrap();
    (root, store, parent)
}

#[test]
fn directory_readers_share_and_exclusive_claim_is_atomic() {
    let (root, store, parent) = fixture();
    let path = root.path().join("generations");
    let first =
        GenerationProtection::acquire(&store, &path, FileLockMode::Shared, store.io_context())
            .unwrap();
    let second =
        GenerationProtection::acquire(&store, &path, FileLockMode::Shared, store.io_context())
            .unwrap();
    assert_eq!(
        parent.usage().used,
        2 * GenerationProtection::charge(&path).unwrap()
    );
    let held = first.clone();
    drop(first);
    drop(second);
    let error =
        GenerationProtection::acquire(&store, &path, FileLockMode::Exclusive, store.io_context())
            .unwrap_err();
    assert_eq!(error.code, "ARTIFACT_GENERATION_BUSY");
    assert!(error.retryable);
    assert_eq!(
        parent.usage().used,
        GenerationProtection::charge(&path).unwrap()
    );
    drop(held);
    let claim =
        GenerationProtection::acquire(&store, &path, FileLockMode::Exclusive, store.io_context())
            .unwrap();
    assert_eq!(
        GenerationProtection::acquire(&store, &path, FileLockMode::Shared, store.io_context())
            .unwrap_err()
            .code,
        "ARTIFACT_GENERATION_BUSY"
    );
    assert_eq!(
        GenerationProtection::acquire(&store, &path, FileLockMode::Exclusive, store.io_context())
            .unwrap_err()
            .code,
        "ARTIFACT_GENERATION_BUSY"
    );
    drop(claim);
    assert_eq!(parent.usage().used, 0);
    assert_eq!(store.device_io.snapshot().unwrap().inflight_operations, 0);
}

#[test]
fn reservation_rejects_before_any_metadata_or_payload_io() {
    let (root, store, parent) = fixture();
    let pressure = parent.reserve(parent.usage().limit - 1).unwrap();
    let before = store.device_io.snapshot().unwrap();
    let error = GenerationProtection::acquire(
        &store,
        &root.path().join("generations"),
        FileLockMode::Shared,
        store.io_context(),
    )
    .unwrap_err();
    assert_eq!(error.code, "ARTIFACT_MEMORY");
    let after = store.device_io.snapshot().unwrap();
    for (class, first) in before.classes {
        assert_eq!(after.classes[&class].completed_total, first.completed_total);
        assert_eq!(
            after.classes[&class].completed_bytes_total,
            first.completed_bytes_total
        );
    }
    assert_eq!(parent.usage().used, pressure.bytes());
    assert_eq!(store.load_memory_snapshot().generation_guard_admissions, 0);
    drop(pressure);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn directory_guard_releases_lock_and_actual_parent_on_unwind() {
    let (root, store, parent) = fixture();
    let path = root.path().join("generations");
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _claim = GenerationProtection::acquire(
            &store,
            &path,
            FileLockMode::Exclusive,
            store.io_context(),
        )
        .unwrap();
        panic!("intentional owned guard unwind");
    }));
    assert!(result.is_err());
    assert_eq!(parent.usage().used, 0);
    drop(
        GenerationProtection::acquire(&store, &path, FileLockMode::Shared, store.io_context())
            .unwrap(),
    );
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn named_directory_identity_cannot_be_rebound_after_lock() {
    let (root, store, parent) = fixture();
    let path = root.path().join("generations");
    let guard =
        GenerationProtection::acquire(&store, &path, FileLockMode::Shared, store.io_context())
            .unwrap();
    fs::rename(&path, root.path().join("moved")).unwrap();
    fs::create_dir(&path).unwrap();
    assert_eq!(
        GenerationProtection::validate_path(&store, &path, &guard._lock, store.io_context())
            .unwrap_err()
            .code,
        "ARTIFACT_GENERATION_CHANGED"
    );
    drop(guard);
    assert_eq!(parent.usage().used, 0);
}

#[cfg(unix)]
#[test]
fn nofollow_rejects_symlink_without_leaking_memory_or_lock() {
    let (root, store, parent) = fixture();
    let path = root.path().join("alias");
    std::os::unix::fs::symlink(root.path().join("generations"), &path).unwrap();
    assert_eq!(
        GenerationProtection::acquire(&store, &path, FileLockMode::Exclusive, store.io_context())
            .unwrap_err()
            .code,
        "ARTIFACT_CORRUPT"
    );
    assert_eq!(parent.usage().used, 0);
}
