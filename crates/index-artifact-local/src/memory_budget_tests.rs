use super::tests::{artifact_key, files, seed};
use super::*;
use cognivium_common::SharedMemoryBudget;
use cognivium_resource_governor::IoClass;

#[test]
fn borrowed_load_budget_is_actual_account_and_release_permits_same_store_retry() {
    let directory = tempfile::tempdir().unwrap();
    let parent = SharedMemoryBudget::new(8 * 1024 * 1024);
    let child = parent.child(4 * 1024 * 1024);
    let memory = ArtifactLoadMemory::new(child.clone());
    let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
    let store =
        LocalArtifactStore::open_with_resources(directory.path(), governor.clone(), memory.clone())
            .unwrap();
    let manifest = store.publish(seed(1), files()).unwrap();
    let actual = store.load_memory_budget();
    assert!(actual.shares_account(&child));
    assert!(actual.charges_to(&parent));
    assert_eq!(actual.usage().used, 0);
    let pressure = actual.reserve(actual.usage().limit - 1).unwrap();
    assert_eq!(actual.usage().limit - actual.usage().used, 1);
    assert_eq!(parent.usage().used, pressure.bytes());

    let before = governor.snapshot().unwrap().classes[&IoClass::Maintenance].completed_bytes_total;
    let error = store
        .open(&artifact_key(1), &manifest.manifest_digest)
        .unwrap_err();
    assert_eq!(error.code, "ARTIFACT_MEMORY");
    assert!(error.retryable);
    assert_eq!(
        governor.snapshot().unwrap().classes[&IoClass::Maintenance].completed_bytes_total,
        before
    );
    let rejected = store.load_memory_snapshot();
    assert_eq!(rejected.rejections, 1);
    assert_eq!(rejected.manifest_admissions, 0);
    assert_eq!(rejected.snapshot_admissions, 0);
    assert_eq!(rejected.memory.used, pressure.bytes());

    drop(pressure);
    assert_eq!(child.usage().used, 0);
    assert_eq!(parent.usage().used, 0);
    let snapshot = store
        .open(&artifact_key(1), &manifest.manifest_digest)
        .unwrap();
    assert_eq!(snapshot.files, files());
    assert_eq!(store.load_memory_snapshot().manifest_admissions, 1);
    assert_eq!(store.load_memory_snapshot().snapshot_admissions, 1);
    assert!(child.usage().used > 0);
    assert_eq!(child.usage().used, parent.usage().used);
    drop(snapshot);
    drop(store);
    drop(memory);
    assert_eq!(child.usage().used, 0);
    assert_eq!(parent.usage().used, 0);
}
