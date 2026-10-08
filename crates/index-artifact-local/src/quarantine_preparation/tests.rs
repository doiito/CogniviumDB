use super::*;
use crate::ArtifactLoadMemory;
use crate::tests::{artifact_key, files, seed};
use cognivium_common::SharedMemoryBudget;
use cognivium_index_api::ArtifactStore;
use cognivium_resource_governor::{DeviceIoGovernor, IoClass};

#[test]
fn preparation_is_parent_charged_without_filesystem_work_and_rejects_before_io() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let parent = SharedMemoryBudget::new(16 * 1024 * 1024);
    let store = LocalArtifactStore::open_with_resources(
        directory.path(),
        governor.clone(),
        ArtifactLoadMemory::new(parent.clone()),
    )
    .unwrap();
    let before = governor.snapshot().unwrap();
    let prepared = store.prepare_quarantine(&artifact_key(1)).unwrap();
    assert_eq!(prepared.key(), &artifact_key(1));
    assert_eq!(parent.usage().used, prepared.reserved_memory_bytes());
    assert_eq!(governor.snapshot().unwrap(), before);
    drop(prepared);
    assert_eq!(parent.usage().used, 0);
    let pressure = parent.reserve(parent.usage().limit - 1).unwrap();
    assert_eq!(
        store.prepare_quarantine(&artifact_key(1)).unwrap_err().code,
        "ARTIFACT_MEMORY"
    );
    assert_eq!(governor.snapshot().unwrap(), before);
    drop(pressure);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn prepared_cleanup_uses_its_original_admission_when_only_one_byte_remains() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let parent = SharedMemoryBudget::new(16 * 1024 * 1024);
    let store = LocalArtifactStore::open_with_resources(
        directory.path(),
        DeviceIoGovernor::new(Default::default()).unwrap(),
        ArtifactLoadMemory::new(parent.clone()),
    )
    .unwrap();
    let prepared = store.prepare_quarantine(&artifact_key(1)).unwrap();
    let charge = prepared.reserved_memory_bytes();
    store.publish(seed(1), files()).unwrap();
    assert_eq!(parent.usage().used, charge);
    let pressure = parent.reserve(parent.usage().limit - charge - 1).unwrap();
    assert_eq!(parent.usage().limit - parent.usage().used, 1);
    let rejections = store.load_memory_snapshot().rejections;
    assert!(
        prepared
            .quarantine("failed before catalog")
            .unwrap()
            .moved_bytes
            > 0
    );
    assert_eq!(store.load_memory_snapshot().rejections, rejections);
    assert!(!store.contains(&artifact_key(1)).unwrap());
    assert_eq!(parent.usage().used, pressure.bytes());
    drop(pressure);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn prepared_cleanup_respects_readers_and_releases_after_error_and_unwind() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let parent = SharedMemoryBudget::new(16 * 1024 * 1024);
    let store = LocalArtifactStore::open_with_resources(
        directory.path(),
        governor.clone(),
        ArtifactLoadMemory::new(parent.clone()),
    )
    .unwrap();
    let manifest = store.publish(seed(1), files()).unwrap();
    let reader = LocalArtifactStore::open(directory.path()).unwrap();
    let snapshot = reader
        .open_range(&artifact_key(1), &manifest.manifest_digest)
        .unwrap();
    let prepared = store.prepare_quarantine(&artifact_key(1)).unwrap();
    let before = governor.snapshot().unwrap().classes[&IoClass::Maintenance].clone();
    assert_eq!(
        prepared.quarantine("busy").unwrap_err().code,
        "ARTIFACT_GENERATION_BUSY"
    );
    assert!(store.contains(&artifact_key(1)).unwrap());
    assert_eq!(
        std::fs::read_dir(directory.path().join("quarantine"))
            .unwrap()
            .count(),
        0
    );
    let after = governor.snapshot().unwrap().classes[&IoClass::Maintenance].clone();
    assert_eq!(after.completed_bytes_total, before.completed_bytes_total);
    assert_eq!(parent.usage().used, 0);
    let failure = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _prepared = store.prepare_quarantine(&artifact_key(1)).unwrap();
        panic!("owned preparation unwind");
    }));
    assert!(failure.is_err());
    assert_eq!(parent.usage().used, 0);
    drop(snapshot);
    store
        .prepare_quarantine(&artifact_key(1))
        .unwrap()
        .quarantine("retry")
        .unwrap();
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn readonly_store_cannot_prepare_a_mutation() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let writer = LocalArtifactStore::open(directory.path()).unwrap();
    writer.publish(seed(1), files()).unwrap();
    let reader = LocalArtifactStore::open_existing_read_only_with_resources(
        directory.path(),
        DeviceIoGovernor::new(Default::default()).unwrap(),
        ArtifactLoadMemory::isolated(16 * 1024 * 1024),
    )
    .unwrap();
    assert_eq!(
        reader
            .prepare_quarantine(&artifact_key(1))
            .unwrap_err()
            .code,
        "ARTIFACT_READ_ONLY"
    );
    assert_eq!(reader.load_memory_snapshot().memory.used, 0);
}
