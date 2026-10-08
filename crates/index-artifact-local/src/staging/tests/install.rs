use super::*;
use crate::ArtifactLoadMemory;
use cognivium_common::Deadline;
use cognivium_resource_governor::{DeviceIoGovernor, DeviceIoOperationLimits};

#[test]
fn successful_install_guard_does_not_reenter_cleanup_or_sync() {
    let root = persistent_root();
    let governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let parent = SharedMemoryBudget::new(1024 * 1024);
    let store = LocalArtifactStore::open_with_resources(
        root.path(),
        governor.clone(),
        ArtifactLoadMemory::new(parent.clone()),
    )
    .unwrap();
    let staging = OwnedStaging::create(&store, IoContext::maintenance()).unwrap();
    let old_path = staging.path.clone();
    let target = root
        .path()
        .join("generations")
        .join("installed-guard-fixture");
    let observation = governor
        .observe_scoped_operation(
            &parent,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 1,
                maximum_metadata_operations: 100,
            },
            Deadline::unbounded(),
        )
        .unwrap();
    // Install boundary fixture, not a forged public artifact or runtime.
    observation
        .run(|| {
            store.install_staging(&staging.path, &target, IoContext::maintenance())?;
            drop(staging);
            Ok::<(), cognivium_common::StableError>(())
        })
        .unwrap();
    let receipt = observation.seal().unwrap();
    // staging fsync + atomic rename + both parent fsyncs; no old-path cleanup.
    assert_eq!(receipt.metadata_operations, 4);
    assert!(!old_path.exists());
    assert!(target.is_dir());
    drop(observation);
    assert_eq!(parent.usage().used, 0);
}
