use std::{fs, path::PathBuf, time::Duration};

use cognivium_common::{Deadline, SharedMemoryBudget};
use cognivium_index_api::ArtifactStore;
use cognivium_resource_governor::{
    DeviceIoOperationLimits, IoContext, OPERATION_OBSERVER_MEMORY_BYTES,
};

use crate::{
    LocalArtifactStore,
    tests::{artifact_key, files, seed},
};

struct Fixture {
    root: tempfile::TempDir,
    store: LocalArtifactStore,
}

impl Fixture {
    fn new() -> Self {
        // The runner supplies a persistent TMPDIR; never certify this as HDD performance.
        let root = tempfile::tempdir().unwrap();
        let store = LocalArtifactStore::open(root.path()).unwrap();
        store.publish(seed(1), files()).unwrap();
        Self { root, store }
    }

    fn source(&self) -> PathBuf {
        self.store.generation_path(&artifact_key(1)).unwrap()
    }

    fn flat_bytes(&self) -> u64 {
        fs::read_dir(self.source())
            .unwrap()
            .map(|entry| fs::symlink_metadata(entry.unwrap().path()).unwrap().len())
            .sum()
    }

    fn quiet(&self) {
        assert_eq!(self.store.load_memory_snapshot().memory.used, 0);
        let snapshot = self.store.device_io.snapshot().unwrap();
        assert_eq!(snapshot.inflight_operations, 0);
        assert_eq!(snapshot.inflight_bytes, 0);
        assert!(snapshot.classes.values().all(|class| class.queued == 0));
    }
}

#[test]
fn ordinary_quarantine_certifies_flat_bytes_and_charges_each_inventory_quantum() {
    for extra in [0_u64, 64] {
        let fixture = Fixture::new();
        for index in 0..extra {
            fs::write(fixture.source().join(format!("extra-{index:03}")), b"extra").unwrap();
        }
        let expected = fixture.flat_bytes();
        let memory = SharedMemoryBudget::new(OPERATION_OBSERVER_MEMORY_BYTES);
        let scope = fixture
            .store
            .device_io
            .observe_scoped_operation(
                &memory,
                DeviceIoOperationLimits {
                    maximum_admitted_data_bytes: 1,
                    maximum_metadata_operations: 100,
                },
                Deadline::after(Duration::from_secs(10)),
            )
            .unwrap();
        let receipt = scope
            .run(|| fixture.store.quarantine(&artifact_key(1), "inventory"))
            .unwrap();
        assert_eq!(receipt.moved_bytes, expected);
        assert!(!fixture.source().exists());
        let observed = scope.seal().unwrap();
        // Ordinary source/claim/namespace/rename/barriers: 24. Inventory open
        // plus a paid 64-entry quantum including its first EOF: 2 or 3 more.
        assert_eq!(observed.metadata_operations, 26 + extra / 64);
        assert_eq!(observed.admitted_data_bytes, 0);
        drop(scope);
        assert_eq!(memory.usage().used, 0);
        fixture.quiet();
    }
}

#[test]
fn inventory_cap_failure_is_before_rename_and_preserves_all_original_content() {
    let fixture = Fixture::new();
    let before = fixture.flat_bytes();
    let memory = SharedMemoryBudget::new(OPERATION_OBSERVER_MEMORY_BYTES);
    let scope = fixture
        .store
        .device_io
        .observe_scoped_operation(
            &memory,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 1,
                // Source/claim=6, namespace admission=7, source and parent
                // identities=4, inventory open=1. Refuse its first quantum,
                // not a later post-rename parent barrier.
                maximum_metadata_operations: 18,
            },
            Deadline::after(Duration::from_secs(10)),
        )
        .unwrap();
    let error = scope
        .run(|| fixture.store.quarantine(&artifact_key(1), "inventory-cap"))
        .unwrap_err();
    assert_eq!(error.code, "IO_OPERATION_LIMIT");
    assert!(
        fixture.source().is_dir(),
        "inventory refusal must precede namespace mutation"
    );
    assert_eq!(fixture.flat_bytes(), before);
    assert_eq!(
        fs::read_dir(fixture.root.path().join("quarantine"))
            .unwrap()
            .count(),
        0
    );
    let observed = scope.seal().unwrap();
    assert_eq!(observed.metadata_operations, 18);
    assert_eq!(observed.admitted_data_bytes, 0);
    drop(scope);
    assert_eq!(memory.usage().used, 0);
    fixture.quiet();
}

#[cfg(unix)]
#[test]
fn corrupt_nested_or_linked_members_are_not_traversed_or_certified_empty() {
    for linked in [false, true] {
        let fixture = Fixture::new();
        let outside = fixture.root.path().join("outside");
        fs::write(&outside, b"preserved outside").unwrap();
        if linked {
            std::os::unix::fs::symlink(&outside, fixture.source().join("foreign")).unwrap();
        } else {
            fs::create_dir(fixture.source().join("foreign")).unwrap();
            fs::write(fixture.source().join("foreign/data"), b"preserved nested").unwrap();
        }
        let receipt = fixture
            .store
            .quarantine(&artifact_key(1), "corrupt-inventory")
            .unwrap();
        assert_eq!(
            receipt.moved_bytes, 0,
            "zero is an uncertified receipt, not a byte count"
        );
        assert!(!fixture.source().exists());
        let moved = fs::read_dir(fixture.root.path().join("quarantine"))
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        if linked {
            assert!(
                fs::symlink_metadata(moved.join("foreign"))
                    .unwrap()
                    .file_type()
                    .is_symlink()
            );
        } else {
            assert_eq!(
                fs::read(moved.join("foreign/data")).unwrap(),
                b"preserved nested"
            );
        }
        assert_eq!(fs::read(outside).unwrap(), b"preserved outside");
        fixture.quiet();
    }
}

#[test]
fn explicit_expired_inventory_deadline_admits_no_filesystem_operation() {
    let fixture = Fixture::new();
    let before = fixture.store.device_io.snapshot().unwrap();
    let error = super::bytes(
        &fixture.store.device_io,
        &fixture.source(),
        IoContext::maintenance(),
        Some(Deadline::after(Duration::ZERO)),
    )
    .unwrap_err();
    assert_eq!(error.code, "IO_ADMISSION_TIMEOUT");
    let after = fixture.store.device_io.snapshot().unwrap();
    let admissions = |snapshot: &cognivium_resource_governor::DeviceIoSnapshot| {
        snapshot
            .classes
            .values()
            .map(|class| class.metadata_admitted_total)
            .sum::<u64>()
    };
    assert_eq!(admissions(&after), admissions(&before));
    assert!(fixture.source().is_dir());
    fixture.quiet();
}

#[test]
fn optional_deadline_does_not_escape_a_sealed_original_account() {
    let fixture = Fixture::new();
    let memory = SharedMemoryBudget::new(OPERATION_OBSERVER_MEMORY_BYTES);
    let scope = fixture
        .store
        .device_io
        .observe_scoped_operation(
            &memory,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 1,
                maximum_metadata_operations: 1,
            },
            Deadline::after(Duration::from_secs(10)),
        )
        .unwrap();
    let captured = scope
        .run(|| fixture.store.device_io.capture_write_operation())
        .unwrap();
    let observed = scope.seal().unwrap();
    assert_eq!(observed.metadata_operations, 0);
    assert_eq!(observed.admitted_data_bytes, 0);
    let error =
        super::bytes(&captured, &fixture.source(), IoContext::maintenance(), None).unwrap_err();
    assert_eq!(error.code, "IO_OPERATION_SEALED");
    assert!(fixture.source().is_dir());
    drop(captured);
    drop(scope);
    assert_eq!(memory.usage().used, 0);
    fixture.quiet();
}
