use std::fs;
use std::sync::Arc;

use cognivium_common::SharedMemoryBudget;
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};

use super::*;

struct Fixture {
    directory: tempfile::TempDir,
    config: LocalStorageConfig,
    governor: DeviceIoGovernor,
    memory: metadata_io::MetadataMemoryPool,
    counters: Arc<OutputInventoryCounters>,
    capacity_counters: Arc<crate::output_capacity::OutputCapacityCounters>,
}

impl Fixture {
    fn new() -> Self {
        let config = LocalStorageConfig {
            storage_capacity_emergency_reserve_bytes: 1,
            ..LocalStorageConfig::default()
        };
        Self {
            directory: tempfile::tempdir().unwrap(),
            governor: DeviceIoGovernor::new(Default::default()).unwrap(),
            memory: metadata_io::MetadataMemoryPool::new(SharedMemoryBudget::new(
                config.metadata_scan_memory_hard_bytes,
            )),
            counters: Arc::new(OutputInventoryCounters::default()),
            capacity_counters: Arc::new(crate::output_capacity::OutputCapacityCounters::default()),
            config,
        }
    }

    fn open(&self, start_generation: u64) -> Result<OutputInventory> {
        let _context = IoContext::maintenance().enter()?;
        OutputInventory::open(
            self.directory.path(),
            start_generation,
            &self.config,
            &self.governor,
            &self.memory,
            self.counters.clone(),
            self.capacity_counters.clone(),
        )
    }
}

#[test]
fn manifest_guard_and_file_capacity_share_one_ledger_and_release_for_retry() {
    let fixture = Fixture::new();
    let mut inventory = fixture.open(0).unwrap();
    let manifest_reserved = fixture.governor.snapshot().unwrap().capacity.reserved_bytes;
    assert!(manifest_reserved > 0);
    let held_bytes = u64::MAX - manifest_reserved - 1;
    let held = fixture
        .governor
        .reserve_capacity(u64::MAX, held_bytes, 0)
        .unwrap();

    let error = inventory.admit_file(1, &fixture.config).unwrap_err();
    assert_eq!(error.code, "DEVICE_CAPACITY");
    assert!(error.retryable);
    assert_eq!(
        fixture.capacity_counters.snapshot().rejections,
        1,
        "the storage-specific attribution must observe the shared rejection"
    );

    drop(held);
    let file = inventory.admit_file(1, &fixture.config).unwrap();
    assert!(file.maximum_bytes() >= 1);
    drop(file);
    drop(inventory);
    let capacity = fixture.governor.snapshot().unwrap().capacity;
    assert_eq!(capacity.reserved_bytes, 0);
    assert_eq!(capacity.rejections, 1);
}

#[test]
fn base_output_capacity_uses_the_base_role_limit() {
    let config = LocalStorageConfig::default();
    assert!(config.columnar.max_segment_bytes > config.max_base_segment_bytes);
    assert_eq!(
        maximum_output_bytes(1, &config).unwrap(),
        u64::try_from(config.columnar.max_segment_bytes).unwrap() + 1_024
    );
    assert_eq!(
        maximum_base_output_bytes(1, &config).unwrap(),
        u64::try_from(config.max_base_segment_bytes).unwrap() + 1_024
    );
    assert_eq!(
        maximum_base_output_bytes(2, &config).unwrap(),
        2 * (u64::try_from(config.max_base_segment_bytes).unwrap() + 1_024)
    );
}

#[test]
fn inventory_folds_root_quarantine_and_staged_generation_once() {
    let fixture = Fixture::new();
    fs::create_dir(fixture.directory.path().join(QUARANTINE_NAME)).unwrap();
    fs::write(fixture.directory.path().join(MANIFEST_NAME), b"one").unwrap();
    fs::write(
        fixture
            .directory
            .path()
            .join("BASE-00000000000000000008-0000.cvseg"),
        b"12345",
    )
    .unwrap();
    fs::write(
        fixture
            .directory
            .path()
            .join(".RUN-00000000000000000012-0000.cvdelta.tmp-1-2"),
        b"1234567",
    )
    .unwrap();
    fs::write(
        fixture
            .directory
            .path()
            .join(QUARANTINE_NAME)
            .join("retired"),
        b"12345678901",
    )
    .unwrap();

    let inventory = fixture.open(3).unwrap();
    assert_eq!(inventory.managed_bytes, 26);
    assert_eq!(inventory.managed_entries, 5);
    assert_eq!(inventory.next_generation(), 13);
    assert_eq!(fixture.counters.snapshot().scans, 1);
    assert_eq!(fixture.memory.usage().used, 0);
}

#[test]
fn inventory_jumps_over_large_orphan_set_without_a_second_scan() {
    let fixture = Fixture::new();
    let start = 7u64;
    for offset in 1..=130u64 {
        fs::write(
            fixture
                .directory
                .path()
                .join(format!("BASE-{:020}-0000.cvseg", start + offset)),
            b"orphan",
        )
        .unwrap();
    }
    let inventory = fixture.open(start).unwrap();
    assert_eq!(inventory.next_generation(), 138);
    assert_eq!(fixture.counters.snapshot().scans, 1);
}

#[test]
fn file_and_manifest_admission_accept_exact_byte_and_entry_boundaries() {
    let mut fixture = Fixture::new();
    fixture.config.max_manifest_bytes = 10;
    fixture.config.max_storage_directory_bytes = 110;
    fixture.config.max_directory_entries = 4;
    let mut inventory = fixture.open(0).unwrap();
    let mut admission = inventory.admit_file(100, &fixture.config).unwrap();
    inventory
        .record_staged_file(&mut admission, 100, &fixture.config)
        .unwrap();
    inventory.admit_manifest(10, &fixture.config).unwrap();
    assert_eq!(inventory.managed_bytes, 100);
    assert_eq!(inventory.managed_entries, 1);
    assert_eq!(fixture.counters.snapshot().admissions, 2);
    assert_eq!(fixture.counters.snapshot().reused_admissions, 1);
}

#[test]
fn admission_rejects_one_byte_or_entry_past_the_boundary_without_mutation() {
    let mut bytes_fixture = Fixture::new();
    bytes_fixture.config.max_manifest_bytes = 10;
    bytes_fixture.config.max_storage_directory_bytes = 109;
    let mut bytes = bytes_fixture.open(0).unwrap();
    let error = bytes.admit_file(100, &bytes_fixture.config).unwrap_err();
    assert_eq!(error.code, "STORAGE_BACKPRESSURE");
    assert!(error.retryable);
    assert_eq!((bytes.managed_bytes, bytes.managed_entries), (0, 0));

    let mut entries_fixture = Fixture::new();
    entries_fixture.config.max_directory_entries = 2;
    let mut entries = entries_fixture.open(0).unwrap();
    let error = entries.admit_file(0, &entries_fixture.config).unwrap_err();
    assert_eq!(error.code, "STORAGE_BACKPRESSURE");
    assert_eq!((entries.managed_bytes, entries.managed_entries), (0, 0));
}

#[test]
fn multiple_outputs_advance_by_actual_bytes_instead_of_maximums() {
    let mut fixture = Fixture::new();
    fixture.config.max_manifest_bytes = 10;
    fixture.config.max_storage_directory_bytes = 32;
    let mut inventory = fixture.open(0).unwrap();
    for _ in 0..2 {
        let mut admission = inventory.admit_file(20, &fixture.config).unwrap();
        inventory
            .record_staged_file(&mut admission, 1, &fixture.config)
            .unwrap();
    }
    inventory.admit_manifest(10, &fixture.config).unwrap();
    assert_eq!((inventory.managed_bytes, inventory.managed_entries), (2, 2));
    let metrics = fixture.counters.snapshot();
    assert_eq!(metrics.scans, 1);
    assert_eq!(metrics.admissions, 3);
    assert_eq!(metrics.reused_admissions, 2);
}

#[test]
fn encoded_output_over_admission_does_not_advance_inventory() {
    let fixture = Fixture::new();
    let mut inventory = fixture.open(0).unwrap();
    let mut admission = inventory.admit_file(5, &fixture.config).unwrap();
    let error = inventory
        .record_staged_file(&mut admission, 6, &fixture.config)
        .unwrap_err();
    assert_eq!(error.code, "STORAGE_LIMIT");
    assert!(!error.retryable);
    assert_eq!((inventory.managed_bytes, inventory.managed_entries), (0, 0));
}

#[test]
fn one_capacity_admission_cannot_advance_inventory_twice() {
    let fixture = Fixture::new();
    let mut inventory = fixture.open(0).unwrap();
    let mut admission = inventory.admit_file(5, &fixture.config).unwrap();
    inventory
        .record_staged_file(&mut admission, 4, &fixture.config)
        .unwrap();
    let error = inventory
        .record_staged_file(&mut admission, 1, &fixture.config)
        .unwrap_err();
    assert_eq!(error.code, "STORAGE_LIMIT");
    assert_eq!((inventory.managed_bytes, inventory.managed_entries), (4, 1));
}

#[test]
fn inventory_fails_closed_for_unknown_root_file_and_generation_overflow() {
    let fixture = Fixture::new();
    fs::write(fixture.directory.path().join("unknown"), b"x").unwrap();
    assert_eq!(fixture.open(0).unwrap_err().code, "STORAGE_CORRUPT");
    fs::remove_file(fixture.directory.path().join("unknown")).unwrap();
    assert_eq!(fixture.open(u64::MAX).unwrap_err().code, "STORAGE_LIMIT");
    assert_eq!(fixture.memory.usage().used, 0);
}

#[cfg(unix)]
#[test]
fn inventory_rejects_symlinks_without_following_them() {
    use std::os::unix::fs::symlink;

    let fixture = Fixture::new();
    let outside = fixture.directory.path().join("outside");
    fs::write(&outside, b"authority").unwrap();
    symlink(
        &outside,
        fixture
            .directory
            .path()
            .join("BASE-00000000000000000001-0000.cvseg"),
    )
    .unwrap();
    assert_eq!(fixture.open(0).unwrap_err().code, "STORAGE_CORRUPT");
    assert_eq!(fs::read(outside).unwrap(), b"authority");
}
