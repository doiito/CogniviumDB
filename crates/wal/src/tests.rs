use super::*;
use std::{
    collections::BTreeMap,
    fs::{self, OpenOptions},
    io::Write,
    path::Path,
};

mod fault_matrix;
mod frame_oracle;
mod frame_performance;
mod legacy;
mod range_visit;
mod retention;
mod streaming;
mod validation;

fn config() -> WalConfig {
    WalConfig {
        segment_bytes: 1024,
        ..Default::default()
    }
}

fn bytes(directory: &Path) -> BTreeMap<String, Vec<u8>> {
    fs::read_dir(directory.join("wal"))
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            (
                entry.file_name().into_string().unwrap(),
                fs::read(entry.path()).unwrap(),
            )
        })
        .collect()
}

#[test]
fn rotates_recovers_and_verifies_hash_chain() {
    let directory = tempfile::tempdir().unwrap();
    let (mut wal, frames) = SegmentedWal::open(directory.path(), 1024).unwrap();
    assert!(frames.is_empty());
    for seq in 1..=20 {
        wal.append(seq, &[seq as u8; 100]).unwrap();
    }
    assert!(!wal.manifest().sealed.is_empty());
    drop(wal);
    let frames = verify(directory.path()).unwrap();
    assert_eq!(frames.len(), 20);
    let (mut wal, _) = SegmentedWal::open(directory.path(), 1024).unwrap();
    wal.append(21, b"direct reopen requires no manual head override")
        .unwrap();
    assert_eq!(wal.head(), 21);
}

#[test]
fn truncates_only_current_tail_and_rejects_sealed_corruption() {
    let directory = tempfile::tempdir().unwrap();
    let (mut wal, _) = SegmentedWal::open(directory.path(), 1024).unwrap();
    for seq in 1..=20 {
        wal.append(seq, &[1; 100]).unwrap();
    }
    let current = wal.current_path();
    let sealed = files::segment_path(&directory.path().join("wal"), 1);
    drop(wal);
    let mut file = OpenOptions::new().append(true).open(&current).unwrap();
    file.write_all(b"incomplete").unwrap();
    file.sync_all().unwrap();
    let before = fs::read(&current).unwrap();
    assert_eq!(verify(directory.path()).unwrap().len(), 20);
    assert_eq!(
        fs::read(&current).unwrap(),
        before,
        "verify must not repair"
    );
    drop(SegmentedWal::open(directory.path(), 1024).unwrap());
    assert_eq!(
        fs::metadata(&current).unwrap().len() + 10,
        before.len() as u64
    );
    let mut file = OpenOptions::new().append(true).open(&sealed).unwrap();
    file.write_all(b"x").unwrap();
    file.sync_all().unwrap();
    assert!(verify(directory.path()).is_err());
}

#[test]
fn wal_streams_and_durability_barriers_share_bounded_device_admission() {
    use cognivium_resource_governor::{IoClass, IoGovernorConfig};

    let directory = tempfile::tempdir().unwrap();
    let governor = DeviceIoGovernor::new(IoGovernorConfig {
        max_inflight_operations: 1,
        max_inflight_bytes: 16,
        max_request_bytes: 16,
        ..Default::default()
    })
    .unwrap();
    let (mut wal, frames) = SegmentedWal::open_with_governor(
        directory.path(),
        WalConfig {
            segment_bytes: 4096,
            ..Default::default()
        },
        OpenMode::InitializeEmpty,
        governor.clone(),
    )
    .unwrap();
    assert!(frames.is_empty());
    let before = governor.snapshot().unwrap();
    wal.append(1, &[0x5a; 100]).unwrap();
    let appended = governor.snapshot().unwrap();
    let before_commit = &before.classes[&IoClass::CommitRecovery];
    let after_commit = &appended.classes[&IoClass::CommitRecovery];
    assert_eq!(
        after_commit.completed_bytes_total - before_commit.completed_bytes_total,
        32 + 100 + frame::MARKER.len() as u64
    );
    assert!(after_commit.data_admitted_total > before_commit.data_admitted_total);
    assert!(after_commit.metadata_admitted_total > before_commit.metadata_admitted_total);
    assert_eq!(appended.inflight_operations, 0);
    assert_eq!(appended.inflight_bytes, 0);
    drop(wal);

    let inspection = inspect_with_governor(
        directory.path(),
        &WalConfig {
            segment_bytes: 4096,
            ..Default::default()
        },
        &governor,
    )
    .unwrap();
    assert_eq!(inspection.recovered_head, 1);
    assert_eq!(inspection.frames[0].payload, vec![0x5a; 100]);
    let inspected = governor.snapshot().unwrap();
    assert!(
        inspected.classes[&IoClass::Maintenance].completed_bytes_total
            > appended.classes[&IoClass::Maintenance].completed_bytes_total
    );
    assert_eq!(
        inspected.classes[&IoClass::CommitRecovery].completed_bytes_total,
        after_commit.completed_bytes_total
    );
    assert_eq!(inspected.inflight_operations, 0);
    assert_eq!(inspected.inflight_bytes, 0);
}

#[test]
fn wal_capacity_competes_with_shared_device_owner_and_retry_releases_exactly() {
    let directory = tempfile::tempdir().unwrap();
    let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
    let config = WalConfig {
        segment_bytes: 4096,
        capacity_emergency_reserve_bytes: 1,
        ..Default::default()
    };
    let emergency_reserve_bytes = config.capacity_emergency_reserve_bytes;
    let (mut wal, _) = SegmentedWal::open_with_governor(
        directory.path(),
        config,
        OpenMode::InitializeEmpty,
        governor.clone(),
    )
    .unwrap();
    let payload = b"candidate";
    let frame_bytes = frame::HEADER_LEN as u64 + payload.len() as u64 + frame::MARKER.len() as u64;
    // Keep the shared-owner boundary independent of concurrent activity on
    // the process-wide temporary filesystem. WAL still performs its real
    // filesystem observation; this synthetic owner makes every such result
    // insufficient without assuming that free space remains unchanged.
    let available = u64::MAX;
    let external_bytes = available.checked_sub(emergency_reserve_bytes).unwrap();
    let external = governor
        .reserve_capacity(available, external_bytes, 0)
        .unwrap();
    let before = bytes(directory.path());
    let error = wal.append(1, payload).unwrap_err();
    assert_eq!(error.code, "DEVICE_CAPACITY");
    assert!(error.retryable);
    assert!(wal.health().is_healthy());
    assert_eq!(wal.head(), 0);
    assert_eq!(bytes(directory.path()), before);
    assert_eq!(wal.capacity_snapshot().rejections_total, 1);
    assert_eq!(
        governor.snapshot().unwrap().capacity.reserved_bytes,
        external_bytes
    );

    drop(external);
    wal.append(1, payload).unwrap();
    let wal_capacity = wal.capacity_snapshot();
    assert_eq!(wal_capacity.admissions_total, 1);
    assert_eq!(wal_capacity.rejections_total, 1);
    assert_eq!(wal_capacity.rotation_admissions_total, 0);
    assert_eq!(wal_capacity.last_requested_bytes, frame_bytes);
    let shared = governor.snapshot().unwrap().capacity;
    assert_eq!(shared.reserved_bytes, 0);
    assert_eq!(shared.rejections, 1);
}

#[test]
fn offline_deferred_append_recovers_across_rotation_after_final_sync() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let config = WalConfig {
        segment_bytes: 1024,
        capacity_emergency_reserve_bytes: 1,
        ..Default::default()
    };
    let (mut wal, recovered) =
        SegmentedWal::open_with_config(directory.path(), config.clone(), OpenMode::InitializeEmpty)
            .unwrap();
    assert!(recovered.is_empty());
    for sequence in 1..=5 {
        wal.append_offline_deferred(sequence, &vec![u8::try_from(sequence).unwrap(); 600])
            .unwrap();
    }
    assert_eq!(wal.head(), 5);
    wal.sync().unwrap();
    drop(wal);

    let inspection = inspect(directory.path(), &config).unwrap();
    assert_eq!(inspection.recovered_head, 5);
    assert_eq!(inspection.frames.len(), 5);
    assert!(inspection.manifest.sealed.len() >= 2);
}

#[test]
fn wal_rotation_capacity_includes_manifest_and_metadata_envelope() {
    let directory = tempfile::tempdir().unwrap();
    let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
    let config = WalConfig {
        segment_bytes: 1024,
        max_manifest_bytes: 2048,
        capacity_emergency_reserve_bytes: 1,
        ..Default::default()
    };
    let (mut wal, _) = SegmentedWal::open_with_governor(
        directory.path(),
        config.clone(),
        OpenMode::InitializeEmpty,
        governor.clone(),
    )
    .unwrap();
    wal.append(1, &[7; 1024]).unwrap();
    let tail = b"tail";
    let frame_bytes = frame::HEADER_LEN as u64 + tail.len() as u64 + frame::MARKER.len() as u64;
    wal.append(2, tail).unwrap();
    let capacity = wal.capacity_snapshot();
    assert_eq!(capacity.admissions_total, 2);
    assert_eq!(capacity.rotation_admissions_total, 1);
    assert_eq!(
        capacity.last_requested_bytes,
        frame_bytes + config.max_manifest_bytes as u64 + capacity::ROTATION_METADATA_ENVELOPE_BYTES
    );
    assert_eq!(capacity.max_requested_bytes, capacity.last_requested_bytes);
    let shared = governor.snapshot().unwrap().capacity;
    assert_eq!(shared.reserved_bytes, 0);
    assert_eq!(shared.last_required_bytes, capacity.last_requested_bytes);
    assert_eq!(shared.last_emergency_reserve_bytes, 1);
}
