use super::*;
use std::panic::{AssertUnwindSafe, catch_unwind};

pub(super) fn fails(action: FaultAction, operation: impl FnOnce() -> cognivium_common::Result<()>) {
    let result = catch_unwind(AssertUnwindSafe(operation));
    match action {
        FaultAction::Error => {
            assert_eq!(result.unwrap().unwrap_err().code, "WAL_RECOVERY_REQUIRED")
        }
        FaultAction::Panic => assert!(result.is_err()),
        FaultAction::Exit => unreachable!("process test owns exit injection"),
    }
}

pub(super) fn fenced(wal: &mut SegmentedWal, directory: &Path) {
    assert_eq!(
        wal.device_io().snapshot().unwrap().capacity.reserved_bytes,
        0,
        "failed or unwound WAL operation must release device capacity"
    );
    assert!(!wal.health().is_healthy());
    let before = bytes(directory);
    let status = wal.health().status();
    assert_eq!(
        wal.append(wal.head() + 1, b"rejected").unwrap_err().code,
        "WAL_RECOVERY_REQUIRED"
    );
    assert_eq!(wal.sync().unwrap_err().code, "WAL_RECOVERY_REQUIRED");
    assert_eq!(wal.rotate().unwrap_err().code, "WAL_RECOVERY_REQUIRED");
    assert_eq!(
        wal.set_recovered_head(wal.head()).unwrap_err().code,
        "WAL_RECOVERY_REQUIRED"
    );
    assert_eq!(
        wal.health().status(),
        status,
        "first failure must stay sticky"
    );
    assert_eq!(
        bytes(directory),
        before,
        "fenced operations must not mutate files"
    );
}

#[test]
fn wal_append_errors_and_unwinds_preserve_prefix_and_latch_health() {
    for action in [FaultAction::Error, FaultAction::Panic] {
        for (index, point) in FaultPoint::APPEND.into_iter().enumerate() {
            let directory = tempfile::tempdir().unwrap();
            let (mut wal, _) = SegmentedWal::open(directory.path(), 1024).unwrap();
            wal.append(1, b"acknowledged").unwrap();
            let control = wal.fault_controller();
            let health = wal.health();
            control.arm(point, 1, action).unwrap();
            fails(action, || wal.append(2, b"uncertain candidate"));
            assert!(control.was_triggered(), "{point:?}");
            assert!(!health.is_healthy());
            assert_eq!(
                wal.head(),
                if point == FaultPoint::Installed { 2 } else { 1 }
            );
            fenced(&mut wal, directory.path());
            drop(wal);
            let before = bytes(directory.path());
            let inspection = inspect(directory.path(), &config()).unwrap();
            let expected_head = if index >= 5 { 2 } else { 1 };
            assert_eq!(inspection.recovered_head, expected_head, "{point:?}");
            assert_eq!(bytes(directory.path()), before);
            let (mut reopened, frames) = SegmentedWal::open(directory.path(), 1024).unwrap();
            assert_eq!(frames[0].payload, b"acknowledged");
            assert_eq!(reopened.head(), expected_head);
            assert!(reopened.health().is_healthy());
            assert!(!health.is_healthy(), "old instance can never be unfenced");
            reopened
                .append(expected_head + 1, b"after controlled reopen")
                .unwrap();
            assert_eq!(
                verify(directory.path()).unwrap().len() as u64,
                expected_head + 1
            );
        }
    }
}

#[test]
fn wal_rotation_errors_and_unwinds_never_revoke_previous_success() {
    for action in [FaultAction::Error, FaultAction::Panic] {
        for point in FaultPoint::ROTATION {
            let directory = tempfile::tempdir().unwrap();
            let (mut wal, _) = SegmentedWal::open(directory.path(), 1024).unwrap();
            wal.append(1, &[7; 1024]).unwrap();
            assert!(
                wal.manifest().sealed.is_empty(),
                "successful append must not rotate afterward"
            );
            let previous = wal.manifest().clone();
            let control = wal.fault_controller();
            control.arm(point, 1, action).unwrap();
            fails(action, || {
                wal.append(2, b"never written during failed maintenance")
            });
            assert!(control.was_triggered(), "{point:?}");
            assert_eq!(wal.head(), 1);
            if point != FaultPoint::RotationInstalled {
                assert_eq!(*wal.manifest(), previous);
            }
            fenced(&mut wal, directory.path());
            drop(wal);
            let after_failure = bytes(directory.path());
            assert_eq!(verify(directory.path()).unwrap().len(), 1, "{point:?}");
            assert_eq!(bytes(directory.path()), after_failure);
            let (mut reopened, frames) = SegmentedWal::open(directory.path(), 1024).unwrap();
            assert_eq!(frames[0].payload, vec![7; 1024]);
            let orphan = reopened.directory.join("WAL-000002.log");
            let skipped_orphan = reopened.manifest.current_segment_id == 1 && orphan.exists();
            reopened.append(2, b"retry after reopen").unwrap();
            if skipped_orphan {
                assert_eq!(reopened.manifest.current_segment_id, 3);
                assert!(fs::read(orphan).unwrap().is_empty());
            }
            assert_eq!(verify(directory.path()).unwrap().len(), 2);
        }
    }
}

#[test]
fn wal_initialization_faults_are_empty_and_resumable() {
    for action in [FaultAction::Error, FaultAction::Panic] {
        for point in FaultPoint::INITIALIZATION {
            let directory = tempfile::tempdir().unwrap();
            let control = FaultController::default();
            control.arm(point, 1, action).unwrap();
            fails(action, || {
                SegmentedWal::open_with_faults(
                    directory.path(),
                    config(),
                    OpenMode::InitializeEmpty,
                    control.clone(),
                )
                .map(|_| ())
            });
            assert!(control.was_triggered(), "{point:?}");
            let (mut reopened, frames) = SegmentedWal::open_with_config(
                directory.path(),
                config(),
                OpenMode::InitializeEmpty,
            )
            .unwrap();
            assert!(frames.is_empty());
            reopened.append(1, b"first business mutation").unwrap();
            assert_eq!(verify(directory.path()).unwrap().len(), 1);
        }
    }
}

#[test]
fn wal_recovery_sync_failures_precede_tail_truncation() {
    for action in [FaultAction::Error, FaultAction::Panic] {
        for point in FaultPoint::RECOVERY {
            let directory = tempfile::tempdir().unwrap();
            let (mut wal, _) = SegmentedWal::open(directory.path(), 1024).unwrap();
            wal.append(1, b"acknowledged prefix").unwrap();
            let current = wal.current_path();
            let valid = wal.valid_len();
            drop(wal);
            OpenOptions::new()
                .append(true)
                .open(&current)
                .unwrap()
                .write_all(b"partial")
                .unwrap();
            let before = bytes(directory.path());
            let control = FaultController::default();
            control.arm(point, 1, action).unwrap();
            fails(action, || {
                SegmentedWal::open_with_faults(
                    directory.path(),
                    config(),
                    OpenMode::Existing,
                    control.clone(),
                )
                .map(|_| ())
            });
            assert!(control.was_triggered(), "{point:?}");
            if matches!(point, FaultPoint::Truncated | FaultPoint::TruncateSynced) {
                assert_eq!(fs::metadata(&current).unwrap().len(), valid);
            } else {
                assert_eq!(bytes(directory.path()), before, "{point:?}");
            }
            let (mut reopened, frames) = SegmentedWal::open(directory.path(), 1024).unwrap();
            assert_eq!(frames.len(), 1);
            assert_eq!(reopened.valid_len(), valid);
            reopened.append(2, b"after recovery").unwrap();
        }
    }
}

#[test]
fn wal_sync_failure_alone_fences_the_live_writer() {
    let directory = tempfile::tempdir().unwrap();
    let (mut wal, _) = SegmentedWal::open(directory.path(), 1024).unwrap();
    wal.append(1, b"acknowledged").unwrap();
    wal.fault_controller()
        .arm(FaultPoint::BeforeDataSync, 1, FaultAction::Error)
        .unwrap();
    fails(FaultAction::Error, || wal.sync());
    fenced(&mut wal, directory.path());
    assert_eq!(verify(directory.path()).unwrap().len(), 1);
}
