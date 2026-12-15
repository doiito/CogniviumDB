//! Actual encrypted writer points; ordinary APPEND points cannot stand in.
use super::*;
use cognivium_wal::FaultPoint;

pub(super) fn arm(db: &EncryptedDatabase, point: usize, evidence: &Path, mode: &str) {
    let actual = match point {
        3 => FaultPoint::V4RecordWritten,
        4 => FaultPoint::V4RecordFileSynced,
        5 => FaultPoint::V4WitnessFrameWritten,
        6 => FaultPoint::V4WitnessFrameSynced,
        7 => FaultPoint::V4RecordBeforeInstall,
        _ => panic!("unknown V4 record point"),
    };
    let controller = db.runtime.test_retention_wal_faults().unwrap();
    if mode == "exit" {
        // Exit86 can only come from this selected physical hook; an
        // untriggered build instead reaches the child's explicit panic.
        controller.arm(actual, 1, FaultAction::Exit).unwrap();
    } else {
        controller
            .arm_pause(
                actual,
                1,
                evidence.join("paused"),
                POINTS[point].as_bytes().to_vec(),
            )
            .unwrap();
    }
}
