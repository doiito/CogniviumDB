use super::*;
use cognivium_recovery_pack_local::{
    FaultAction as PackFaultAction, FaultController as PackFaultController,
    FaultPoint as PackFaultPoint,
};
use cognivium_wal::{
    FaultAction as WalFaultAction, FaultController as WalFaultController,
    FaultPoint as WalFaultPoint,
};

fn request() -> ResourceWriteRequest {
    serde_json::from_value(serde_json::json!({
        "id":"checkpoint-fault-resource",
        "payload":{"kind":"resource","iri":"urn:checkpoint-fault","scope":"test"}
    }))
    .unwrap()
}

#[test]
fn every_pack_publication_error_or_unwind_keeps_complete_old_recovery_root() {
    for action in [PackFaultAction::Error, PackFaultAction::Panic] {
        for point in PackFaultPoint::ALL {
            let directory = tempfile::tempdir().unwrap();
            let controller = PackFaultController::default();
            let mut config = DatabaseConfig::new(directory.path());
            config.recovery_pack_faults = Some(controller.clone());
            let db = Database::open(config.clone()).unwrap();
            db.upsert_resource("tenant", "key", &request()).unwrap();
            controller.arm(point, 1, action).unwrap();
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| db.checkpoint()));
            match action {
                PackFaultAction::Error => assert!(result.unwrap().is_err(), "{point:?}"),
                PackFaultAction::Panic => assert!(result.is_err(), "{point:?}"),
                PackFaultAction::Exit => unreachable!(),
            }
            assert!(controller.was_triggered(), "{point:?}");
            drop(db);
            config.recovery_pack_faults = None;
            let reopened = Database::open(config).unwrap();
            assert_eq!(reopened.verify().unwrap().commit_seq, 1, "{point:?}");
            assert_eq!(reopened.recovery_stats.recovery_pack_records, 0);
            assert_eq!(reopened.recovery_stats.retained_wal_records, 1);
        }
    }
}

#[test]
fn every_wal_anchor_error_or_unwind_recovers_exactly_old_or_new_root() {
    for action in [WalFaultAction::Error, WalFaultAction::Panic] {
        for point in WalFaultPoint::RETENTION {
            let directory = tempfile::tempdir().unwrap();
            let controller = WalFaultController::default();
            let mut config = DatabaseConfig::new(directory.path());
            config.wal_faults = Some(controller.clone());
            let db = Database::open(config.clone()).unwrap();
            db.upsert_resource("tenant", "key", &request()).unwrap();
            controller.arm(point, 1, action).unwrap();
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| db.checkpoint()));
            match action {
                WalFaultAction::Error => assert!(result.unwrap().is_err(), "{point:?}"),
                WalFaultAction::Panic => assert!(result.is_err(), "{point:?}"),
                WalFaultAction::Exit => unreachable!(),
            }
            assert!(controller.was_triggered(), "{point:?}");
            drop(db);
            config.wal_faults = None;
            let reopened = Database::open(config).unwrap();
            assert_eq!(reopened.verify().unwrap().commit_seq, 1, "{point:?}");
            assert!(matches!(
                (
                    reopened.recovery_stats.recovery_pack_records,
                    reopened.recovery_stats.retained_wal_records
                ),
                (0, 1) | (1, 0)
            ));
        }
    }
}
