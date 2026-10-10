use super::*;
use cognivium_wal::{FaultAction, FaultPoint};
use std::panic::{AssertUnwindSafe, catch_unwind};

#[test]
fn native_activation_wal_error_and_unwind_matrix_fences_and_recovers_original_key() {
    for point in FaultPoint::APPEND {
        for action in [FaultAction::Error, FaultAction::Panic] {
            let (root, db) = fixture();
            let faults = db.wal_faults().unwrap();
            faults.arm(point, 1, action).unwrap();
            let result = catch_unwind(AssertUnwindSafe(|| {
                db.activate_retention_generation(
                    "system",
                    "fault-switch",
                    &request(1, None),
                    &scope(),
                    Deadline::unbounded(),
                )
            }));
            match action {
                FaultAction::Error => assert!(result.unwrap().is_err(), "{point:?}"),
                FaultAction::Panic => assert!(result.is_err(), "{point:?}"),
                FaultAction::Exit => unreachable!(),
            }
            assert!(faults.was_triggered());
            assert!(!db.is_ready());
            assert_eq!(
                db.retention_runtime.snapshot().unwrap().phase,
                RetentionRuntimePhase::Fenced
            );
            assert_eq!(db.retention_read_memory.usage().used, 0);
            drop(db);
            let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
            let recovered_head = db.metrics().unwrap().commit_seq;
            assert!([3, 4].contains(&recovered_head));
            let receipt = activate(&db, "fault-switch", 1, None);
            assert_eq!(receipt.view().commit_seq, 4);
            assert_eq!(receipt.view().idempotent_replay, recovered_head == 4);
            assert!(db.is_ready());
            assert_eq!(due(&db), ["original"]);
            db.verify().unwrap();
            println!(
                "SWITCH_WAL point={point:?} action={action:?} recovered_head={recovered_head} final_head=4"
            );
        }
    }
}
