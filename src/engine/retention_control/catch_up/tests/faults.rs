use super::*;
use cognivium_wal::{FaultAction, FaultPoint};

#[test]
fn warm_activation_and_rollback_all_wal_error_unwind_boundaries_recover_original_key() {
    let _intensive_io =
        crate::engine::retention_control::tests::intensive_io_permit("catch_up.warm_wal");
    for rollback in [false, true] {
        for point in FaultPoint::APPEND {
            for action in [FaultAction::Error, FaultAction::Panic] {
                let (root, db) = ready(if rollback { 2 } else { 1 }, true);
                let scope = manage();
                if rollback {
                    activate(&db, 1, None);
                    activate(&db, 2, Some(1));
                }
                let head = db.metrics().unwrap().commit_seq;
                let caught = prepare(&db, 1);
                let faults = db.wal_faults().unwrap();
                faults.arm(point, 1, action).unwrap();
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    if rollback {
                        caught.rollback("warm-wal", 2, &scope)
                    } else {
                        caught.activate("warm-wal", None, &scope)
                    }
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
                    crate::RetentionRuntimePhase::Fenced
                );
                assert_eq!(db.retention_read_memory.usage().used, 0);
                drop(db);
                let db = reopen(root.path());
                let recovered = db.metrics().unwrap().commit_seq;
                assert!([head, head + 1].contains(&recovered));
                let request = RetentionSwitchRequest {
                    generation: 1,
                    expected_active: rollback.then_some(2),
                    limits: Default::default(),
                };
                let receipt = if rollback {
                    db.rollback_retention_generation(
                        "system",
                        "warm-wal",
                        &request,
                        &scope,
                        Deadline::unbounded(),
                    )
                } else {
                    db.activate_retention_generation(
                        "system",
                        "warm-wal",
                        &request,
                        &scope,
                        Deadline::unbounded(),
                    )
                }
                .unwrap();
                assert_eq!(receipt.view().commit_seq, head + 1);
                assert_eq!(receipt.view().idempotent_replay, recovered == head + 1);
                db.verify().unwrap();
                println!(
                    "WARM_WAL rollback={rollback} point={point:?} action={action:?} recovered_head={recovered}"
                );
            }
        }
    }
}
