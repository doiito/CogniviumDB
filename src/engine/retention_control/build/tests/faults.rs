use super::*;
use cognivium_wal::{FaultAction, FaultPoint};
use std::panic::{AssertUnwindSafe, catch_unwind};

#[test]
fn actual_ready_wal_all_append_error_and_unwind_points_recover_same_key() {
    let _intensive_io =
        crate::engine::retention_control::tests::intensive_io_permit("build.actual_ready_wal");
    ready_wal_matrix(None);
}

#[test]
fn batched_ready_wal_all_append_error_and_unwind_points_recover_same_key() {
    let _intensive_io =
        crate::engine::retention_control::tests::intensive_io_permit("build.batched_ready_wal");
    ready_wal_matrix(Some(4));
}

fn ready_wal_matrix(participants: Option<usize>) {
    for point in FaultPoint::APPEND {
        for action in [FaultAction::Error, FaultAction::Panic] {
            let (root, db) = fixture_with_sync(true, participants);
            let controller = db.wal_faults().unwrap();
            controller.arm(point, 1, action).unwrap();
            let result = catch_unwind(AssertUnwindSafe(|| build(&db, "fault-ready")));
            match action {
                FaultAction::Error => assert!(result.unwrap().is_err(), "{point:?}"),
                FaultAction::Panic => assert!(result.is_err(), "{point:?}"),
                FaultAction::Exit => unreachable!(),
            }
            assert!(controller.was_triggered());
            drop(db);
            let db = Database::open(sync_config(root.path(), participants)).unwrap();
            let recovered_head = db.metrics().unwrap().commit_seq;
            assert!(
                [2, 3].contains(&recovered_head),
                "{point:?}: {recovered_head}"
            );
            let receipt = build(&db, "fault-ready").unwrap();
            assert_eq!(receipt.view().commit_seq, 3);
            assert_eq!(receipt.view().idempotent_replay, recovered_head == 3);
            assert_eq!(record(&db).state, RetentionLifecycleState::Ready);
            db.verify().unwrap();
            println!(
                "READY_WAL point={point:?} action={action:?} recovered_head={recovered_head} final_head=3"
            );
        }
    }
}
