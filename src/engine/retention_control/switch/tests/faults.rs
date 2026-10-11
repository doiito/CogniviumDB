use super::*;
use crate::engine::integration_participant::IntegrationCommitParticipant;
use crate::model::{DurableRecord, IntegrationOperation};
use cognivium_retention_catalog::RetentionActivation;
use cognivium_types::Generation;
use cognivium_wal::{FaultAction, FaultPoint};
use std::panic::{AssertUnwindSafe, catch_unwind};

#[test]
fn native_activation_wal_error_and_unwind_matrix_fences_and_recovers_original_key() {
    let _intensive_io = crate::engine::retention_control::tests::intensive_io_permit(
        "switch.native_activation_wal",
    );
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

#[test]
fn native_rollback_wal_error_and_unwind_matrix_preserves_durable_truth_and_replays() {
    let _intensive_io =
        crate::engine::retention_control::tests::intensive_io_permit("switch.native_rollback_wal");
    for point in FaultPoint::APPEND {
        for action in [FaultAction::Error, FaultAction::Panic] {
            let (root, db) = fixture();
            activate(&db, "first", 1, None);
            ready(&db, 2);
            activate(&db, "second", 2, Some(1));
            let faults = db.wal_faults().unwrap();
            faults.arm(point, 1, action).unwrap();
            let result = catch_unwind(AssertUnwindSafe(|| {
                db.rollback_retention_generation(
                    "system",
                    "fault-rollback",
                    &request(1, Some(2)),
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
            drop(db);
            let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
            let recovered_head = db.metrics().unwrap().commit_seq;
            assert!([7, 8].contains(&recovered_head));
            let receipt = db
                .rollback_retention_generation(
                    "system",
                    "fault-rollback",
                    &request(1, Some(2)),
                    &scope(),
                    Deadline::unbounded(),
                )
                .unwrap();
            assert_eq!(receipt.view().commit_seq, 8);
            assert_eq!(receipt.view().idempotent_replay, recovered_head == 8);
            assert_eq!(db.retention_runtime.snapshot().unwrap().generation, Some(1));
            assert_eq!(due(&db), ["original"]);
            assert!(db.is_ready());
            db.verify().unwrap();
            println!(
                "ROLLBACK_WAL point={point:?} action={action:?} recovered_head={recovered_head} final_head=8"
            );
        }
    }
}

struct InstallFailure<'a> {
    candidate: Option<OpenedRetentionCandidate>,
    budget: &'a mut ResourceBudget,
    after_install: bool,
    unwind: bool,
    retired: &'a mut Option<RetiredRetentionHandle>,
}

impl IntegrationCommitParticipant for InstallFailure<'_> {
    fn prepare(&mut self, db: &Database, record: &DurableRecord) -> Result<()> {
        self.candidate.as_mut().unwrap().prepare_switch(
            record,
            db.retention_runtime.factory_registry().memory(),
            self.budget,
        )
    }
    fn synchronize(&mut self, db: &Database, _record: &DurableRecord) -> Result<()> {
        if self.after_install {
            let candidate = self.candidate.take().unwrap();
            let active = db
                .state
                .read()
                .unwrap()
                .catalog
                .retention_catalog
                .active()
                .unwrap()
                .unwrap();
            let certified = candidate.certify_switch(active, &db.storage)?;
            *self.retired = Some(
                db.retention_runtime
                    .install_switched(certified, Some(Generation(1)))?,
            );
        }
        assert!(!self.unwind, "injected post-WAL participant unwind");
        Err(Error::Conflict(
            "injected post-WAL participant error".into(),
        ))
    }
}

#[test]
fn real_durable_switch_install_error_and_unwind_before_or_after_swap_fence_without_rewind() {
    for after_install in [false, true] {
        for unwind in [false, true] {
            let (root, db) = fixture();
            activate(&db, "first", 1, None);
            ready(&db, 2);
            let manage = scope();
            let mut session = pending(&db, &manage, "install-fault", request(2, Some(1)));
            session.prepare().unwrap();
            let result = catch_unwind(AssertUnwindSafe(|| {
                let _guard = db.try_lock_commit().unwrap();
                let deadline = session.budget.deadline();
                let mut participant = InstallFailure {
                    candidate: session.candidate.take(),
                    budget: &mut session.budget,
                    after_install,
                    unwind,
                    retired: &mut session.retired,
                };
                db.commit_integration_with_participant(
                    "system",
                    "install-fault",
                    IntegrationOperation::ActivateRetentionGeneration {
                        activation: RetentionActivation {
                            previous: Some(Generation(1)),
                            current: Generation(2),
                            commit_seq: CommitSeq(7),
                            verified_through: CommitSeq(7),
                        },
                    },
                    "retention.generation.activate",
                    "retention.generation.activated",
                    &super::super::super::write::aggregate(2),
                    2,
                    "switch-admin",
                    Some(session.digest.clone()),
                    Some(deadline),
                    Some(&mut participant),
                )
            }));
            if unwind {
                assert!(result.is_err());
            } else {
                assert!(
                    matches!(result.unwrap(), Err(Error::RecoveryRequired { code, .. }) if code == "RETENTION_SWITCH_INSTALL")
                );
            }
            assert!(!db.is_ready());
            let runtime = db.retention_runtime.snapshot().unwrap();
            assert_eq!(runtime.phase, RetentionRuntimePhase::Fenced);
            assert_eq!(runtime.generation, Some(if after_install { 2 } else { 1 }));
            assert!(
                db.retention_runtime
                    .active_provider_at(CommitSeq(7))
                    .is_err()
            );
            assert_eq!(
                db.state
                    .read()
                    .unwrap()
                    .catalog
                    .retention_catalog
                    .active()
                    .unwrap()
                    .unwrap()
                    .descriptor
                    .generation,
                Generation(2)
            );
            drop(session);
            drop(db);
            let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
            assert_eq!(
                activate(&db, "install-fault", 2, Some(1)).view().commit_seq,
                7
            );
            assert_eq!(db.retention_runtime.snapshot().unwrap().generation, Some(2));
            assert!(db.is_ready());
        }
    }
}
