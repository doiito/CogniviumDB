use super::*;
use cognivium_wal::{FaultAction, FaultPoint};

#[test]
fn actual_some_and_rollback_all_original_wal_and_certified_tail_faults_fence_old_replay_until_authenticated_reopen()
 {
    let _physical = physical();
    for rollback in [false, true] {
        for mode in 0..9 {
            let f = scenario(rollback, true);
            f.db.ingest(
                "tenant",
                "old-before-existing",
                crate::engine::tests::input(),
            )
            .unwrap();
            let before = f.db.commit_seq().unwrap();
            let original =
                f.db.runtime
                    .test_retention_original_runtime()
                    .unwrap()
                    .unwrap();
            let hooks = f.db.runtime.test_retention_wal_faults().unwrap();
            if mode < 8 {
                let point = [
                    FaultPoint::V4RecordWritten,
                    FaultPoint::V4RecordFileSynced,
                    FaultPoint::V4WitnessFrameSynced,
                    FaultPoint::V4RecordBeforeInstall,
                ][mode / 2];
                hooks
                    .arm(
                        point,
                        1,
                        if mode % 2 == 0 {
                            FaultAction::Error
                        } else {
                            FaultAction::Panic
                        },
                    )
                    .unwrap();
            }
            let failed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                if mode == 8 {
                    f.db.runtime.test_first_activation_tail(
                        Box::new(|_, _| panic!("after actual Some/rollback Source certification")),
                        || switch(&f, "existing-fault", scenario_request(rollback), rollback),
                    )
                } else {
                    switch(&f, "existing-fault", scenario_request(rollback), rollback)
                }
            }));
            if mode == 8 || mode % 2 == 1 {
                assert!(failed.is_err());
            } else {
                assert!(matches!(
                    failed.unwrap(),
                    Err(Error::RecoveryRequired { .. })
                ));
            }
            if mode < 8 {
                assert!(hooks.was_triggered());
            }
            assert!(matches!(f.db.ready(), Err(Error::RecoveryRequired { .. })));
            assert!(matches!(
                f.db.ingest(
                    "tenant",
                    "old-before-existing",
                    crate::engine::tests::input()
                ),
                Err(Error::RecoveryRequired { .. })
            ));
            assert_eq!(
                original.snapshot().unwrap().phase,
                crate::engine::retention_runtime::RetentionRuntimePhase::Fenced
            );
            assert!(original.test_switch_slot().is_none());
            assert_eq!(f.db.resources.retention_control_memory.usage().used, 0);
            drop(original);
            reopen_scenario(f, before + 1, "existing-fault", rollback);
        }
    }
}
