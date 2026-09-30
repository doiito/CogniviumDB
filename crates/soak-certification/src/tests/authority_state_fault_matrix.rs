use super::*;
use crate::{
    AuthorityStateFaultAction, AuthorityStateFaultController, AuthorityStateFaultPoint,
    WINDOW_DIAGNOSTIC_BYTES,
};

fn fault_plan() -> (SoakPlan, WorkloadPlan) {
    let (mut plan, workload) = bound_plan(CertificationTier::Smoke);
    plan.limits.max_diagnostic_bytes += WINDOW_DIAGNOSTIC_BYTES as u64;
    plan.limits.max_control_bytes += 2 * WINDOW_DIAGNOSTIC_BYTES as u64;
    plan.validate().unwrap();
    workload.validate_for_plan(&plan).unwrap();
    (plan, workload)
}

fn initialize_with_first_diagnostic(root: &Path) -> (SoakPlan, WorkloadPlan, [u8; 32]) {
    let (plan, workload) = fault_plan();
    let mut store = SoakStore::initialize(root, plan.clone(), workload.clone()).unwrap();
    store
        .append_diagnostic(&diagnostic(&plan, 0, 1, [0; 32]))
        .unwrap();
    let digest = store.previous_diagnostic_digest();
    drop(store);
    let states = authority_states(root, &plan, &workload);
    assert_eq!(states.len(), 2);
    assert_eq!(states[0].1.state.generation, 0);
    assert_eq!(states[1].1.state.generation, 1);
    (plan, workload, digest)
}

fn corrupt_both_authority_state_slots(root: &Path) {
    let directory = root.join("state/authority");
    let paths = fs::read_dir(&directory)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect::<Vec<_>>();
    assert_eq!(paths.len(), 2);
    for path in paths {
        let mut bytes = fs::read(&path).unwrap();
        assert_eq!(bytes.len(), WINDOW_AUTHORITY_STATE_BYTES);
        bytes[700] ^= 0x80;
        fs::write(&path, bytes).unwrap();
        fs::File::open(path).unwrap().sync_all().unwrap();
    }
    fs::File::open(directory).unwrap().sync_all().unwrap();
}

#[test]
fn every_successor_publication_error_and_panic_recovers_and_retries() {
    for point in AuthorityStateFaultPoint::SUCCESSOR {
        for action in [
            AuthorityStateFaultAction::Error,
            AuthorityStateFaultAction::Panic,
        ] {
            let temporary = tempdir().unwrap();
            let root = temporary.path().join("soak");
            let (plan, _workload, first_digest) = initialize_with_first_diagnostic(&root);

            let controller = AuthorityStateFaultController::default();
            controller.arm(point, 1, action).unwrap();
            let mut store = SoakStore::open_with_faults(&root, controller.clone()).unwrap();
            let second = diagnostic(&plan, 0, 2, first_digest);
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                store.append_diagnostic(&second)
            }));
            match action {
                AuthorityStateFaultAction::Error => {
                    assert_eq!(outcome.unwrap().unwrap_err().code, "SOAK_IO");
                }
                AuthorityStateFaultAction::Panic => assert!(outcome.is_err()),
                AuthorityStateFaultAction::Exit => unreachable!(),
            }
            assert!(controller.was_triggered(), "fault point {point:?}");
            assert_eq!(store.aggregate().unwrap_err().code, "SOAK_CONFLICT");
            drop(store);

            let recovered = SoakStore::open(&root).unwrap();
            assert!(matches!(
                recovered.recovery_mode(),
                AuthorityRecoveryMode::TailReplay | AuthorityRecoveryMode::UnchangedState
            ));
            assert_eq!(recovered.diagnostic_count(), 2);
            assert_eq!(recovered.current_failed_attempts(), 2);
            let second_digest = recovered.previous_diagnostic_digest();
            drop(recovered);

            let inspection = SoakStore::inspect(&root).unwrap();
            assert_eq!(inspection.diagnostic_count, 2);
            assert_eq!(inspection.current_failed_attempts, 2);
            assert_eq!(inspection.final_diagnostic_digest, second_digest);

            let mut retry = SoakStore::open(&root).unwrap();
            retry
                .append_diagnostic(&diagnostic(&plan, 0, 3, second_digest))
                .unwrap();
            drop(retry);
            let final_reopen = SoakStore::open(&root).unwrap();
            assert_eq!(final_reopen.diagnostic_count(), 3);
            assert_eq!(final_reopen.current_failed_attempts(), 3);
            drop(final_reopen);
            let final_inspection = SoakStore::inspect(&root).unwrap();
            assert_eq!(final_inspection.diagnostic_count, 3);
            assert_eq!(final_inspection.current_failed_attempts, 3);
        }
    }
}

#[test]
fn every_reset_error_and_panic_recovers_and_retries() {
    for point in AuthorityStateFaultPoint::RESET {
        for action in [
            AuthorityStateFaultAction::Error,
            AuthorityStateFaultAction::Panic,
        ] {
            let temporary = tempdir().unwrap();
            let root = temporary.path().join("soak");
            let (plan, _workload, first_digest) = initialize_with_first_diagnostic(&root);
            corrupt_both_authority_state_slots(&root);

            let controller = AuthorityStateFaultController::default();
            controller.arm(point, 1, action).unwrap();
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                SoakStore::open_with_faults(&root, controller.clone())
            }));
            match action {
                AuthorityStateFaultAction::Error => {
                    assert_eq!(outcome.unwrap().unwrap_err().code, "SOAK_IO");
                }
                AuthorityStateFaultAction::Panic => assert!(outcome.is_err()),
                AuthorityStateFaultAction::Exit => unreachable!(),
            }
            assert!(controller.was_triggered(), "fault point {point:?}");

            let recovered = SoakStore::open(&root).unwrap();
            assert_eq!(recovered.recovery_mode(), AuthorityRecoveryMode::FullScan);
            assert_eq!(recovered.diagnostic_count(), 1);
            assert_eq!(recovered.current_failed_attempts(), 1);
            assert_eq!(recovered.previous_diagnostic_digest(), first_digest);
            drop(recovered);

            let inspection = SoakStore::inspect(&root).unwrap();
            assert_eq!(inspection.diagnostic_count, 1);
            assert_eq!(inspection.current_failed_attempts, 1);
            assert_eq!(inspection.final_diagnostic_digest, first_digest);

            let mut retry = SoakStore::open(&root).unwrap();
            retry
                .append_diagnostic(&diagnostic(&plan, 0, 2, first_digest))
                .unwrap();
            drop(retry);
            let final_reopen = SoakStore::open(&root).unwrap();
            assert_eq!(final_reopen.diagnostic_count(), 2);
            assert_eq!(final_reopen.current_failed_attempts(), 2);
            drop(final_reopen);
            let final_inspection = SoakStore::inspect(&root).unwrap();
            assert_eq!(final_inspection.diagnostic_count, 2);
            assert_eq!(final_inspection.current_failed_attempts, 2);
        }
    }
}
