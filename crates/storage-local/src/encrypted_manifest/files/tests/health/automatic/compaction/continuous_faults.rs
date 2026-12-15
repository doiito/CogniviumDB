use super::continuous_support::{Fixture, Running};
use super::*;
use std::panic::{AssertUnwindSafe, catch_unwind};

#[test]
fn automatic_compaction_original_deadline_after_provider_keeps_control_and_reopens_for_new_request()
{
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let f = Fixture::new();
    let namespace = f.namespace();
    let generation = f
        .storage
        .read_state()
        .unwrap()
        .file_view
        .manifest
        .generation;
    let calls = f.provider.calls.load(Ordering::SeqCst);
    let deadline = cognivium_common::Deadline::after(Duration::from_secs(2));
    let running = Running::start_until(&f, 1, deadline);
    let entered_before_expiry = deadline.check().is_ok();
    while deadline.check().is_ok() {
        std::thread::sleep(deadline.remaining());
    }
    let outcome = running.finish().unwrap();
    assert!(
        entered_before_expiry,
        "actual compaction provider entered after the original endpoint"
    );
    assert_eq!(outcome.unwrap_err().code, "IO_ADMISSION_TIMEOUT");
    let after = f.namespace();
    for original in namespace {
        assert!(
            after.contains(&original),
            "original active input or Control changed"
        );
    }
    assert_eq!(f.provider.calls.load(Ordering::SeqCst), calls + 1);
    assert!(!f.storage.is_write_healthy());
    assert!(f.storage.publication_status().recovery_required);
    assert!(f.storage.prepare(&batch(5)).is_err());
    f.history(4);
    f.reopen_and_retry_compaction(4, generation);
}

#[test]
fn automatic_compaction_actual_publication_and_discard_faults_fence_and_reopen_exactly() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    for point in [
        StorageFaultPoint::EncryptedRunPrepared,
        StorageFaultPoint::BeforeInstall,
        StorageFaultPoint::Installed,
        StorageFaultPoint::EncryptedRunDiscarded,
    ] {
        for action in [FaultAction::Error, FaultAction::Panic] {
            let f = Fixture::new();
            let generation = f
                .storage
                .read_state()
                .unwrap()
                .file_view
                .manifest
                .generation;
            f.storage
                .publication_hooks
                .controller
                .arm(point, 1, action)
                .unwrap();
            let outcome = if point == StorageFaultPoint::EncryptedRunDiscarded {
                let running = Running::start(&f, 1);
                let mut pending = Some(f.storage.prepare(&batch(5)).unwrap());
                f.provider.release();
                let early = running.done.recv_timeout(Duration::from_secs(5));
                let timed_out = matches!(early, Err(std::sync::mpsc::RecvTimeoutError::Timeout));
                if timed_out {
                    drop(pending.take());
                }
                let result = running.finish();
                drop(pending);
                assert!(!timed_out, "discard fault waited for the admitted writer");
                result
            } else {
                catch_unwind(AssertUnwindSafe(|| {
                    f.storage.finish_encrypted_commit_maintenance()
                }))
            };
            assert!(f.storage.publication_hooks.controller.was_triggered());
            if matches!(action, FaultAction::Panic) {
                assert!(outcome.is_err());
            } else {
                outcome.unwrap().unwrap();
            }
            assert!(!f.storage.is_write_healthy());
            assert!(f.storage.publication_status().recovery_required);
            let advanced = matches!(
                point,
                StorageFaultPoint::BeforeInstall | StorageFaultPoint::Installed
            );
            f.reopen(4, Some(generation + u64::from(advanced)));
        }
    }
}
