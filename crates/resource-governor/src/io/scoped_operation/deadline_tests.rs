use std::panic::{AssertUnwindSafe, catch_unwind};

use super::*;
use crate::stream_io::{metadata_operation, metadata_result_operation};
use crate::{IoClass, IoGovernorConfig, IoOutcome, IoRequest, WorkloadId};

fn governor() -> DeviceIoGovernor {
    DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap()
}

fn limits(bytes: u64, metadata: u64) -> DeviceIoOperationLimits {
    DeviceIoOperationLimits {
        maximum_admitted_data_bytes: bytes,
        maximum_metadata_operations: metadata,
    }
}

fn read(bytes: u64) -> IoRequest {
    IoRequest::read(IoClass::Maintenance, WorkloadId(31), bytes)
}

fn expire(deadline: Deadline) {
    while deadline.check().is_ok() {
        std::thread::yield_now();
    }
}

fn endpoint(governor: &DeviceIoGovernor) -> Deadline {
    governor.operation_deadline(Deadline::unbounded()).unwrap()
}

#[test]
fn nested_deadlines_and_escaping_capture_keep_original_account_and_earliest_endpoint() {
    let governor = governor();
    let memory = SharedMemoryBudget::new(4096);
    let original = Deadline::after(Duration::from_secs(30));
    let earlier = Deadline::after(Duration::from_secs(10));
    let later = Deadline::after(Duration::from_secs(20));
    let operation = governor
        .observe_scoped_operation(&memory, limits(4, 1), original)
        .unwrap();
    let used = memory.usage().used;
    let captured = operation
        .run(|| {
            let captured = governor.run_with_write_deadline(Some(earlier), || {
                assert_eq!(endpoint(&governor), earlier);
                governor.run_with_write_deadline(Some(later), || {
                    assert_eq!(endpoint(&governor), earlier);
                    governor
                        .acquire_default(read(4))?
                        .finish(4, IoOutcome::Success)
                })?;
                governor.run_with_write_deadline(None, || {
                    assert_eq!(endpoint(&governor), earlier);
                    metadata_operation(&governor, crate::IoContext::maintenance(), || Ok(()))
                })?;
                assert_eq!(memory.usage().used, used);
                governor.capture_required_write_operation()
            })?;
            assert_eq!(endpoint(&governor), original);
            Ok(captured)
        })
        .unwrap();
    assert!(captured.shares_domain(&governor));
    assert!(
        captured
            .1
            .as_ref()
            .unwrap()
            .shares_account(&operation.observer)
    );
    assert_eq!(endpoint(&captured), earlier);
    assert_eq!(
        captured
            .capture_write_operation_with_deadline(None)
            .unwrap()
            .2,
        Some(earlier)
    );
    assert_eq!(
        captured.acquire_default(read(1)).unwrap_err().code,
        "IO_OPERATION_LIMIT"
    );
    assert_eq!(
        captured
            .acquire_default(IoRequest::metadata(IoClass::Maintenance, WorkloadId(31)))
            .unwrap_err()
            .code,
        "IO_OPERATION_LIMIT"
    );
    let receipt = operation.seal().unwrap();
    assert_eq!(
        (
            receipt.admitted_data_bytes,
            receipt.completed_read_bytes,
            receipt.metadata_operations
        ),
        (4, 4, 1)
    );
    assert_eq!(memory.usage().used, used);
    drop(captured);
    drop(operation);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn deadline_scope_restores_parent_after_error_and_unwind() {
    let governor = governor();
    let memory = SharedMemoryBudget::new(4096);
    let original = Deadline::after(Duration::from_secs(30));
    let earlier = Deadline::after(Duration::from_secs(10));
    let operation = governor
        .observe_scoped_operation(&memory, limits(1, 1), original)
        .unwrap();
    operation
        .run(|| {
            let error = governor
                .run_with_write_deadline(Some(earlier), || -> Result<()> {
                    Err(StableError::new("EXPECTED", "original operation failed"))
                })
                .unwrap_err();
            assert_eq!(error.code, "EXPECTED");
            assert_eq!(endpoint(&governor), original);
            assert!(
                catch_unwind(AssertUnwindSafe(|| {
                    let _: Result<()> = governor
                        .run_with_write_deadline(Some(earlier), || panic!("actual scope unwind"));
                }))
                .is_err()
            );
            assert_eq!(endpoint(&governor), original);
            governor
                .acquire_default(read(1))?
                .finish(1, IoOutcome::Success)
        })
        .unwrap();
    assert!(CURRENT.with(|current| current.borrow().is_none()));
    assert_eq!(operation.seal().unwrap().completed_read_bytes, 1);
}

#[test]
fn deadline_scope_rejects_foreign_conflicting_and_read_only_accounts_before_user_work() {
    let governor = governor();
    let foreign = DeviceIoGovernor::new(governor.config().clone()).unwrap();
    let memory = SharedMemoryBudget::new(4096);
    let deadline = Deadline::after(Duration::from_secs(30));
    let first = governor
        .observe_scoped_operation(&memory, limits(1, 1), deadline)
        .unwrap();
    let (other, _) = governor
        .observe_operation(&memory, limits(1, 1), deadline)
        .unwrap();
    first
        .run(|| {
            let mut touched = false;
            assert_eq!(
                foreign
                    .run_with_write_deadline(Some(deadline), || {
                        touched = true;
                        Ok(())
                    })
                    .unwrap_err()
                    .code,
                "IO_OPERATION_DOMAIN"
            );
            assert_eq!(
                other
                    .run_with_write_deadline(Some(deadline), || {
                        touched = true;
                        Ok(())
                    })
                    .unwrap_err()
                    .code,
                "IO_OPERATION_CONFLICT"
            );
            assert!(!touched);
            Ok(())
        })
        .unwrap();
    let readonly = governor
        .observe_scoped_read_operation(&memory, limits(1, 1), deadline)
        .unwrap();
    readonly
        .run(|| {
            assert_eq!(
                governor
                    .run_with_write_deadline(Some(deadline), || -> Result<()> {
                        panic!("read-only account must not enter write continuation")
                    })
                    .unwrap_err()
                    .code,
                "IO_OPERATION_READ_ONLY"
            );
            Ok(())
        })
        .unwrap();
    assert_eq!(first.seal().unwrap(), DeviceIoOperationReceipt::default());
    assert_eq!(
        readonly.seal().unwrap(),
        DeviceIoOperationReceipt::default()
    );
}

#[test]
fn captured_deadline_cannot_be_extended_or_removed_on_another_thread() {
    let governor = governor();
    let memory = SharedMemoryBudget::new(4096);
    let original = Deadline::after(Duration::from_secs(30));
    let earlier = Deadline::after(Duration::from_millis(20));
    let operation = governor
        .observe_scoped_operation(&memory, limits(1, 1), original)
        .unwrap();
    let captured = operation
        .run(|| {
            governor.run_with_write_deadline(Some(earlier), || governor.capture_write_operation())
        })
        .unwrap();
    let result = std::thread::spawn(move || {
        expire(earlier);
        assert_eq!(
            captured
                .capture_write_operation_with_deadline(None)
                .unwrap_err()
                .code,
            "IO_ADMISSION_TIMEOUT"
        );
        captured
            .run_with_write_deadline(Some(Deadline::unbounded()), || -> Result<()> {
                panic!("expired original deadline was renewed")
            })
            .unwrap_err()
            .code
    })
    .join()
    .unwrap();
    assert_eq!(result, "IO_ADMISSION_TIMEOUT");
    assert_eq!(
        operation.seal().unwrap(),
        DeviceIoOperationReceipt::default()
    );
}

#[test]
fn original_deadline_covers_real_metadata_and_provider_return_without_a_new_observer() {
    let governor = governor();
    let root = tempfile::tempdir().unwrap();
    let existing = root.path().join("existing");
    let forbidden = root.path().join("after-expired-provider");
    std::fs::write(&existing, b"original").unwrap();
    let deadline = Deadline::after(Duration::from_millis(20));
    let error = governor
        .run_with_write_deadline(Some(deadline), || {
            metadata_operation(&governor, crate::IoContext::maintenance(), || {
                let bytes = std::fs::read(&existing)?;
                assert_eq!(bytes, b"original");
                expire(deadline);
                Ok(())
            })?;
            metadata_result_operation(&governor, crate::IoContext::maintenance(), || {
                std::fs::write(&forbidden, b"must not happen").unwrap();
                Ok(())
            })
        })
        .unwrap_err();
    assert_eq!(error.code, "IO_ADMISSION_TIMEOUT");
    assert!(!forbidden.exists());
    assert!(CURRENT.with(|current| current.borrow().is_none()));
    // The expired nested endpoint did not contaminate the component handle.
    metadata_operation(&governor, crate::IoContext::maintenance(), || {
        std::fs::read(&existing)
    })
    .unwrap();
    let snapshot = governor.snapshot().unwrap();
    assert_eq!(
        (snapshot.inflight_operations, snapshot.inflight_bytes),
        (0, 0)
    );
    assert!(snapshot.classes.values().all(|class| class.queued == 0));
}

#[test]
fn none_preserves_unobserved_execution_and_expired_endpoint_never_enters_user_work() {
    let governor = governor();
    governor
        .run_with_write_deadline(None, || {
            assert!(CURRENT.with(|current| current.borrow().is_none()));
            assert_eq!(endpoint(&governor), Deadline::unbounded());
            Ok(())
        })
        .unwrap();
    let error = governor
        .run_with_write_deadline(Some(Deadline::after(Duration::ZERO)), || -> Result<()> {
            panic!("expired work executed")
        })
        .unwrap_err();
    assert_eq!(error.code, "IO_ADMISSION_TIMEOUT");
    assert!(CURRENT.with(|current| current.borrow().is_none()));
}
