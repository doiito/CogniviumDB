use std::io::{Cursor, Read, Write};
use std::panic::{AssertUnwindSafe, catch_unwind};

use super::*;
use crate::IoContext;
use crate::stream_io::{GovernedReader, GovernedWriter};

fn limits(bytes: u64, metadata: u64) -> DeviceIoOperationLimits {
    DeviceIoOperationLimits {
        maximum_admitted_data_bytes: bytes,
        maximum_metadata_operations: metadata,
    }
}

#[test]
fn write_operation_deadline_intersects_without_refilling_or_new_accounts() {
    let governor = governor();
    let memory = SharedMemoryBudget::new(4096);
    let outer = Deadline::after(Duration::from_secs(30));
    let earlier = Deadline::after(Duration::from_secs(10));
    let operation = governor
        .observe_scoped_operation(&memory, limits(1, 1), outer)
        .unwrap();
    let used = memory.usage().used;
    operation
        .run(|| {
            assert_eq!(
                governor.write_operation_deadline(Deadline::unbounded())?,
                outer
            );
            assert_eq!(governor.write_operation_deadline(earlier)?, earlier);
            assert_eq!(
                governor
                    .write_operation_deadline(Deadline::after(Duration::ZERO))
                    .unwrap_err()
                    .code,
                "DEADLINE_EXCEEDED"
            );
            let captured = governor.capture_write_operation()?;
            assert_eq!(
                captured.write_operation_deadline(Deadline::unbounded())?,
                outer
            );
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.usage().used, used);
    assert_eq!(
        operation.seal().unwrap(),
        DeviceIoOperationReceipt::default()
    );
    assert_eq!(
        operation
            .bound
            .write_operation_deadline(earlier)
            .unwrap_err()
            .code,
        "IO_OPERATION_SEALED"
    );
    let readonly = governor
        .observe_scoped_read_operation(&memory, limits(1, 1), outer)
        .unwrap();
    readonly
        .run(|| {
            assert_eq!(
                governor.write_operation_deadline(earlier).unwrap_err().code,
                "IO_OPERATION_READ_ONLY"
            );
            Ok(())
        })
        .unwrap();
    drop(readonly);
    drop(operation);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn required_capture_preserves_read_only_account_without_upgrading_it() {
    let governor = governor();
    assert_eq!(
        governor.capture_required_operation().unwrap_err().code,
        "IO_OPERATION_REQUIRED"
    );
    let memory = SharedMemoryBudget::new(4096);
    let operation = governor
        .observe_scoped_read_operation(
            &memory,
            limits(4, 1),
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
    let captured = operation
        .run(|| governor.capture_required_operation())
        .unwrap();
    assert_eq!(
        captured
            .capture_required_write_operation()
            .unwrap_err()
            .code,
        "IO_OPERATION_READ_ONLY"
    );
    captured
        .acquire_default(read(4))
        .unwrap()
        .finish(4, IoOutcome::Success)
        .unwrap();
    assert_eq!(operation.seal().unwrap().completed_read_bytes, 4);
    assert_eq!(
        captured.capture_required_operation().unwrap_err().code,
        "IO_OPERATION_SEALED"
    );
}

fn governor() -> DeviceIoGovernor {
    DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap()
}

fn read(bytes: u64) -> IoRequest {
    IoRequest::read(IoClass::Maintenance, WorkloadId(31), bytes)
}

#[test]
fn old_handles_and_cloned_capabilities_share_phase_limits() {
    let governor = governor();
    let memory = SharedMemoryBudget::new(4096);
    let old = governor.clone();
    let operation = governor
        .observe_scoped_operation(&memory, limits(10, 1), Deadline::unbounded())
        .unwrap();
    let next_phase = operation.clone();
    operation
        .run(|| old.acquire_default(read(4))?.finish(4, IoOutcome::Success))
        .unwrap();
    next_phase
        .run(|| {
            old.acquire_default(read(6))?
                .finish(3, IoOutcome::Success)?;
            old.acquire_default(IoRequest::metadata(IoClass::Maintenance, WorkloadId(31)))?
                .finish(0, IoOutcome::Success)
        })
        .unwrap();
    assert_eq!(
        operation
            .run(|| old.acquire_default(read(1)))
            .unwrap_err()
            .code,
        "IO_OPERATION_LIMIT"
    );
    assert_eq!(
        operation
            .run(|| old.acquire_default(IoRequest::metadata(IoClass::Maintenance, WorkloadId(31))))
            .unwrap_err()
            .code,
        "IO_OPERATION_LIMIT"
    );
    let receipt = operation.seal().unwrap();
    assert_eq!(receipt.admitted_data_bytes, 10);
    assert_eq!(receipt.completed_read_bytes, 7);
    assert_eq!(receipt.data_operations, 2);
    assert_eq!(receipt.metadata_operations, 1);
    old.acquire_default(read(1))
        .unwrap()
        .finish(1, IoOutcome::Success)
        .unwrap();
    assert_eq!(operation.receipt().unwrap(), receipt);
    drop(operation);
    assert!(memory.usage().used > 0);
    drop(next_phase);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn pending_permits_keep_account_after_scope_return_and_cancellation() {
    let governor = governor();
    let memory = SharedMemoryBudget::new(4096);
    let operation = governor
        .observe_scoped_operation(&memory, limits(10, 2), Deadline::unbounded())
        .unwrap();
    let permit = operation.run(|| governor.acquire_default(read(4))).unwrap();
    assert_eq!(operation.seal().unwrap_err().code, "IO_OPERATION_BUSY");
    permit.finish(2, IoOutcome::Failed).unwrap();
    let cancelled = operation.run(|| governor.acquire_default(read(6))).unwrap();
    drop(cancelled);
    let receipt = operation.seal().unwrap();
    assert_eq!(receipt.admitted_data_bytes, 10);
    assert_eq!(receipt.completed_read_bytes, 2);
    assert_eq!(receipt.failed_operations, 1);
    assert_eq!(receipt.cancelled_operations, 1);
    assert_eq!(governor.snapshot().unwrap().inflight_operations, 0);
    drop(operation);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn pre_admission_timeout_rolls_back_ticket_without_refilling_spent_io() {
    let governor = governor();
    let memory = SharedMemoryBudget::new(4096);
    let operation = governor
        .observe_scoped_operation(&memory, limits(10, 2), Deadline::unbounded())
        .unwrap();
    operation
        .run(|| {
            governor
                .acquire_default(read(4))?
                .finish(4, IoOutcome::Success)
        })
        .unwrap();
    assert!(
        operation
            .run(|| governor.acquire(read(6), Deadline::after(Duration::ZERO)))
            .is_err()
    );
    assert_eq!(operation.receipt().unwrap().admitted_data_bytes, 4);
    operation
        .run(|| {
            governor
                .acquire_default(read(6))?
                .finish(6, IoOutcome::Success)
        })
        .unwrap();
    assert_eq!(operation.seal().unwrap().admitted_data_bytes, 10);
}

#[test]
fn nested_foreign_domain_and_explicit_observer_conflicts_refuse_before_io() {
    let governor = governor();
    let foreign = DeviceIoGovernor::new(governor.config().clone()).unwrap();
    let memory = SharedMemoryBudget::new(4096);
    let operation = governor
        .observe_scoped_operation(&memory, limits(10, 2), Deadline::unbounded())
        .unwrap();
    let (explicit, explicit_observer) = governor
        .observe_operation(&memory, limits(10, 2), Deadline::unbounded())
        .unwrap();
    operation
        .run(|| {
            assert_eq!(
                operation.run(|| Ok(())).unwrap_err().code,
                "IO_OPERATION_SCOPE"
            );
            assert_eq!(
                foreign.acquire_default(read(1)).unwrap_err().code,
                "IO_OPERATION_DOMAIN"
            );
            assert_eq!(
                explicit.acquire_default(read(1)).unwrap_err().code,
                "IO_OPERATION_CONFLICT"
            );
            // The same explicit account is selected once, not charged twice.
            operation
                .bound
                .acquire_default(read(2))?
                .finish(2, IoOutcome::Success)
        })
        .unwrap();
    assert_eq!(operation.seal().unwrap().admitted_data_bytes, 2);
    assert_eq!(explicit_observer.seal().unwrap().admitted_data_bytes, 0);
    assert!(
        explicit
            .observe_scoped_operation(&memory, limits(1, 1), Deadline::unbounded())
            .is_err()
    );
    assert_eq!(foreign.snapshot().unwrap().inflight_operations, 0);
}

#[test]
fn scope_is_removed_on_error_and_unwind_without_losing_spent_allowance() {
    let governor = governor();
    let memory = SharedMemoryBudget::new(4096);
    let operation = governor
        .observe_scoped_operation(&memory, limits(10, 2), Deadline::unbounded())
        .unwrap();
    assert_eq!(
        operation
            .run::<()>(|| {
                governor
                    .acquire_default(read(3))?
                    .finish(3, IoOutcome::Success)?;
                Err(StableError::new("INJECTED", "after I/O"))
            })
            .unwrap_err()
            .code,
        "INJECTED"
    );
    let panic = catch_unwind(AssertUnwindSafe(|| {
        operation.run::<()>(|| {
            let _pending = governor.acquire_default(read(2))?;
            panic!("injected scope unwind")
        })
    }));
    assert!(panic.is_err());
    governor
        .acquire_default(read(20))
        .unwrap()
        .finish(20, IoOutcome::Success)
        .unwrap();
    operation
        .run(|| {
            governor
                .acquire_default(read(5))?
                .finish(5, IoOutcome::Success)
        })
        .unwrap();
    let receipt = operation.seal().unwrap();
    assert_eq!(receipt.admitted_data_bytes, 10);
    assert_eq!(receipt.cancelled_operations, 1);
    assert_eq!(receipt.completed_read_bytes, 8);
}

#[test]
fn unrelated_threads_are_isolated_but_explicitly_scoped_threads_share_the_account() {
    let governor = governor();
    let memory = SharedMemoryBudget::new(4096);
    let operation = governor
        .observe_scoped_operation(&memory, limits(10, 2), Deadline::unbounded())
        .unwrap();
    operation
        .run(|| {
            std::thread::scope(|scope| {
                scope
                    .spawn(|| {
                        governor
                            .acquire_default(read(20))
                            .unwrap()
                            .finish(20, IoOutcome::Success)
                            .unwrap()
                    })
                    .join()
                    .unwrap();
                scope
                    .spawn(|| {
                        operation
                            .run(|| {
                                governor
                                    .acquire_default(read(6))?
                                    .finish(6, IoOutcome::Success)
                            })
                            .unwrap()
                    })
                    .join()
                    .unwrap();
            });
            governor
                .acquire_default(read(4))?
                .finish(4, IoOutcome::Success)
        })
        .unwrap();
    assert_eq!(operation.seal().unwrap().completed_read_bytes, 10);
}

#[test]
fn readonly_scope_rejects_old_writer_and_flush_but_can_read_and_release() {
    let governor = governor();
    let memory = SharedMemoryBudget::new(4096);
    let mut writer = GovernedWriter::new(Vec::<u8>::new(), governor.clone(), IoContext::bulk());
    let mut reader = GovernedReader::new(Cursor::new(b"data"), governor.clone(), IoContext::bulk());
    let operation = governor
        .observe_scoped_read_operation(&memory, limits(4, 2), Deadline::unbounded())
        .unwrap();
    operation
        .run(|| {
            assert!(writer.write_all(b"must not write").is_err());
            assert!(writer.flush().is_err());
            assert_eq!(
                governor
                    .acquire_default(IoRequest::new(IoClass::Bulk, WorkloadId(1), 1))
                    .unwrap_err()
                    .code,
                "IO_OPERATION_READ_ONLY"
            );
            let mut bytes = [0; 4];
            reader.read_exact(&mut bytes).unwrap();
            assert_eq!(&bytes, b"data");
            Ok(())
        })
        .unwrap();
    let receipt = operation.seal().unwrap();
    assert_eq!(receipt.completed_read_bytes, 4);
    assert_eq!(receipt.completed_write_bytes, 0);
    writer.write_all(b"after scope").unwrap();
    writer.flush().unwrap();
    assert_eq!(operation.receipt().unwrap(), receipt);
}

#[test]
fn low_memory_expired_and_sealed_operations_never_invoke_callbacks() {
    let governor = governor();
    assert!(
        governor
            .observe_scoped_operation(
                &SharedMemoryBudget::new(1),
                limits(1, 1),
                Deadline::unbounded()
            )
            .is_err()
    );
    let memory = SharedMemoryBudget::new(4096);
    assert!(
        governor
            .observe_scoped_operation(&memory, limits(1, 1), Deadline::after(Duration::ZERO))
            .is_err()
    );
    assert_eq!(memory.usage().used, 0);
    let operation = governor
        .observe_scoped_operation(&memory, limits(1, 1), Deadline::unbounded())
        .unwrap();
    operation.seal().unwrap();
    assert_eq!(
        operation
            .run::<()>(|| panic!("sealed callback"))
            .unwrap_err()
            .code,
        "IO_OPERATION_SEALED"
    );
    drop(operation);
    assert_eq!(memory.usage().used, 0);
}
