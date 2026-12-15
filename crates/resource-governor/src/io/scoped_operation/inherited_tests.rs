use super::*;
use crate::{
    IoContext, IoGovernorConfig,
    stream_io::{GovernedReader, GovernedWriter},
};
use std::{
    io::{Cursor, Read, Write},
    panic::{AssertUnwindSafe, catch_unwind},
    time::Duration,
};

fn governor() -> DeviceIoGovernor {
    DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap()
}
fn limits() -> DeviceIoOperationLimits {
    DeviceIoOperationLimits {
        maximum_admitted_data_bytes: 3,
        maximum_metadata_operations: 8,
    }
}

#[test]
fn inherited_readonly_scope_moves_original_cumulative_account_without_allocation_or_upgrade() {
    let governor = governor();
    let memory = SharedMemoryBudget::new(OPERATION_OBSERVER_MEMORY_BYTES);
    let operation = governor
        .observe_scoped_read_operation(&memory, limits(), Deadline::unbounded())
        .unwrap();
    let captured = operation
        .run(|| governor.capture_required_operation())
        .unwrap();
    let charged = memory.usage();
    captured
        .run_with_inherited_deadline(None, || {
            assert_eq!(
                governor.capture_write_operation().unwrap_err().code,
                "IO_OPERATION_READ_ONLY"
            );
            let mut writer = GovernedWriter::new(Vec::new(), governor.clone(), IoContext::bulk());
            assert!(writer.write_all(b"x").is_err());
            GovernedReader::new(Cursor::new(b"ab"), governor.clone(), IoContext::bulk())
                .read_exact(&mut [0; 2])
                .unwrap();
            Ok(())
        })
        .unwrap();
    assert_eq!(operation.receipt().unwrap().admitted_data_bytes, 2);
    let moved_governor = governor.clone();
    std::thread::spawn(move || {
        captured
            .run_with_inherited_deadline(None, || {
                GovernedReader::new(Cursor::new(b"c"), moved_governor.clone(), IoContext::bulk())
                    .read_exact(&mut [0; 1])
                    .unwrap();
                assert!(
                    GovernedReader::new(Cursor::new(b"d"), moved_governor, IoContext::bulk())
                        .read_exact(&mut [0; 1])
                        .is_err()
                );
                Ok(())
            })
            .unwrap()
    })
    .join()
    .unwrap();
    let receipt = operation.seal().unwrap();
    assert_eq!(receipt.admitted_data_bytes, 3);
    assert_eq!(receipt.completed_read_bytes, 3);
    assert_eq!(receipt.completed_write_bytes, 0);
    assert_eq!(memory.usage(), charged);
    drop(operation);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn inherited_scope_rejects_foreign_accounts_and_domains_before_callback() {
    let governor = governor();
    let foreign_domain = self::governor();
    let memory = SharedMemoryBudget::new(4096);
    let first = governor
        .observe_scoped_read_operation(&memory, limits(), Deadline::unbounded())
        .unwrap();
    let second = governor
        .observe_scoped_read_operation(&memory, limits(), Deadline::unbounded())
        .unwrap();
    let mut entered = false;
    first
        .run(|| {
            assert_eq!(
                second
                    .bound
                    .run_with_inherited_deadline(None, || {
                        entered = true;
                        Ok(())
                    })
                    .unwrap_err()
                    .code,
                "IO_OPERATION_CONFLICT"
            );
            assert_eq!(
                foreign_domain
                    .run_with_inherited_deadline(None, || {
                        entered = true;
                        Ok(())
                    })
                    .unwrap_err()
                    .code,
                "IO_OPERATION_DOMAIN"
            );
            assert!(governor.capture_required_operation().is_ok());
            Ok(())
        })
        .unwrap();
    assert!(!entered);
    assert_eq!(
        first.receipt().unwrap(),
        DeviceIoOperationReceipt::default()
    );
    assert_eq!(
        second.receipt().unwrap(),
        DeviceIoOperationReceipt::default()
    );
}

#[test]
fn inherited_scope_preserves_none_earliest_deadline_and_parent_after_unwind() {
    let governor = governor();
    governor
        .run_with_inherited_deadline(None, || {
            assert_eq!(
                governor.operation_deadline(Deadline::unbounded())?,
                Deadline::unbounded()
            );
            Ok(())
        })
        .unwrap();
    let memory = SharedMemoryBudget::new(4096);
    let parent = Deadline::after(Duration::from_secs(30));
    let earlier = Deadline::after(Duration::from_secs(10));
    let operation = governor
        .observe_scoped_read_operation(&memory, limits(), parent)
        .unwrap();
    let captured = operation
        .run(|| governor.capture_required_operation())
        .unwrap();
    let used = memory.usage();
    captured
        .run_with_inherited_deadline(None, || {
            assert_eq!(governor.operation_deadline(Deadline::unbounded())?, parent);
            captured.run_with_inherited_deadline(Some(earlier), || {
                assert_eq!(governor.operation_deadline(Deadline::unbounded())?, earlier);
                Ok(())
            })?;
            assert_eq!(governor.operation_deadline(Deadline::unbounded())?, parent);
            assert!(
                catch_unwind(AssertUnwindSafe(|| captured
                    .run_with_inherited_deadline(Some(earlier), || -> Result<()> {
                        panic!("inherited callback unwind")
                    })))
                .is_err()
            );
            assert_eq!(governor.operation_deadline(Deadline::unbounded())?, parent);
            Ok(())
        })
        .unwrap();
    let expired = Deadline::after(Duration::ZERO);
    let mut entered = false;
    assert_eq!(
        captured
            .run_with_inherited_deadline(Some(expired), || {
                entered = true;
                Ok(())
            })
            .unwrap_err()
            .code,
        "IO_ADMISSION_TIMEOUT"
    );
    assert!(!entered);
    assert_eq!(memory.usage(), used);
    drop(captured);
    drop(operation);
    assert_eq!(memory.usage().used, 0);
}
