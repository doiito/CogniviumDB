use std::time::Duration;

use cognivium_common::Deadline;
use cognivium_resource_governor::{DeviceIoOperationLimits, IoContext};

use super::*;

#[test]
fn pinned_metadata_and_bytes_debit_the_original_source_operation_only() {
    let root = FailureRoot::new();
    let source = root.path().join("source");
    fs::write(&source, b"original").unwrap();
    let output = root.path().join("backup");
    let memory = SharedMemoryBudget::new(64 * 1024);
    let calls = Arc::new(Calls::default());
    let mut plan = owned_plan(&memory);
    plan.add_pinned(
        "data".into(),
        descriptor(&source, b"original"),
        traced(&source, &output, &calls),
        BackupSourceExtent::Prefix,
    )
    .unwrap();
    let governor = crate::default_governor().unwrap();
    let (source_io, source_observer) = governor
        .observe_operation(
            &memory,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 9,
                maximum_metadata_operations: 2,
            },
            Deadline::after(Duration::from_secs(5)),
        )
        .unwrap();
    let destination = crate::default_governor().unwrap();
    let io = crate::BackupIo::new(source_io, destination.clone(), IoContext::bulk());
    crate::publish_with_io(plan, &output, 7, 1, &io, |_| Ok(())).unwrap();
    let receipt = source_observer.receipt().unwrap();
    assert_eq!(receipt.metadata_operations, 2);
    assert_eq!(receipt.admitted_data_bytes, 9);
    assert_eq!(receipt.completed_read_bytes, 8);
    assert_eq!(receipt.completed_write_bytes, 0);
    assert_eq!(calls.metadata.load(Ordering::SeqCst), 2);
    assert_eq!(calls.reads.load(Ordering::SeqCst), 1);
    assert_eq!(destination.snapshot().unwrap().capacity.reserved_bytes, 0);
    drop(io);
    drop(source_observer);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn original_metadata_byte_and_deadline_refusals_never_bypass_the_account() {
    for mode in 0..3 {
        let root = FailureRoot::new();
        let source = root.path().join("source");
        fs::write(&source, b"original").unwrap();
        let output = root.path().join("backup");
        let memory = SharedMemoryBudget::new(64 * 1024);
        let calls = Arc::new(Calls::default());
        let mut plan = owned_plan(&memory);
        plan.add_pinned(
            "data".into(),
            descriptor(&source, b"original"),
            traced(&source, &output, &calls),
            BackupSourceExtent::Prefix,
        )
        .unwrap();
        let deadline = Deadline::after(Duration::from_secs(5));
        let governor = crate::default_governor().unwrap();
        let (source_io, observer) = governor
            .observe_operation(
                &memory,
                DeviceIoOperationLimits {
                    maximum_admitted_data_bytes: if mode == 1 { 7 } else { 9 },
                    maximum_metadata_operations: if mode == 0 { 1 } else { 2 },
                },
                deadline,
            )
            .unwrap();
        if mode == 2 {
            while deadline.check().is_ok() {
                std::thread::yield_now();
            }
        }
        let io = crate::BackupIo::new(
            source_io,
            crate::default_governor().unwrap(),
            IoContext::bulk(),
        );
        let error = crate::publish_with_io(plan, &output, 7, 1, &io, |_| {
            panic!("refused source reached verifier")
        })
        .unwrap_err();
        assert!(error.code.starts_with("IO_OPERATION_"), "{error:?}");
        assert_eq!(calls.reads.load(Ordering::SeqCst), 0);
        assert_eq!(
            calls.metadata.load(Ordering::SeqCst),
            if mode == 2 {
                0
            } else if mode == 0 {
                1
            } else {
                2
            }
        );
        assert_eq!(calls.dropped.load(Ordering::SeqCst), 1);
        assert!(!output.join(crate::MANIFEST).exists());
        let receipt = observer.receipt().unwrap();
        assert_eq!(receipt.completed_read_bytes, 0);
        drop(io);
        drop(observer);
        assert_eq!(memory.usage().used, 0);
    }
}
