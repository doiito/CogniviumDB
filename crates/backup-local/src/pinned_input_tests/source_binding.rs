//! Real publication with original per-member accounts and unchanged inputs.
use super::*;
use cognivium_common::Deadline;
use cognivium_resource_governor::{
    DeviceIoGovernor, DeviceIoOperationLimits, IoContext, IoGovernorConfig,
};

fn limits(bytes: u64, metadata: u64) -> DeviceIoOperationLimits {
    DeviceIoOperationLimits {
        maximum_admitted_data_bytes: bytes,
        maximum_metadata_operations: metadata,
    }
}

#[test]
fn each_pinned_and_immutable_member_debits_its_exact_original_readonly_account_once() {
    let root = FailureRoot::new();
    let a = root.path().join("a");
    let b = root.path().join("b");
    fs::write(&a, b"alpha").unwrap();
    fs::write(&b, b"beta").unwrap();
    let output = root.path().join("backup");
    let memory = SharedMemoryBudget::new(64 * 1024);
    let observers = SharedMemoryBudget::new(1024);
    let base = DeviceIoGovernor::new(IoGovernorConfig {
        max_inflight_operations: 1,
        max_inflight_bytes: 16,
        max_request_bytes: 16,
        ..Default::default()
    })
    .unwrap();
    let (a_io, a_observer) = base
        .observe_read_operation(&observers, limits(6, 2), Deadline::unbounded())
        .unwrap();
    let (b_io, b_observer) = base
        .observe_read_operation(&observers, limits(5, 2), Deadline::unbounded())
        .unwrap();
    let calls = Arc::new(Calls::default());
    let mut plan = owned_plan(&memory);
    plan.add_pinned(
        "control".into(),
        descriptor(&a, b"alpha"),
        traced(&a, &output, &calls),
        BackupSourceExtent::Prefix,
    )
    .unwrap();
    plan.add("immutable".into(), descriptor(&b, b"beta"))
        .unwrap();
    plan.bind_source_io("control", &a_io).unwrap();
    plan.bind_source_io("immutable", &b_io).unwrap();
    let io = crate::BackupIo::new(
        base.clone(),
        crate::default_governor().unwrap(),
        IoContext::bulk(),
    );
    crate::publish_with_io(plan, &output, 7, 1, &io, |_| Ok(())).unwrap();
    assert_eq!(fs::read(output.join("control")).unwrap(), b"alpha");
    assert_eq!(fs::read(output.join("immutable")).unwrap(), b"beta");
    for (observer, admitted, completed) in [(&a_observer, 6, 5), (&b_observer, 5, 4)] {
        let receipt = observer.receipt().unwrap();
        assert_eq!(receipt.metadata_operations, 2);
        assert_eq!(receipt.admitted_data_bytes, admitted);
        assert_eq!(receipt.completed_read_bytes, completed);
        assert_eq!(receipt.completed_write_bytes, 0);
    }
    assert_eq!(calls.metadata.load(Ordering::SeqCst), 2);
    assert_eq!(calls.reads.load(Ordering::SeqCst), 1);
    assert_eq!(
        base.snapshot().unwrap().classes[&cognivium_resource_governor::IoClass::Bulk]
            .metadata_admitted_total,
        4
    );
    assert_eq!(memory.usage().used, 0);
    assert_eq!(observers.usage().used, 1024);
}

#[test]
fn original_binding_byte_metadata_and_sealed_refusals_never_reopen_descriptive_path() {
    for mode in 0..3 {
        let root = FailureRoot::new();
        let source = root.path().join("original");
        fs::write(&source, b"original").unwrap();
        let output = root.path().join("backup");
        let memory = SharedMemoryBudget::new(64 * 1024);
        let observers = SharedMemoryBudget::new(512);
        let base = crate::default_governor().unwrap();
        let (original, observer) = base
            .observe_read_operation(
                &observers,
                limits(if mode == 0 { 7 } else { 9 }, if mode == 1 { 1 } else { 2 }),
                Deadline::unbounded(),
            )
            .unwrap();
        let calls = Arc::new(Calls::default());
        let mut plan = owned_plan(&memory);
        plan.add_pinned(
            "data".into(),
            descriptor(&root.path().join("never-existed"), b"original"),
            traced(&source, &output, &calls),
            BackupSourceExtent::Prefix,
        )
        .unwrap();
        plan.bind_source_io("data", &original).unwrap();
        if mode == 2 {
            observer.seal().unwrap();
        }
        let io = crate::BackupIo::new(base, crate::default_governor().unwrap(), IoContext::bulk());
        let error = crate::publish_with_io(plan, &output, 7, 1, &io, |_| {
            panic!("refused source reached semantic validation")
        })
        .unwrap_err();
        assert!(error.code.starts_with("IO_OPERATION_"), "{error:?}");
        assert_eq!(calls.reads.load(Ordering::SeqCst), 0);
        assert_eq!(
            calls.metadata.load(Ordering::SeqCst),
            if mode == 0 {
                2
            } else if mode == 1 {
                1
            } else {
                0
            }
        );
        assert!(!output.join(crate::MANIFEST).exists());
        assert_eq!(memory.usage().used, 0);
        assert_eq!(
            io.destination().snapshot().unwrap().capacity.reserved_bytes,
            0
        );
    }
}

#[test]
fn binding_cannot_replace_explicit_scoped_or_foreign_domain_caller() {
    for mode in 0..3 {
        let root = FailureRoot::new();
        let source = root.path().join("source");
        fs::write(&source, b"original").unwrap();
        let output = root.path().join("backup");
        let memory = SharedMemoryBudget::new(64 * 1024);
        let observers = SharedMemoryBudget::new(1024);
        let base = crate::default_governor().unwrap();
        let (original, _) = base
            .observe_read_operation(&observers, limits(9, 2), Deadline::unbounded())
            .unwrap();
        let calls = Arc::new(Calls::default());
        let mut plan = owned_plan(&memory);
        plan.add_pinned(
            "data".into(),
            descriptor(&source, b"original"),
            traced(&source, &output, &calls),
            BackupSourceExtent::Prefix,
        )
        .unwrap();
        plan.bind_source_io("data", &original).unwrap();
        let destination = crate::default_governor().unwrap();
        let error = if mode == 0 {
            let (caller, _) = base
                .observe_read_operation(&observers, limits(9, 2), Deadline::unbounded())
                .unwrap();
            crate::publish_with_io(
                plan,
                &output,
                7,
                1,
                &crate::BackupIo::new(caller, destination, IoContext::bulk()),
                |_| Ok(()),
            )
            .unwrap_err()
        } else if mode == 1 {
            let scope = base
                .observe_scoped_read_operation(&observers, limits(9, 2), Deadline::unbounded())
                .unwrap();
            scope
                .run(|| {
                    crate::publish_with_io(
                        plan,
                        &output,
                        7,
                        1,
                        &crate::BackupIo::new(base.clone(), destination, IoContext::bulk()),
                        |_| Ok(()),
                    )
                })
                .unwrap_err()
        } else {
            crate::publish_with_io(
                plan,
                &output,
                7,
                1,
                &crate::BackupIo::new(
                    crate::default_governor().unwrap(),
                    destination,
                    IoContext::bulk(),
                ),
                |_| Ok(()),
            )
            .unwrap_err()
        };
        assert_eq!(
            error.code,
            if mode == 2 {
                "IO_OPERATION_DOMAIN"
            } else {
                "IO_OPERATION_CONFLICT"
            }
        );
        assert_eq!(calls.metadata.load(Ordering::SeqCst), 0);
        assert_eq!(calls.reads.load(Ordering::SeqCst), 0);
        assert!(!output.exists());
        assert_eq!(memory.usage().used, 0);
    }
}

#[test]
fn parent_refusal_keeps_prior_bindings_and_exact_retry_without_account_refill() {
    let root = FailureRoot::new();
    let source = root.path().join("source");
    fs::write(&source, b"original").unwrap();
    let output = root.path().join("backup");
    let memory = SharedMemoryBudget::new(64 * 1024);
    let observers = SharedMemoryBudget::new(512);
    let base = crate::default_governor().unwrap();
    let (original, observer) = base
        .observe_read_operation(&observers, limits(18, 4), Deadline::unbounded())
        .unwrap();
    let mut plan = owned_plan(&memory);
    for name in ["a", "bb"] {
        plan.add(name.into(), descriptor(&source, b"original"))
            .unwrap();
    }
    let before = memory.usage().used;
    let full = memory.reserve(memory.usage().limit - before - 1).unwrap();
    assert_eq!(
        plan.bind_source_io("a", &original).unwrap_err().code,
        "MEMORY_BUDGET_EXCEEDED"
    );
    drop(full);
    assert_eq!(memory.usage().used, before);
    plan.bind_source_io("a", &original).unwrap();
    let before = memory.usage().used;
    assert!(plan.bind_source_io("a", &original).is_err());
    assert!(plan.bind_source_io("absent", &original).is_err());
    assert_eq!(memory.usage().used, before);
    let full = memory.reserve(memory.usage().limit - before - 1).unwrap();
    assert_eq!(
        plan.bind_source_io("bb", &original).unwrap_err().code,
        "MEMORY_BUDGET_EXCEEDED"
    );
    drop(full);
    assert_eq!(memory.usage().used, before);
    plan.bind_source_io("bb", &original).unwrap();
    crate::publish_with_io(
        plan,
        &output,
        7,
        1,
        &crate::BackupIo::new(base, crate::default_governor().unwrap(), IoContext::bulk()),
        |_| Ok(()),
    )
    .unwrap();
    let receipt = observer.receipt().unwrap();
    assert_eq!(receipt.admitted_data_bytes, 18);
    assert_eq!(receipt.completed_read_bytes, 16);
    assert_eq!(receipt.metadata_operations, 4);
    assert_eq!(memory.usage().used, 0);
}
