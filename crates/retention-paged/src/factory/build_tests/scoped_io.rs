use super::*;
use cognivium_resource_governor::{DeviceIoOperationLimits, DeviceIoOperationReceipt};

fn limits(bytes: u64, metadata: u64) -> DeviceIoOperationLimits {
    DeviceIoOperationLimits {
        maximum_admitted_data_bytes: bytes,
        maximum_metadata_operations: metadata,
    }
}

pub(super) fn build_receipt() -> DeviceIoOperationReceipt {
    let fixture = Fixture::new(false, 64 * 1024 * 1024);
    build_receipt_for(fixture)
}

pub(super) fn build_receipt_for(fixture: Fixture) -> DeviceIoOperationReceipt {
    let operation = fixture
        .governor
        .observe_scoped_operation(
            &fixture.memory,
            limits(512 * 1024 * 1024, 100_000),
            fixture.deadline,
        )
        .unwrap();
    let prepared = operation.run(|| fixture.prepare()).unwrap();
    let candidate = operation
        .run(|| prepared.publish_and_open(&fixture.store))
        .unwrap();
    let receipt = operation.seal().unwrap();
    assert!(receipt.completed_read_bytes > 0);
    assert!(receipt.completed_write_bytes >= candidate.manifest().body.total_bytes);
    assert!(receipt.metadata_operations > 0);
    assert_eq!(receipt.completed_unclassified_bytes, 0);
    assert_eq!(receipt.failed_operations, 0);
    assert_eq!(receipt.cancelled_operations, 0);
    assert!(
        fixture
            .verification
            .with_budget(|budget| candidate.opened().provider.verify(budget))
            .unwrap()
            .full_artifact
    );
    assert_eq!(operation.receipt().unwrap(), receipt);
    let memory = fixture.memory.clone();
    drop((candidate, fixture, operation));
    assert_eq!(memory.usage().used, 0);
    receipt
}

#[test]
fn actual_sort_publish_and_final_open_share_one_scope_without_binding_future_reads() {
    build_receipt();
}

#[test]
fn one_operation_less_than_actual_data_or_metadata_work_cannot_return_a_candidate() {
    let reference = build_receipt();
    for metadata_limited in [false, true] {
        let fixture = Fixture::new(false, 64 * 1024 * 1024);
        let limits = if metadata_limited {
            limits(
                reference.admitted_data_bytes,
                reference.metadata_operations - 1,
            )
        } else {
            limits(
                reference.admitted_data_bytes - 1,
                reference.metadata_operations,
            )
        };
        let operation = fixture
            .governor
            .observe_scoped_operation(&fixture.memory, limits, fixture.deadline)
            .unwrap();
        let result = operation.run(|| fixture.prepare()?.publish_and_open(&fixture.store));
        assert!(result.is_err(), "metadata_limited={metadata_limited}");
        let receipt = operation.seal().unwrap();
        assert!(receipt.admitted_data_bytes <= limits.maximum_admitted_data_bytes);
        assert!(receipt.metadata_operations <= limits.maximum_metadata_operations);
        assert!(receipt.completed_read_bytes > 0 && receipt.completed_write_bytes > 0);
        let memory = fixture.memory.clone();
        drop((result, fixture, operation));
        assert_eq!(memory.usage().used, 0);
    }
}

#[test]
fn wrong_device_domain_refuses_before_artifact_publication() {
    let fixture = Fixture::new(false, 64 * 1024 * 1024);
    let other = DeviceIoGovernor::new(fixture.governor.config().clone()).unwrap();
    let operation = other
        .observe_scoped_operation(
            &fixture.memory,
            limits(512 * 1024 * 1024, 100_000),
            fixture.deadline,
        )
        .unwrap();
    assert_eq!(
        operation
            .run(|| fixture.prepare()?.publish_and_open(&fixture.store))
            .unwrap_err()
            .code,
        "IO_OPERATION_DOMAIN"
    );
    assert_eq!(
        operation.seal().unwrap(),
        DeviceIoOperationReceipt::default()
    );
    assert!(!fixture.store.contains(&fixture.seed.key).unwrap());
}
