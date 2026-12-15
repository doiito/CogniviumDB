use cognivium_common::SharedResourceBudget;
use cognivium_resource_governor::{DeviceIoOperationLimits, DeviceIoOperationReceipt};
use cognivium_retention_api::RetentionTable;

use super::*;

fn work(memory: &SharedMemoryBudget, units: usize) -> SharedResourceBudget {
    SharedResourceBudget::new(ResourceBudget::new(units, 0, Deadline::unbounded()), memory).unwrap()
}

#[test]
fn retention_replay_preflight_is_read_only_for_resident_and_checkpointed_source() {
    for checkpointed in [false, true] {
        let directory = persistent_directory();
        let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
        db.upsert_resource(
            "tenant",
            "artifact",
            &artifact_request("artifact", Some(5_000)),
        )
        .unwrap();
        if checkpointed {
            db.checkpoint().unwrap();
        }
        let memory = SharedMemoryBudget::new(16 * 1024 * 1024);
        let budget = work(&memory, 2);
        let source = capture_authority_retention_source(
            &db.storage,
            1,
            &memory,
            Deadline::unbounded(),
            budget.clone(),
        )
        .unwrap();
        let operation = db
            .resource_governor
            .device_io()
            .observe_scoped_operation(
                &memory,
                DeviceIoOperationLimits {
                    maximum_admitted_data_bytes: 64 * 1024 * 1024,
                    maximum_metadata_operations: 100_000,
                },
                Deadline::unbounded(),
            )
            .unwrap();
        let before = budget.snapshot().unwrap();
        assert_eq!(before.remaining_candidates, 1);
        operation
            .run(|| source.preflight_replay(Deadline::unbounded()))
            .unwrap();
        assert_eq!(budget.snapshot().unwrap(), before);
        // A successful lower-bound check is not a lease or the full plan.
        assert_eq!(
            operation
                .run(|| source.scan_table(
                    RetentionTable::Schedule,
                    Deadline::unbounded(),
                    &mut |_| panic!("denied scan emitted"),
                ))
                .unwrap_err()
                .code,
            "BUDGET_EXCEEDED"
        );
        assert_eq!(budget.snapshot().unwrap(), before);
        budget
            .with_budget(|budget| budget.consume_candidates(1))
            .unwrap();
        let exhausted = budget.snapshot().unwrap();
        assert_eq!(
            operation
                .run(|| source.preflight_replay(Deadline::unbounded()))
                .unwrap_err()
                .code,
            "BUDGET_EXCEEDED"
        );
        assert_eq!(budget.snapshot().unwrap(), exhausted);
        assert_eq!(
            operation.seal().unwrap(),
            DeviceIoOperationReceipt::default()
        );
        drop((source, budget, operation));
        assert_eq!(memory.usage().used, 0);
    }
}

#[test]
fn retention_source_work_bounds_resident_and_checkpointed_scans_without_output() {
    for checkpointed in [false, true] {
        let directory = persistent_directory();
        let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
        for version in 0..3 {
            let mut request = artifact_request("no-expiry", None);
            if let ResourcePayload::Artifact {
                retention_class, ..
            } = &mut request.payload
            {
                *retention_class = None;
            }
            request.expected_version = (version > 0).then_some(version);
            db.upsert_resource("tenant", &format!("history-{version}"), &request)
                .unwrap();
        }
        if checkpointed {
            db.checkpoint().unwrap();
        }
        let memory = SharedMemoryBudget::new(16 * 1024 * 1024);
        let budget = work(&memory, 10_000);
        let operation = db
            .resource_governor
            .device_io()
            .observe_scoped_operation(
                &memory,
                DeviceIoOperationLimits {
                    maximum_admitted_data_bytes: 64 * 1024 * 1024,
                    maximum_metadata_operations: 100_000,
                },
                Deadline::unbounded(),
            )
            .unwrap();
        let source = operation
            .run(|| {
                capture_authority_retention_source(
                    &db.storage,
                    3,
                    &memory,
                    Deadline::unbounded(),
                    budget.clone(),
                )
            })
            .unwrap();
        assert_eq!(budget.snapshot().unwrap().remaining_candidates, 9_999);
        operation
            .run(|| {
                source.scan_table(RetentionTable::Schedule, Deadline::unbounded(), &mut |_| {
                    panic!("no expiry projection")
                })
            })
            .unwrap();
        let before = budget.snapshot().unwrap().remaining_candidates;
        let one_scan = 9_999 - before;
        assert!(
            one_scan > 3,
            "source accounting must include more than three final resources"
        );
        operation
            .run(|| source.scan_all(Deadline::unbounded(), &mut |_| panic!("empty generation")))
            .unwrap();
        assert_eq!(
            before - budget.snapshot().unwrap().remaining_candidates,
            3 * one_scan
        );
        let receipt = operation.seal().unwrap();
        if !checkpointed {
            assert_eq!(receipt, DeviceIoOperationReceipt::default());
        }
        let denied = work(&memory, one_scan);
        let denied_source = capture_authority_retention_source(
            &db.storage,
            3,
            &memory,
            Deadline::unbounded(),
            denied.clone(),
        )
        .unwrap();
        assert_eq!(
            denied_source
                .scan_table(
                    RetentionTable::Schedule,
                    Deadline::unbounded(),
                    &mut |_| panic!("denied before output")
                )
                .unwrap_err()
                .code,
            "BUDGET_EXCEEDED"
        );
        assert_eq!(
            denied.snapshot().unwrap().remaining_candidates,
            one_scan - 1
        );
        let exact = work(&memory, one_scan + 1);
        let exact_source = capture_authority_retention_source(
            &db.storage,
            3,
            &memory,
            Deadline::unbounded(),
            exact.clone(),
        )
        .unwrap();
        exact_source
            .scan_table(RetentionTable::Schedule, Deadline::unbounded(), &mut |_| {
                panic!("empty")
            })
            .unwrap();
        assert_eq!(exact.snapshot().unwrap().remaining_candidates, 0);
        assert_eq!(
            exact_source
                .clone()
                .scan_table(RetentionTable::Chunk, Deadline::unbounded(), &mut |_| Ok(
                    true
                ))
                .unwrap_err()
                .code,
            "BUDGET_EXCEEDED"
        );
        drop((
            source,
            budget,
            operation,
            denied,
            denied_source,
            exact,
            exact_source,
        ));
        assert_eq!(memory.usage().used, 0);
    }
}

#[test]
fn retention_profile_and_replay_share_one_fixed_source_work_account() {
    let directory = persistent_directory();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    db.upsert_resource(
        "tenant",
        "artifact",
        &artifact_request("artifact", Some(5_000)),
    )
    .unwrap();
    let memory = SharedMemoryBudget::new(16 * 1024 * 1024);
    let reference = work(&memory, 10_000);
    let source = capture_authority_retention_source(
        &db.storage,
        1,
        &memory,
        Deadline::unbounded(),
        reference.clone(),
    )
    .unwrap();
    let profiled = cognivium_retention_paged::build::profile_retention_generation_source(
        source,
        &memory,
        Deadline::unbounded(),
    )
    .unwrap();
    assert_eq!(profiled.tables.schedule.shape().records, 1);
    let profile_units = 10_000 - reference.snapshot().unwrap().remaining_candidates;
    let before = reference.snapshot().unwrap().remaining_candidates;
    assert_eq!(collect(&profiled.tables.schedule).len(), 1);
    assert!(reference.snapshot().unwrap().remaining_candidates < before);
    drop((profiled, reference));
    assert_eq!(memory.usage().used, 0);
    let exact = work(&memory, profile_units);
    let source = capture_authority_retention_source(
        &db.storage,
        1,
        &memory,
        Deadline::unbounded(),
        exact.clone(),
    )
    .unwrap();
    let profiled = cognivium_retention_paged::build::profile_retention_generation_source(
        source,
        &memory,
        Deadline::unbounded(),
    )
    .unwrap();
    assert_eq!(exact.snapshot().unwrap().remaining_candidates, 0);
    assert_eq!(
        profiled
            .tables
            .schedule
            .records()
            .scan(Deadline::unbounded(), &mut |_| panic!(
                "no refreshed allowance"
            ))
            .unwrap_err()
            .code,
        "BUDGET_EXCEEDED"
    );
    drop((profiled, exact));
    assert_eq!(memory.usage().used, 0);
}
