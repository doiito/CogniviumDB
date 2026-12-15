//! Original physical task and actual encrypted append, without phase injection.
use super::*;
use crate::engine::encrypted_index_commit::{
    EncryptedCommitCoordinator, RetentionSwitchVisibility,
};
use cognivium_common::Deadline;

fn coordinator(f: &Fixture) -> EncryptedCommitCoordinator {
    EncryptedCommitCoordinator::default().with_retention_switch_visibility(
        RetentionSwitchVisibility::new_shared(&f.catalog).unwrap(),
    )
}

#[test]
fn actual_original_head_and_expired_endpoint_refuse_without_wal_io_then_new_request_retries() {
    let _physical = crate::engine::test_native_admission::physical_permit();
    let f = Fixture::new();
    let coordinator = coordinator(&f);
    let before = f.io.snapshot().unwrap();
    for wrong_head in [true, false] {
        let mut permit = coordinator.begin_retention_switch_visibility().unwrap();
        let mut task = f.slot.reserve(0, &f.work).unwrap();
        let used = f.work.usage().used;
        let deadline = if wrong_head {
            Deadline::unbounded()
        } else {
            Deadline::after(std::time::Duration::ZERO)
        };
        let result = task.run(|wal| {
            permit
                .persist_original_wal(wal, u64::from(wrong_head), b"original", None, deadline)
                .map(|_| ())
        });
        if wrong_head {
            assert!(matches!(result, Err(Error::Conflict(_))));
        } else {
            assert!(matches!(result, Err(Error::DeadlineExceeded)));
        }
        assert_eq!(f.slot.head(), 0);
        assert!(!f.slot.is_fenced());
        assert_eq!(f.work.usage().used, used);
        assert_eq!(f.io.snapshot().unwrap(), before);
        assert!(coordinator.require_healthy().is_err());
        drop((task, permit));
        coordinator.require_healthy().unwrap();
        assert_eq!(f.work.usage().used, 0);
    }
    // Real pre-sealer capacity and queue refusals execute after Writing.
    for queue in [false, true] {
        use cognivium_resource_governor::IoRequest;
        let context = IoContext::commit_recovery();
        let capacity = (!queue).then(|| f.io.reserve_capacity(u64::MAX, u64::MAX, 0).unwrap());
        let blocked: Vec<_> = if queue {
            (0..f.io.config().max_inflight_operations)
                .map(|_| {
                    f.io.acquire_default(IoRequest::metadata(context.class, context.workload))
                        .unwrap()
                })
                .collect()
        } else {
            Vec::new()
        };
        let mut permit = coordinator.begin_retention_switch_visibility().unwrap();
        let mut task = f.slot.reserve(0, &f.work).unwrap();
        let deadline = Deadline::after(std::time::Duration::from_millis(200));
        let result = task.run(|wal| {
            permit
                .persist_original_wal(wal, 0, b"original", None, deadline)
                .map(|_| ())
        });
        if queue {
            assert!(matches!(result, Err(Error::DeadlineExceeded)));
            assert!(deadline.check().is_err());
        } else {
            assert!(
                matches!(result, Err(Error::Backpressure {ref code, ..}) if code=="DEVICE_CAPACITY")
            );
        }
        coordinator.require_healthy().unwrap();
        assert!(!f.slot.is_fenced());
        assert_eq!(f.slot.head(), 0);
        drop((task, permit, capacity, blocked));
        assert_eq!(f.work.usage().used, 0);
        coordinator.require_healthy().unwrap();
    }
    // A separate new request uses the unchanged original head, not a renewed
    // endpoint on either refused request. No replacement account is created.
    let mut permit = coordinator.begin_retention_switch_visibility().unwrap();
    let mut task = f.slot.reserve(0, &f.work).unwrap();
    let baseline = f.work.usage().used;
    let competing = f.work.reserve(f.work.usage().limit - baseline).unwrap();
    task.run(|wal| {
        permit
            .persist_original_wal(wal, 0, b"original", None, Deadline::unbounded())
            .map(|seq| assert_eq!(seq, 1))
    })
    .unwrap();
    assert_eq!(f.work.usage().used, f.work.usage().limit);
    task.complete(&f.slot, |_| Ok(())).unwrap();
    drop((competing, task, permit));
    assert_eq!(f.work.usage().used, 0);
    assert!(coordinator.is_fenced());
}

#[test]
fn actual_original_segment_full_refusal_cancels_only_unwritten_visibility_and_can_rotate() {
    let _physical = crate::engine::test_native_admission::physical_permit();
    let root = Root::new();
    let io = governor();
    let provider = Arc::new(FakeProvider::default());
    let mut resource = resources(io.clone(), provider.clone(), DATABASE_ID);
    resource.wal_config.segment_bytes = 64 * 1024;
    let bootstrap = EncryptedBootstrap::open_empty(root.path(), resource).unwrap();
    let EncryptedBootstrap {
        wal,
        _lock: mut lock,
        storage,
        artifact_store,
    } = bootstrap;
    drop((storage, artifact_store));
    let catalog = SharedMemoryBudget::new(16 * 1024 * 1024);
    let slot = WalOwnerSlot::new(wal, &catalog, &mut lock).unwrap();
    let f = Fixture {
        slot,
        lock,
        io,
        provider,
        catalog,
        work: SharedMemoryBudget::new(1024 * 1024),
        root,
    };
    let coordinator = coordinator(&f);
    let payload = vec![17; 64 * 1024];
    // The fixture deliberately fills the real original current segment.
    f.slot
        .access()
        .unwrap()
        .append_without_rotation(&payload)
        .unwrap();
    let before = f.io.snapshot().unwrap();
    let generates = f.provider.generates.load(Ordering::SeqCst);
    let mut permit = coordinator.begin_retention_switch_visibility().unwrap();
    let mut task = f.slot.reserve(1, &f.work).unwrap();
    let result = task.run(|wal| {
        permit
            .persist_original_wal(wal, 1, &payload, None, Deadline::unbounded())
            .map(|_| ())
    });
    assert!(
        matches!(result, Err(Error::Backpressure {ref code, ..}) if code=="WAL_ROTATION_REQUIRED")
    );
    // Cancellation is performed only by that actual producer outcome.
    coordinator.require_healthy().unwrap();
    assert!(!f.slot.is_fenced());
    assert_eq!(f.slot.head(), 1);
    assert_eq!(f.io.snapshot().unwrap(), before);
    assert_eq!(f.provider.generates.load(Ordering::SeqCst), generates);
    assert!(f.slot.reserve(1, &f.work).is_err());
    drop((task, permit));
    let ready = f
        .slot
        .access()
        .unwrap()
        .capture_append_rotation(payload.len())
        .unwrap()
        .unwrap()
        .prepare()
        .unwrap()
        .authenticate_parent()
        .unwrap();
    let mut permit = coordinator.begin_retention_switch_visibility().unwrap();
    let mut task = f.slot.reserve(1, &f.work).unwrap();
    task.run(|wal| {
        permit
            .persist_original_wal(
                wal,
                1,
                &payload,
                Some(Box::new(ready)),
                Deadline::unbounded(),
            )
            .map(|seq| assert_eq!(seq, 2))
    })
    .unwrap();
    task.complete(&f.slot, |_| Ok(())).unwrap();
    drop((task, permit));
    assert!(coordinator.is_fenced());
    assert_eq!(f.slot.head(), 2);
    assert_eq!(f.work.usage().used, 0);
}

#[test]
fn actual_durable_wal_receipt_keeps_root_pending_until_unfinished_owner_drop_fences() {
    let _physical = crate::engine::test_native_admission::physical_permit();
    let f = Fixture::new();
    let coordinator = coordinator(&f);
    let mut permit = coordinator.begin_retention_switch_visibility().unwrap();
    let mut task = f.slot.reserve(0, &f.work).unwrap();
    let payload = b"actual-retention-control-wal";
    task.run(|wal| {
        permit
            .persist_original_wal(wal, 0, payload, None, Deadline::unbounded())
            .map(|seq| assert_eq!(seq, 1))
    })
    .unwrap();
    assert_eq!(f.slot.head(), 0);
    assert!(
        matches!(coordinator.require_healthy(), Err(Error::Backpressure {code, ..}) if code=="ENCRYPTED_RETENTION_SWITCH_PENDING")
    );
    // Completion of the physical task cannot acknowledge a lifecycle switch.
    task.complete(&f.slot, |wal| {
        assert_eq!(wal.head(), 1);
        Ok(())
    })
    .unwrap();
    assert_eq!(f.slot.head(), 1);
    assert!(coordinator.require_healthy().is_err());
    drop((task, permit));
    assert!(coordinator.is_fenced());
    assert_eq!(f.work.usage().used, 0);
    reopen(f, 1, Some(payload));
}

#[test]
fn actual_exhausted_original_io_scope_does_not_become_safe_cancellation() {
    let _physical = crate::engine::test_native_admission::physical_permit();
    use cognivium_resource_governor::DeviceIoOperationLimits;
    let f = Fixture::new();
    let coordinator = coordinator(&f);
    let mut permit = coordinator.begin_retention_switch_visibility().unwrap();
    let mut task = f.slot.reserve(0, &f.work).unwrap();
    let deadline = Deadline::after(std::time::Duration::from_secs(30));
    let io =
        f.io.observe_scoped_operation(
            &f.work,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 1,
                maximum_metadata_operations: 1,
            },
            deadline,
        )
        .unwrap();
    let failed = crate::engine::retention_runtime::run_operation(&io, || {
        task.run(|wal| {
            permit
                .persist_original_wal(wal, 0, b"not-enough-original-io", None, deadline)
                .map(|_| ())
        })
    });
    assert!(
        matches!(failed, Err(Error::RecoveryRequired { .. })),
        "{failed:?}"
    );
    assert!(deadline.check().is_ok());
    let receipt = io.receipt().unwrap();
    assert_eq!(receipt.completed_write_bytes, 0);
    assert!(receipt.metadata_operations <= 1);
    drop((io, task, permit));
    assert!(coordinator.is_fenced());
    assert!(f.slot.is_fenced());
    assert_eq!(f.work.usage().used, 0);
    reopen(f, 0, None);
}

fn reopen(
    f: Fixture,
    expected: u64,
    payload: Option<&[u8]>,
) -> cognivium_wal::EncryptedWalRecoveryCoverage {
    let Fixture {
        slot,
        lock,
        io,
        provider,
        catalog,
        work,
        root,
    } = f;
    drop((slot, lock));
    assert_eq!(work.usage().used, 0);
    // The still-live coordinator may retain its original fixed visibility fee.
    let mut seen = 0;
    let (wal, coverage) = EncryptedWalRuntime::open_existing_with_resources(
        root.path(),
        resources(io, provider, DATABASE_ID).wal_resources(),
        |frame| {
            seen += 1;
            if let Some(payload) = payload {
                assert_eq!(frame.payload, payload);
            }
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(wal.head(), expected);
    assert_eq!(coverage.recovered_head, expected);
    assert_eq!(seen, expected);
    assert_eq!(
        wal.unresolved_commits().len(),
        usize::from(coverage.recovered_head > coverage.witnessed_head)
    );
    assert!(!wal.is_fenced());
    drop((wal, catalog));
    coverage
}

#[cfg(feature = "fault-injection")]
#[test]
fn actual_record_and_witness_errors_or_unwind_fence_both_owners_until_authenticated_reopen() {
    let _physical = crate::engine::test_native_admission::physical_permit();
    use cognivium_wal::{FaultAction, FaultPoint};
    for point in [
        FaultPoint::V4RecordWritten,
        FaultPoint::V4RecordFileSynced,
        FaultPoint::V4WitnessFrameSynced,
        FaultPoint::V4RecordBeforeInstall,
    ] {
        for panic in [false, true] {
            let f = Fixture::new();
            let coordinator = coordinator(&f);
            let hooks = f.slot.access().unwrap().fault_controller();
            hooks
                .arm(
                    point,
                    1,
                    if panic {
                        FaultAction::Panic
                    } else {
                        FaultAction::Error
                    },
                )
                .unwrap();
            let mut permit = coordinator.begin_retention_switch_visibility().unwrap();
            let mut task = f.slot.reserve(0, &f.work).unwrap();
            let failed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                task.run(|wal| {
                    permit
                        .persist_original_wal(
                            wal,
                            0,
                            b"uncertain-record",
                            None,
                            Deadline::unbounded(),
                        )
                        .map(|_| ())
                })
            }));
            assert!(hooks.was_triggered());
            if panic {
                assert!(failed.is_err());
            } else {
                assert!(matches!(
                    failed.unwrap(),
                    Err(Error::RecoveryRequired { .. })
                ));
            }
            drop((task, permit));
            assert!(coordinator.is_fenced(), "{point:?}/{panic}");
            assert!(f.slot.is_fenced(), "{point:?}/{panic}");
            assert_eq!(f.work.usage().used, 0);
            let witnessed = u64::from(matches!(
                point,
                FaultPoint::V4WitnessFrameSynced | FaultPoint::V4RecordBeforeInstall
            ));
            // Every selected marker follows the complete record write. This
            // in-process failure is not power loss: authenticated reopen keeps
            // that exact record, recording an unwitnessed one as unresolved.
            let coverage = reopen(f, 1, Some(b"uncertain-record"));
            assert_eq!(coverage.witnessed_head, witnessed, "{point:?}/{panic}");
            assert_eq!(coverage.discarded_partial_bytes, 0, "{point:?}/{panic}");
        }
    }
}
