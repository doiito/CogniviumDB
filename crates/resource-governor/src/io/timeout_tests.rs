use super::*;

fn governor() -> DeviceIoGovernor {
    DeviceIoGovernor::new(IoGovernorConfig {
        max_inflight_operations: 1,
        max_inflight_bytes: 4,
        max_request_bytes: 4,
        default_wait_millis: 1,
        ..Default::default()
    })
    .unwrap()
}

#[test]
fn expired_uncontended_admission_counts_once_without_queue_underflow() {
    for class in IoClass::ALL {
        for request in [
            IoRequest::read(class, WorkloadId(1), 4),
            IoRequest::metadata(class, WorkloadId(1)),
        ] {
            let governor = governor();
            let error = governor
                .acquire(request, Deadline::after(Duration::ZERO))
                .unwrap_err();
            assert_eq!(error.code, "IO_ADMISSION_TIMEOUT");
            assert!(error.retryable);
            let snapshot = governor.snapshot().unwrap();
            let counters = &snapshot.classes[&class];
            assert_eq!(counters.timed_out_total, 1);
            assert_eq!(counters.admitted_total, 0);
            assert_eq!(counters.cancelled_total, 0);
            assert_eq!(snapshot.inflight_operations, 0);
            assert_eq!(snapshot.inflight_bytes, 0);
            assert!(
                snapshot
                    .classes
                    .values()
                    .all(|counters| counters.queued == 0)
            );
            assert_eq!(governor.0.counters.queued(), 0);

            governor
                .acquire(request, Deadline::unbounded())
                .unwrap()
                .finish(request.bytes, IoOutcome::Success)
                .unwrap();
            let snapshot = governor.snapshot().unwrap();
            assert_eq!(snapshot.classes[&class].timed_out_total, 1);
            assert_eq!(snapshot.classes[&class].completed_total, 1);
            assert_eq!(snapshot.inflight_operations, 0);
        }
    }
}

#[test]
fn expired_one_millisecond_deadline_rejects_even_with_free_capacity() {
    let governor = governor();
    let deadline = Deadline::after(Duration::from_millis(governor.config().default_wait_millis));
    // Model preemption after acquire_default creates its deadline. This
    // protocol waits for actual expiry, never assumes sub-ms scheduling.
    while deadline.check().is_ok() {
        std::thread::yield_now();
    }
    let request = IoRequest::metadata(IoClass::Maintenance, WorkloadId(1));
    assert_eq!(
        governor.acquire(request, deadline).unwrap_err().code,
        "IO_ADMISSION_TIMEOUT"
    );
    let snapshot = governor.snapshot().unwrap();
    assert_eq!(snapshot.classes[&IoClass::Maintenance].timed_out_total, 1);
    assert_eq!(snapshot.classes[&IoClass::Maintenance].admitted_total, 0);
    assert_eq!(snapshot.inflight_operations, 0);
    assert_eq!(governor.0.counters.queued(), 0);
}

#[test]
fn expiry_preserves_another_workloads_queue_reservation() {
    let governor = governor();
    let held = governor
        .acquire(
            IoRequest::metadata(IoClass::Interactive, WorkloadId(1)),
            Deadline::unbounded(),
        )
        .unwrap();
    // Queue-slot ownership exists before waiter registration (ADR-0375).
    assert!(governor.0.counters.begin_queue(IoClass::Bulk, 1));
    let error = governor
        .acquire(
            IoRequest::metadata(IoClass::Maintenance, WorkloadId(2)),
            Deadline::after(Duration::ZERO),
        )
        .unwrap_err();
    assert_eq!(error.code, "IO_ADMISSION_TIMEOUT");
    let snapshot = governor.snapshot().unwrap();
    assert_eq!(snapshot.classes[&IoClass::Bulk].queued, 1);
    assert_eq!(snapshot.classes[&IoClass::Bulk].timed_out_total, 0);
    assert_eq!(snapshot.classes[&IoClass::Maintenance].queued, 0);
    assert_eq!(snapshot.classes[&IoClass::Maintenance].timed_out_total, 1);
    assert_eq!(snapshot.inflight_operations, 1);
    assert_eq!(governor.0.counters.queued(), 1);
    governor.0.counters.leave_queue(IoClass::Bulk);
    drop(held);
    assert_eq!(governor.0.counters.queued(), 0);
    assert_eq!(governor.snapshot().unwrap().inflight_operations, 0);
}

fn reserve_before_handoff(governor: &DeviceIoGovernor, request: IoRequest) {
    assert!(
        governor
            .0
            .counters
            .try_reserve(governor.config(), request.bytes)
    );
    governor
        .0
        .counters
        .record_admission(request.class, request.kind, request.bytes, 0);
}

#[test]
fn late_handoff_counts_timeout_and_cancel_but_never_completion() {
    for class in IoClass::ALL {
        for request in [
            IoRequest::read(class, WorkloadId(1), 4),
            IoRequest::metadata(class, WorkloadId(1)),
        ] {
            let governor = governor();
            // Exercise the shared delivery boundary after its actual atomic
            // reservation/admission, without a wall-time or race assumption.
            reserve_before_handoff(&governor, request);
            let error = governor
                .finish_admission(request, Deadline::after(Duration::ZERO), None)
                .unwrap_err();
            assert_eq!(error.code, "IO_ADMISSION_TIMEOUT");
            let snapshot = governor.snapshot().unwrap();
            let counters = &snapshot.classes[&class];
            assert_eq!(counters.admitted_total, 1);
            assert_eq!(counters.timed_out_total, 1);
            assert_eq!(counters.cancelled_total, 1);
            assert_eq!(counters.completed_total, 0);
            assert_eq!(counters.failed_total, 0);
            assert_eq!(counters.queued, 0);
            assert_eq!(snapshot.inflight_operations, 0);
            assert_eq!(snapshot.inflight_bytes, 0);
            governor
                .acquire(request, Deadline::unbounded())
                .unwrap()
                .finish(request.bytes, IoOutcome::Success)
                .unwrap();
            assert_eq!(governor.snapshot().unwrap().inflight_operations, 0);
        }
    }
}

#[test]
fn late_handoff_refunds_the_original_observer_without_refilling_its_cap() {
    let request = IoRequest::read(IoClass::Maintenance, WorkloadId(1), 4);
    let parent = SharedMemoryBudget::new(OPERATION_OBSERVER_MEMORY_BYTES);
    let device = governor();
    let (bound, observer) = device
        .observe_operation(
            &parent,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 4,
                maximum_metadata_operations: 1,
            },
            Deadline::unbounded(),
        )
        .unwrap();
    let ticket = observer.reserve(request).unwrap();
    reserve_before_handoff(&bound, request);
    assert_eq!(
        bound
            .finish_admission(request, Deadline::after(Duration::ZERO), Some(ticket))
            .unwrap_err()
            .code,
        "IO_ADMISSION_TIMEOUT"
    );
    assert_eq!(
        observer.receipt().unwrap(),
        DeviceIoOperationReceipt::default()
    );
    bound
        .acquire(request, Deadline::unbounded())
        .unwrap()
        .finish(4, IoOutcome::Success)
        .unwrap();
    assert_eq!(observer.receipt().unwrap().completed_read_bytes, 4);
    assert_eq!(
        bound
            .acquire(request, Deadline::unbounded())
            .unwrap_err()
            .code,
        "IO_OPERATION_LIMIT"
    );
    assert_eq!(observer.seal().unwrap().admitted_data_bytes, 4);
    assert_eq!(device.snapshot().unwrap().inflight_operations, 0);
    assert_eq!(
        device.snapshot().unwrap().classes[&request.class].timed_out_total,
        1
    );
    drop(bound);
    drop(observer);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn late_handoff_releases_capacity_to_an_already_registered_waiter() {
    let governor = governor();
    let late = IoRequest::metadata(IoClass::Maintenance, WorkloadId(1));
    let queued = IoRequest::metadata(IoClass::Bulk, WorkloadId(2));
    reserve_before_handoff(&governor, late);
    assert!(governor.0.counters.begin_queue(queued.class, 1));
    {
        let mut state = governor.lock().unwrap();
        state.waiters.insert(
            0,
            Waiter {
                request: queued,
                queued_at: Instant::now(),
                deadline: Deadline::unbounded(),
                admitted: false,
            },
        );
        state
            .scheduler
            .enqueue(queued.class, queued.workload, 0, Deadline::unbounded());
        state.next_ticket = 1;
    }
    assert_eq!(
        governor
            .finish_admission(late, Deadline::after(Duration::ZERO), None)
            .unwrap_err()
            .code,
        "IO_ADMISSION_TIMEOUT"
    );
    let snapshot = governor.snapshot().unwrap();
    assert_eq!(snapshot.inflight_operations, 1);
    assert_eq!(snapshot.classes[&late.class].timed_out_total, 1);
    assert_eq!(snapshot.classes[&late.class].inflight_operations, 0);
    assert_eq!(snapshot.classes[&queued.class].admitted_total, 1);
    assert_eq!(snapshot.classes[&queued.class].queued, 0);
    {
        let mut state = governor.lock().unwrap();
        let waiter = state.waiters.remove(&0).unwrap();
        assert!(waiter.admitted);
    }
    governor
        .finish_admission(queued, Deadline::unbounded(), None)
        .unwrap()
        .finish(0, IoOutcome::Success)
        .unwrap();
    let snapshot = governor.snapshot().unwrap();
    assert_eq!(snapshot.inflight_operations, 0);
    assert_eq!(snapshot.inflight_bytes, 0);
    assert_eq!(governor.0.counters.queued(), 0);
    assert_eq!(snapshot.classes[&queued.class].timed_out_total, 0);
}

#[test]
fn blocked_default_admission_counts_one_timeout_without_false_cancellation() {
    let governor = governor();
    let request = IoRequest::metadata(IoClass::Maintenance, WorkloadId(1));
    let held = governor.acquire(request, Deadline::unbounded()).unwrap();
    assert_eq!(
        governor.acquire_default(request).unwrap_err().code,
        "IO_ADMISSION_TIMEOUT"
    );
    let snapshot = governor.snapshot().unwrap();
    let counters = &snapshot.classes[&request.class];
    assert_eq!(counters.timed_out_total, 1);
    assert_eq!(counters.admitted_total, 1);
    assert_eq!(counters.cancelled_total, 0);
    assert_eq!(counters.queued, 0);
    assert_eq!(snapshot.inflight_operations, 1);
    held.finish(0, IoOutcome::Success).unwrap();
    assert_eq!(governor.snapshot().unwrap().inflight_operations, 0);
}

#[test]
fn ordinary_permit_drop_is_cancellation_not_admission_timeout() {
    let governor = governor();
    let request = IoRequest::read(IoClass::Bulk, WorkloadId(1), 4);
    drop(governor.acquire(request, Deadline::unbounded()).unwrap());
    let snapshot = governor.snapshot().unwrap();
    let counters = &snapshot.classes[&request.class];
    assert_eq!(counters.cancelled_total, 1);
    assert_eq!(counters.timed_out_total, 0);
    assert_eq!(counters.completed_total, 0);
    assert_eq!(snapshot.inflight_operations, 0);
    assert_eq!(snapshot.inflight_bytes, 0);
}
