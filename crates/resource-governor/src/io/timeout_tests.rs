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
            assert!(snapshot.classes.values().all(|counters| counters.queued == 0));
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
