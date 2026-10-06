use std::collections::BTreeSet;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Barrier, mpsc};
use std::thread;

use super::*;

fn config(operations: usize, bytes: u64) -> IoGovernorConfig {
    IoGovernorConfig {
        max_inflight_operations: operations,
        max_inflight_bytes: bytes,
        max_request_bytes: bytes / operations as u64,
        max_queued_operations: 64,
        default_wait_millis: 1_000,
        weights: crate::IoWeights {
            commit_recovery: 1,
            interactive: 1,
            maintenance: 1,
            bulk: 1,
        },
        ..IoGovernorConfig::default()
    }
}

fn request(class: IoClass, workload: u64, bytes: u64) -> IoRequest {
    IoRequest::new(class, WorkloadId(workload), bytes)
}

#[test]
fn scheduling_domain_identity_distinguishes_clone_from_equal_config() {
    let first = DeviceIoGovernor::new(config(1, 100)).unwrap();
    let clone = first.clone();
    let independent = DeviceIoGovernor::new(config(1, 100)).unwrap();
    assert!(first.shares_domain(&clone));
    assert!(!first.shares_domain(&independent));
}

#[test]
fn oversize_timeout_finish_and_cancel_are_accounted_without_leaks() {
    let governor = DeviceIoGovernor::new(config(1, 100)).unwrap();
    assert_eq!(
        governor
            .acquire_default(request(IoClass::Interactive, 1, 101))
            .unwrap_err()
            .code,
        "IO_REQUEST_LIMIT"
    );
    let held = governor
        .acquire_default(request(IoClass::Interactive, 1, 100))
        .unwrap();
    assert_eq!(
        governor
            .acquire(
                request(IoClass::Maintenance, 2, 1),
                Deadline::after(Duration::from_millis(1)),
            )
            .unwrap_err()
            .code,
        "IO_ADMISSION_TIMEOUT"
    );
    drop(held);
    let completed = governor
        .acquire_default(request(IoClass::Bulk, 3, 40))
        .unwrap();
    completed.finish(32, IoOutcome::Success).unwrap();
    let snapshot = governor.snapshot().unwrap();
    assert_eq!(snapshot.inflight_operations, 0);
    assert_eq!(snapshot.inflight_bytes, 0);
    assert_eq!(snapshot.classes[&IoClass::Interactive].cancelled_total, 1);
    assert_eq!(snapshot.classes[&IoClass::Maintenance].timed_out_total, 1);
    assert_eq!(snapshot.classes[&IoClass::Bulk].completed_bytes_total, 32);
    assert_eq!(
        snapshot.classes[&IoClass::Interactive].oversized_rejected_total,
        1
    );
}

#[test]
fn uncontended_admission_uses_no_ticket_and_queued_work_keeps_fifo() {
    let governor = DeviceIoGovernor::new(config(1, 100)).unwrap();
    let first = governor
        .acquire_default(request(IoClass::Interactive, 1, 100))
        .unwrap();
    {
        let state = governor.lock().unwrap();
        assert_eq!(state.next_ticket, 0);
        assert!(state.waiters.is_empty());
    }

    let (sender, receiver) = mpsc::channel();
    let queued = governor.clone();
    let thread = thread::spawn(move || {
        let permit = queued
            .acquire_default(request(IoClass::Maintenance, 2, 100))
            .unwrap();
        sender.send(()).unwrap();
        permit.finish(100, IoOutcome::Success).unwrap();
    });
    wait_for_registered_workload(&governor, IoClass::Maintenance, 2);
    {
        let state = governor.lock().unwrap();
        assert_eq!(state.next_ticket, 1);
        assert_eq!(state.waiters.len(), 1);
    }
    first.finish(100, IoOutcome::Success).unwrap();
    receiver.recv().unwrap();
    thread.join().unwrap();

    let final_permit = governor
        .acquire_default(request(IoClass::Bulk, 3, 20))
        .unwrap();
    {
        let state = governor.lock().unwrap();
        assert_eq!(state.next_ticket, 1);
        assert!(state.waiters.is_empty());
    }
    final_permit.finish(20, IoOutcome::Success).unwrap();
    let snapshot = governor.snapshot().unwrap();
    assert_eq!(snapshot.peak_inflight_operations, 1);
    assert_eq!(snapshot.inflight_operations, 0);
    assert_eq!(snapshot.classes[&IoClass::Interactive].completed_total, 1);
    assert_eq!(snapshot.classes[&IoClass::Maintenance].completed_total, 1);
    assert_eq!(snapshot.classes[&IoClass::Bulk].completed_total, 1);
}

#[test]
fn queue_limit_rejects_and_poison_sticky_fences_the_fast_path() {
    let mut limits = config(1, 100);
    limits.max_queued_operations = 1;
    let governor = DeviceIoGovernor::new(limits).unwrap();
    let held = governor
        .acquire_default(request(IoClass::Interactive, 1, 100))
        .unwrap();
    let queued = governor.clone();
    let thread = thread::spawn(move || {
        queued
            .acquire_default(request(IoClass::Maintenance, 2, 100))
            .unwrap()
    });
    wait_for_registered_workload(&governor, IoClass::Maintenance, 2);
    assert_eq!(
        governor
            .acquire_default(request(IoClass::Bulk, 3, 10))
            .unwrap_err()
            .code,
        "IO_QUEUE_FULL"
    );
    held.finish(100, IoOutcome::Success).unwrap();
    thread
        .join()
        .unwrap()
        .finish(100, IoOutcome::Success)
        .unwrap();
    assert_eq!(
        governor.snapshot().unwrap().classes[&IoClass::Bulk].queue_rejected_total,
        1
    );

    let poisoned = governor.clone();
    let _ = catch_unwind(AssertUnwindSafe(move || {
        let _guard = poisoned.0.state.lock().unwrap();
        panic!("injected queue-state poison");
    }));
    let snapshot = governor.snapshot().unwrap();
    assert!(snapshot.fenced);
    assert_eq!(
        governor
            .acquire_default(request(IoClass::Interactive, 4, 10))
            .unwrap_err()
            .code,
        "LOCK_POISONED"
    );
}

#[test]
fn scheduler_rotates_classes_and_workloads_without_overtaking_a_workload_head() {
    let cfg = config(1, 100);
    let mut state = State::default();
    let now = Instant::now();
    let deadline = Deadline::after(Duration::from_secs(1));
    for (ticket, item) in [
        request(IoClass::Interactive, 1, 100),
        request(IoClass::Interactive, 1, 1),
        request(IoClass::Interactive, 2, 1),
        request(IoClass::Maintenance, 9, 1),
        request(IoClass::Bulk, 9, 1),
        request(IoClass::CommitRecovery, 9, 1),
    ]
    .into_iter()
    .enumerate()
    {
        let ticket = ticket as u64;
        state
            .scheduler
            .enqueue(item.class, item.workload, ticket, deadline);
        state.waiters.insert(
            ticket,
            Waiter {
                request: item,
                queued_at: now,
                deadline,
                admitted: false,
            },
        );
    }
    for expected in [5, 0, 3, 4, 2] {
        let selected = select_waiter(&mut state, &cfg, &AtomicIoCounters::default()).unwrap();
        assert_eq!(selected.ticket, expected);
        state.waiters.get_mut(&expected).unwrap().admitted = true;
        state.scheduler.complete_admission(selected, &state.waiters);
    }
    assert_eq!(
        select_waiter(&mut state, &cfg, &AtomicIoCounters::default())
            .unwrap()
            .ticket,
        1
    );
}

#[test]
fn queued_admission_promotes_an_urgent_workload_and_reports_it() {
    let governor = DeviceIoGovernor::new(config(1, 100)).unwrap();
    let held = governor
        .acquire_default(request(IoClass::Interactive, 99, 100))
        .unwrap();
    let (sender, receiver) = mpsc::channel();

    let ordinary_governor = governor.clone();
    let ordinary_sender = sender.clone();
    let ordinary = thread::spawn(move || {
        let permit = ordinary_governor
            .acquire(
                request(IoClass::Interactive, 1, 100),
                Deadline::after(Duration::from_secs(10)),
            )
            .unwrap();
        ordinary_sender.send(1).unwrap();
        permit.finish(100, IoOutcome::Success).unwrap();
    });
    wait_for_registered_workload(&governor, IoClass::Interactive, 1);

    let urgent_governor = governor.clone();
    let urgent_sender = sender.clone();
    let urgent = thread::spawn(move || {
        let permit = urgent_governor
            .acquire(
                request(IoClass::Interactive, 2, 100),
                Deadline::after(Duration::from_secs(2)),
            )
            .unwrap();
        urgent_sender.send(2).unwrap();
        permit.finish(100, IoOutcome::Success).unwrap();
    });
    wait_for_registered_workload(&governor, IoClass::Interactive, 2);

    held.finish(100, IoOutcome::Success).unwrap();
    assert_eq!(receiver.recv().unwrap(), 2);
    assert_eq!(receiver.recv().unwrap(), 1);
    ordinary.join().unwrap();
    urgent.join().unwrap();
    let snapshot = governor.snapshot().unwrap();
    assert_eq!(
        snapshot.classes[&IoClass::Interactive].deadline_promoted_total,
        1
    );
    assert_eq!(snapshot.classes[&IoClass::Interactive].queued, 0);
    assert_eq!(snapshot.inflight_operations, 0);
}

#[test]
fn concurrent_pressure_never_crosses_operation_or_byte_caps() {
    let governor = DeviceIoGovernor::new(config(3, 300)).unwrap();
    let barrier = Arc::new(Barrier::new(17));
    let (sender, receiver) = mpsc::channel();
    let mut threads = Vec::new();
    for index in 0..16u64 {
        let governor = governor.clone();
        let barrier = barrier.clone();
        let sender = sender.clone();
        threads.push(thread::spawn(move || {
            barrier.wait();
            let class = IoClass::ALL[(index as usize) % CLASS_COUNT];
            let permit = governor
                .acquire_default(request(class, index % 4, 100))
                .unwrap();
            let snapshot = governor.snapshot().unwrap();
            assert!(snapshot.inflight_operations <= 3);
            assert!(snapshot.inflight_bytes <= 300);
            sender.send(class).unwrap();
            permit.finish(100, IoOutcome::Success).unwrap();
        }));
    }
    barrier.wait();
    drop(sender);
    let admitted = receiver.into_iter().collect::<BTreeSet<_>>();
    for handle in threads {
        handle.join().unwrap();
    }
    assert_eq!(admitted, IoClass::ALL.into_iter().collect());
    let snapshot = governor.snapshot().unwrap();
    assert_eq!(snapshot.inflight_operations, 0);
    assert!((1..=3).contains(&snapshot.peak_inflight_operations));
    assert!((100..=300).contains(&snapshot.peak_inflight_bytes));
    for class in IoClass::ALL {
        assert_eq!(snapshot.classes[&class].completed_total, 4);
    }
}

fn wait_for_registered_workload(governor: &DeviceIoGovernor, class: IoClass, workload: u64) {
    let setup_deadline =
        Deadline::after(Duration::from_millis(governor.config().default_wait_millis));
    loop {
        let registered = governor.lock().unwrap().waiters.values().any(|waiter| {
            waiter.request.class == class
                && waiter.request.workload == WorkloadId(workload)
                && !waiter.admitted
        });
        if registered {
            return;
        }
        assert!(
            setup_deadline.check().is_ok(),
            "workload did not register within the unchanged fixture wait bound"
        );
        thread::yield_now();
    }
}

#[test]
fn queued_counter_reservation_precedes_registered_waiter() {
    let governor = DeviceIoGovernor::new(config(1, 100)).unwrap();
    let held = governor
        .acquire_default(request(IoClass::Interactive, 1, 100))
        .unwrap();
    let state = governor.lock().unwrap();
    let queued = governor.clone();
    let worker =
        thread::spawn(move || queued.acquire_default(request(IoClass::Maintenance, 2, 100)));
    let setup_deadline =
        Deadline::after(Duration::from_millis(governor.config().default_wait_millis));
    while governor.snapshot().unwrap().classes[&IoClass::Maintenance].queued == 0 {
        assert!(
            setup_deadline.check().is_ok(),
            "queue reservation was not observed"
        );
        thread::yield_now();
    }
    assert_eq!(
        governor.snapshot().unwrap().classes[&IoClass::Maintenance].queued,
        1
    );
    assert!(state.waiters.is_empty());
    assert_eq!(state.scheduler.workload_count(IoClass::Maintenance), 0);
    drop(state);
    wait_for_registered_workload(&governor, IoClass::Maintenance, 2);
    held.finish(100, IoOutcome::Success).unwrap();
    worker
        .join()
        .unwrap()
        .unwrap()
        .finish(100, IoOutcome::Success)
        .unwrap();
    let snapshot = governor.snapshot().unwrap();
    assert_eq!(snapshot.classes[&IoClass::Maintenance].queued, 0);
    assert_eq!(snapshot.classes[&IoClass::Maintenance].completed_total, 1);
    assert_eq!(snapshot.inflight_operations, 0);
    assert_eq!(snapshot.inflight_bytes, 0);
}
