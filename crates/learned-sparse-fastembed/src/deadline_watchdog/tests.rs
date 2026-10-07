use super::*;
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::time::{Duration, Instant};

struct Signal {
    id: usize,
    sent: SyncSender<usize>,
    blocked: Option<Arc<(Mutex<bool>, Condvar)>>,
    fail: bool,
    panic: bool,
}

impl Cancellation for Signal {
    fn cancel(&self) -> Result<()> {
        self.sent.try_send(self.id).unwrap();
        if let Some(blocked) = &self.blocked {
            let mut ready = blocked.0.lock().unwrap();
            while !*ready {
                let (next, status) = blocked
                    .1
                    .wait_timeout(ready, Duration::from_secs(5))
                    .unwrap();
                assert!(!status.timed_out(), "test must release blocked callback");
                ready = next;
            }
        }
        assert!(!self.panic, "injected cancellation panic");
        if self.fail {
            Err(error("injected cancellation failure"))
        } else {
            Ok(())
        }
    }
}

fn signal(id: usize) -> (Arc<Signal>, Receiver<usize>) {
    let (sent, received) = mpsc::sync_channel(MAX_RUNS);
    (
        Arc::new(Signal {
            id,
            sent,
            blocked: None,
            fail: false,
            panic: false,
        }),
        received,
    )
}

fn long() -> Deadline {
    Deadline::after(Duration::from_secs(60))
}

fn expire(watch: &DeadlineWatchdog<Signal>, index: usize) {
    let mut state = watch.shared.state.lock().unwrap();
    state.slots[index].as_mut().unwrap().deadline = Deadline::after(Duration::ZERO);
    watch.shared.changed.notify_one();
}

fn until(mut condition: impl FnMut() -> bool) {
    let limit = Instant::now() + Duration::from_secs(5);
    while !condition() {
        assert!(
            Instant::now() < limit,
            "watchdog did not reach expected state"
        );
        thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn bounded_capacity_and_parent_memory_are_admitted_before_worker() {
    let memory = SharedMemoryBudget::new(RESERVED_BYTES - 1);
    assert!(DeadlineWatchdog::<Signal>::new(1, &memory).is_err());
    assert_eq!(memory.usage().used, 0);
    let memory = SharedMemoryBudget::new(RESERVED_BYTES);
    for maximum in [0, MAX_RUNS + 1] {
        assert!(DeadlineWatchdog::<Signal>::new(maximum, &memory).is_err());
    }
    let watch = DeadlineWatchdog::<Signal>::new(1, &memory).unwrap();
    assert_eq!(memory.usage().used, RESERVED_BYTES);
    let (token, received) = signal(1);
    let first = watch.register(long(), Arc::clone(&token)).unwrap();
    assert!(watch.register(long(), Arc::clone(&token)).is_err());
    assert_eq!(watch.snapshot().active_registrations, 1);
    drop(first);
    assert_eq!(watch.snapshot().active_registrations, 0);
    assert!(received.try_recv().is_err());
    drop(watch);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn earlier_deadline_wakes_worker_and_unbounded_does_not_overflow_wait() {
    let memory = SharedMemoryBudget::new(RESERVED_BYTES);
    let watch = DeadlineWatchdog::new(2, &memory).unwrap();
    let (never, received_never) = signal(0);
    let _never = watch.register(Deadline::unbounded(), never).unwrap();
    let (soon, received_soon) = signal(1);
    let _soon = watch
        .register(Deadline::after(Duration::from_millis(100)), soon)
        .unwrap();
    assert_eq!(
        received_soon.recv_timeout(Duration::from_secs(5)).unwrap(),
        1
    );
    assert!(received_never.try_recv().is_err());
    assert_eq!(watch.snapshot().active_registrations, 1);
    assert_eq!(watch.snapshot().cancellation_attempts_total, 1);
    assert!(!watch.snapshot().faulted);
}

#[test]
fn completed_and_unwound_registrations_never_cancel() {
    let memory = SharedMemoryBudget::new(RESERVED_BYTES);
    let watch = DeadlineWatchdog::new(1, &memory).unwrap();
    let (token, received) = signal(1);
    assert!(
        catch_unwind(AssertUnwindSafe(|| {
            let _registration = watch.register(long(), Arc::clone(&token)).unwrap();
            panic!("injected inference unwind");
        }))
        .is_err()
    );
    assert_eq!(watch.snapshot().active_registrations, 0);
    drop(watch);
    assert!(received.try_recv().is_err());
    assert_eq!(Arc::strong_count(&token), 1);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn expired_registration_is_rejected_before_publication() {
    let memory = SharedMemoryBudget::new(RESERVED_BYTES);
    let watch = DeadlineWatchdog::new(1, &memory).unwrap();
    let (token, _) = signal(1);
    let error = watch
        .register(Deadline::after(Duration::ZERO), token)
        .err()
        .unwrap();
    assert_eq!(error.code, "DEADLINE_EXCEEDED");
    assert_eq!(watch.snapshot(), CancellationSnapshot::default());
}

#[test]
fn late_callback_and_old_guard_cannot_cancel_or_remove_reused_slot() {
    let memory = SharedMemoryBudget::new(RESERVED_BYTES);
    let watch = DeadlineWatchdog::new(1, &memory).unwrap();
    let barrier = Arc::new((Mutex::new(false), Condvar::new()));
    let (mut old, old_received) = signal(1);
    Arc::get_mut(&mut old).unwrap().blocked = Some(Arc::clone(&barrier));
    let old_guard = watch.register(long(), old).unwrap();
    expire(&watch, old_guard.index);
    assert_eq!(
        old_received.recv_timeout(Duration::from_secs(5)).unwrap(),
        1
    );
    let (new, new_received) = signal(2);
    let new_guard = watch.register(long(), new).unwrap();
    assert_eq!(old_guard.index, new_guard.index);
    drop(old_guard);
    assert_eq!(watch.snapshot().active_registrations, 1);
    *barrier.0.lock().unwrap() = true;
    barrier.1.notify_one();
    drop(new_guard);
    drop(watch);
    assert!(new_received.try_recv().is_err());
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn all_due_slots_cancel_once_without_new_threads_or_unbounded_queue() {
    let memory = SharedMemoryBudget::new(RESERVED_BYTES);
    let watch = DeadlineWatchdog::new(MAX_RUNS, &memory).unwrap();
    let (sent, received) = mpsc::sync_channel(MAX_RUNS);
    let mut guards = Vec::new();
    for id in 0..MAX_RUNS {
        let token = Arc::new(Signal {
            id,
            sent: sent.clone(),
            blocked: None,
            fail: false,
            panic: false,
        });
        guards.push(watch.register(long(), token).unwrap());
    }
    {
        let mut state = watch.shared.state.lock().unwrap();
        let expired = Deadline::after(Duration::ZERO);
        for active in state.slots.iter_mut().flatten() {
            active.deadline = expired;
        }
        watch.shared.changed.notify_one();
    }
    let mut ids = Vec::new();
    for _ in 0..MAX_RUNS {
        ids.push(received.recv_timeout(Duration::from_secs(5)).unwrap());
    }
    ids.sort_unstable();
    assert_eq!(ids, (0..MAX_RUNS).collect::<Vec<_>>());
    assert_eq!(watch.snapshot().active_registrations, 0);
    assert_eq!(
        watch.snapshot().cancellation_attempts_total,
        MAX_RUNS as u64
    );
    drop(guards);
    drop(watch);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn callback_failure_or_panic_quarantines_worker_and_cancels_other_slots() {
    for panic in [false, true] {
        let memory = SharedMemoryBudget::new(RESERVED_BYTES);
        let watch = DeadlineWatchdog::new(2, &memory).unwrap();
        let (mut failed, received_failed) = signal(1);
        Arc::get_mut(&mut failed).unwrap().fail = !panic;
        Arc::get_mut(&mut failed).unwrap().panic = panic;
        let first = watch.register(long(), failed).unwrap();
        let (other, received_other) = signal(2);
        let second = watch.register(Deadline::unbounded(), other).unwrap();
        expire(&watch, first.index);
        received_failed
            .recv_timeout(Duration::from_secs(5))
            .unwrap();
        received_other.recv_timeout(Duration::from_secs(5)).unwrap();
        until(|| watch.snapshot().cancellation_errors_total == 1);
        assert!(watch.snapshot().faulted);
        assert!(watch.check_health().is_err());
        let (token, _) = signal(3);
        assert!(watch.register(long(), token).is_err());
        drop((first, second));
        drop(watch);
        assert_eq!(memory.usage().used, 0);
    }
}

#[test]
fn registration_and_health_fail_closed_on_poisoned_state() {
    let memory = SharedMemoryBudget::new(RESERVED_BYTES);
    let watch = DeadlineWatchdog::new(1, &memory).unwrap();
    assert!(
        catch_unwind(AssertUnwindSafe(|| {
            let _lock = watch.shared.state.lock().unwrap();
            panic!("injected state poison");
        }))
        .is_err()
    );
    let (token, _) = signal(1);
    assert!(watch.register(long(), token).is_err());
    assert!(watch.check_health().is_err());
    drop(watch);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn observations_saturate_without_exposing_provider_error_text() {
    let memory = SharedMemoryBudget::new(RESERVED_BYTES);
    let watch = DeadlineWatchdog::new(1, &memory).unwrap();
    watch
        .shared
        .state
        .lock()
        .unwrap()
        .counters
        .registrations_total = u64::MAX;
    let (token, _) = signal(1);
    let guard = watch.register(long(), token).unwrap();
    let json = serde_json::to_value(watch.snapshot()).unwrap();
    assert_eq!(json["registrations_total"], u64::MAX);
    assert_eq!(json.as_object().unwrap().len(), 5);
    drop(guard);
}

#[test]
fn concurrent_registration_churn_preserves_capacity_and_releases_owners() {
    let memory = SharedMemoryBudget::new(RESERVED_BYTES);
    let watch = DeadlineWatchdog::new(8, &memory).unwrap();
    thread::scope(|scope| {
        for id in 0..8 {
            let watch = &watch;
            scope.spawn(move || {
                for _ in 0..1_000 {
                    let (token, received) = signal(id);
                    let guard = watch.register(long(), Arc::clone(&token)).unwrap();
                    drop(guard);
                    assert!(received.try_recv().is_err());
                    assert_eq!(Arc::strong_count(&token), 1);
                }
            });
        }
    });
    let snapshot = watch.snapshot();
    assert_eq!(snapshot.registrations_total, 8_000);
    assert_eq!(snapshot.active_registrations, 0);
    assert_eq!(snapshot.cancellation_attempts_total, 0);
    assert!(!snapshot.faulted);
    drop(watch);
    assert_eq!(memory.usage().used, 0);
}
