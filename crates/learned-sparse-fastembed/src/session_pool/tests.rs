use std::sync::{Arc, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use super::*;

fn wait_for_queued(pool: &SessionPool<u8>, expected: usize) {
    let deadline = Instant::now() + Duration::from_secs(2);
    while pool.snapshot().unwrap().queued_waiters != expected {
        assert!(Instant::now() < deadline, "waiter did not enter the queue");
        thread::yield_now();
    }
}

#[test]
fn fifo_waiters_cannot_overtake_and_peak_is_bounded() {
    let pool = Arc::new(SessionPool::new(vec![7_u8], 4).unwrap());
    let held = pool
        .acquire(Deadline::after(Duration::from_secs(2)))
        .unwrap();
    let (send, receive) = mpsc::channel();
    let mut threads = Vec::new();
    for ordinal in 0..3_u8 {
        let worker_pool = pool.clone();
        let send = send.clone();
        threads.push(thread::spawn(move || {
            let _lease = worker_pool
                .acquire(Deadline::after(Duration::from_secs(2)))
                .unwrap();
            send.send(ordinal).unwrap();
        }));
        wait_for_queued(&pool, usize::from(ordinal) + 1);
    }
    drop(held);
    assert_eq!(receive.recv().unwrap(), 0);
    assert_eq!(receive.recv().unwrap(), 1);
    assert_eq!(receive.recv().unwrap(), 2);
    for thread in threads {
        thread.join().unwrap();
    }
    let snapshot = pool.snapshot().unwrap();
    assert_eq!(snapshot.available_sessions, 1);
    assert_eq!(snapshot.in_use_sessions, 0);
    assert_eq!(snapshot.peak_in_use_sessions, 1);
    assert_eq!(snapshot.peak_queued_waiters, 3);
    assert_eq!(snapshot.acquisitions, 4);
}

#[test]
fn full_queue_rejects_without_consuming_a_ticket_or_session() {
    let pool = SessionPool::new(vec![1_u8], 1).unwrap();
    let held = pool
        .acquire(Deadline::after(Duration::from_secs(2)))
        .unwrap();
    // Use the production admission transition to establish a stable full state.
    // Real concurrent enqueue/wakeup order is covered independently above.
    let ticket = enqueue_waiter(&mut pool.state.lock().unwrap()).unwrap();
    let full = pool
        .acquire(Deadline::after(Duration::from_secs(1)))
        .unwrap_err();
    assert_eq!(full.code, "SPARSE_RUNTIME_BUSY");
    assert!(full.retryable);
    let snapshot = pool.snapshot().unwrap();
    assert_eq!(snapshot.queued_waiters, 1);
    assert_eq!(snapshot.peak_queued_waiters, 1);
    assert_eq!(snapshot.in_use_sessions, 1);
    assert_eq!(snapshot.available_sessions, 0);
    assert_eq!(snapshot.acquisitions, 1);
    assert_eq!(snapshot.queue_rejections, 1);
    assert_eq!(snapshot.deadline_rejections, 0);
    {
        let mut state = pool.state.lock().unwrap();
        assert_eq!(state.next_ticket, ticket + 1);
        assert_eq!(state.waiters.front(), Some(&ticket));
        remove_waiter(&mut state, ticket);
    }
    drop(held);
    let reused = pool
        .acquire(Deadline::after(Duration::from_secs(1)))
        .unwrap();
    drop(reused);
    assert_eq!(pool.snapshot().unwrap().available_sessions, 1);
    assert_eq!(pool.snapshot().unwrap().acquisitions, 2);
}

fn assert_expired_waiter(snapshot: SessionPoolSnapshot) {
    assert_eq!(snapshot.queued_waiters, 0);
    assert_eq!(snapshot.peak_queued_waiters, 1);
    assert_eq!(snapshot.in_use_sessions, 1);
    assert_eq!(snapshot.available_sessions, 0);
    assert_eq!(snapshot.acquisitions, 1);
    assert_eq!(snapshot.deadline_rejections, 1);
    assert_eq!(snapshot.queue_rejections, 0);
}

#[test]
fn queued_deadline_removes_ticket_and_releases_capacity() {
    let pool = SessionPool::new(vec![1_u8], 1).unwrap();
    let held = pool
        .acquire(Deadline::after(Duration::from_secs(2)))
        .unwrap();
    let expired = pool
        .acquire(Deadline::after(Duration::from_millis(30)))
        .unwrap_err();
    assert_eq!(expired.code, "DEADLINE_EXCEEDED");
    assert_expired_waiter(pool.snapshot().unwrap());
    drop(held);
    let reused = pool
        .acquire(Deadline::after(Duration::from_secs(1)))
        .unwrap();
    drop(reused);
    let snapshot = pool.snapshot().unwrap();
    assert_eq!(snapshot.available_sessions, 1);
    assert_eq!(snapshot.in_use_sessions, 0);
    assert_eq!(snapshot.acquisitions, 2);
}

#[test]
fn completed_waiter_does_not_require_observing_a_transient_queue() {
    let pool = Arc::new(SessionPool::new(vec![1_u8], 1).unwrap());
    let held = pool
        .acquire(Deadline::after(Duration::from_secs(2)))
        .unwrap();
    let worker_pool = pool.clone();
    let waiter = thread::spawn(move || {
        worker_pool
            .acquire(Deadline::after(Duration::from_millis(30)))
            .map(drop)
    });
    // Intentionally observe only after the worker finished. The former test's
    // queued == 1 polling cannot succeed in this valid schedule.
    let expired = waiter.join().unwrap().unwrap_err();
    assert_eq!(expired.code, "DEADLINE_EXCEEDED");
    assert_expired_waiter(pool.snapshot().unwrap());
    drop(held);
    assert_eq!(pool.snapshot().unwrap().available_sessions, 1);
}

#[test]
fn unwind_returns_session_and_allows_reuse() {
    let pool = SessionPool::new(vec![1_u8], 1).unwrap();
    let unwind = std::panic::catch_unwind(|| {
        let _lease = pool
            .acquire(Deadline::after(Duration::from_secs(1)))
            .unwrap();
        panic!("fixture unwind");
    });
    assert!(unwind.is_err());
    let snapshot = pool.snapshot().unwrap();
    assert_eq!(snapshot.available_sessions, 1);
    assert_eq!(snapshot.in_use_sessions, 0);
    assert_eq!(snapshot.queue_rejections, 0);
    assert_eq!(snapshot.deadline_rejections, 0);
    let reused = pool
        .acquire(Deadline::after(Duration::from_secs(1)))
        .unwrap();
    drop(reused);
    assert_eq!(pool.snapshot().unwrap().available_sessions, 1);
    assert_eq!(pool.snapshot().unwrap().acquisitions, 2);
}

#[test]
fn already_expired_request_does_not_enter_the_pool() {
    let pool = SessionPool::new(vec![1_u8], 1).unwrap();
    let before = pool.snapshot().unwrap();
    let error = pool.acquire(Deadline::after(Duration::ZERO)).unwrap_err();
    assert_eq!(error.code, "DEADLINE_EXCEEDED");
    assert_eq!(pool.snapshot().unwrap(), before);
}

#[test]
fn ticket_overflow_does_not_partially_enqueue() {
    let pool = SessionPool::new(vec![1_u8], 1).unwrap();
    let held = pool
        .acquire(Deadline::after(Duration::from_secs(2)))
        .unwrap();
    pool.state.lock().unwrap().next_ticket = u64::MAX;
    let before = pool.snapshot().unwrap();
    let error = pool
        .acquire(Deadline::after(Duration::from_secs(1)))
        .unwrap_err();
    assert_eq!(error.code, "SPARSE_RUNTIME_POOL");
    assert_eq!(pool.snapshot().unwrap(), before);
    assert_eq!(pool.state.lock().unwrap().next_ticket, u64::MAX);
    drop(held);
    assert_eq!(pool.snapshot().unwrap().available_sessions, 1);
}

#[test]
fn two_sessions_can_be_leased_without_queueing() {
    let pool = SessionPool::new(vec![1_u8, 2], 1).unwrap();
    let first = pool
        .acquire(Deadline::after(Duration::from_secs(1)))
        .unwrap();
    let second = pool
        .acquire(Deadline::after(Duration::from_secs(1)))
        .unwrap();
    assert_eq!(pool.snapshot().unwrap().peak_in_use_sessions, 2);
    drop((first, second));
    assert_eq!(pool.snapshot().unwrap().available_sessions, 2);
}
