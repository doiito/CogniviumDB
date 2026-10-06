//! Unit-test business time only. Production clocks and monotonic deadlines are unchanged.
use std::cell::Cell;
use std::marker::PhantomData;
use std::rc::Rc;

thread_local! {
    static CURRENT: Cell<Option<i64>> = const { Cell::new(None) };
}

/// Thread-affine scope: child workers must opt in explicitly.
pub(super) struct ClockGuard(PhantomData<Rc<()>>);

pub(super) fn current() -> Option<i64> {
    CURRENT.get()
}

impl ClockGuard {
    pub(super) fn install(timestamp: i64) -> Self {
        assert!(timestamp >= 0, "test business time must be nonnegative");
        assert!(
            current().is_none(),
            "test business clock is already installed"
        );
        CURRENT.set(Some(timestamp));
        Self(PhantomData)
    }

    pub(super) fn advance_to(&self, timestamp: i64) {
        let previous = current().expect("test business clock must be installed");
        assert!(
            timestamp >= previous,
            "test business time cannot move backwards"
        );
        CURRENT.set(Some(timestamp));
    }
}

impl Drop for ClockGuard {
    fn drop(&mut self) {
        CURRENT.set(None);
    }
}

#[test]
fn clock_advances_exactly_rejects_nesting_and_cleans_up_after_panic() {
    assert!(current().is_none());
    {
        let clock = ClockGuard::install(100);
        assert_eq!(super::now_millis(), 100);
        clock.advance_to(101);
        clock.advance_to(101);
        assert_eq!(super::now_millis(), 101);
        assert!(std::panic::catch_unwind(|| ClockGuard::install(200)).is_err());
        assert_eq!(current(), Some(101));
        assert!(std::panic::catch_unwind(|| clock.advance_to(99)).is_err());
        assert_eq!(current(), Some(101));
    }
    assert!(current().is_none());
    assert!(
        std::panic::catch_unwind(|| {
            let _clock = ClockGuard::install(300);
            panic!("clock cleanup fixture");
        })
        .is_err()
    );
    assert!(current().is_none());
    assert!(super::now_millis() > 300);
}

#[test]
fn clocks_are_thread_local_and_workers_do_not_inherit_overrides() {
    let clock = ClockGuard::install(100);
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
    let child_barrier = barrier.clone();
    let worker = std::thread::spawn(move || {
        assert!(current().is_none());
        let clock = ClockGuard::install(200);
        child_barrier.wait();
        assert_eq!(super::now_millis(), 200);
        clock.advance_to(201);
        child_barrier.wait();
        assert_eq!(super::now_millis(), 201);
    });
    barrier.wait();
    assert_eq!(super::now_millis(), 100);
    clock.advance_to(101);
    barrier.wait();
    worker.join().unwrap();
    assert_eq!(super::now_millis(), 101);
    drop(clock);
    assert!(current().is_none());
}
