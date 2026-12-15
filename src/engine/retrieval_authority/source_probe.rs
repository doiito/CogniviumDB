//! Test-only observations at the live source-buffer release boundary.
use cognivium_common::MemoryUsage;

type Observer = Box<dyn FnOnce(usize, usize, usize, MemoryUsage)>;
thread_local! { static OBSERVER: std::cell::RefCell<Option<Observer>> = const { std::cell::RefCell::new(None) }; }

pub(super) fn observe_live(
    rows: usize,
    backing_bytes: usize,
    selected: usize,
    memory: MemoryUsage,
) {
    if !std::thread::panicking() {
        let observer = OBSERVER.with(|slot| slot.borrow_mut().take());
        if let Some(observer) = observer {
            observer(rows, backing_bytes, selected, memory);
        }
    }
}

pub(in crate::engine) fn with_observer<T>(
    observer: impl FnOnce(usize, usize, usize, MemoryUsage) + 'static,
    operation: impl FnOnce() -> T,
) -> T {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            OBSERVER.with(|slot| {
                slot.borrow_mut().take();
            });
        }
    }
    OBSERVER.with(|slot| assert!(slot.borrow_mut().replace(Box::new(observer)).is_none()));
    let _reset = Reset;
    operation()
}
