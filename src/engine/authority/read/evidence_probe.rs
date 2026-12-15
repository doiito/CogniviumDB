//! Thread-local test boundary at a bounded Evidence provider attempt.
use std::cell::{Cell, RefCell};

thread_local! {
    static ATTEMPTS: Cell<usize> = const { Cell::new(0) };
    static HOOK: RefCell<Option<Box<dyn FnOnce()>>> = const { RefCell::new(None) };
}

pub(in crate::engine) fn attempts() -> usize {
    ATTEMPTS.with(Cell::get)
}

pub(super) fn note() {
    ATTEMPTS.with(|value| value.set(value.get() + 1));
    let hook = HOOK.with(|value| value.borrow_mut().take());
    if let Some(hook) = hook {
        hook();
    }
}

pub(in crate::engine) fn with_hook<T>(hook: Box<dyn FnOnce()>, operation: impl FnOnce() -> T) -> T {
    struct Guard;
    impl Drop for Guard {
        fn drop(&mut self) {
            HOOK.with(|value| {
                value.borrow_mut().take();
            });
        }
    }
    HOOK.with(|value| {
        assert!(value.borrow().is_none());
        *value.borrow_mut() = Some(hook);
    });
    let _guard = Guard;
    operation()
}
