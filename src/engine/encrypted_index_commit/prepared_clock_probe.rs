//! Test-only observation of an existing typed endpoint, without renewing it.
use super::PreparedCommit;
use cognivium_common::Deadline;
use std::{
    cell::RefCell,
    marker::PhantomData,
    rc::Rc,
    sync::{Arc, Mutex},
};

thread_local! {
    static CLOCK: RefCell<Option<Arc<PreparedClockProbe>>> = const { RefCell::new(None) };
}

pub(in crate::engine) struct PreparedClockProbe {
    original: Mutex<Option<Deadline>>,
}
impl PreparedClockProbe {
    pub(in crate::engine) fn new() -> Arc<Self> {
        Arc::new(Self {
            original: Mutex::new(None),
        })
    }
    pub(in crate::engine) fn observed(&self) -> Option<Deadline> {
        *self.original.lock().unwrap()
    }
}

pub(in crate::engine) struct PreparedClockScope(PhantomData<Rc<()>>);
impl PreparedClockScope {
    pub(in crate::engine) fn enter(probe: Arc<PreparedClockProbe>) -> Self {
        CLOCK.with(|slot| {
            let mut slot = slot.borrow_mut();
            assert!(slot.is_none());
            *slot = Some(probe);
        });
        Self(PhantomData)
    }
}
impl Drop for PreparedClockScope {
    fn drop(&mut self) {
        CLOCK.with(|slot| {
            slot.borrow_mut().take();
        });
    }
}
impl<C, O> PreparedCommit<C, Deadline, O> {
    pub(in crate::engine) fn test_observe_original_clock(&self) {
        CLOCK.with(|slot| {
            if let Some(probe) = slot.borrow().as_ref() {
                let mut observed = probe.original.lock().unwrap();
                assert!(
                    observed.is_none(),
                    "one typed plan must have one original endpoint"
                );
                *observed = Some(self.original_deadline());
            }
        });
    }
}
