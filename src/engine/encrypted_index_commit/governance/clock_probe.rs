//! Observe the real native endpoint without replacing or extending it.
use super::*;
use std::{
    cell::RefCell,
    rc::Rc,
    sync::{Arc, Mutex},
};

thread_local! {
    static CLOCK: RefCell<Option<Arc<GovernanceClockProbe>>> = const { RefCell::new(None) };
}
pub(in crate::engine) struct GovernanceClockProbe {
    original: Mutex<Option<Deadline>>,
}
impl GovernanceClockProbe {
    pub(in crate::engine) fn new() -> Arc<Self> {
        Arc::new(Self {
            original: Mutex::new(None),
        })
    }
    pub(in crate::engine) fn observed(&self) -> Option<Deadline> {
        *self.original.lock().unwrap()
    }
}
pub(in crate::engine) struct GovernanceClockScope(PhantomData<Rc<()>>);
impl GovernanceClockScope {
    pub(in crate::engine) fn enter(probe: Arc<GovernanceClockProbe>) -> Self {
        CLOCK.with(|slot| {
            let mut slot = slot.borrow_mut();
            assert!(slot.is_none());
            *slot = Some(probe);
        });
        Self(PhantomData)
    }
}
impl Drop for GovernanceClockScope {
    fn drop(&mut self) {
        CLOCK.with(|slot| {
            slot.borrow_mut().take();
        });
    }
}
impl PreparedGovernanceCommit {
    pub(in crate::engine) fn test_observe_governance_clock(&self) {
        CLOCK.with(|slot| {
            if let Some(probe) = slot.borrow().as_ref() {
                let mut observed = probe.original.lock().unwrap();
                assert!(
                    observed.is_none(),
                    "one native plan must have one original endpoint"
                );
                *observed = Some(self.original_deadline());
            }
        });
    }
}
