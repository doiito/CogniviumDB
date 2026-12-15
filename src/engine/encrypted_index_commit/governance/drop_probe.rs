//! Observe the real original candidate under the real original ledger.
use super::*;
use std::{
    cell::RefCell,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

thread_local! {
    static PROBE: RefCell<Option<Arc<GovernanceDropProbe>>> = const { RefCell::new(None) };
}
pub(in crate::engine) struct GovernanceDropProbe {
    pub(in crate::engine) expected: AtomicUsize,
    pub(in crate::engine) observed: Arc<AtomicUsize>,
}
impl GovernanceDropProbe {
    pub(in crate::engine) fn new() -> Arc<Self> {
        Arc::new(Self {
            expected: AtomicUsize::new(usize::MAX),
            observed: Arc::new(AtomicUsize::new(usize::MAX)),
        })
    }
}
pub(in crate::engine) struct GovernanceDropScope(PhantomData<Rc<()>>);
impl GovernanceDropScope {
    pub(in crate::engine) fn enter(probe: Arc<GovernanceDropProbe>) -> Self {
        PROBE.with(|slot| {
            assert!(slot.borrow().is_none());
            *slot.borrow_mut() = Some(probe);
        });
        Self(PhantomData)
    }
}
impl Drop for GovernanceDropScope {
    fn drop(&mut self) {
        PROBE.with(|slot| {
            slot.borrow_mut().take();
        });
    }
}
impl PreparedGovernanceCommit {
    pub(in crate::engine) fn test_drop_if_armed_governance(
        self,
        memory: &SharedMemoryBudget,
    ) -> Result<Self> {
        if let Some(probe) = PROBE.with(|slot| slot.borrow_mut().take()) {
            let expected = memory
                .usage()
                .used
                .checked_sub(self.admission._payload_memory.bytes())
                .ok_or_else(|| {
                    corrupt("governance probe payload is not in the original account")
                })?;
            probe.expected.store(expected, Ordering::SeqCst);
            let prepared = self.test_observe_storage_drop(memory.clone(), probe.observed.clone());
            drop(prepared);
            return Err(Error::Backpressure {
                code: "ENCRYPTED_GOVERNANCE_DROP_PROBE".into(),
                message: "test observed original governance candidate destruction".into(),
            });
        }
        Ok(self)
    }
}
