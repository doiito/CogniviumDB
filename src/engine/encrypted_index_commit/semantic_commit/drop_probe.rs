//! One test thread observes its actual native ticket, never a substitute owner.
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
    static PROBE: RefCell<Option<Arc<SemanticDropProbe>>> = const { RefCell::new(None) };
}

pub(in crate::engine) struct SemanticDropProbe {
    pub(in crate::engine) expected: AtomicUsize,
    pub(in crate::engine) observed: Arc<AtomicUsize>,
}
impl SemanticDropProbe {
    pub(in crate::engine) fn new() -> Arc<Self> {
        Arc::new(Self {
            expected: AtomicUsize::new(usize::MAX),
            observed: Arc::new(AtomicUsize::new(usize::MAX)),
        })
    }
}

pub(in crate::engine) struct SemanticDropScope(PhantomData<Rc<()>>);
impl SemanticDropScope {
    pub(in crate::engine) fn enter(probe: Arc<SemanticDropProbe>) -> Self {
        PROBE.with(|slot| {
            let mut slot = slot.borrow_mut();
            assert!(slot.is_none(), "semantic drop probe cannot be nested");
            *slot = Some(probe);
        });
        Self(PhantomData)
    }
}
impl Drop for SemanticDropScope {
    fn drop(&mut self) {
        PROBE.with(|slot| {
            slot.borrow_mut().take();
        });
    }
}

impl<K, O> PreparedSemantic<K, O> {
    pub(in crate::engine) fn test_drop_if_armed(self, memory: &SharedMemoryBudget) -> Result<Self> {
        let probe = PROBE.with(|slot| slot.borrow_mut().take());
        if let Some(probe) = probe {
            // The real WAL byte buffer and its fee are the two fields before
            // Storage. All other original native charges must still be live at
            // the candidate destructor, including compiled/catalog transfers.
            let expected = memory
                .usage()
                .used
                .checked_sub(self.admission._payload_memory.bytes())
                .ok_or_else(|| {
                    corrupt("semantic probe account is not the original payload account")
                })?;
            probe.expected.store(expected, Ordering::SeqCst);
            let prepared = self.test_observe_storage_drop(memory.clone(), probe.observed.clone());
            drop(prepared);
            return Err(Error::Backpressure {
                code: "ENCRYPTED_SEMANTIC_DROP_PROBE".into(),
                message: "test observed the original semantic candidate destruction".into(),
            });
        }
        Ok(self)
    }
}
