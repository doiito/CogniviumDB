//! Observes the original candidate while its storage allocation is still live.
use super::*;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

#[derive(Debug)]
struct ObservedWrite {
    inner: Option<Box<dyn PreparedWrite>>,
    planning: SharedMemoryBudget,
    observed: Arc<AtomicUsize>,
}
impl Drop for ObservedWrite {
    fn drop(&mut self) {
        self.observed
            .store(self.planning.usage().used, Ordering::SeqCst);
    }
}
impl PreparedWrite for ObservedWrite {
    fn mutation_count(&self) -> usize {
        self.inner.as_ref().unwrap().mutation_count()
    }
    fn commit_seq(&self) -> CommitSeq {
        self.inner.as_ref().unwrap().commit_seq()
    }
    fn into_any(mut self: Box<Self>) -> Box<dyn std::any::Any + Send> {
        // LocalStorage still consumes its own original concrete candidate.
        self.inner.take().unwrap().into_any()
    }
}
impl<C, D, O> super::super::prepared::PreparedCommit<C, D, O> {
    pub(in crate::engine) fn test_observe_storage_drop(
        mut self,
        planning: SharedMemoryBudget,
        observed: Arc<AtomicUsize>,
    ) -> Self {
        self.admission.storage = match self.admission.storage {
            PreparedStorage::Admitted(inner) => {
                PreparedStorage::Admitted(Box::new(ObservedWrite {
                    inner: Some(inner),
                    planning,
                    observed,
                }))
            }
            PreparedStorage::Detached(_)
            | PreparedStorage::Pressure(_)
            | PreparedStorage::Refused => {
                panic!("lifetime probe requires admitted storage")
            }
        };
        self
    }
}
