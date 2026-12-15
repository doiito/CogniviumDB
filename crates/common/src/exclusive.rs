//! An owned, non-cloneable permit for a bounded in-flight operation.
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

#[derive(Debug, Clone, Default)]
pub struct ExclusiveGate(Arc<AtomicBool>);

impl ExclusiveGate {
    /// Compares the original admission identity without acquiring either gate.
    pub fn same_gate(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    pub fn is_held(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }

    pub fn try_acquire(&self) -> Option<ExclusivePermit> {
        self.0
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .ok()
            .map(|_| ExclusivePermit(self.clone()))
    }
}

#[derive(Debug)]
pub struct ExclusivePermit(ExclusiveGate);

impl ExclusivePermit {
    pub fn belongs_to(&self, gate: &ExclusiveGate) -> bool {
        Arc::ptr_eq(&self.0.0, &gate.0)
    }
}

impl Drop for ExclusivePermit {
    fn drop(&mut self) {
        self.0.0.store(false, Ordering::Release);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    #[test]
    fn ownership_transfer_and_drop_restore_admission() {
        let gate = ExclusiveGate::default();
        let permit = gate.try_acquire().unwrap();
        assert!(gate.same_gate(&gate.clone()));
        assert!(!gate.same_gate(&ExclusiveGate::default()));
        assert!(permit.belongs_to(&gate.clone()));
        assert!(!permit.belongs_to(&ExclusiveGate::default()));
        assert!(gate.try_acquire().is_none());
        std::thread::spawn(move || drop(permit)).join().unwrap();
        assert!(!gate.is_held());
        assert!(gate.try_acquire().is_some());
    }

    #[test]
    fn concurrent_owners_are_exclusive() {
        let gate = ExclusiveGate::default();
        let owners = AtomicUsize::new(0);
        std::thread::scope(|scope| {
            for _ in 0..8 {
                let gate = &gate;
                let owners = &owners;
                scope.spawn(move || {
                    for _ in 0..1000 {
                        if let Some(_permit) = gate.try_acquire() {
                            assert_eq!(owners.fetch_add(1, Ordering::Relaxed), 0);
                            std::thread::yield_now();
                            assert_eq!(owners.fetch_sub(1, Ordering::Relaxed), 1);
                        }
                    }
                });
            }
        });
        assert!(!gate.is_held());
    }
}
