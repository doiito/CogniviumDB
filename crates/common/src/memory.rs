//! Allocation ownership accounting, not allocator RSS accounting.
use std::ops::Deref;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::{Result, StableError};

#[derive(Debug)]
struct Budget {
    limit: usize,
    used: AtomicUsize,
    peak: AtomicUsize,
    parent: Option<SharedMemoryBudget>,
    prepaid: Option<Box<MemoryReservation>>,
}

#[derive(Debug, Clone)]
pub struct SharedMemoryBudget(Arc<Budget>);

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize)]
pub struct MemoryUsage {
    pub used: usize,
    pub peak: usize,
    pub limit: usize,
}

impl SharedMemoryBudget {
    pub fn new(limit: usize) -> Self {
        Self(Arc::new(Budget {
            limit,
            used: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
            parent: None,
            prepaid: None,
        }))
    }

    /// Creates a local cap whose successful reservations are also charged to
    /// this budget. Child limits may sum beyond the parent to permit borrowing,
    /// while the parent remains the hard aggregate boundary.
    pub fn child(&self, limit: usize) -> Self {
        Self(Arc::new(Budget {
            limit,
            used: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
            parent: Some(self.clone()),
            prepaid: None,
        }))
    }

    pub fn usage(&self) -> MemoryUsage {
        let used = self.0.used.load(Ordering::Relaxed);
        MemoryUsage {
            used,
            peak: self.0.peak.load(Ordering::Relaxed).max(used),
            limit: self.0.limit,
        }
    }

    pub fn shares_account(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    /// Every new reservation here also debits `ancestor` through actual parent
    /// links (or this is the same account). Prepaid sponsorship is not a link:
    /// it already owns a fixed charge and does not debit the sponsor per reserve.
    pub fn charges_to(&self, ancestor: &Self) -> bool {
        let mut current = self;
        loop {
            if current.shares_account(ancestor) {
                return true;
            }
            match current.0.parent.as_ref() {
                Some(parent) => current = parent,
                None => return false,
            }
        }
    }

    /// True only when this budget or an ancestor owns a prior reservation.
    pub fn is_prepaid(&self) -> bool {
        self.prepaid_capacity().is_some()
    }

    /// Returns the usable cap along the path to an already-charged sponsor.
    /// A child may advertise a larger limit than its parent; that excess is
    /// not funded and must not be accepted as an admission guarantee.
    pub fn prepaid_capacity(&self) -> Option<usize> {
        let mut current = self;
        let mut capacity = usize::MAX;
        loop {
            capacity = capacity.min(current.0.limit);
            if current.0.prepaid.is_some() {
                return Some(capacity);
            }
            current = current.0.parent.as_ref()?;
        }
    }

    pub fn reserve(&self, bytes: usize) -> Result<MemoryReservation> {
        let parent = self
            .0
            .parent
            .as_ref()
            .map(|parent| parent.reserve(bytes))
            .transpose()?;
        let previous = self
            .0
            .used
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                used.checked_add(bytes).filter(|&next| next <= self.0.limit)
            })
            .map_err(|_| StableError {
                code: "MEMORY_BUDGET_EXCEEDED".into(),
                message: "shared retained allocation budget exhausted".into(),
                retryable: true,
            })?;
        self.0.peak.fetch_max(previous + bytes, Ordering::Relaxed);
        Ok(MemoryReservation {
            budget: self.clone(),
            bytes,
            _parent: parent.map(Box::new),
        })
    }
}

/// Not Clone: shared owners must share the allocation containing this token.
#[derive(Debug)]
pub struct MemoryReservation {
    budget: SharedMemoryBudget,
    bytes: usize,
    _parent: Option<Box<MemoryReservation>>,
}

impl Drop for MemoryReservation {
    fn drop(&mut self) {
        self.budget.0.used.fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

impl MemoryReservation {
    pub const fn bytes(&self) -> usize {
        self.bytes
    }

    /// Transfers an existing charge without releasing or re-admitting accounts.
    /// Actual ancestor tokens are split as well, so both owners retain lineage.
    pub fn split_off(&mut self, bytes: usize) -> Result<Self> {
        if bytes > self.bytes {
            return Err(StableError::new(
                "MEMORY_RESERVATION_SPLIT",
                "split exceeds owned bytes",
            ));
        }
        Ok(self.split_exact(bytes))
    }

    fn split_exact(&mut self, bytes: usize) -> Self {
        let parent = self
            ._parent
            .as_mut()
            .map(|owner| Box::new(owner.split_exact(bytes)));
        self.bytes -= bytes;
        Self {
            budget: self.budget.clone(),
            bytes,
            _parent: parent,
        }
    }

    /// Delegates this already-charged capacity to a bounded subledger. The
    /// original charge outlives every clone, child and allocation of the new
    /// budget; downstream reservations do not charge its original parent twice.
    pub fn into_prepaid_budget(self) -> SharedMemoryBudget {
        let limit = self.bytes;
        SharedMemoryBudget(Arc::new(Budget {
            limit,
            used: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
            parent: None,
            prepaid: Some(Box::new(self)),
        }))
    }

    /// Extends this non-cloneable owner without creating a second token.
    /// Ancestors are admitted first and rolled back if this local cap rejects.
    pub fn grow(&mut self, additional: usize) -> Result<()> {
        if additional == 0 {
            return Ok(());
        }
        let next_bytes = self.bytes.checked_add(additional).ok_or_else(|| {
            StableError::new(
                "MEMORY_SIZE_OVERFLOW",
                "retained allocation growth exceeds address space",
            )
        })?;
        if let Some(parent) = self._parent.as_mut() {
            parent.grow(additional)?;
        }
        let admitted =
            self.budget
                .0
                .used
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                    used.checked_add(additional)
                        .filter(|&next| next <= self.budget.0.limit)
                });
        let previous = match admitted {
            Ok(previous) => previous,
            Err(_) => {
                if let Some(parent) = self._parent.as_mut() {
                    parent.shrink_exact(additional);
                }
                return Err(StableError {
                    code: "MEMORY_BUDGET_EXCEEDED".into(),
                    message: "shared retained allocation budget exhausted".into(),
                    retryable: true,
                });
            }
        };
        self.budget
            .0
            .peak
            .fetch_max(previous + additional, Ordering::Relaxed);
        self.bytes = next_bytes;
        Ok(())
    }

    /// Returns part of this owner's charge while preserving the same budget
    /// lineage. Over-release is a caller contract error and changes nothing.
    pub fn shrink(&mut self, bytes: usize) -> Result<()> {
        if bytes > self.bytes {
            return Err(StableError::new(
                "MEMORY_RESERVATION_SHRINK",
                "cannot release more bytes than the reservation owns",
            ));
        }
        self.shrink_exact(bytes);
        Ok(())
    }

    fn shrink_exact(&mut self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        self.bytes -= bytes;
        self.budget.0.used.fetch_sub(bytes, Ordering::Relaxed);
        if let Some(parent) = self._parent.as_mut() {
            parent.shrink_exact(bytes);
        }
    }
}

/// Couples a value's lifetime to its allocation charge, including deferred readers.
#[derive(Debug)]
pub struct Retained<T> {
    value: T,
    _reservation: MemoryReservation,
}

impl<T> Retained<T> {
    /// `heap_bytes` describes allocations owned by T, not shared elsewhere.
    /// Includes an Arc control block and conservative per-allocation overhead.
    pub fn new(
        budget: &SharedMemoryBudget,
        heap_bytes: usize,
        build: impl FnOnce() -> T,
    ) -> Result<Self> {
        let bytes = std::mem::size_of::<Self>()
            .checked_add(4 * std::mem::size_of::<usize>())
            .and_then(|n| n.checked_add(heap_bytes))
            .ok_or_else(|| {
                StableError::new("MEMORY_SIZE_OVERFLOW", "retained allocation size overflow")
            })?;
        let reservation = budget.reserve(bytes)?;
        Ok(Self {
            value: build(),
            _reservation: reservation,
        })
    }
}

impl<T> Deref for Retained<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.value
    }
}

#[cfg(test)]
mod split_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checked_reservations_and_last_owner_release() {
        let budget = SharedMemoryBudget::new(1024);
        let value = Arc::new(Retained::new(&budget, 100, || vec![1u8; 100]).unwrap());
        let old = value.clone();
        let used = budget.usage().used;
        assert!(budget.reserve(1024).unwrap_err().retryable);
        assert!(budget.reserve(usize::MAX).is_err());
        assert_eq!(budget.usage().used, used);
        drop(value);
        assert_eq!(budget.usage().used, used);
        drop(old);
        assert_eq!(budget.usage().used, 0);
        assert_eq!(budget.usage().peak, used);
    }

    #[test]
    fn account_identity_distinguishes_clones_children_and_independent_roots() {
        let root = SharedMemoryBudget::new(1024);
        assert!(root.shares_account(&root.clone()));
        assert!(!root.shares_account(&root.child(1024)));
        assert!(!root.shares_account(&SharedMemoryBudget::new(1024)));
    }

    #[test]
    fn charge_ancestry_matches_real_debits_and_stops_at_prepaid_sponsorship() {
        let root = SharedMemoryBudget::new(128);
        let middle = root.child(96);
        let leaf = middle.child(64);
        let sibling = root.child(96);
        assert!(leaf.charges_to(&leaf.clone()));
        assert!(leaf.charges_to(&middle));
        assert!(leaf.charges_to(&root));
        assert!(!root.charges_to(&leaf));
        assert!(!leaf.charges_to(&sibling));
        assert!(!leaf.charges_to(&SharedMemoryBudget::new(128)));
        let owned = leaf.reserve(64).unwrap();
        assert_eq!(root.usage().used, 64);
        assert_eq!(middle.usage().used, 64);
        assert!(leaf.reserve(1).is_err());
        assert_eq!(root.usage().used, 64);
        drop(owned);
        assert_eq!(root.usage().used, 0);

        let prepaid = root.reserve(32).unwrap().into_prepaid_budget();
        let prepaid_child = prepaid.child(32);
        assert!(prepaid_child.charges_to(&prepaid));
        assert!(!prepaid.charges_to(&root));
        assert!(!prepaid_child.charges_to(&root));
        let allocation = prepaid_child.reserve(16).unwrap();
        assert_eq!(root.usage().used, 32);
        drop(prepaid);
        drop(prepaid_child);
        assert_eq!(root.usage().used, 32);
        drop(allocation);
        assert_eq!(root.usage().used, 0);
    }

    #[test]
    fn prepaid_child_spends_one_parent_charge_and_outlives_its_creator() {
        let parent = SharedMemoryBudget::new(100);
        let admission = parent.child(80);
        assert!(!parent.is_prepaid());
        let prepaid = admission.reserve(60).unwrap().into_prepaid_budget();
        assert!(prepaid.is_prepaid());
        assert_eq!(parent.usage().used, 60);
        assert_eq!(prepaid.usage().limit, 60);
        assert!(prepaid.reserve(61).is_err());
        assert_eq!(parent.usage().used, 60);

        let semantic = prepaid.child(40);
        assert!(semantic.is_prepaid());
        assert_eq!(semantic.prepaid_capacity(), Some(40));
        assert_eq!(prepaid.child(80).prepaid_capacity(), Some(60));
        let held = semantic.reserve(40).unwrap();
        assert_eq!(semantic.usage().used, 40);
        assert_eq!(prepaid.usage().used, 40);
        assert_eq!(parent.usage().used, 60);
        assert!(semantic.reserve(1).is_err());
        assert_eq!(parent.usage().used, 60);
        drop(prepaid);
        drop(semantic);
        assert_eq!(parent.usage().used, 60);
        drop(held);
        assert_eq!(parent.usage().used, 0);
        assert_eq!(admission.usage().used, 0);
    }

    #[test]
    fn adjustable_reservation_rolls_back_every_failed_growth() {
        let root = SharedMemoryBudget::new(100);
        let child = root.child(50);
        let mut owned = child.reserve(40).unwrap();
        assert_eq!(owned.bytes(), 40);
        assert!(owned.grow(20).unwrap_err().retryable);
        assert_eq!(owned.bytes(), 40);
        assert_eq!(child.usage().used, 40);
        assert_eq!(root.usage().used, 40);

        let competing = root.reserve(50).unwrap();
        assert!(owned.grow(20).unwrap_err().retryable);
        assert_eq!(owned.bytes(), 40);
        assert_eq!(child.usage().used, 40);
        assert_eq!(root.usage().used, 90);
        drop(competing);
        owned.grow(10).unwrap();
        assert_eq!(owned.bytes(), 50);
        assert_eq!(child.usage().used, 50);
        assert_eq!(root.usage().used, 50);
        drop(owned);
        assert_eq!(child.usage().used, 0);
        assert_eq!(root.usage().used, 0);
    }

    #[test]
    fn adjustable_reservation_shrink_overflow_and_unwind_are_exact() {
        let root = SharedMemoryBudget::new(96);
        let child = root.child(80);
        let mut owned = child.reserve(32).unwrap();
        owned.grow(16).unwrap();
        owned.shrink(7).unwrap();
        assert_eq!(owned.bytes(), 41);
        assert_eq!(child.usage().used, 41);
        assert_eq!(root.usage().used, 41);
        assert_eq!(
            owned.shrink(42).unwrap_err().code,
            "MEMORY_RESERVATION_SHRINK"
        );
        assert_eq!(owned.bytes(), 41);
        assert_eq!(
            owned.grow(usize::MAX).unwrap_err().code,
            "MEMORY_SIZE_OVERFLOW"
        );
        assert_eq!(child.usage().used, 41);
        assert_eq!(root.usage().used, 41);

        let unwind = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut temporary = child.reserve(8).unwrap();
            temporary.grow(4).unwrap();
            panic!("exercise adjustable reservation unwind");
        }));
        assert!(unwind.is_err());
        assert_eq!(child.usage().used, 41);
        assert_eq!(root.usage().used, 41);
        owned.shrink(41).unwrap();
        assert_eq!(owned.bytes(), 0);
        drop(owned);
        assert_eq!(child.usage().used, 0);
        assert_eq!(root.usage().used, 0);
    }

    #[test]
    fn concurrent_reservations_never_exceed_limit() {
        let budget = SharedMemoryBudget::new(256);
        std::thread::scope(|scope| {
            for _ in 0..8 {
                let budget = &budget;
                scope.spawn(move || {
                    for _ in 0..1000 {
                        if let Ok(reservation) = budget.reserve(64) {
                            assert!(budget.usage().used <= 256);
                            std::thread::yield_now();
                            drop(reservation);
                        }
                    }
                });
            }
        });
        assert_eq!(budget.usage().used, 0);
        assert!(budget.usage().peak <= 256);
    }

    #[test]
    fn children_share_parent_and_failed_local_reservation_rolls_back_parent() {
        let parent = SharedMemoryBudget::new(256);
        let first = parent.child(256);
        let second = parent.child(256);
        let held = first.reserve(192).unwrap();
        assert_eq!(parent.usage().used, 192);
        assert_eq!(first.usage().used, 192);
        assert!(second.reserve(128).unwrap_err().retryable);
        assert_eq!(parent.usage().used, 192);
        assert_eq!(second.usage().used, 0);

        let too_small = parent.child(32);
        assert!(too_small.reserve(64).unwrap_err().retryable);
        assert_eq!(parent.usage().used, 192);
        drop(held);
        assert_eq!(parent.usage().used, 0);
        assert_eq!(first.usage().used, 0);
    }

    #[test]
    fn nested_children_release_every_ancestor_once_under_concurrency() {
        let root = SharedMemoryBudget::new(512);
        let middle = root.child(384);
        let leaf = middle.child(256);
        std::thread::scope(|scope| {
            for _ in 0..8 {
                let leaf = &leaf;
                let middle = &middle;
                let root = &root;
                scope.spawn(move || {
                    for _ in 0..1_000 {
                        if let Ok(reservation) = leaf.reserve(32) {
                            assert!(leaf.usage().used <= 256);
                            assert!(middle.usage().used <= 384);
                            assert!(root.usage().used <= 512);
                            drop(reservation);
                        }
                    }
                });
            }
        });
        assert_eq!(leaf.usage().used, 0);
        assert_eq!(middle.usage().used, 0);
        assert_eq!(root.usage().used, 0);
    }
}
