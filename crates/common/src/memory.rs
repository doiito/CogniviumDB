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

impl Budget {
    #[inline]
    fn record_peak(&self, used: usize) {
        // Peak never decreases. A stale low read may cause an extra atomic max;
        // a read already above this sample makes the write unnecessary.
        if used > self.peak.load(Ordering::Relaxed) {
            self.peak.fetch_max(used, Ordering::Relaxed);
        }
    }

    fn reserve_bytes(&self, bytes: usize) -> Result<()> {
        if let Some(parent) = &self.parent {
            parent.0.reserve_bytes(bytes)?;
        }
        match self
            .used
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                used.checked_add(bytes).filter(|&next| next <= self.limit)
            }) {
            Ok(_) => Ok(()),
            Err(_) => {
                if let Some(parent) = &self.parent {
                    parent.0.release_bytes(bytes);
                }
                Err(StableError {
                    code: "MEMORY_BUDGET_EXCEEDED".into(),
                    message: "shared retained allocation budget exhausted".into(),
                    retryable: true,
                })
            }
        }
    }

    fn release_bytes(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        let mut current = self;
        loop {
            // Every decrease captures the preceding balance, including a
            // parent's temporary admission rolled back by a child refusal.
            // A still-live high is captured by usage(), so monotone growth
            // does not require a separate peak RMW for every increment.
            let previous = current.used.fetch_sub(bytes, Ordering::Relaxed);
            current.record_peak(previous);
            match current.parent.as_ref() {
                Some(parent) => current = &parent.0,
                None => return,
            }
        }
    }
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
        self.0.record_peak(used);
        MemoryUsage {
            used,
            peak: self.0.peak.load(Ordering::Relaxed).max(used),
            limit: self.0.limit,
        }
    }

    /// A non-reserving observation of the tightest remaining real account.
    /// Concurrent reservations can change it; `reserve` is still authoritative.
    /// Prepaid sponsorship stops the walk because its parent is already paid.
    pub fn available_bytes(&self) -> usize {
        let mut current = self;
        let mut available = usize::MAX;
        loop {
            available = available.min(
                current
                    .0
                    .limit
                    .saturating_sub(current.0.used.load(Ordering::Relaxed)),
            );
            match current.0.parent.as_ref() {
                Some(parent) => current = parent,
                None => return available,
            }
        }
    }

    /// A reservation reuses this immutable account tree without ancestor boxes.
    /// Its per-token metadata heap is zero. The caller's inline token, shared
    /// budget objects and allocator rounding remain outside this observation.
    pub fn reservation_metadata_bytes(&self) -> Result<usize> {
        Ok(0)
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
        self.0.reserve_bytes(bytes)?;
        Ok(MemoryReservation {
            budget: self.clone(),
            bytes,
        })
    }
}

/// Not Clone: shared owners must share the allocation containing this token.
#[derive(Debug)]
pub struct MemoryReservation {
    budget: SharedMemoryBudget,
    bytes: usize,
}

impl Drop for MemoryReservation {
    fn drop(&mut self) {
        self.budget.0.release_bytes(self.bytes);
    }
}

impl MemoryReservation {
    pub const fn bytes(&self) -> usize {
        self.bytes
    }

    /// No per-token ancestor allocation; shared budget controls are excluded.
    pub fn metadata_heap_bytes(&self) -> Result<usize> {
        self.budget.reservation_metadata_bytes()
    }

    /// Transfers a separately admitted charge into this owner without a new
    /// reservation or an interval in which the parent appears refunded.
    /// Both reservations must have the same complete budget lineage.
    pub fn absorb(&mut self, mut other: Self) -> Result<()> {
        self.absorb_from(&mut other)
    }

    /// Borrowed transfer keeps the source owner intact on failure, so callers
    /// can destroy dependent data before refunding its original reservation.
    pub fn absorb_from(&mut self, other: &mut Self) -> Result<()> {
        self.check_absorb(other)?;
        self.absorb_exact(other);
        Ok(())
    }

    fn check_absorb(&self, other: &Self) -> Result<()> {
        if !self.budget.shares_account(&other.budget)
            || self.bytes.checked_add(other.bytes).is_none()
        {
            return Err(StableError::new(
                "MEMORY_RESERVATION_ABSORB",
                "reservations have different accounts or exceed address space",
            ));
        }
        // Parent links are immutable, so sharing the leaf shares the lineage.
        Ok(())
    }

    fn absorb_exact(&mut self, other: &mut Self) {
        self.bytes += other.bytes;
        other.bytes = 0;
    }

    /// Transfers an existing charge without releasing or re-admitting accounts.
    /// Each leaf handle retains the complete immutable budget lineage.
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
        self.bytes -= bytes;
        Self {
            budget: self.budget.clone(),
            bytes,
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
        self.budget.0.reserve_bytes(additional)?;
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
        self.budget.0.release_bytes(bytes);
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
        Self::try_new(budget, heap_bytes, || Ok(build()))
    }

    /// Reserves before a fallible builder; errors and unwind release admission.
    /// The builder must keep its owned allocations within `heap_bytes`, just as
    /// with `new`. Shared allocations retain their separate original owners.
    pub fn try_new(
        budget: &SharedMemoryBudget,
        heap_bytes: usize,
        build: impl FnOnce() -> Result<T>,
    ) -> Result<Self> {
        let bytes = std::mem::size_of::<Self>()
            .checked_add(4 * std::mem::size_of::<usize>())
            .and_then(|n| n.checked_add(heap_bytes))
            .ok_or_else(|| {
                StableError::new("MEMORY_SIZE_OVERFLOW", "retained allocation size overflow")
            })?;
        let reservation = budget.reserve(bytes)?;
        Ok(Self {
            value: build()?,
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
mod owned_builder_tests;
#[cfg(test)]
mod peak_tests;
#[cfg(test)]
mod reservation_quote_tests;
#[cfg(test)]
mod split_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn concurrent_child_growth_preserves_parent_and_child_high_water_marks() {
        let root = SharedMemoryBudget::new(1024);
        drop(root.reserve(512).unwrap());
        let child = root.child(1024);
        let barrier = std::sync::Barrier::new(9);
        let mut observed = Vec::new();
        std::thread::scope(|scope| {
            for _ in 0..8 {
                let child = child.clone();
                let barrier = &barrier;
                scope.spawn(move || {
                    let mut owner = child.reserve(32).unwrap();
                    for additional in [0, 32, 32] {
                        owner.grow(additional).unwrap();
                        barrier.wait();
                        barrier.wait();
                    }
                });
            }
            for _ in 0..3 {
                barrier.wait();
                observed.push((root.usage(), child.usage()));
                barrier.wait();
            }
        });
        for ((parent, local), expected) in observed.into_iter().zip([256, 512, 768]) {
            assert_eq!(parent.used, expected);
            assert_eq!(local.used, expected);
            assert_eq!(parent.peak, expected.max(512));
            assert_eq!(local.peak, expected);
        }
        assert_eq!(root.usage().used, 0);
        assert_eq!(child.usage().used, 0);
        assert_eq!(root.usage().peak, 768);
        assert_eq!(child.usage().peak, 768);
    }

    #[test]
    fn available_bytes_observes_siblings_all_ancestors_and_local_caps() {
        let root = SharedMemoryBudget::new(128);
        let middle = root.child(96);
        let leaf = middle.child(64);
        let competition = root.child(128).reserve(100).unwrap();
        assert_eq!(leaf.available_bytes(), 28);
        let exact = leaf.reserve(28).unwrap();
        assert_eq!(leaf.available_bytes(), 0);
        assert!(leaf.reserve(1).is_err());
        drop(exact);
        drop(competition);
        assert_eq!(leaf.available_bytes(), 64);
        let middle_owner = middle.reserve(80).unwrap();
        assert_eq!(leaf.available_bytes(), 16);
        drop(middle_owner);
        let local = leaf.reserve(60).unwrap();
        assert_eq!(leaf.available_bytes(), 4);
        drop(local);
        assert_eq!(root.usage().used, 0);
    }

    #[test]
    fn available_prepaid_capacity_does_not_charge_the_full_sponsor_again() {
        let root = SharedMemoryBudget::new(64);
        let prepaid = root.reserve(64).unwrap().into_prepaid_budget();
        let child = prepaid.child(128);
        assert_eq!(root.available_bytes(), 0);
        assert_eq!(child.available_bytes(), 64);
        let observed = child.available_bytes();
        let competing = prepaid.reserve(observed).unwrap();
        assert!(child.reserve(observed).is_err());
        assert_eq!(child.available_bytes(), 0);
        drop(competing);
        assert_eq!(child.available_bytes(), 64);
        drop(child);
        drop(prepaid);
        assert_eq!(root.usage().used, 0);
    }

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
    fn absorbed_reservation_keeps_exact_parent_charge_until_last_owner_drops() {
        let root = SharedMemoryBudget::new(128);
        let child = root.child(96);
        let mut owner = child.reserve(16).unwrap();
        let prepared = child.reserve(24).unwrap();
        owner.absorb(prepared).unwrap();
        assert_eq!(owner.bytes(), 40);
        assert_eq!(child.usage().used, 40);
        assert_eq!(root.usage().used, 40);
        drop(owner);
        assert_eq!(child.usage().used, 0);
        assert_eq!(root.usage().used, 0);
    }

    #[test]
    fn absorbing_foreign_lineage_refuses_without_changing_first_owner() {
        let root = SharedMemoryBudget::new(128);
        let left = root.child(96);
        let right = root.child(96);
        let mut owner = left.reserve(16).unwrap();
        assert_eq!(
            owner.absorb(right.reserve(24).unwrap()).unwrap_err().code,
            "MEMORY_RESERVATION_ABSORB"
        );
        assert_eq!(owner.bytes(), 16);
        assert_eq!(left.usage().used, 16);
        assert_eq!(right.usage().used, 0);
        assert_eq!(root.usage().used, 16);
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
    #[test]
    fn borrowed_transfer_failure_preserves_source_owner_until_dependent_data_is_dropped() {
        let first = SharedMemoryBudget::new(64);
        let second = SharedMemoryBudget::new(64);
        let mut target = first.reserve(32).unwrap();
        let mut source = second.reserve(48).unwrap();
        assert!(target.absorb_from(&mut source).is_err());
        assert_eq!((target.bytes(), source.bytes()), (32, 48));
        assert_eq!((first.usage().used, second.usage().used), (32, 48));
        drop(source);
        assert_eq!(second.usage().used, 0);
        let mut same = first.reserve(16).unwrap();
        target.absorb_from(&mut same).unwrap();
        assert_eq!(
            (target.bytes(), same.bytes(), first.usage().used),
            (48, 0, 48)
        );
        drop(same);
        assert_eq!(first.usage().used, 48);
        drop(target);
        assert_eq!(first.usage().used, 0);
    }
}
