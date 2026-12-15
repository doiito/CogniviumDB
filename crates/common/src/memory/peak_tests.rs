use super::*;
use std::sync::Barrier;

// Eager, single-threaded contract oracle. A rejected admission has no final
// charge, but every accepted prefix of the root-to-leaf path saw a real high.
// It has no atomics, lazy peak maintenance or dependency on Budget internals.
struct Ledger {
    parent: [Option<usize>; 4],
    usage: [MemoryUsage; 4],
}

impl Ledger {
    fn new() -> Self {
        Self {
            parent: [None, Some(0), Some(1), Some(0)],
            usage: [128, 96, 64, 80].map(|limit| MemoryUsage {
                limit,
                ..MemoryUsage::default()
            }),
        }
    }

    fn path(&self, leaf: usize) -> Vec<usize> {
        let mut path = vec![leaf];
        while let Some(parent) = self.parent[*path.last().unwrap()] {
            path.push(parent);
        }
        path.reverse();
        path
    }

    fn admit(&mut self, leaf: usize, bytes: usize) -> bool {
        let path = self.path(leaf);
        let accepted = path
            .iter()
            .take_while(|&&id| {
                self.usage[id]
                    .used
                    .checked_add(bytes)
                    .is_some_and(|next| next <= self.usage[id].limit)
            })
            .count();
        for &id in &path[..accepted] {
            self.usage[id].peak = self.usage[id].peak.max(self.usage[id].used + bytes);
        }
        if accepted != path.len() {
            return false;
        }
        for id in path {
            self.usage[id].used += bytes;
        }
        true
    }

    fn refund(&mut self, leaf: usize, bytes: usize) {
        for id in self.path(leaf) {
            self.usage[id].used -= bytes;
        }
    }

    fn check(&self, budgets: &[SharedMemoryBudget; 4]) {
        for (budget, expected) in budgets.iter().zip(self.usage) {
            assert_eq!(budget.usage(), expected);
        }
    }
}

#[test]
fn eager_ledger_matches_mixed_ownership_refusals_and_ancestor_transients() {
    let root = SharedMemoryBudget::new(128);
    let middle = root.child(96);
    let budgets = [
        root.clone(),
        middle.clone(),
        middle.child(64),
        root.child(80),
    ];
    let mut ledger = Ledger::new();
    assert!(ledger.admit(2, 32));
    let mut owner = budgets[2].reserve(32).unwrap();
    ledger.check(&budgets);
    assert!(ledger.admit(2, 16));
    owner.grow(16).unwrap();
    ledger.check(&budgets);
    assert!(ledger.admit(3, 24));
    let mut sibling = budgets[3].reserve(24).unwrap();
    ledger.check(&budgets);
    assert!(!ledger.admit(2, 17));
    assert!(owner.grow(17).is_err());
    ledger.check(&budgets);
    assert!(!ledger.admit(1, 49));
    assert!(budgets[1].reserve(49).is_err());
    ledger.check(&budgets);
    assert!(!ledger.admit(3, 57));
    assert!(budgets[3].reserve(57).is_err());
    ledger.check(&budgets);
    assert_eq!(
        owner.grow(usize::MAX).unwrap_err().code,
        "MEMORY_SIZE_OVERFLOW"
    );
    ledger.check(&budgets);
    assert!(owner.shrink(49).is_err());
    assert!(owner.split_off(49).is_err());
    ledger.check(&budgets);
    owner.shrink(7).unwrap();
    ledger.refund(2, 7);
    ledger.check(&budgets);
    let mut split = owner.split_off(13).unwrap();
    assert_eq!((owner.bytes(), split.bytes()), (28, 13));
    ledger.check(&budgets);
    owner.absorb_from(&mut split).unwrap();
    assert_eq!((owner.bytes(), split.bytes()), (41, 0));
    ledger.check(&budgets);
    assert!(owner.absorb_from(&mut sibling).is_err());
    assert_eq!((owner.bytes(), sibling.bytes()), (41, 24));
    ledger.check(&budgets);
    drop(split);
    ledger.check(&budgets);
    drop(owner);
    ledger.refund(2, 41);
    ledger.check(&budgets);
    drop(sibling);
    ledger.refund(3, 24);
    ledger.check(&budgets);
}

#[test]
fn unobserved_monotone_growth_survives_partial_and_complete_release() {
    let root = SharedMemoryBudget::new(100);
    let middle = root.child(90);
    let leaf = middle.child(80);
    let mut owner = leaf.reserve(1).unwrap();
    for additional in [3, 8, 16, 32, 20, 0] {
        owner.grow(additional).unwrap();
    }
    owner.shrink(31).unwrap();
    // No public usage observation before the first decrease.
    for budget in [&root, &middle, &leaf] {
        assert_eq!((budget.usage().used, budget.usage().peak), (49, 80));
    }
    drop(owner);
    for budget in [&root, &middle, &leaf] {
        assert_eq!((budget.usage().used, budget.usage().peak), (0, 80));
    }
    let unobserved = leaf.reserve(70).unwrap();
    drop(unobserved);
    assert_eq!(leaf.usage().peak, 80);
}

#[test]
fn unobserved_failed_child_admission_keeps_each_accepted_ancestor_peak() {
    let root = SharedMemoryBudget::new(100);
    let middle = root.child(90);
    let leaf = middle.child(20);
    let owner = leaf.reserve(17).unwrap();
    assert!(leaf.reserve(4).is_err());
    assert!(middle.reserve(74).is_err());
    // Root temporarily held 91; middle only reached 21; leaf never exceeded 17.
    drop(owner);
    for (budget, peak) in [(&root, 91), (&middle, 21), (&leaf, 17)] {
        assert_eq!((budget.usage().used, budget.usage().peak), (0, peak));
    }
    let zero = root.child(0);
    assert!(zero.reserve(100).is_err());
    assert_eq!(root.usage().peak, 100);
    assert_eq!(zero.usage().peak, 0);
}

#[test]
fn prepaid_unobserved_growth_and_last_owner_preserve_separate_peaks() {
    let root = SharedMemoryBudget::new(100);
    let prepaid = root.reserve(80).unwrap().into_prepaid_budget();
    let leaf = prepaid.child(64);
    let mut owner = leaf.reserve(16).unwrap();
    owner.grow(48).unwrap();
    owner.shrink(9).unwrap();
    assert_eq!((prepaid.usage().used, prepaid.usage().peak), (55, 64));
    assert_eq!((leaf.usage().used, leaf.usage().peak), (55, 64));
    let last = owner.split_off(55).unwrap();
    drop((owner, leaf, prepaid));
    assert_eq!((root.usage().used, root.usage().peak), (80, 80));
    drop(last);
    assert_eq!((root.usage().used, root.usage().peak), (0, 80));
}

#[test]
fn unwinding_and_last_retained_owner_capture_unobserved_high_water() {
    let root = SharedMemoryBudget::new(128);
    let leaf = root.child(96);
    let unwind = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut owner = leaf.reserve(32).unwrap();
        owner.grow(48).unwrap();
        panic!("release unobserved growth during unwind");
    }));
    assert!(unwind.is_err());
    for budget in [&root, &leaf] {
        assert_eq!((budget.usage().used, budget.usage().peak), (0, 80));
    }
    let overhead = std::mem::size_of::<Retained<u8>>() + 4 * std::mem::size_of::<usize>();
    let retained = Arc::new(Retained::new(&leaf, 96 - overhead, || 7u8).unwrap());
    let last = retained.clone();
    drop(retained);
    assert_eq!(root.usage().used, 96);
    drop(last);
    assert_eq!((root.usage().used, root.usage().peak), (0, 96));
}

#[test]
fn eight_unobserved_concurrent_owners_capture_the_joint_peak_on_release() {
    let root = SharedMemoryBudget::new(1024);
    let leaf = root.child(768);
    let barrier = Barrier::new(8);
    std::thread::scope(|scope| {
        for _ in 0..8 {
            let (leaf, barrier) = (&leaf, &barrier);
            scope.spawn(move || {
                let mut owner = leaf.reserve(32).unwrap();
                owner.grow(64).unwrap();
                barrier.wait();
                // All 768 bytes are live, without any intervening usage call.
                drop(owner);
            });
        }
    });
    for budget in [&root, &leaf] {
        assert_eq!((budget.usage().used, budget.usage().peak), (0, 768));
    }
}

#[test]
fn concurrent_observer_retains_monotone_peaks_across_repeated_growth_and_drop() {
    let root = SharedMemoryBudget::new(1024);
    let leaf = root.child(768);
    let barrier = Barrier::new(9);
    std::thread::scope(|scope| {
        for _ in 0..8 {
            let (leaf, barrier) = (&leaf, &barrier);
            scope.spawn(move || {
                for _ in 0..64 {
                    let mut owner = leaf.reserve(32).unwrap();
                    owner.grow(64).unwrap();
                    barrier.wait();
                    barrier.wait();
                    drop(owner);
                    barrier.wait();
                }
            });
        }
        let mut previous = [0; 2];
        for _ in 0..64 {
            barrier.wait();
            for (id, budget) in [&root, &leaf].into_iter().enumerate() {
                let usage = budget.usage();
                assert_eq!((usage.used, usage.peak), (768, 768));
                assert!(usage.peak >= previous[id]);
                previous[id] = usage.peak;
            }
            barrier.wait();
            // Race with the releases; snapshots are per field, not a pairwise
            // linearizable balance, but observed peaks must never decrease.
            for (id, budget) in [&root, &leaf].into_iter().enumerate() {
                let usage = budget.usage();
                assert!(usage.peak >= usage.used);
                assert!(usage.peak >= previous[id]);
                previous[id] = usage.peak;
            }
            barrier.wait();
        }
    });
    assert_eq!((root.usage().used, root.usage().peak), (0, 768));
    assert_eq!((leaf.usage().used, leaf.usage().peak), (0, 768));
}
