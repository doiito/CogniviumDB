use super::*;

#[test]
fn split_preserves_all_ancestor_charges_and_independent_release() {
    let root = SharedMemoryBudget::new(100);
    let middle = root.child(90);
    let leaf = middle.child(80);
    let mut first = leaf.reserve(80).unwrap();
    let second = first.split_off(30).unwrap();
    assert_eq!((first.bytes(), second.bytes()), (50, 30));
    for budget in [&root, &middle, &leaf] {
        assert_eq!(budget.usage().used, 80);
        assert_eq!(budget.usage().peak, 80);
    }
    drop(first);
    for budget in [&root, &middle, &leaf] {
        assert_eq!(budget.usage().used, 30);
    }
    drop(second);
    for budget in [&root, &middle, &leaf] {
        assert_eq!(budget.usage().used, 0);
    }
}

#[test]
fn zero_full_and_invalid_splits_never_create_an_admission_gap() {
    let root = SharedMemoryBudget::new(100);
    let child = root.child(100);
    let mut owner = child.reserve(100).unwrap();
    assert_eq!(
        owner.split_off(101).unwrap_err().code,
        "MEMORY_RESERVATION_SPLIT"
    );
    assert_eq!(owner.bytes(), 100);
    let zero = owner.split_off(0).unwrap();
    let full = owner.split_off(100).unwrap();
    assert_eq!((owner.bytes(), zero.bytes(), full.bytes()), (0, 0, 100));
    assert!(root.reserve(1).is_err());
    drop((zero, owner));
    assert_eq!(root.usage().used, 100);
    drop(full);
    assert_eq!((root.usage().used, child.usage().used), (0, 0));
}

#[test]
fn split_prepaid_owners_keep_the_original_sponsor_until_the_last_release() {
    let root = SharedMemoryBudget::new(100);
    let prepaid = root.reserve(100).unwrap().into_prepaid_budget();
    let mut first = prepaid.reserve(80).unwrap();
    let second = first.split_off(30).unwrap().into_prepaid_budget();
    let child = second.child(30);
    let allocation = child.reserve(30).unwrap();
    drop((first, prepaid, second, child));
    assert_eq!(root.usage().used, 100);
    drop(allocation);
    assert_eq!(root.usage().used, 0);
    assert_eq!(root.usage().peak, 100);
}
