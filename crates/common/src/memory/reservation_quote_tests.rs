use super::*;

#[test]
fn quote_matches_flat_token_storage_without_changing_ancestor_charges() {
    let root = SharedMemoryBudget::new(4096);
    let child = root.child(2048);
    let leaf = child.child(1024);
    assert_eq!(size_of::<MemoryReservation>(), 2 * size_of::<usize>());
    for budget in [&root, &child, &leaf] {
        let quote = budget.reservation_metadata_bytes().unwrap();
        assert_eq!(quote, 0);
        assert_eq!(root.usage().used, 0);
        let mut token = budget.reserve(7).unwrap();
        assert_eq!(token.metadata_heap_bytes().unwrap(), quote);
        assert_eq!(
            root.usage().used,
            7,
            "reserve retains its original semantics"
        );
        token.grow(3).unwrap();
        let split = token.split_off(4).unwrap();
        assert_eq!(split.metadata_heap_bytes().unwrap(), quote);
        assert_eq!(token.metadata_heap_bytes().unwrap(), quote);
        drop(split);
        drop(token);
        assert_eq!(root.usage().used, 0);
    }
}

#[test]
fn prepaid_boundary_is_not_a_second_parent_token_chain() {
    let root = SharedMemoryBudget::new(1024);
    let sponsor = root.child(1024).reserve(512).unwrap();
    let prepaid = sponsor.into_prepaid_budget();
    assert_eq!(prepaid.reservation_metadata_bytes().unwrap(), 0);
    let leaf = prepaid.child(512);
    assert_eq!(leaf.reservation_metadata_bytes().unwrap(), 0);
    let token = leaf.reserve(32).unwrap();
    assert_eq!(root.usage().used, 512);
    drop(prepaid);
    drop(leaf);
    assert_eq!(root.usage().used, 512);
    drop(token);
    assert_eq!(root.usage().used, 0);
}

#[test]
fn last_split_leaf_token_keeps_all_ancestor_accounts_alive() {
    let root = SharedMemoryBudget::new(128);
    let middle = root.child(96);
    let leaf = middle.child(64);
    let weak = [
        Arc::downgrade(&root.0),
        Arc::downgrade(&middle.0),
        Arc::downgrade(&leaf.0),
    ];
    let mut first = leaf.reserve(64).unwrap();
    let second = first.split_off(16).unwrap();
    drop((root, middle, leaf));
    for budget in &weak {
        assert_eq!(
            SharedMemoryBudget(budget.upgrade().unwrap()).usage().used,
            64
        );
    }
    drop(first);
    for budget in &weak {
        assert_eq!(
            SharedMemoryBudget(budget.upgrade().unwrap()).usage().used,
            16
        );
    }
    drop(second);
    assert!(weak.iter().all(|budget| budget.upgrade().is_none()));
}

#[test]
fn refusal_at_each_level_refunds_only_the_new_ancestor_prefix() {
    let root = SharedMemoryBudget::new(80);
    let middle = root.child(50);
    let leaf = middle.child(30);
    let competing = root.reserve(60).unwrap();
    assert!(leaf.reserve(30).is_err());
    assert_eq!(
        (root.usage().used, middle.usage().used, leaf.usage().used),
        (60, 0, 0)
    );
    drop(competing);
    let competing = middle.reserve(40).unwrap();
    assert!(leaf.reserve(20).is_err());
    assert_eq!(
        (root.usage().used, middle.usage().used, leaf.usage().used),
        (40, 40, 0)
    );
    let mut owned = leaf.reserve(10).unwrap();
    assert!(owned.grow(1).is_err());
    assert_eq!(
        (root.usage().used, middle.usage().used, leaf.usage().used),
        (50, 50, 10)
    );
    drop(competing);
    assert!(owned.grow(25).is_err());
    assert_eq!(owned.bytes(), 10);
    assert_eq!(
        (root.usage().used, middle.usage().used, leaf.usage().used),
        (10, 10, 10)
    );
    drop(owned);
    assert_eq!(
        (root.usage().used, middle.usage().used, leaf.usage().used),
        (0, 0, 0)
    );
}
