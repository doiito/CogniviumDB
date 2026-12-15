use std::collections::BTreeMap;

use super::*;

fn check<K: Ord, V>(root: &Link<K, V>, low: Option<&K>, high: Option<&K>) -> (usize, usize) {
    let Some(n) = root else {
        return (0, 0);
    };
    assert!(low.is_none_or(|key| key < &n.entry.key));
    assert!(high.is_none_or(|key| key > &n.entry.key));
    let (lh, lc) = check(&n.left, low, Some(&n.entry.key));
    let (rh, rc) = check(&n.right, Some(&n.entry.key), high);
    assert!(lh.abs_diff(rh) <= 1);
    assert_eq!(n.height, lh.max(rh) + 1);
    assert_eq!(n.count, lc + rc + 1);
    (n.height, n.count)
}

fn compare(map: &PersistentMap<u32, u32>, oracle: &BTreeMap<u32, u32>) {
    check(&map.root, None, None);
    assert_eq!(map.len(), oracle.len());
    assert_eq!(
        map.first().map(|e| (&e.key, &e.value)),
        oracle.first_key_value()
    );
    assert_eq!(
        map.last().map(|e| (&e.key, &e.value)),
        oracle.last_key_value()
    );
    assert_eq!(
        map.cursor().map(|e| (e.key, e.value)).collect::<Vec<_>>(),
        oracle.iter().map(|(&k, &v)| (k, v)).collect::<Vec<_>>()
    );
    for key in 0..260 {
        assert_eq!(map.get(&key), oracle.get(&key));
        assert_eq!(
            map.floor(&key).map(|e| (e.key, e.value)),
            oracle.range(..=key).next_back().map(|(&k, &v)| (k, v))
        );
    }
}

#[test]
fn borrowed_pair_floor_matches_ordered_predecessors_without_clone() {
    #[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
    struct Part(u64);

    let budget = SharedMemoryBudget::new(64 * 1024);
    let mut map = PersistentMap::new(budget.clone());
    let mut oracle = BTreeMap::new();
    assert!(map.floor_pair(&Part(0), &Part(0)).is_none());
    for (a, b) in [(3, 5), (1, 0), (1, 6), (3, 1), (5, u64::MAX)] {
        map.try_insert_with((Part(a), Part(b)), 0, || (a, b))
            .unwrap();
        oracle.insert((a, b), (a, b));
    }
    let before = budget.usage();
    for a in 0..=6 {
        for b in [0, 1, 2, 4, 5, 6, 7, u64::MAX] {
            let found = map.floor_pair(&Part(a), &Part(b));
            let expected = oracle.range(..=(a, b)).next_back().map(|(_, v)| *v);
            assert_eq!(found.map(|entry| entry.value), expected);
        }
    }
    assert_eq!(before, budget.usage());
}

#[test]
fn randomized_insert_replace_delete_floor_and_old_roots() {
    let budget = SharedMemoryBudget::new(16 * 1024 * 1024);
    let mut map = PersistentMap::new(budget.clone());
    let mut oracle = BTreeMap::new();
    let mut retained = Vec::new();
    let mut rng = 713u64;
    for i in 0..4000 {
        rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1);
        let key = ((rng >> 32) % 257) as u32;
        if rng.is_multiple_of(3) {
            assert_eq!(map.try_remove(&key).unwrap(), oracle.remove(&key).is_some());
        } else {
            map.try_insert_with(key, 0, || i).unwrap();
            oracle.insert(key, i);
        }
        if i % 257 == 0 {
            retained.push((map.clone(), oracle.clone()));
        }
        if i % 31 == 0 {
            compare(&map, &oracle);
        }
    }
    compare(&map, &oracle);
    for (old, expected) in &retained {
        compare(old, expected);
    }
    for key in 0..260 {
        map.try_remove(&key).unwrap();
        check(&map.root, None, None);
    }
    assert!(map.is_empty());
    drop(retained);
    assert_eq!(budget.usage().used, 0);
}

#[test]
fn sorted_reverse_and_each_rotation_shape() {
    for keys in [
        vec![3, 2, 1],
        vec![1, 2, 3],
        vec![3, 1, 2],
        vec![1, 3, 2],
        (0..1000).collect(),
        (0..1000).rev().collect(),
    ] {
        let mut map = PersistentMap::new(SharedMemoryBudget::new(2 * 1024 * 1024));
        for key in keys {
            map.try_insert_with(key, 0, || key).unwrap();
            check(&map.root, None, None);
        }
    }
}

#[test]
fn non_clone_values_owned_cursor_cross_thread_and_constant_root_clone() {
    #[derive(Debug)]
    struct Value(u32);
    let budget = SharedMemoryBudget::new(128 * 1024);
    let mut map = PersistentMap::new(budget.clone());
    for key in 0..100 {
        map.try_insert_with(key, 0, || Value(key)).unwrap();
    }
    let used = budget.usage().used;
    let old = map.clone();
    assert_eq!(budget.usage().used, used);
    assert!(Arc::ptr_eq(
        map.root.as_ref().unwrap(),
        old.root.as_ref().unwrap()
    ));
    let cursor = old.cursor();
    drop(old);
    map.clear();
    assert!(budget.usage().used > 0);
    std::thread::spawn(move || {
        for (i, entry) in cursor.enumerate() {
            assert_eq!(entry.value.0, i as u32);
        }
    })
    .join()
    .unwrap();
    assert_eq!(budget.usage().used, 0);
}

#[test]
fn allocation_failure_is_atomic_for_insert_replace_delete() {
    let budget = SharedMemoryBudget::new(128 * 1024);
    let mut map = PersistentMap::new(budget.clone());
    let mut oracle = BTreeMap::new();
    for key in 0..100 {
        map.try_insert_with(key, 0, || key).unwrap();
        oracle.insert(key, key);
    }
    let used = budget.usage().used;
    let reservation = budget.reserve(budget.usage().limit - used).unwrap();
    assert!(
        map.try_insert_with(200, 0, || panic!("must reserve before build"))
            .is_err()
    );
    assert!(map.try_insert_with(50, 0, || 300).is_err());
    assert!(map.try_remove(&1).is_err());
    compare(&map, &oracle);
    drop(reservation);
    assert_eq!(budget.usage().used, used);
    map.try_insert_with(200, 0, || 200).unwrap();
    map.try_remove(&1).unwrap();
    drop(map);
    assert_eq!(budget.usage().used, 0);
}

#[test]
fn lower_bound_cursor_matches_ordered_map_and_pins_old_root() {
    let budget = SharedMemoryBudget::new(2 * 1024 * 1024);
    let mut map = PersistentMap::new(budget.clone());
    let mut oracle = BTreeMap::new();
    for key in (1..=255).step_by(2) {
        map.try_insert_with(key, 0, || key * 10).unwrap();
        oracle.insert(key, key * 10);
    }
    for start in 0..=257 {
        let actual = map
            .lower_bound_cursor(&start)
            .map(|entry| (entry.key, entry.value))
            .collect::<Vec<_>>();
        let expected = oracle
            .range(start..)
            .map(|(&key, &value)| (key, value))
            .collect::<Vec<_>>();
        assert_eq!(actual, expected, "lower bound {start}");
    }

    let cursor = map.lower_bound_cursor(&128);
    map.clear();
    assert!(budget.usage().used > 0);
    assert_eq!(
        cursor
            .map(|entry| (entry.key, entry.value))
            .collect::<Vec<_>>(),
        oracle
            .range(128..)
            .map(|(&key, &value)| (key, value))
            .collect::<Vec<_>>()
    );
    assert_eq!(budget.usage().used, 0);
}
