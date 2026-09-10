use super::*;

#[test]
fn unwinding_loader_releases_admission_without_poisoning_cache() {
    let cache = BoundedCache::<u64, Vec<u8>>::new(2, 4096);
    let result = std::panic::catch_unwind(|| {
        let _ = cache.get_or_load(1, 128, || panic!("cancelled loader"));
    });
    assert!(result.is_err());
    assert_eq!(cache.usage().unwrap().used_bytes, 0);
    assert!(
        cache
            .get_or_load(1, 128, || Ok(vec![1; 128]))
            .unwrap()
            .is_some()
    );
}

#[test]
fn preallocation_admission_and_loader_errors_do_not_leak() {
    let cache = BoundedCache::<u64, Vec<u8>>::new(2, 4096);
    assert!(
        cache
            .get_or_load(1, 4096, || panic!("must reserve first"))
            .unwrap()
            .is_none()
    );
    assert!(
        cache
            .get_or_load(1, usize::MAX, || panic!("overflow"))
            .is_err()
    );
    assert_eq!(cache.usage().unwrap().used_bytes, 0);
    let result = cache.get_or_load(1, 64, || {
        assert!(cache.usage().unwrap().used_bytes >= 64); // Loader holds no lock.
        Err(StableError::new("TEST_LOAD", "failure"))
    });
    assert_eq!(result.unwrap_err().code, "TEST_LOAD");
    assert_eq!(cache.usage().unwrap().used_bytes, 0);
    assert_eq!(cache.usage().unwrap().load_errors, 1);
    for cache in [
        BoundedCache::<u64, Vec<u8>>::new(0, 1024),
        BoundedCache::new(2, 0),
    ] {
        assert!(
            cache
                .get_or_load(1, 0, || panic!("disabled"))
                .unwrap()
                .is_none()
        );
    }
}

#[test]
fn lru_limits_and_pins_survive_clear_and_cache_drop() {
    let cache = BoundedCache::new(2, 4096);
    let first = cache
        .get_or_load(1u64, 64, || Ok(vec![1; 64]))
        .unwrap()
        .unwrap();
    drop(cache.get_or_load(2, 64, || Ok(vec![2; 64])).unwrap());
    drop(cache.get_or_load(3, 64, || Ok(vec![3; 64])).unwrap());
    assert!(cache.get(&2).unwrap().is_none());
    assert!(cache.get(&1).unwrap().is_some());
    assert_eq!(cache.usage().unwrap().entries, 2);
    let third = cache.get(&3).unwrap().unwrap();
    assert!(
        cache
            .get_or_load(4, 64, || panic!("both pinned"))
            .unwrap()
            .is_none()
    );
    let before = cache.usage().unwrap().used_bytes;
    cache.clear().unwrap();
    assert_eq!(cache.usage().unwrap().entries, 0);
    assert_eq!(cache.usage().unwrap().used_bytes, before);
    let budget = cache.budget.clone();
    drop(cache);
    assert_eq!(first[0], 1);
    assert_eq!(third[0], 3);
    drop(first);
    assert!(budget.usage().used > 0);
    drop(third);
    assert_eq!(budget.usage().used, 0);
}

#[test]
fn simultaneous_duplicate_loads_publish_one_accounted_entry() {
    let cache = BoundedCache::new(4, 8192);
    let barrier = std::sync::Barrier::new(4);
    std::thread::scope(|scope| {
        let handles = (0..4)
            .map(|_| {
                scope.spawn(|| {
                    cache
                        .get_or_load(7u64, 128, || {
                            barrier.wait();
                            Ok(vec![7; 128])
                        })
                        .unwrap()
                        .unwrap()
                })
            })
            .collect::<Vec<_>>();
        let values = handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect::<Vec<_>>();
        assert!(values.iter().all(|value| Arc::ptr_eq(value, &values[0])));
    });
    let usage = cache.usage().unwrap();
    assert_eq!(usage.entries, 1);
    assert_eq!(usage.loads, 4);
    assert_eq!(usage.duplicate_loads, 3);
    assert!(usage.peak_bytes <= usage.limit_bytes);
    assert_eq!(usage.peak_bytes, usage.used_bytes * 4);
}

#[test]
fn recency_wrap_and_shared_budget_competition_are_bounded() {
    let cache = BoundedCache::new(3, 2048);
    let pinned = cache
        .get_or_load(1u64, 64, || Ok(vec![1; 64]))
        .unwrap()
        .unwrap();
    cache.lock().unwrap().clock = u64::MAX;
    assert!(cache.get(&1).unwrap().is_none());
    assert!(cache.usage().unwrap().used_bytes > 0);
    std::thread::scope(|scope| {
        for n in 0..8 {
            let cache = &cache;
            scope.spawn(move || {
                for i in 0..100 {
                    let value = cache
                        .get_or_load(n * 100 + i, 64, || Ok(vec![2; 64]))
                        .unwrap();
                    assert!(cache.usage().unwrap().used_bytes <= 2048);
                    drop(value);
                }
            });
        }
    });
    assert!(cache.usage().unwrap().entries <= 3);
    drop(pinned);
    cache.clear().unwrap();
    assert_eq!(cache.usage().unwrap().used_bytes, 0);
}

#[test]
fn injected_child_budgets_compete_through_the_parent() {
    let parent = SharedMemoryBudget::new(2_048);
    let first = BoundedCache::with_budget(4, parent.child(2_048));
    let second = BoundedCache::with_budget(4, parent.child(2_048));
    let pinned = first
        .get_or_load(1u64, 800, || Ok(vec![1; 800]))
        .unwrap()
        .unwrap();
    let parent_after_first = parent.usage();
    assert_eq!(parent_after_first.used, first.usage().unwrap().used_bytes);
    assert!(parent_after_first.used >= 800);

    assert!(
        second
            .get_or_load(2u64, 800, || panic!("parent admission must precede loader"))
            .unwrap()
            .is_none()
    );
    assert_eq!(second.usage().unwrap().loads, 0);
    assert_eq!(parent.usage().used, parent_after_first.used);

    first.clear().unwrap();
    assert_eq!(parent.usage().used, parent_after_first.used);
    drop(pinned);
    assert_eq!(parent.usage().used, 0);
    assert!(
        second
            .get_or_load(2, 800, || Ok(vec![2; 800]))
            .unwrap()
            .is_some()
    );
    assert!(parent.usage().used <= parent.usage().limit);
}
