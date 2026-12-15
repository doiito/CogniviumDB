use super::*;

fn packed(min: &str, max: &str, prefix: &str) -> FenceBounds {
    assert!(min.starts_with(prefix) && max.starts_with(prefix));
    let full = prefix.is_empty();
    let mut data = prefix.to_owned();
    let min_start = data.len();
    data.push_str(&min[prefix.len()..]);
    let max_start = data.len();
    data.push_str(&max[prefix.len()..]);
    let block = Arc::new(KeyBlock {
        prefix_len: prefix.len(),
        data: data.into_boxed_str(),
        _reservation: None,
    });
    FenceBounds::from_slots(
        block,
        Slot::new(min_start, min.len() - prefix.len(), full).unwrap(),
        Slot::new(max_start, max.len() - prefix.len(), full).unwrap(),
    )
}

fn complete(key: FenceKey<'_>) -> String {
    let (a, b) = key.parts();
    String::from_utf8(a.iter().chain(b).copied().collect()).unwrap()
}

#[test]
fn borrowed_bounds_match_independent_full_strings_across_prefix_and_block_modes() {
    let long = "知识/".repeat(900);
    let pairs = [
        ("".to_owned(), "".to_owned(), "".to_owned()),
        ("a".to_owned(), "z".to_owned(), "".to_owned()),
        ("同一键".to_owned(), "同一键".to_owned(), "".to_owned()),
        (
            "prefix/é".to_owned(),
            "prefix/ê".to_owned(),
            "prefix/".to_owned(),
        ),
        (format!("{long}甲"), format!("{long}乙"), long.clone()),
        ("a9Z0/f1".to_owned(), "z0Q4/r8".to_owned(), "".to_owned()),
    ];
    let bounds = pairs
        .iter()
        .map(|(a, b, p)| packed(a, b, p))
        .collect::<Vec<_>>();
    let targets = [
        "",
        "prefix/",
        "prefix/é",
        "prefix/ê",
        "prefix/ë",
        "知识",
        "最大键",
    ];
    for (i, entry) in bounds.iter().enumerate() {
        for (key, expected) in [(entry.min(), &pairs[i].0), (entry.max(), &pairs[i].1)] {
            assert_eq!(complete(key), *expected);
            assert_eq!(
                key.contiguous_str(),
                pairs[i].2.is_empty().then_some(expected.as_str())
            );
            for target in targets
                .into_iter()
                .chain([expected.as_str(), pairs[i].2.as_str()])
            {
                assert_eq!(key.cmp_str(target), expected.as_str().cmp(target));
            }
            for (j, other) in bounds.iter().enumerate() {
                assert_eq!(key.cmp(&other.min()), expected.cmp(&pairs[j].0));
                assert_eq!(key.cmp(&other.max()), expected.cmp(&pairs[j].1));
            }
        }
        let independent = packed(&pairs[i].0, &pairs[i].1, "");
        assert_eq!(*entry, independent);
    }
}

#[test]
fn one_owner_per_pair_retains_the_exact_charge_until_the_last_clone_drops() {
    let parent = cognivium_common::SharedMemoryBudget::new(1024);
    let block = Arc::new(KeyBlock {
        prefix_len: 0,
        data: "az".into(),
        _reservation: Some(parent.reserve(42).unwrap()),
    });
    let weak = Arc::downgrade(&block);
    let bounds = FenceBounds::from_slots(
        block,
        Slot::new(0, 1, true).unwrap(),
        Slot::new(1, 1, true).unwrap(),
    );
    assert_eq!(weak.strong_count(), 1);
    let last = bounds.clone();
    assert_eq!(weak.strong_count(), 2);
    assert_eq!(bounds.min().cmp_str("a"), Ordering::Equal);
    assert_eq!(bounds.max().cmp_str("z"), Ordering::Equal);
    assert_eq!(
        weak.strong_count(),
        2,
        "borrowing endpoints does not create owners"
    );
    drop(bounds);
    assert_eq!(parent.usage().used, 42);
    assert_eq!(complete(last.min()), "a");
    assert_eq!(complete(last.max()), "z");
    drop(last);
    assert_eq!(weak.strong_count(), 0);
    assert_eq!(parent.usage().used, 0);
    assert_eq!(parent.usage().peak, 42);
}

#[test]
fn shared_bounds_keep_one_arc_and_two_slots_without_an_extra_allocation() {
    assert_eq!(
        size_of::<FenceBounds>(),
        size_of::<Arc<KeyBlock>>() + 2 * size_of::<Slot>()
    );
    assert_eq!(size_of::<FenceBounds>(), 24);
    assert_eq!(size_of::<FenceKey<'_>>(), 16);
}
