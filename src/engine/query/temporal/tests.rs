use super::*;

impl Summary {
    pub(in crate::engine::query) fn shares_patched_layers(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.base, &other.base)
            && matches!((&self.patch, &other.patch), (Some(a), Some(b)) if Arc::ptr_eq(a, b))
    }
}

#[test]
fn repeated_interval_endpoints_fit_a_single_small_layer() {
    let memory = SharedMemoryBudget::new(512 * 1024);
    let cache = Cache::new(&memory);
    let mut builder = cache.builder().unwrap();
    for _ in 0..10_000 {
        builder.interval(Some(-1), Some(17), 1).unwrap();
    }
    assert_eq!(builder.layer.levels.len(), 2);
    assert_eq!(builder.layer.levels.capacity(), INITIAL);
    builder.interval(Some(-1), Some(17), -1).unwrap();
    let summary = builder
        .finish("a", VisibilityDomain::Claims, 1, 10_000)
        .unwrap();
    assert_eq!(summary.count(-2), Some(0));
    assert_eq!(summary.count(-1), Some(9999));
    assert_eq!(summary.count(17), Some(0));
    drop(summary);
    assert_eq!(memory.usage().used, 0);
}
use VisibilityDomain::Resources;

#[test]
fn temporal_boundaries_merging_and_release() {
    let parent = SharedMemoryBudget::new(1 << 28);
    {
        let c = Cache::new(&parent);
        let mut b = c.builder().unwrap();
        b.interval(None, Some(i64::MIN), 1).unwrap();
        b.interval(None, Some(0), 1).unwrap();
        b.interval(Some(0), None, 1).unwrap();
        b.interval(Some(i64::MAX), None, 1).unwrap();
        b.interval(Some(3), Some(-3), 1).unwrap();
        let base = b.finish("a", Resources, 10, 5).unwrap();
        for t in [i64::MIN, -1, 0, 1, i64::MAX] {
            assert_eq!(base.count(t), Some(1 + i64::from(t == i64::MAX)));
        }
        c.publish(base.clone());
        assert!(c.latest("b", Resources, 10).is_none());
        assert!(c.latest("a", VisibilityDomain::Claims, 10).is_none());
        assert!(c.latest("a", Resources, 9).is_none());
        let mut prev = base.clone();
        for i in 0..6u64 {
            let mut delta = c.extend(&prev, MAX_CHANGED).unwrap();
            for j in 0..MAX_CHANGED as i64 {
                let from = (i as i64 * MAX_CHANGED as i64 + j) * 2;
                delta.interval(Some(from), Some(from + 1), 1).unwrap();
            }
            let next = delta.finish("a", Resources, 11 + i, 0).unwrap();
            assert_eq!(next.count(0), Some(2));
            assert_eq!(next.count(1), Some(1));
            assert_eq!(next.count(2 * i as i64 * MAX_CHANGED as i64), Some(2));
            assert_eq!(next.count(-1), Some(1));
            c.publish(next.clone());
            prev = next;
        }
        assert!(!Arc::ptr_eq(&base.base, &prev.base));
        assert_eq!(c.latest("a", Resources, 10).unwrap().count(0), Some(1));
        assert_eq!(c.latest("a", Resources, 90).unwrap().count(0), Some(2));
        assert!(parent.usage().used > 0);
        c.evict();
        assert!(c.latest("a", Resources, 10).is_none());
    }
    assert_eq!(parent.usage().used, 0);
    assert!(
        Cache::new(&SharedMemoryBudget::new(4096))
            .builder()
            .is_none()
    );
}

#[test]
fn unchanged_tail_pays_for_metadata_and_samples_both_layers_exactly() {
    let parent = SharedMemoryBudget::new(1 << 28);
    let cache = Cache::new(&parent);
    let mut b = cache.builder().unwrap();
    for i in 0..4096 {
        b.interval(Some(4 * i), Some(4 * i + 2), 1).unwrap();
    }
    let original = b.finish("a", Resources, 10, 4096).unwrap();
    let mut b = cache.extend(&original, 128).unwrap();
    for i in 0..128 {
        b.interval(Some(4 * i), Some(4 * i + 2), -1).unwrap();
        b.interval(Some(4 * i + 1), Some(4 * i + 3), 1).unwrap();
    }
    let old = b.finish("a", Resources, 11, 4224).unwrap();
    let before = parent.usage().used;
    assert!(cache.advance(&old, 10, 4224).is_none());
    assert!(cache.advance(&old, 12, 4223).is_none());
    let next = cache.advance(&old, 12, 4225).unwrap();
    assert!(old.shares_patched_layers(&next));
    assert_eq!(parent.usage().used - before, 257);
    let cloned = cache
        .extend(&old, 0)
        .unwrap()
        .finish("a", Resources, 12, 4225)
        .unwrap();
    let copied_bytes = parent.usage().used - before - 257;
    assert!(copied_bytes > 257);
    eprintln!("temporal advance bytes 257, copied {copied_bytes}");
    {
        let mut read = next.counts();
        for time in (0..16800).chain([i64::MAX, i64::MIN, 5, 5, 510, 517, -2, 11_150, 30]) {
            let expected = old.count(time);
            assert_eq!(read(time), expected);
            assert_eq!(cloned.count(time), expected);
        }
    }
    let remaining = parent.usage().limit - parent.usage().used;
    let charge = parent.reserve(remaining - 256).unwrap();
    assert!(cache.advance(&old, 13, 4226).is_none());
    drop((charge, original, old, next, cloned));
    assert_eq!(parent.usage().used, 0);
}
