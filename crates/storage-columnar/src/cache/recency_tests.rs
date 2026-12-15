//! Cross-check shared eviction order without relying on internal stamp values.
use super::*;
use crate::model::RowOperation;
use authority::AuthorityMetadataColumns;
use cognivium_types::{CommitSeq, ResourceId};

fn key(id: u8) -> RowGroupCacheKey {
    RowGroupCacheKey {
        segment_digest: [id; 32],
        first_row: 0,
    }
}

fn load(cache: &ReadCachePool, id: u8) -> SharedDecodedRows {
    let rows = vec![PhysicalRow {
        resource_id: ResourceId::parse("hot").unwrap(),
        commit_seq: CommitSeq(1),
        type_url: "test".into(),
        schema_version: 1,
        operation: RowOperation::Put,
        payload: vec![id; 32],
    }];
    let bytes = crate::codec::decoded_rows_estimate(&rows).unwrap();
    cache.get_or_decode(key(id), bytes, || Ok(rows)).unwrap()
}

fn authority(cache: &ReadCachePool, id: u8) {
    let metadata = cache
        .get_or_load_authority(key(id), 16, || {
            let mut columns = AuthorityMetadataColumns::default();
            columns[0] = vec![id; 16].into_boxed_slice();
            Ok(columns)
        })
        .unwrap();
    assert_eq!(metadata.columns()[0][0], id);
}

fn order(cache: &ReadCachePool) -> Vec<ResidentCacheKey> {
    let state = cache.shared.state.lock().unwrap();
    assert_eq!(state.recency.len(), state.entry_count());
    state
        .recency
        .iter()
        .map(|(stamp, k)| {
            let stored = match k {
                ResidentCacheKey::Decoded(k) => state.entries[k].last_access,
                ResidentCacheKey::Authority(k) => state.authority_entries[k].last_access,
            };
            assert_eq!(*stamp, stored);
            k.clone()
        })
        .collect()
}

#[test]
fn shared_order_matches_each_logical_access_even_across_saturation() {
    for mut clock in [0, u64::MAX - 37, u64::MAX - 4, u64::MAX] {
        let parent = SharedMemoryBudget::new(4096);
        let cache = ReadCachePool::with_memory(4, 4096, 0, 0, parent.clone()).unwrap();
        cache.shared.state.lock().unwrap().logical_clock = clock;
        let mut model = BTreeMap::<ResidentCacheKey, u64>::new();
        let mut evictions = 0;
        // Every ID has independent decoded and authority objects in one pool.
        for n in 0..96 {
            let id = (n % 3 + 1) as u8;
            let is_decoded = n % 2 == 0;
            let k = if is_decoded {
                ResidentCacheKey::Decoded(key(id))
            } else {
                ResidentCacheKey::Authority(key(id))
            };
            for _ in 0..1 + n % 7 {
                if !model.contains_key(&k) && model.len() == 4 {
                    let oldest = model
                        .iter()
                        .min_by_key(|(k, t)| (*t, *k))
                        .unwrap()
                        .0
                        .clone();
                    model.remove(&oldest);
                    evictions += 1;
                }
                clock = clock.saturating_add(1);
                model.insert(k.clone(), clock);
                if is_decoded {
                    assert_eq!(load(&cache, id)[0].payload[0], id);
                } else {
                    authority(&cache, id);
                }
                let mut expected = model.keys().cloned().collect::<Vec<_>>();
                expected.sort_by_key(|k| model[k]);
                assert_eq!(order(&cache), expected);
            }
        }
        let usage = cache.usage().unwrap();
        assert_eq!(
            usage.evictions + usage.authority_metadata_evictions,
            evictions
        );
        assert!(evictions > 0);
        assert_eq!(cache.shared.state.lock().unwrap().logical_clock, clock);
        drop(cache);
        assert_eq!(parent.usage().used, 0);
    }
}

#[test]
fn unregister_latest_and_skip_pinned_preserve_survivors_and_charges() {
    let parent = SharedMemoryBudget::new(4096);
    let cache = ReadCachePool::with_memory(3, 4096, 0, 0, parent.clone()).unwrap();
    let owner = cache.register_segment([3; 32], 1, 128).unwrap();
    let pinned = load(&cache, 1);
    authority(&cache, 2);
    drop(load(&cache, 3));
    for _ in 0..32 {
        drop(cache.get(&key(3)).unwrap().unwrap());
    }
    drop(owner);
    assert!(cache.get(&key(3)).unwrap().is_none());
    for _ in 0..32 {
        authority(&cache, 2);
    }
    drop(load(&cache, 4));
    drop(load(&cache, 5));
    assert_eq!(
        order(&cache),
        [4, 1, 5].map(|i| ResidentCacheKey::Decoded(key(i)))
    );
    let usage = cache.usage().unwrap();
    assert_eq!(usage.pinned_eviction_skips, 1);
    assert_eq!(usage.authority_metadata_evictions, 1);
    drop(cache);
    assert!(parent.usage().used > 0);
    assert_eq!(pinned[0].payload[0], 1);
    drop(pinned);
    assert_eq!(parent.usage().used, 0);
}

fn hits(groups: u8, alternate: bool) {
    let cache = ReadCachePool::new(16, 8192).unwrap();
    for i in 0..groups {
        drop(load(&cache, i));
    }
    let before = cache.usage().unwrap();
    let first = key(groups - 1);
    let second = key(0);
    for n in 0..32768 {
        let k = if alternate && n % 2 == 0 {
            &second
        } else {
            &first
        };
        let rows = cache.get(k).unwrap().unwrap();
        std::hint::black_box(&rows);
    }
    let after = cache.usage().unwrap();
    assert_eq!(after.hits - before.hits, 32768);
    assert_eq!(after.misses, before.misses);
    assert_eq!(after.evictions, 0);
    assert_eq!(
        after.resident_memory_used_bytes,
        before.resident_memory_used_bytes
    );
    assert_eq!(
        order(&cache).last(),
        Some(&ResidentCacheKey::Decoded(first))
    );
    eprintln!(
        "cache_hits {groups} {alternate} {} {} {} {}",
        after.hits,
        after.misses,
        after.resident_memory_used_bytes,
        std::mem::size_of::<CachePoolShared>()
    );
}

#[test]
fn one_resident() {
    hits(1, false);
}

#[test]
fn repeated_latest() {
    hits(16, false);
}

#[test]
fn alternating_ends() {
    hits(16, true);
}
