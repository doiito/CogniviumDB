use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use cognivium_common::{Result, StableError};

use crate::model::{ColumnarLimits, PhysicalRow};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RowGroupCacheUsage {
    pub registered_segments: usize,
    pub registered_groups: usize,
    pub registered_estimated_bytes: usize,
    pub groups: usize,
    pub estimated_bytes: usize,
    pub pinned_groups: usize,
    pub hits: u64,
    pub misses: u64,
    pub insertions: u64,
    pub evictions: u64,
    pub oversized_bypasses: u64,
    pub capacity_bypasses: u64,
    pub duplicate_decodes: u64,
    pub pinned_eviction_skips: u64,
}

#[derive(Debug, Clone)]
pub struct ReadCachePool {
    inner: Arc<Mutex<CacheState>>,
    admit_all: Arc<AtomicBool>,
    max_groups: usize,
    max_estimated_bytes: usize,
    pub(crate) filters: crate::point_filter::FilterCache,
}

/// Compatibility name for the shared database read-resource pool.
pub type RowGroupCachePool = ReadCachePool;

#[derive(Debug)]
pub(crate) struct RowGroupCacheRegistration {
    pool: RowGroupCachePool,
    segment_digest: [u8; 32],
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct RowGroupCacheKey {
    pub segment_digest: [u8; 32],
    pub first_row: usize,
}

#[derive(Debug)]
struct CacheEntry {
    rows: Arc<[PhysicalRow]>,
    estimated_bytes: usize,
    last_access: u64,
}

#[derive(Debug, Default)]
struct CacheState {
    entries: BTreeMap<RowGroupCacheKey, CacheEntry>,
    recency: BTreeSet<(u64, RowGroupCacheKey)>,
    estimated_bytes: usize,
    logical_clock: u64,
    registered_segments: BTreeMap<[u8; 32], RegisteredSegment>,
    registered_groups: usize,
    registered_estimated_bytes: usize,
    hits: u64,
    misses: u64,
    insertions: u64,
    evictions: u64,
    oversized_bypasses: u64,
    capacity_bypasses: u64,
    duplicate_decodes: u64,
    pinned_eviction_skips: u64,
}

#[derive(Debug)]
struct RegisteredSegment {
    owners: usize,
    groups: usize,
    estimated_bytes: usize,
}

impl RowGroupCachePool {
    pub fn new(max_groups: usize, max_estimated_bytes: usize) -> Result<Self> {
        if max_groups == 0 || max_estimated_bytes == 0 {
            return Err(cache_error("row-group cache limits must be positive"));
        }
        Ok(Self {
            inner: Arc::new(Mutex::new(CacheState::default())),
            admit_all: Arc::new(AtomicBool::new(true)),
            max_groups,
            max_estimated_bytes,
            filters: crate::point_filter::FilterCache::new(0, 0),
        })
    }

    pub fn from_limits(limits: &ColumnarLimits) -> Result<Self> {
        limits.validate()?;
        let mut pool = Self::new(
            limits.max_cached_row_groups,
            limits.max_cached_row_group_bytes,
        )?;
        pool.filters = crate::point_filter::FilterCache::new(
            limits.max_filter_cache_entries,
            limits.max_filter_cache_bytes,
        );
        Ok(pool)
    }

    pub fn usage(&self) -> Result<RowGroupCacheUsage> {
        let state = self.inner.lock().map_err(|_| lock_error())?;
        Ok(RowGroupCacheUsage {
            registered_segments: state.registered_segments.len(),
            registered_groups: state.registered_groups,
            registered_estimated_bytes: state.registered_estimated_bytes,
            groups: state.entries.len(),
            estimated_bytes: state.estimated_bytes,
            pinned_groups: state
                .entries
                .values()
                .filter(|entry| Arc::strong_count(&entry.rows) > 1)
                .count(),
            hits: state.hits,
            misses: state.misses,
            insertions: state.insertions,
            evictions: state.evictions,
            oversized_bypasses: state.oversized_bypasses,
            capacity_bypasses: state.capacity_bypasses,
            duplicate_decodes: state.duplicate_decodes,
            pinned_eviction_skips: state.pinned_eviction_skips,
        })
    }

    pub fn filter_usage(&self) -> Result<cognivium_common::cache::CacheUsage> {
        self.filters.usage()
    }
    pub fn clear_filters(&self) -> Result<()> {
        self.filters.clear()
    }

    pub(crate) fn register_segment(
        &self,
        segment_digest: [u8; 32],
        groups: usize,
        estimated_bytes: usize,
    ) -> Result<Arc<RowGroupCacheRegistration>> {
        let mut state = self.inner.lock().map_err(|_| lock_error())?;
        if let Some(registered) = state.registered_segments.get_mut(&segment_digest) {
            if registered.groups != groups || registered.estimated_bytes != estimated_bytes {
                return Err(cache_error(
                    "identical segment digest has inconsistent cache footprint",
                ));
            }
            registered.owners = registered
                .owners
                .checked_add(1)
                .ok_or_else(|| cache_error("segment cache owner count overflow"))?;
        } else {
            let registered_groups = state
                .registered_groups
                .checked_add(groups)
                .ok_or_else(|| cache_error("registered cache group count overflow"))?;
            let registered_estimated_bytes = state
                .registered_estimated_bytes
                .checked_add(estimated_bytes)
                .ok_or_else(|| cache_error("registered cache byte count overflow"))?;
            state.registered_segments.insert(
                segment_digest,
                RegisteredSegment {
                    owners: 1,
                    groups,
                    estimated_bytes,
                },
            );
            state.registered_groups = registered_groups;
            state.registered_estimated_bytes = registered_estimated_bytes;
            self.publish_admission(&state);
        }
        Ok(Arc::new(RowGroupCacheRegistration {
            pool: self.clone(),
            segment_digest,
        }))
    }

    pub(crate) fn registered_set_fits(&self) -> bool {
        self.admit_all.load(Ordering::Acquire)
    }

    pub(crate) fn get(&self, key: &RowGroupCacheKey) -> Result<Option<Arc<[PhysicalRow]>>> {
        let mut state = self.inner.lock().map_err(|_| lock_error())?;
        let Some(previous_access) = state.entries.get(key).map(|entry| entry.last_access) else {
            state.misses = state.misses.saturating_add(1);
            return Ok(None);
        };
        let access = state.next_access();
        state.recency.remove(&(previous_access, key.clone()));
        let rows = {
            let entry = state
                .entries
                .get_mut(key)
                .ok_or_else(|| cache_error("cache entry disappeared during hit"))?;
            entry.last_access = access;
            entry.rows.clone()
        };
        if !state.recency.insert((access, key.clone())) {
            return Err(cache_error("cache recency key collided during hit"));
        }
        state.hits = state.hits.saturating_add(1);
        Ok(Some(rows))
    }

    pub(crate) fn insert_or_get(
        &self,
        key: RowGroupCacheKey,
        decoded: Arc<[PhysicalRow]>,
        estimated_bytes: usize,
    ) -> Result<Arc<[PhysicalRow]>> {
        let mut state = self.inner.lock().map_err(|_| lock_error())?;
        if let Some(previous_access) = state.entries.get(&key).map(|entry| entry.last_access) {
            let access = state.next_access();
            state.recency.remove(&(previous_access, key.clone()));
            let rows = {
                let entry = state
                    .entries
                    .get_mut(&key)
                    .ok_or_else(|| cache_error("cache entry disappeared during insert race"))?;
                entry.last_access = access;
                entry.rows.clone()
            };
            if !state.recency.insert((access, key)) {
                return Err(cache_error("cache recency key collided during insert race"));
            }
            state.duplicate_decodes = state.duplicate_decodes.saturating_add(1);
            return Ok(rows);
        }
        if estimated_bytes > self.max_estimated_bytes {
            state.oversized_bypasses = state.oversized_bypasses.saturating_add(1);
            return Ok(decoded);
        }
        while state.entries.len() >= self.max_groups
            || state
                .estimated_bytes
                .checked_add(estimated_bytes)
                .is_none_or(|bytes| bytes > self.max_estimated_bytes)
        {
            if !state.evict_one()? {
                state.capacity_bypasses = state.capacity_bypasses.saturating_add(1);
                return Ok(decoded);
            }
        }
        let next_bytes = state
            .estimated_bytes
            .checked_add(estimated_bytes)
            .ok_or_else(|| cache_error("cache byte count overflow"))?;
        let access = state.next_access();
        if !state.recency.insert((access, key.clone())) {
            return Err(cache_error("cache recency key collided during insertion"));
        }
        if state
            .entries
            .insert(
                key,
                CacheEntry {
                    rows: decoded.clone(),
                    estimated_bytes,
                    last_access: access,
                },
            )
            .is_some()
        {
            return Err(cache_error(
                "cache entry unexpectedly replaced during insertion",
            ));
        }
        state.estimated_bytes = next_bytes;
        state.insertions = state.insertions.saturating_add(1);
        Ok(decoded)
    }

    fn publish_admission(&self, state: &CacheState) {
        self.admit_all.store(
            state.registered_groups <= self.max_groups
                && state.registered_estimated_bytes <= self.max_estimated_bytes,
            Ordering::Release,
        );
    }
}

impl Drop for RowGroupCacheRegistration {
    fn drop(&mut self) {
        let Ok(mut state) = self.pool.inner.lock() else {
            return;
        };
        let Some(registered) = state.registered_segments.get_mut(&self.segment_digest) else {
            return;
        };
        if registered.owners > 1 {
            registered.owners -= 1;
            return;
        }
        let Some(registered) = state.registered_segments.remove(&self.segment_digest) else {
            return;
        };
        state.registered_groups = state.registered_groups.saturating_sub(registered.groups);
        state.registered_estimated_bytes = state
            .registered_estimated_bytes
            .saturating_sub(registered.estimated_bytes);
        let keys = state
            .entries
            .keys()
            .filter(|key| key.segment_digest == self.segment_digest)
            .cloned()
            .collect::<Vec<_>>();
        for key in keys {
            let Some(entry) = state.entries.remove(&key) else {
                continue;
            };
            state.recency.remove(&(entry.last_access, key));
            state.estimated_bytes = state.estimated_bytes.saturating_sub(entry.estimated_bytes);
        }
        self.pool.publish_admission(&state);
    }
}

impl CacheState {
    fn next_access(&mut self) -> u64 {
        self.logical_clock = self.logical_clock.saturating_add(1);
        self.logical_clock
    }

    fn evict_one(&mut self) -> Result<bool> {
        let attempts = self.entries.len();
        for _ in 0..attempts {
            let Some((previous_access, key)) = self.recency.first().cloned() else {
                return Err(cache_error("cache recency is empty while entries remain"));
            };
            let pinned = self
                .entries
                .get(&key)
                .is_none_or(|entry| Arc::strong_count(&entry.rows) > 1);
            if pinned {
                self.recency.remove(&(previous_access, key.clone()));
                let access = self.next_access();
                let entry = self
                    .entries
                    .get_mut(&key)
                    .ok_or_else(|| cache_error("pinned cache entry disappeared"))?;
                entry.last_access = access;
                if !self.recency.insert((access, key)) {
                    return Err(cache_error("cache recency key collided on second chance"));
                }
                self.pinned_eviction_skips = self.pinned_eviction_skips.saturating_add(1);
                continue;
            }
            self.recency.remove(&(previous_access, key.clone()));
            let entry = self
                .entries
                .remove(&key)
                .ok_or_else(|| cache_error("evicted cache entry disappeared"))?;
            self.estimated_bytes = self
                .estimated_bytes
                .checked_sub(entry.estimated_bytes)
                .ok_or_else(|| cache_error("cache byte count underflow"))?;
            self.evictions = self.evictions.saturating_add(1);
            return Ok(true);
        }
        Ok(false)
    }
}

fn cache_error(message: impl Into<String>) -> StableError {
    StableError::new("COLUMNAR_CACHE_LIMIT", message)
}

fn lock_error() -> StableError {
    StableError::new("LOCK_POISONED", "columnar row-group cache lock poisoned")
}

#[cfg(test)]
mod tests {
    use std::sync::Barrier;
    use std::thread;

    use cognivium_types::{CommitSeq, ResourceId};

    use super::*;
    use crate::model::RowOperation;

    fn key(byte: u8) -> RowGroupCacheKey {
        RowGroupCacheKey {
            segment_digest: [byte; 32],
            first_row: 0,
        }
    }

    fn rows(id: &str) -> Arc<[PhysicalRow]> {
        Arc::from([PhysicalRow {
            resource_id: ResourceId::parse(id).unwrap(),
            commit_seq: CommitSeq(1),
            type_url: "cache.test".into(),
            schema_version: 1,
            operation: RowOperation::Put,
            payload: vec![1, 2, 3],
        }])
    }

    #[test]
    fn pinned_entries_bypass_without_exceeding_capacity_then_evict() {
        let cache = RowGroupCachePool::new(1, 1_000).unwrap();
        drop(cache.insert_or_get(key(1), rows("a"), 100).unwrap());
        let pinned = cache.get(&key(1)).unwrap().unwrap();

        let bypassed = cache.insert_or_get(key(2), rows("b"), 100).unwrap();
        assert_eq!(bypassed[0].resource_id.as_str(), "b");
        let usage = cache.usage().unwrap();
        assert_eq!(usage.groups, 1);
        assert_eq!(usage.estimated_bytes, 100);
        assert_eq!(usage.pinned_groups, 1);
        assert_eq!(usage.capacity_bypasses, 1);
        assert_eq!(usage.pinned_eviction_skips, 1);

        drop(bypassed);
        drop(pinned);
        drop(cache.insert_or_get(key(2), rows("b"), 100).unwrap());
        let usage = cache.usage().unwrap();
        assert_eq!(usage.groups, 1);
        assert_eq!(usage.evictions, 1);
        assert!(cache.get(&key(1)).unwrap().is_none());
        assert_eq!(
            cache.get(&key(2)).unwrap().unwrap()[0].resource_id.as_str(),
            "b"
        );
    }

    #[test]
    fn duplicate_and_oversized_insertions_are_accounted_once() {
        let cache = RowGroupCachePool::new(2, 100).unwrap();
        let original = rows("a");
        drop(cache.insert_or_get(key(1), original.clone(), 50).unwrap());
        let winner = cache.insert_or_get(key(1), rows("other"), 50).unwrap();
        assert!(Arc::ptr_eq(&winner, &original));
        drop(winner);

        let oversized = cache.insert_or_get(key(2), rows("b"), 101).unwrap();
        assert_eq!(oversized[0].resource_id.as_str(), "b");
        let usage = cache.usage().unwrap();
        assert_eq!(usage.groups, 1);
        assert_eq!(usage.insertions, 1);
        assert_eq!(usage.duplicate_decodes, 1);
        assert_eq!(usage.oversized_bypasses, 1);
    }

    #[test]
    fn concurrent_duplicate_decodes_publish_one_accounted_entry() {
        const WORKERS: usize = 8;
        let cache = RowGroupCachePool::new(2, 1_000).unwrap();
        let barrier = Arc::new(Barrier::new(WORKERS));
        let handles = (0..WORKERS)
            .map(|worker| {
                let cache = cache.clone();
                let barrier = barrier.clone();
                thread::spawn(move || {
                    let decoded = rows(&format!("worker-{worker}"));
                    barrier.wait();
                    cache.insert_or_get(key(1), decoded, 100).unwrap()
                })
            })
            .collect::<Vec<_>>();
        let winners = handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect::<Vec<_>>();

        assert!(
            winners
                .iter()
                .skip(1)
                .all(|winner| Arc::ptr_eq(&winners[0], winner))
        );
        let usage = cache.usage().unwrap();
        assert_eq!(usage.groups, 1);
        assert_eq!(usage.estimated_bytes, 100);
        assert_eq!(usage.insertions, 1);
        assert_eq!(usage.duplicate_decodes, (WORKERS - 1) as u64);
        assert_eq!(usage.evictions, 0);
    }
}
