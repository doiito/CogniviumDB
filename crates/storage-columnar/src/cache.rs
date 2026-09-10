use std::collections::{BTreeMap, BTreeSet};
use std::ops::Deref;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use cognivium_common::{MemoryReservation, Result, SharedMemoryBudget, StableError};

use crate::encode_memory::EncodeMemoryPool;
use crate::model::{ColumnarLimits, PhysicalRow};
use crate::read_memory::ReadMemoryPool;
use crate::stream_encoder::maximum_encode_memory_bytes;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize)]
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
    pub resident_loads: u64,
    pub transient_loads: u64,
    pub loader_failures: u64,
    pub memory_rejections: u64,
    pub resident_memory_used_bytes: usize,
    pub resident_memory_peak_bytes: usize,
    pub resident_memory_limit_bytes: usize,
    pub transient_memory_used_bytes: usize,
    pub transient_memory_peak_bytes: usize,
    pub transient_memory_limit_bytes: usize,
    pub source_buffer_memory: cognivium_common::MemoryUsage,
    pub source_buffer_memory_rejections: u64,
    pub lazy_extent_memory: cognivium_common::MemoryUsage,
    pub lazy_extent_memory_rejections: u64,
    pub lazy_decode_memory: cognivium_common::MemoryUsage,
    pub lazy_decode_memory_rejections: u64,
    pub encode_buffered_memory: cognivium_common::MemoryUsage,
    pub encode_buffered_memory_rejections: u64,
    pub encode_scratch_memory: cognivium_common::MemoryUsage,
    pub encode_scratch_memory_rejections: u64,
}

#[derive(Debug, Clone)]
pub struct ReadCachePool {
    inner: Arc<Mutex<CacheState>>,
    admit_all: Arc<AtomicBool>,
    max_groups: usize,
    max_estimated_bytes: usize,
    resident_memory: SharedMemoryBudget,
    transient_memory: SharedMemoryBudget,
    read_memory: ReadMemoryPool,
    encode_memory: EncodeMemoryPool,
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
    rows: SharedDecodedRows,
    estimated_bytes: usize,
    last_access: u64,
}

#[derive(Debug)]
pub(crate) struct DecodedRows {
    rows: Box<[PhysicalRow]>,
    _reservation: MemoryReservation,
}

impl Deref for DecodedRows {
    type Target = [PhysicalRow];

    fn deref(&self) -> &Self::Target {
        &self.rows
    }
}

pub(crate) type SharedDecodedRows = Arc<DecodedRows>;

#[derive(Debug)]
pub(crate) struct DecodedRowsIntoIter {
    rows: std::vec::IntoIter<PhysicalRow>,
    _reservation: MemoryReservation,
}

impl Iterator for DecodedRowsIntoIter {
    type Item = PhysicalRow;

    fn next(&mut self) -> Option<Self::Item> {
        self.rows.next()
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.rows.size_hint()
    }
}

impl ExactSizeIterator for DecodedRowsIntoIter {}

pub(crate) fn into_decoded_rows(rows: SharedDecodedRows) -> Result<DecodedRowsIntoIter> {
    let DecodedRows { rows, _reservation } = Arc::try_unwrap(rows)
        .map_err(|_| cache_error("transient decoded row-group unexpectedly has multiple owners"))?;
    Ok(DecodedRowsIntoIter {
        rows: rows.into_vec().into_iter(),
        _reservation,
    })
}

#[derive(Debug)]
enum DecodeAdmission {
    Hit(SharedDecodedRows),
    Resident(MemoryReservation),
    Transient(MemoryReservation),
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
    resident_loads: u64,
    transient_loads: u64,
    loader_failures: u64,
    memory_rejections: u64,
}

#[derive(Debug)]
struct RegisteredSegment {
    owners: usize,
    groups: usize,
    estimated_bytes: usize,
}

impl RowGroupCachePool {
    pub fn new(max_groups: usize, max_estimated_bytes: usize) -> Result<Self> {
        let isolated_limit = max_estimated_bytes.max(512 * 1024 * 1024);
        Self::with_memory(
            max_groups,
            max_estimated_bytes,
            0,
            0,
            SharedMemoryBudget::new(isolated_limit),
        )
    }

    fn with_memory(
        max_groups: usize,
        max_estimated_bytes: usize,
        max_filter_entries: usize,
        max_filter_bytes: usize,
        parent: SharedMemoryBudget,
    ) -> Result<Self> {
        if max_groups == 0 || max_estimated_bytes == 0 || parent.usage().limit == 0 {
            return Err(cache_error("row-group cache limits must be positive"));
        }
        let resident_memory = parent.child(max_estimated_bytes);
        let transient_memory = parent.child(parent.usage().limit);
        let read_memory = ReadMemoryPool::new(&parent);
        let encode_memory = EncodeMemoryPool::new(&parent);
        Ok(Self {
            inner: Arc::new(Mutex::new(CacheState::default())),
            admit_all: Arc::new(AtomicBool::new(true)),
            max_groups,
            max_estimated_bytes,
            resident_memory,
            transient_memory,
            read_memory,
            encode_memory,
            filters: crate::point_filter::FilterCache::with_budget(
                max_filter_entries,
                parent.child(max_filter_bytes),
            ),
        })
    }

    pub fn from_limits(limits: &ColumnarLimits) -> Result<Self> {
        let isolated_limit = maximum_isolated_columnar_memory_bytes(limits)?;
        Self::from_limits_with_memory(limits, SharedMemoryBudget::new(isolated_limit))
    }

    pub fn from_limits_with_memory(
        limits: &ColumnarLimits,
        parent: SharedMemoryBudget,
    ) -> Result<Self> {
        limits.validate()?;
        Self::with_memory(
            limits.max_cached_row_groups,
            limits.max_cached_row_group_bytes,
            limits.max_filter_cache_entries,
            limits.max_filter_cache_bytes,
            parent,
        )
    }

    pub fn usage(&self) -> Result<RowGroupCacheUsage> {
        let state = self.inner.lock().map_err(|_| lock_error())?;
        let resident = self.resident_memory.usage();
        let transient = self.transient_memory.usage();
        let read = self.read_memory.usage();
        let encode = self.encode_memory.usage();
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
            resident_loads: state.resident_loads,
            transient_loads: state.transient_loads,
            loader_failures: state.loader_failures,
            memory_rejections: state.memory_rejections,
            resident_memory_used_bytes: resident.used,
            resident_memory_peak_bytes: resident.peak,
            resident_memory_limit_bytes: resident.limit,
            transient_memory_used_bytes: transient.used,
            transient_memory_peak_bytes: transient.peak,
            transient_memory_limit_bytes: transient.limit,
            source_buffer_memory: read.source,
            source_buffer_memory_rejections: read.source_rejections,
            lazy_extent_memory: read.lazy_extent,
            lazy_extent_memory_rejections: read.lazy_extent_rejections,
            lazy_decode_memory: read.lazy_decode,
            lazy_decode_memory_rejections: read.lazy_decode_rejections,
            encode_buffered_memory: encode.buffered,
            encode_buffered_memory_rejections: encode.buffered_rejections,
            encode_scratch_memory: encode.scratch,
            encode_scratch_memory_rejections: encode.scratch_rejections,
        })
    }

    pub(crate) fn read_memory(&self) -> &ReadMemoryPool {
        &self.read_memory
    }

    pub fn encode_memory_pool(&self) -> EncodeMemoryPool {
        self.encode_memory.clone()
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

    pub(crate) fn get(&self, key: &RowGroupCacheKey) -> Result<Option<SharedDecodedRows>> {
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

    pub(crate) fn get_or_decode(
        &self,
        key: RowGroupCacheKey,
        estimated_bytes: usize,
        loader: impl FnOnce() -> Result<Vec<PhysicalRow>>,
    ) -> Result<SharedDecodedRows> {
        if estimated_bytes == 0 || estimated_bytes > isize::MAX as usize {
            return Err(cache_error("decoded row-group estimate is invalid"));
        }
        if let Some(rows) = self.get(&key)? {
            return Ok(rows);
        }
        self.decode_after_miss(key, estimated_bytes, loader)
    }

    pub(crate) fn decode_after_miss(
        &self,
        key: RowGroupCacheKey,
        estimated_bytes: usize,
        loader: impl FnOnce() -> Result<Vec<PhysicalRow>>,
    ) -> Result<SharedDecodedRows> {
        if estimated_bytes == 0 || estimated_bytes > isize::MAX as usize {
            return Err(cache_error("decoded row-group estimate is invalid"));
        }
        let admission = self.admit_decode(&key, estimated_bytes)?;
        if let DecodeAdmission::Hit(rows) = admission {
            return Ok(rows);
        }
        let decoded = match loader() {
            Ok(decoded) => decoded,
            Err(error) => {
                self.record_loader_failure();
                return Err(error);
            }
        };
        let actual = match crate::codec::decoded_rows_estimate(&decoded) {
            Ok(actual) => actual,
            Err(error) => {
                self.record_loader_failure();
                return Err(error);
            }
        };
        if actual != estimated_bytes {
            self.record_loader_failure();
            return Err(cache_error(
                "decoded row-group footprint changed after segment validation",
            ));
        }
        let resident = matches!(admission, DecodeAdmission::Resident(_));
        let reservation = match admission {
            DecodeAdmission::Resident(reservation) | DecodeAdmission::Transient(reservation) => {
                reservation
            }
            DecodeAdmission::Hit(_) => unreachable!("cache hit returned before loader"),
        };
        let decoded = Arc::new(DecodedRows {
            rows: decoded.into_boxed_slice(),
            _reservation: reservation,
        });
        if !resident {
            return Ok(decoded);
        }
        self.publish_decoded(key, decoded, estimated_bytes)
    }

    pub(crate) fn decode_transient(
        &self,
        estimated_bytes: usize,
        loader: impl FnOnce() -> Result<Vec<PhysicalRow>>,
    ) -> Result<SharedDecodedRows> {
        if estimated_bytes == 0 || estimated_bytes > isize::MAX as usize {
            return Err(cache_error("decoded row-group estimate is invalid"));
        }
        let reservation = match self.transient_memory.reserve(estimated_bytes) {
            Ok(reservation) => {
                let mut state = self.inner.lock().map_err(|_| lock_error())?;
                state.transient_loads = state.transient_loads.saturating_add(1);
                reservation
            }
            Err(error) => {
                let mut state = self.inner.lock().map_err(|_| lock_error())?;
                state.memory_rejections = state.memory_rejections.saturating_add(1);
                return Err(memory_error(error));
            }
        };
        let decoded = match loader() {
            Ok(decoded) => decoded,
            Err(error) => {
                self.record_loader_failure();
                return Err(error);
            }
        };
        let actual = match crate::codec::decoded_rows_estimate(&decoded) {
            Ok(actual) => actual,
            Err(error) => {
                self.record_loader_failure();
                return Err(error);
            }
        };
        if actual != estimated_bytes {
            self.record_loader_failure();
            return Err(cache_error(
                "decoded row-group footprint changed after segment validation",
            ));
        }
        Ok(Arc::new(DecodedRows {
            rows: decoded.into_boxed_slice(),
            _reservation: reservation,
        }))
    }

    fn admit_decode(
        &self,
        key: &RowGroupCacheKey,
        estimated_bytes: usize,
    ) -> Result<DecodeAdmission> {
        let resident = {
            let mut state = self.inner.lock().map_err(|_| lock_error())?;
            if let Some(previous_access) = state.entries.get(key).map(|entry| entry.last_access) {
                let access = state.next_access();
                state.recency.remove(&(previous_access, key.clone()));
                let rows = {
                    let entry = state
                        .entries
                        .get_mut(key)
                        .ok_or_else(|| cache_error("cache entry disappeared during admission"))?;
                    entry.last_access = access;
                    entry.rows.clone()
                };
                if !state.recency.insert((access, key.clone())) {
                    return Err(cache_error("cache recency key collided during admission"));
                }
                state.hits = state.hits.saturating_add(1);
                return Ok(DecodeAdmission::Hit(rows));
            }
            if estimated_bytes > self.max_estimated_bytes {
                state.oversized_bypasses = state.oversized_bypasses.saturating_add(1);
                None
            } else {
                loop {
                    let logical_fits = state.entries.len() < self.max_groups
                        && state
                            .estimated_bytes
                            .checked_add(estimated_bytes)
                            .is_some_and(|bytes| bytes <= self.max_estimated_bytes);
                    if logical_fits
                        && let Ok(reservation) = self.resident_memory.reserve(estimated_bytes)
                    {
                        state.resident_loads = state.resident_loads.saturating_add(1);
                        break Some(reservation);
                    }
                    if !state.evict_one()? {
                        state.capacity_bypasses = state.capacity_bypasses.saturating_add(1);
                        break None;
                    }
                }
            }
        };
        if let Some(reservation) = resident {
            return Ok(DecodeAdmission::Resident(reservation));
        }
        match self.transient_memory.reserve(estimated_bytes) {
            Ok(reservation) => {
                let mut state = self.inner.lock().map_err(|_| lock_error())?;
                state.transient_loads = state.transient_loads.saturating_add(1);
                drop(state);
                Ok(DecodeAdmission::Transient(reservation))
            }
            Err(error) => {
                let mut state = self.inner.lock().map_err(|_| lock_error())?;
                state.memory_rejections = state.memory_rejections.saturating_add(1);
                Err(memory_error(error))
            }
        }
    }

    fn publish_decoded(
        &self,
        key: RowGroupCacheKey,
        decoded: SharedDecodedRows,
        estimated_bytes: usize,
    ) -> Result<SharedDecodedRows> {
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

    fn record_loader_failure(&self) {
        if let Ok(mut state) = self.inner.lock() {
            state.loader_failures = state.loader_failures.saturating_add(1);
        }
    }

    fn publish_admission(&self, state: &CacheState) {
        self.admit_all.store(
            state.registered_groups <= self.max_groups
                && state.registered_estimated_bytes <= self.max_estimated_bytes,
            Ordering::Release,
        );
    }
}

pub fn maximum_isolated_columnar_memory_bytes(limits: &ColumnarLimits) -> Result<usize> {
    limits.validate()?;
    limits
        .max_cached_row_group_bytes
        .checked_add(limits.max_filter_cache_bytes)
        .and_then(|bytes| bytes.checked_add(limits.max_row_group_bytes))
        .and_then(|bytes| bytes.checked_add(limits.max_row_group_bytes))
        .and_then(|bytes| bytes.checked_add(limits.max_row_group_bytes))
        .and_then(|bytes| bytes.checked_add(limits.max_read_extent_bytes))
        .and_then(|bytes| {
            maximum_encode_memory_bytes(limits)
                .ok()
                .and_then(|encode| bytes.checked_add(encode))
        })
        .filter(|bytes| *bytes <= isize::MAX as usize)
        .ok_or_else(|| cache_error("isolated columnar memory limit overflow"))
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

fn memory_error(error: StableError) -> StableError {
    StableError {
        code: "COLUMNAR_CACHE_MEMORY".into(),
        message: error.message,
        retryable: error.retryable,
    }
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

    fn rows(id: &str) -> Vec<PhysicalRow> {
        vec![PhysicalRow {
            resource_id: ResourceId::parse(id).unwrap(),
            commit_seq: CommitSeq(1),
            type_url: "cache.test".into(),
            schema_version: 1,
            operation: RowOperation::Put,
            payload: vec![1, 2, 3],
        }]
    }

    fn estimate(id: &str) -> usize {
        crate::codec::decoded_rows_estimate(&rows(id)).unwrap()
    }

    fn load(cache: &RowGroupCachePool, key: RowGroupCacheKey, id: &str) -> SharedDecodedRows {
        cache
            .get_or_decode(key, estimate(id), || Ok(rows(id)))
            .unwrap()
    }

    #[test]
    fn pinned_entries_bypass_without_exceeding_capacity_then_evict() {
        let cache = RowGroupCachePool::new(1, 1_000).unwrap();
        drop(load(&cache, key(1), "a"));
        let pinned = cache.get(&key(1)).unwrap().unwrap();

        let bypassed = load(&cache, key(2), "b");
        assert_eq!(bypassed[0].resource_id.as_str(), "b");
        let usage = cache.usage().unwrap();
        assert_eq!(usage.groups, 1);
        assert_eq!(usage.estimated_bytes, estimate("a"));
        assert_eq!(usage.pinned_groups, 1);
        assert_eq!(usage.capacity_bypasses, 1);
        assert_eq!(usage.pinned_eviction_skips, 1);
        assert_eq!(usage.transient_loads, 1);

        drop(bypassed);
        drop(pinned);
        drop(load(&cache, key(2), "b"));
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
    fn hits_and_oversized_decodes_are_accounted_once() {
        let resident_limit = estimate("a");
        let cache = RowGroupCachePool::new(2, resident_limit).unwrap();
        let original = load(&cache, key(1), "a");
        let winner = load(&cache, key(1), "other");
        assert!(Arc::ptr_eq(&winner, &original));
        drop(winner);

        let oversized = load(&cache, key(2), "oversized");
        assert_eq!(oversized[0].resource_id.as_str(), "oversized");
        let usage = cache.usage().unwrap();
        assert_eq!(usage.groups, 1);
        assert_eq!(usage.insertions, 1);
        assert_eq!(usage.hits, 1);
        assert_eq!(usage.oversized_bypasses, 1);
        assert_eq!(usage.transient_loads, 1);
    }

    #[test]
    fn concurrent_duplicate_decodes_publish_one_accounted_entry() {
        const WORKERS: usize = 8;
        let per_group = estimate("worker-0");
        let cache = RowGroupCachePool::new(2, per_group * WORKERS).unwrap();
        let barrier = Arc::new(Barrier::new(WORKERS));
        let handles = (0..WORKERS)
            .map(|worker| {
                let cache = cache.clone();
                let barrier = barrier.clone();
                thread::spawn(move || {
                    let id = format!("worker-{worker}");
                    cache
                        .get_or_decode(key(1), per_group, || {
                            let decoded = rows(&id);
                            barrier.wait();
                            Ok(decoded)
                        })
                        .unwrap()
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
        assert_eq!(usage.estimated_bytes, per_group);
        assert_eq!(usage.insertions, 1);
        assert_eq!(usage.duplicate_decodes, (WORKERS - 1) as u64);
        assert_eq!(usage.evictions, 0);
        drop(winners);
        assert_eq!(cache.usage().unwrap().resident_memory_used_bytes, per_group);
    }

    #[test]
    fn parent_rejection_precedes_loader_and_retry_releases_cleanly() {
        let bytes = estimate("a");
        let parent = SharedMemoryBudget::new(bytes);
        let cache = RowGroupCachePool::with_memory(1, bytes, 0, 0, parent.clone()).unwrap();
        let competing = parent.reserve(1).unwrap();
        let called = AtomicBool::new(false);
        let error = cache
            .get_or_decode(key(1), bytes, || {
                called.store(true, Ordering::Relaxed);
                Ok(rows("a"))
            })
            .unwrap_err();
        assert_eq!(error.code, "COLUMNAR_CACHE_MEMORY");
        assert!(error.retryable);
        assert!(!called.load(Ordering::Relaxed));
        assert_eq!(cache.usage().unwrap().memory_rejections, 1);
        drop(competing);

        let loaded = load(&cache, key(1), "a");
        assert_eq!(loaded[0].resource_id.as_str(), "a");
        drop(loaded);
        assert_eq!(parent.usage().used, bytes);
        drop(cache);
        assert_eq!(parent.usage().used, 0);
    }

    #[test]
    fn loader_error_and_unwind_release_admission_before_retry() {
        let bytes = estimate("a");
        let parent = SharedMemoryBudget::new(bytes * 2);
        let cache = RowGroupCachePool::with_memory(1, bytes, 0, 0, parent.clone()).unwrap();
        let error = cache
            .get_or_decode(key(1), bytes, || {
                Err(StableError::new("TEST_DECODE", "failed"))
            })
            .unwrap_err();
        assert_eq!(error.code, "TEST_DECODE");
        assert_eq!(parent.usage().used, 0);
        assert_eq!(cache.usage().unwrap().loader_failures, 1);

        let panic = std::panic::catch_unwind(|| {
            let _ = cache.get_or_decode(key(1), bytes, || panic!("cancelled decoder"));
        });
        assert!(panic.is_err());
        assert_eq!(parent.usage().used, 0);

        drop(load(&cache, key(1), "a"));
        assert_eq!(cache.usage().unwrap().groups, 1);
        assert_eq!(parent.usage().used, bytes);
    }

    #[test]
    fn segment_unregister_keeps_pinned_owner_charged_until_last_drop() {
        let bytes = estimate("a");
        let parent = SharedMemoryBudget::new(bytes * 2);
        let cache = RowGroupCachePool::with_memory(1, bytes, 0, 0, parent.clone()).unwrap();
        let registration = cache.register_segment([1; 32], 1, bytes).unwrap();
        drop(load(&cache, key(1), "a"));
        let pinned = cache.get(&key(1)).unwrap().unwrap();
        drop(registration);

        let usage = cache.usage().unwrap();
        assert_eq!(usage.groups, 0);
        assert_eq!(usage.registered_segments, 0);
        assert_eq!(usage.resident_memory_used_bytes, bytes);
        drop(pinned);
        assert_eq!(cache.usage().unwrap().resident_memory_used_bytes, 0);
        assert_eq!(parent.usage().used, 0);
    }
}
