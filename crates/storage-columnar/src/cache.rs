use std::collections::{BTreeMap, BTreeSet};
use std::ops::Deref;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use cognivium_common::{MemoryReservation, Result, SharedMemoryBudget, StableError};

use crate::encode_memory::EncodeMemoryPool;
use crate::model::{ColumnarLimits, PhysicalRow};
use crate::read_memory::ReadMemoryPool;
use crate::stream_encoder::maximum_encode_memory_bytes;

mod authority;
mod sparse;
pub(crate) type WeakAuthorityMetadata = std::sync::Weak<authority::AuthorityMetadata>;
#[cfg(test)]
mod recency_tests;

pub(crate) use authority::SharedAuthorityMetadata;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize)]
pub struct RowGroupCacheUsage {
    pub registered_segments: usize,
    pub registered_groups: usize,
    pub registered_estimated_bytes: usize,
    pub groups: usize,
    pub estimated_bytes: usize,
    pub pinned_groups: usize,
    pub authority_metadata_entries: usize,
    pub authority_metadata_bytes: usize,
    pub authority_metadata_pinned_entries: usize,
    pub authority_metadata_hits: u64,
    pub authority_metadata_misses: u64,
    pub authority_metadata_insertions: u64,
    pub authority_metadata_evictions: u64,
    pub authority_metadata_oversized_bypasses: u64,
    pub authority_metadata_capacity_bypasses: u64,
    pub authority_metadata_duplicate_loads: u64,
    pub authority_metadata_pinned_eviction_skips: u64,
    pub authority_metadata_resident_loads: u64,
    pub authority_metadata_transient_loads: u64,
    pub authority_metadata_loader_failures: u64,
    pub authority_metadata_memory_rejections: u64,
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
    pub directory_page_memory: cognivium_common::MemoryUsage,
    pub directory_page_memory_rejections: u64,
    pub directory_memory: cognivium_common::MemoryUsage,
    pub directory_memory_rejections: u64,
    pub directory_scratch_memory: cognivium_common::MemoryUsage,
    pub directory_scratch_memory_rejections: u64,
    pub encode_buffered_memory: cognivium_common::MemoryUsage,
    pub encode_buffered_memory_rejections: u64,
    pub encode_scratch_memory: cognivium_common::MemoryUsage,
    pub encode_scratch_memory_rejections: u64,
}

#[derive(Debug, Clone)]
pub struct ReadCachePool {
    shared: Arc<CachePoolShared>,
}

// Reader and registration clones retain the same complete resource set with
// one reference operation, independent of the number of accounting domains.
#[derive(Debug)]
struct CachePoolShared {
    state: Mutex<CacheState>,
    admit_all: AtomicBool,
    max_groups: usize,
    max_estimated_bytes: usize,
    resident_memory: SharedMemoryBudget,
    transient_memory: SharedMemoryBudget,
    read_memory: ReadMemoryPool,
    encode_memory: EncodeMemoryPool,
    filters: crate::point_filter::FilterCache,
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

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum ResidentCacheKey {
    Decoded(RowGroupCacheKey),
    Authority(RowGroupCacheKey),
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

impl IntoIterator for DecodedRows {
    type Item = PhysicalRow;
    type IntoIter = DecodedRowsIntoIter;

    fn into_iter(self) -> Self::IntoIter {
        // The iterator owns the charge even when a cursor pauses mid-group.
        DecodedRowsIntoIter {
            rows: self.rows.into_vec().into_iter(),
            _reservation: self._reservation,
        }
    }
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
    authority_entries: BTreeMap<RowGroupCacheKey, authority::AuthorityCacheEntry>,
    recency: BTreeSet<(u64, ResidentCacheKey)>,
    estimated_bytes: usize,
    logical_clock: u64,
    latest_stamp: u64,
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
    authority_metadata_hits: u64,
    authority_metadata_misses: u64,
    authority_metadata_insertions: u64,
    authority_metadata_evictions: u64,
    authority_metadata_oversized_bypasses: u64,
    authority_metadata_capacity_bypasses: u64,
    authority_metadata_duplicate_loads: u64,
    authority_metadata_pinned_eviction_skips: u64,
    authority_metadata_resident_loads: u64,
    authority_metadata_transient_loads: u64,
    authority_metadata_loader_failures: u64,
    authority_metadata_memory_rejections: u64,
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
            shared: Arc::new(CachePoolShared {
                state: Mutex::new(CacheState::default()),
                admit_all: AtomicBool::new(true),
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
            }),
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
        let state = self.shared.state.lock().map_err(|_| lock_error())?;
        let resident = self.shared.resident_memory.usage();
        let transient = self.shared.transient_memory.usage();
        let read = self.shared.read_memory.usage();
        let encode = self.shared.encode_memory.usage();
        Ok(RowGroupCacheUsage {
            registered_segments: state.registered_segments.len(),
            registered_groups: state.registered_groups,
            registered_estimated_bytes: state.registered_estimated_bytes,
            groups: state.entry_count(),
            estimated_bytes: state.estimated_bytes,
            pinned_groups: state.pinned_entry_count(),
            authority_metadata_entries: state.authority_entries.len(),
            authority_metadata_bytes: state
                .authority_entries
                .values()
                .map(|entry| entry.estimated_bytes)
                .fold(0usize, usize::saturating_add),
            authority_metadata_pinned_entries: state
                .authority_entries
                .values()
                .filter(|entry| Arc::strong_count(&entry.metadata) > 1)
                .count(),
            authority_metadata_hits: state.authority_metadata_hits,
            authority_metadata_misses: state.authority_metadata_misses,
            authority_metadata_insertions: state.authority_metadata_insertions,
            authority_metadata_evictions: state.authority_metadata_evictions,
            authority_metadata_oversized_bypasses: state.authority_metadata_oversized_bypasses,
            authority_metadata_capacity_bypasses: state.authority_metadata_capacity_bypasses,
            authority_metadata_duplicate_loads: state.authority_metadata_duplicate_loads,
            authority_metadata_pinned_eviction_skips: state
                .authority_metadata_pinned_eviction_skips,
            authority_metadata_resident_loads: state.authority_metadata_resident_loads,
            authority_metadata_transient_loads: state.authority_metadata_transient_loads,
            authority_metadata_loader_failures: state.authority_metadata_loader_failures,
            authority_metadata_memory_rejections: state.authority_metadata_memory_rejections,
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
            directory_page_memory: read.directory_pages,
            directory_page_memory_rejections: read.directory_pages_rejections,
            directory_memory: read.directory,
            directory_memory_rejections: read.directory_rejections,
            directory_scratch_memory: read.directory_scratch,
            directory_scratch_memory_rejections: read.directory_scratch_rejections,
            encode_buffered_memory: encode.buffered,
            encode_buffered_memory_rejections: encode.buffered_rejections,
            encode_scratch_memory: encode.scratch,
            encode_scratch_memory_rejections: encode.scratch_rejections,
        })
    }

    pub(crate) fn read_memory(&self) -> &ReadMemoryPool {
        &self.shared.read_memory
    }

    pub fn encode_memory_pool(&self) -> EncodeMemoryPool {
        self.shared.encode_memory.clone()
    }

    pub fn filter_usage(&self) -> Result<cognivium_common::cache::CacheUsage> {
        self.shared.filters.usage()
    }
    pub fn clear_filters(&self) -> Result<()> {
        self.shared.filters.clear()
    }

    pub(crate) fn filters(&self) -> &crate::point_filter::FilterCache {
        &self.shared.filters
    }

    pub(crate) fn register_segment(
        &self,
        segment_digest: [u8; 32],
        groups: usize,
        estimated_bytes: usize,
    ) -> Result<Arc<RowGroupCacheRegistration>> {
        let mut state = self.shared.state.lock().map_err(|_| lock_error())?;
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
        self.shared.admit_all.load(Ordering::Acquire)
    }

    pub(crate) fn get(&self, key: &RowGroupCacheKey) -> Result<Option<SharedDecodedRows>> {
        let mut guard = self.shared.state.lock().map_err(|_| lock_error())?;
        let state = &mut *guard;
        let single_recency = state.recency.len() == 1;
        let Some(entry) = resident_entry_mut(&mut state.entries, key) else {
            state.misses = state.misses.saturating_add(1);
            return Ok(None);
        };
        let previous_access = entry.last_access;
        let access = hit_stamp(
            &mut state.logical_clock,
            &mut state.latest_stamp,
            previous_access,
            single_recency,
        );
        let rows = entry.rows.clone();
        if let Some(access) = access {
            let resident_key = take_hit_key(&mut state.recency, previous_access, || {
                ResidentCacheKey::Decoded(key.clone())
            });
            entry.last_access = access;
            if !state.recency.insert((access, resident_key)) {
                return Err(cache_error("cache recency key collided during hit"));
            }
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
    ) -> Result<DecodedRows> {
        if estimated_bytes == 0 || estimated_bytes > isize::MAX as usize {
            return Err(cache_error("decoded row-group estimate is invalid"));
        }
        let reservation = match self.shared.transient_memory.reserve(estimated_bytes) {
            Ok(reservation) => {
                let mut state = self.shared.state.lock().map_err(|_| lock_error())?;
                state.transient_loads = state.transient_loads.saturating_add(1);
                reservation
            }
            Err(error) => {
                let mut state = self.shared.state.lock().map_err(|_| lock_error())?;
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
        Ok(DecodedRows {
            rows: decoded.into_boxed_slice(),
            _reservation: reservation,
        })
    }

    fn admit_decode(
        &self,
        key: &RowGroupCacheKey,
        estimated_bytes: usize,
    ) -> Result<DecodeAdmission> {
        let resident = {
            let mut state = self.shared.state.lock().map_err(|_| lock_error())?;
            if let Some(previous_access) = state.entries.get(key).map(|entry| entry.last_access) {
                let access = state.next_access();
                let resident_key = ResidentCacheKey::Decoded(key.clone());
                state
                    .recency
                    .remove(&(previous_access, resident_key.clone()));
                let rows = {
                    let entry = state
                        .entries
                        .get_mut(key)
                        .ok_or_else(|| cache_error("cache entry disappeared during admission"))?;
                    entry.last_access = access;
                    entry.rows.clone()
                };
                if !state.recency.insert((access, resident_key)) {
                    return Err(cache_error("cache recency key collided during admission"));
                }
                state.hits = state.hits.saturating_add(1);
                return Ok(DecodeAdmission::Hit(rows));
            }
            if estimated_bytes > self.shared.max_estimated_bytes {
                state.oversized_bypasses = state.oversized_bypasses.saturating_add(1);
                None
            } else {
                // Prefer replacing this group's point slices over displacing
                // a different hot group. A lazy reader may finish from its source.
                if state.authority_entries.get(key).is_some_and(|e| {
                    e.metadata.sparse.is_some() && Arc::strong_count(&e.metadata) == 1
                }) && let Some(entry) = state.authority_entries.remove(key)
                {
                    state
                        .recency
                        .remove(&(entry.last_access, ResidentCacheKey::Authority(key.clone())));
                    state.estimated_bytes = state
                        .estimated_bytes
                        .checked_sub(entry.estimated_bytes)
                        .ok_or_else(|| cache_error("cache byte count underflow"))?;
                    state.authority_metadata_evictions =
                        state.authority_metadata_evictions.saturating_add(1);
                }
                loop {
                    let logical_fits = state.entry_count() < self.shared.max_groups
                        && state
                            .estimated_bytes
                            .checked_add(estimated_bytes)
                            .is_some_and(|bytes| bytes <= self.shared.max_estimated_bytes);
                    if logical_fits
                        && let Ok(reservation) =
                            self.shared.resident_memory.reserve(estimated_bytes)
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
        match self.shared.transient_memory.reserve(estimated_bytes) {
            Ok(reservation) => {
                let mut state = self.shared.state.lock().map_err(|_| lock_error())?;
                state.transient_loads = state.transient_loads.saturating_add(1);
                drop(state);
                Ok(DecodeAdmission::Transient(reservation))
            }
            Err(error) => {
                let mut state = self.shared.state.lock().map_err(|_| lock_error())?;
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
        let mut state = self.shared.state.lock().map_err(|_| lock_error())?;
        if let Some(previous_access) = state.entries.get(&key).map(|entry| entry.last_access) {
            let access = state.next_access();
            let resident_key = ResidentCacheKey::Decoded(key.clone());
            state
                .recency
                .remove(&(previous_access, resident_key.clone()));
            let rows = {
                let entry = state
                    .entries
                    .get_mut(&key)
                    .ok_or_else(|| cache_error("cache entry disappeared during insert race"))?;
                entry.last_access = access;
                entry.rows.clone()
            };
            if !state.recency.insert((access, resident_key)) {
                return Err(cache_error("cache recency key collided during insert race"));
            }
            state.duplicate_decodes = state.duplicate_decodes.saturating_add(1);
            return Ok(rows);
        }
        while state.entry_count() >= self.shared.max_groups
            || state
                .estimated_bytes
                .checked_add(estimated_bytes)
                .is_none_or(|bytes| bytes > self.shared.max_estimated_bytes)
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
        if !state
            .recency
            .insert((access, ResidentCacheKey::Decoded(key.clone())))
        {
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
        if let Ok(mut state) = self.shared.state.lock() {
            state.loader_failures = state.loader_failures.saturating_add(1);
        }
    }

    fn publish_admission(&self, state: &CacheState) {
        self.shared.admit_all.store(
            state.registered_groups <= self.shared.max_groups
                && state.registered_estimated_bytes <= self.shared.max_estimated_bytes,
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
        let Ok(mut state) = self.pool.shared.state.lock() else {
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
            state
                .recency
                .remove(&(entry.last_access, ResidentCacheKey::Decoded(key)));
            state.estimated_bytes = state.estimated_bytes.saturating_sub(entry.estimated_bytes);
        }
        let authority_keys = state
            .authority_entries
            .keys()
            .filter(|key| key.segment_digest == self.segment_digest)
            .cloned()
            .collect::<Vec<_>>();
        for key in authority_keys {
            let Some(entry) = state.authority_entries.remove(&key) else {
                continue;
            };
            state
                .recency
                .remove(&(entry.last_access, ResidentCacheKey::Authority(key)));
            state.estimated_bytes = state.estimated_bytes.saturating_sub(entry.estimated_bytes);
        }
        self.pool.publish_admission(&state);
    }
}

impl CacheState {
    fn entry_count(&self) -> usize {
        self.entries
            .len()
            .saturating_add(self.authority_entries.len())
    }

    fn pinned_entry_count(&self) -> usize {
        self.entries
            .values()
            .filter(|entry| Arc::strong_count(&entry.rows) > 1)
            .count()
            .saturating_add(
                self.authority_entries
                    .values()
                    .filter(|entry| Arc::strong_count(&entry.metadata) > 1)
                    .count(),
            )
    }

    fn next_access(&mut self) -> u64 {
        self.latest_stamp = advance_access(&mut self.logical_clock);
        self.latest_stamp
    }

    fn evict_one(&mut self) -> Result<bool> {
        let attempts = self.entry_count();
        for _ in 0..attempts {
            let Some((previous_access, key)) = self.recency.first().cloned() else {
                return Err(cache_error("cache recency is empty while entries remain"));
            };
            let pinned = match &key {
                ResidentCacheKey::Decoded(key) => self
                    .entries
                    .get(key)
                    .is_none_or(|entry| Arc::strong_count(&entry.rows) > 1),
                ResidentCacheKey::Authority(key) => self
                    .authority_entries
                    .get(key)
                    .is_none_or(|entry| Arc::strong_count(&entry.metadata) > 1),
            };
            if pinned {
                self.recency.remove(&(previous_access, key.clone()));
                let access = self.next_access();
                match &key {
                    ResidentCacheKey::Decoded(key) => {
                        let entry = self
                            .entries
                            .get_mut(key)
                            .ok_or_else(|| cache_error("pinned decoded cache entry disappeared"))?;
                        entry.last_access = access;
                        self.pinned_eviction_skips = self.pinned_eviction_skips.saturating_add(1);
                    }
                    ResidentCacheKey::Authority(key) => {
                        let entry = self.authority_entries.get_mut(key).ok_or_else(|| {
                            cache_error("pinned authority cache entry disappeared")
                        })?;
                        entry.last_access = access;
                        self.authority_metadata_pinned_eviction_skips = self
                            .authority_metadata_pinned_eviction_skips
                            .saturating_add(1);
                    }
                }
                if !self.recency.insert((access, key)) {
                    return Err(cache_error("cache recency key collided on second chance"));
                }
                continue;
            }
            self.recency.remove(&(previous_access, key.clone()));
            let estimated_bytes =
                match key {
                    ResidentCacheKey::Decoded(key) => {
                        let entry = self.entries.remove(&key).ok_or_else(|| {
                            cache_error("evicted decoded cache entry disappeared")
                        })?;
                        self.evictions = self.evictions.saturating_add(1);
                        entry.estimated_bytes
                    }
                    ResidentCacheKey::Authority(key) => {
                        let entry = self.authority_entries.remove(&key).ok_or_else(|| {
                            cache_error("evicted authority cache entry disappeared")
                        })?;
                        self.authority_metadata_evictions =
                            self.authority_metadata_evictions.saturating_add(1);
                        entry.estimated_bytes
                    }
                };
            self.estimated_bytes = self
                .estimated_bytes
                .checked_sub(estimated_bytes)
                .ok_or_else(|| cache_error("cache byte count underflow"))?;
            return Ok(true);
        }
        Ok(false)
    }
}

// With one entry there is no ordering decision to make. Compare the whole
// key, even when the other resident map holds a group from the same segment.
#[inline]
fn resident_entry_mut<'a, T>(
    entries: &'a mut BTreeMap<RowGroupCacheKey, T>,
    key: &RowGroupCacheKey,
) -> Option<&'a mut T> {
    if entries.len() == 1 {
        let entry = entries.first_entry()?;
        return (entry.key() == key).then(|| entry.into_mut());
    }
    entries.get_mut(key)
}

#[inline]
fn advance_access(clock: &mut u64) -> u64 {
    *clock = clock.saturating_add(1);
    *clock
}

// Tick even when the shared order is unchanged. Before saturation each
// issued stamp is unique, so removing its owner can only miss a shortcut.
// At MAX we must rekey on every hit to preserve key-based tie breaking.
#[inline]
fn hit_stamp(clock: &mut u64, latest: &mut u64, previous: u64, single: bool) -> Option<u64> {
    let access = advance_access(clock);
    if access != u64::MAX && (single || previous == *latest) {
        None
    } else {
        *latest = access;
        Some(access)
    }
}

// A sequential scan often visits the least recently used group next.
// Below saturation each stamp identifies one entry across both cache kinds.
// At MAX ties require the full key, even when the first stamp matches.
#[inline]
fn take_hit_key(
    recency: &mut BTreeSet<(u64, ResidentCacheKey)>,
    previous: u64,
    key: impl FnOnce() -> ResidentCacheKey,
) -> ResidentCacheKey {
    if previous != u64::MAX
        && recency.first().is_some_and(|(stamp, _)| *stamp == previous)
        && let Some((_, oldest)) = recency.pop_first()
    {
        return oldest;
    }
    let key = key();
    recency.remove(&(previous, key.clone()));
    key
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
    fn newest_hits_keep_the_tree_stamp_until_another_entry_moves() {
        let cache = RowGroupCachePool::new(2, 1024).unwrap();
        drop(load(&cache, key(1), "a"));
        drop(load(&cache, key(2), "b"));
        for (byte, stamp, clock) in [(2, 2, 3), (2, 2, 4), (1, 5, 5), (1, 5, 6), (2, 7, 7)] {
            drop(cache.get(&key(byte)).unwrap().unwrap());
            let state = cache.shared.state.lock().unwrap();
            assert_eq!(state.logical_clock, clock);
            assert_eq!(state.latest_stamp, stamp);
            assert_eq!(state.entries[&key(byte)].last_access, stamp);
            assert_eq!(
                state.recency.last(),
                Some(&(stamp, ResidentCacheKey::Decoded(key(byte))))
            );
        }
    }

    #[test]
    fn repeated_single_hits_preserve_eviction_order_after_the_cache_grows() {
        let bytes = estimate("a");
        let parent = SharedMemoryBudget::new(bytes * 2);
        let cache = RowGroupCachePool::with_memory(2, bytes * 2, 0, 0, parent.clone()).unwrap();
        drop(load(&cache, key(1), "a"));
        for _ in 0..64 {
            drop(cache.get(&key(1)).unwrap().unwrap());
        }
        assert_eq!(cache.shared.state.lock().unwrap().logical_clock, 65);
        assert_eq!(cache.usage().unwrap().hits, 64);
        drop(load(&cache, key(2), "b"));
        drop(cache.get(&key(1)).unwrap().unwrap());
        drop(load(&cache, key(3), "c"));
        assert!(cache.get(&key(2)).unwrap().is_none());
        drop(load(&cache, key(4), "d"));
        assert!(cache.get(&key(1)).unwrap().is_none());
        assert!(cache.get(&key(3)).unwrap().is_some());
        assert!(cache.get(&key(4)).unwrap().is_some());
        let usage = cache.usage().unwrap();
        assert_eq!(usage.groups, 2);
        assert_eq!(usage.evictions, 2);
        assert_eq!(parent.usage().used, bytes * 2);
        drop(cache);
        assert_eq!(parent.usage().used, 0);
    }

    #[test]
    fn single_hits_preserve_original_key_order_at_clock_saturation() {
        for (hits, evicted) in [(1, 2), (2, 1), (3, 1)] {
            let cache = RowGroupCachePool::new(2, 1024).unwrap();
            drop(load(&cache, key(2), "b"));
            cache.shared.state.lock().unwrap().logical_clock = u64::MAX - 2;
            for _ in 0..hits {
                drop(cache.get(&key(2)).unwrap().unwrap());
            }
            drop(load(&cache, key(1), "a"));
            drop(load(&cache, key(3), "c"));
            // Before saturation the original entry is older. At saturation
            // the original implementation breaks timestamp ties by key.
            assert!(cache.get(&key(evicted)).unwrap().is_none());
            assert!(cache.get(&key(3 - evicted)).unwrap().is_some());
            assert!(cache.get(&key(3)).unwrap().is_some());
            let state = cache.shared.state.lock().unwrap();
            assert_eq!(state.logical_clock, u64::MAX);
            assert_eq!(state.recency.len(), state.entry_count());
        }
    }

    #[test]
    fn repeated_single_hits_keep_pinned_second_chance_and_last_owner_accounting() {
        let bytes = estimate("a");
        let parent = SharedMemoryBudget::new(bytes * 2);
        let cache = RowGroupCachePool::with_memory(1, bytes, 0, 0, parent.clone()).unwrap();
        let registration = cache.register_segment([1; 32], 1, bytes).unwrap();
        drop(load(&cache, key(1), "a"));
        for _ in 0..64 {
            drop(cache.get(&key(1)).unwrap().unwrap());
        }
        let pinned = cache.get(&key(1)).unwrap().unwrap();
        let transient = load(&cache, key(2), "b");
        let usage = cache.usage().unwrap();
        assert_eq!(usage.pinned_eviction_skips, 1);
        assert_eq!(usage.transient_loads, 1);
        assert_eq!(usage.groups, 1);
        assert_eq!(parent.usage().used, bytes * 2);
        drop(transient);
        drop(registration);
        assert_eq!(cache.usage().unwrap().groups, 0);
        drop(cache);
        assert_eq!(parent.usage().used, bytes);
        assert_eq!(pinned[0].resource_id.as_str(), "a");
        drop(pinned);
        assert_eq!(parent.usage().used, 0);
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

    #[test]
    fn registration_outlives_pool_handles_and_last_pinned_row_keeps_its_charge() {
        let bytes = estimate("a");
        let parent = SharedMemoryBudget::new(bytes * 2);
        let cache = RowGroupCachePool::with_memory(1, bytes, 0, 0, parent.clone()).unwrap();
        let registration = cache.register_segment([1; 32], 1, bytes).unwrap();
        let observer = cache.clone();
        let pinned = load(&cache, key(1), "a");
        drop(cache);
        assert_eq!(observer.usage().unwrap().registered_segments, 1);
        assert_eq!(observer.usage().unwrap().groups, 1);
        drop(observer);

        // The registration is the last pool owner and can still access the
        // same cache. Unregistering removes its entry; the escaped row remains.
        let usage = registration.pool.usage().unwrap();
        assert_eq!(usage.registered_segments, 1);
        assert_eq!(usage.resident_memory_used_bytes, bytes);
        drop(registration);
        assert_eq!(parent.usage().used, bytes);
        assert_eq!(pinned[0].resource_id.as_str(), "a");
        drop(pinned);
        assert_eq!(parent.usage().used, 0);
    }
}
