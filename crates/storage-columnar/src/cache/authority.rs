use std::sync::Arc;

use cognivium_common::{MemoryReservation, Result};

use super::sparse::SparsePayloads;
use super::{
    ResidentCacheKey, RowGroupCacheKey, RowGroupCachePool, cache_error, hit_stamp, lock_error,
};
use crate::codec::AUTHORITY_COLUMN_COUNT;

pub(crate) type AuthorityMetadataColumns = [Box<[u8]>; AUTHORITY_COLUMN_COUNT - 1];

#[derive(Debug)]
pub(crate) struct AuthorityMetadata {
    columns: AuthorityMetadataColumns,
    pub(crate) sparse: Option<Box<SparsePayloads>>,
    _reservation: MemoryReservation,
}

impl AuthorityMetadata {
    pub(crate) fn columns(&self) -> &AuthorityMetadataColumns {
        &self.columns
    }
}

pub(crate) type SharedAuthorityMetadata = Arc<AuthorityMetadata>;

#[derive(Debug)]
pub(super) struct AuthorityCacheEntry {
    pub(super) metadata: SharedAuthorityMetadata,
    pub(super) estimated_bytes: usize,
    pub(super) last_access: u64,
}

#[derive(Debug)]
enum AuthorityAdmission {
    Hit(SharedAuthorityMetadata),
    Resident(MemoryReservation),
    Transient(MemoryReservation),
}

impl RowGroupCachePool {
    #[cfg(test)]
    pub(crate) fn get_or_load_authority(
        &self,
        key: RowGroupCacheKey,
        estimated_bytes: usize,
        loader: impl FnOnce() -> Result<AuthorityMetadataColumns>,
    ) -> Result<SharedAuthorityMetadata> {
        self.get_or_load_metadata(key, estimated_bytes, false, loader)
    }

    pub(crate) fn get_or_load_metadata(
        &self,
        key: RowGroupCacheKey,
        estimated_bytes: usize,
        sparse: bool,
        loader: impl FnOnce() -> Result<AuthorityMetadataColumns>,
    ) -> Result<SharedAuthorityMetadata> {
        if estimated_bytes == 0 || estimated_bytes > isize::MAX as usize {
            return Err(cache_error("authority metadata estimate is invalid"));
        }
        if let Some(metadata) = self.get_authority(&key)? {
            return Ok(metadata);
        }
        self.load_authority_after_miss(key, estimated_bytes, sparse, loader)
    }

    fn get_authority(&self, key: &RowGroupCacheKey) -> Result<Option<SharedAuthorityMetadata>> {
        let mut guard = self.shared.state.lock().map_err(|_| lock_error())?;
        let state = &mut *guard;
        let single_recency = state.recency.len() == 1;
        let Some(entry) = super::resident_entry_mut(&mut state.authority_entries, key) else {
            state.authority_metadata_misses = state.authority_metadata_misses.saturating_add(1);
            return Ok(None);
        };
        let previous_access = entry.last_access;
        let access = hit_stamp(
            &mut state.logical_clock,
            &mut state.latest_stamp,
            previous_access,
            single_recency,
        );
        let metadata = Arc::clone(&entry.metadata);
        if let Some(access) = access {
            let resident_key = super::take_hit_key(&mut state.recency, previous_access, || {
                ResidentCacheKey::Authority(key.clone())
            });
            entry.last_access = access;
            if !state.recency.insert((access, resident_key)) {
                return Err(cache_error(
                    "authority cache recency key collided during hit",
                ));
            }
        }
        state.authority_metadata_hits = state.authority_metadata_hits.saturating_add(1);
        Ok(Some(metadata))
    }

    fn load_authority_after_miss(
        &self,
        key: RowGroupCacheKey,
        estimated_bytes: usize,
        sparse: bool,
        loader: impl FnOnce() -> Result<AuthorityMetadataColumns>,
    ) -> Result<SharedAuthorityMetadata> {
        let admission = self.admit_authority(&key, estimated_bytes)?;
        if let AuthorityAdmission::Hit(metadata) = admission {
            return Ok(metadata);
        }
        let columns = match loader() {
            Ok(columns) => columns,
            Err(error) => {
                self.record_authority_loader_failure();
                return Err(error);
            }
        };
        let actual = authority_metadata_bytes(&columns)?;
        if actual != estimated_bytes {
            self.record_authority_loader_failure();
            return Err(cache_error(
                "authority metadata footprint changed after segment validation",
            ));
        }
        let resident = matches!(admission, AuthorityAdmission::Resident(_));
        let reservation = match admission {
            AuthorityAdmission::Resident(reservation)
            | AuthorityAdmission::Transient(reservation) => reservation,
            AuthorityAdmission::Hit(_) => unreachable!("cache hit returned before loader"),
        };
        // Optional, without evicting any other entry to make room.
        let sparse = if sparse && resident {
            SparsePayloads::reserve(&self.shared.resident_memory)
        } else {
            None
        };
        let estimated_bytes =
            estimated_bytes + sparse.as_ref().map_or(0, |_| SparsePayloads::CHARGE);
        let metadata = Arc::new(AuthorityMetadata {
            columns,
            sparse,
            _reservation: reservation,
        });
        if !resident {
            return Ok(metadata);
        }
        self.publish_authority(key, metadata, estimated_bytes)
    }

    fn admit_authority(
        &self,
        key: &RowGroupCacheKey,
        estimated_bytes: usize,
    ) -> Result<AuthorityAdmission> {
        let resident = {
            let mut state = self.shared.state.lock().map_err(|_| lock_error())?;
            if let Some(previous_access) = state
                .authority_entries
                .get(key)
                .map(|entry| entry.last_access)
            {
                let access = state.next_access();
                let resident_key = ResidentCacheKey::Authority(key.clone());
                state
                    .recency
                    .remove(&(previous_access, resident_key.clone()));
                let metadata = {
                    let entry = state.authority_entries.get_mut(key).ok_or_else(|| {
                        cache_error("authority cache entry disappeared during admission")
                    })?;
                    entry.last_access = access;
                    Arc::clone(&entry.metadata)
                };
                if !state.recency.insert((access, resident_key)) {
                    return Err(cache_error(
                        "authority cache recency key collided during admission",
                    ));
                }
                state.authority_metadata_hits = state.authority_metadata_hits.saturating_add(1);
                return Ok(AuthorityAdmission::Hit(metadata));
            }
            if estimated_bytes > self.shared.max_estimated_bytes {
                state.authority_metadata_oversized_bypasses = state
                    .authority_metadata_oversized_bypasses
                    .saturating_add(1);
                None
            } else {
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
                        state.authority_metadata_resident_loads =
                            state.authority_metadata_resident_loads.saturating_add(1);
                        break Some(reservation);
                    }
                    if !state.evict_one()? {
                        state.authority_metadata_capacity_bypasses =
                            state.authority_metadata_capacity_bypasses.saturating_add(1);
                        break None;
                    }
                }
            }
        };
        if let Some(reservation) = resident {
            return Ok(AuthorityAdmission::Resident(reservation));
        }
        match self.shared.read_memory.reserve_lazy_decode(estimated_bytes) {
            Ok(reservation) => {
                let mut state = self.shared.state.lock().map_err(|_| lock_error())?;
                state.authority_metadata_transient_loads =
                    state.authority_metadata_transient_loads.saturating_add(1);
                Ok(AuthorityAdmission::Transient(reservation))
            }
            Err(error) => {
                let mut state = self.shared.state.lock().map_err(|_| lock_error())?;
                state.authority_metadata_memory_rejections =
                    state.authority_metadata_memory_rejections.saturating_add(1);
                Err(error)
            }
        }
    }

    fn publish_authority(
        &self,
        key: RowGroupCacheKey,
        metadata: SharedAuthorityMetadata,
        estimated_bytes: usize,
    ) -> Result<SharedAuthorityMetadata> {
        let mut state = self.shared.state.lock().map_err(|_| lock_error())?;
        if let Some(previous_access) = state
            .authority_entries
            .get(&key)
            .map(|entry| entry.last_access)
        {
            let access = state.next_access();
            let resident_key = ResidentCacheKey::Authority(key.clone());
            state
                .recency
                .remove(&(previous_access, resident_key.clone()));
            let winner = {
                let entry = state.authority_entries.get_mut(&key).ok_or_else(|| {
                    cache_error("authority cache entry disappeared during insert race")
                })?;
                entry.last_access = access;
                Arc::clone(&entry.metadata)
            };
            if !state.recency.insert((access, resident_key)) {
                return Err(cache_error(
                    "authority cache recency key collided during insert race",
                ));
            }
            state.authority_metadata_duplicate_loads =
                state.authority_metadata_duplicate_loads.saturating_add(1);
            return Ok(winner);
        }
        while state.entry_count() >= self.shared.max_groups
            || state
                .estimated_bytes
                .checked_add(estimated_bytes)
                .is_none_or(|bytes| bytes > self.shared.max_estimated_bytes)
        {
            if !state.evict_one()? {
                state.authority_metadata_capacity_bypasses =
                    state.authority_metadata_capacity_bypasses.saturating_add(1);
                return Ok(metadata);
            }
        }
        let next_bytes = state
            .estimated_bytes
            .checked_add(estimated_bytes)
            .ok_or_else(|| cache_error("cache byte count overflow"))?;
        let access = state.next_access();
        if !state
            .recency
            .insert((access, ResidentCacheKey::Authority(key.clone())))
        {
            return Err(cache_error(
                "authority cache recency key collided during insertion",
            ));
        }
        if state
            .authority_entries
            .insert(
                key,
                AuthorityCacheEntry {
                    metadata: Arc::clone(&metadata),
                    estimated_bytes,
                    last_access: access,
                },
            )
            .is_some()
        {
            return Err(cache_error(
                "authority cache entry unexpectedly replaced during insertion",
            ));
        }
        state.estimated_bytes = next_bytes;
        state.authority_metadata_insertions = state.authority_metadata_insertions.saturating_add(1);
        Ok(metadata)
    }

    fn record_authority_loader_failure(&self) {
        if let Ok(mut state) = self.shared.state.lock() {
            state.authority_metadata_loader_failures =
                state.authority_metadata_loader_failures.saturating_add(1);
        }
    }
}

fn authority_metadata_bytes(columns: &AuthorityMetadataColumns) -> Result<usize> {
    columns
        .iter()
        .try_fold(0usize, |total, column| total.checked_add(column.len()))
        .filter(|bytes| *bytes <= isize::MAX as usize)
        .ok_or_else(|| cache_error("authority metadata footprint exceeds address space"))
}

#[cfg(test)]
mod tests {
    use std::sync::Barrier;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use cognivium_common::{SharedMemoryBudget, StableError};
    use cognivium_types::{CommitSeq, ResourceId};

    use super::*;
    use crate::model::{PhysicalRow, RowOperation};

    fn columns(byte: u8, bytes: usize) -> AuthorityMetadataColumns {
        let mut columns: AuthorityMetadataColumns = Default::default();
        columns[0] = vec![byte; bytes].into_boxed_slice();
        columns
    }

    fn key(byte: u8) -> RowGroupCacheKey {
        RowGroupCacheKey {
            segment_digest: [byte; 32],
            first_row: 0,
        }
    }

    fn decoded_row(id: &str) -> Vec<PhysicalRow> {
        vec![PhysicalRow {
            resource_id: ResourceId::parse(id).unwrap(),
            commit_seq: CommitSeq(1),
            type_url: "authority.cache.test".into(),
            schema_version: 1,
            operation: RowOperation::Put,
            payload: vec![1, 2, 3],
        }]
    }

    #[test]
    fn sparse_optional_reservation_never_requires_eviction() {
        let cache = RowGroupCachePool::new(2, 256).unwrap();
        let item = cache
            .get_or_load_metadata(key(1), 128, true, || Ok(columns(1, 128)))
            .unwrap();
        assert!(item.sparse.is_none());
        assert_eq!(cache.usage().unwrap().resident_memory_used_bytes, 128);
    }

    #[test]
    fn singleton_maps_match_all_key_bits_and_preserve_shared_order() {
        let cache = RowGroupCachePool::new(4, 4096).unwrap();
        let mut original = key(0x7b);
        original.first_row = 37;
        let load_both = |k: &RowGroupCacheKey, tag| {
            let mut rows = decoded_row("decoded");
            rows[0].payload[0] = tag;
            let size = crate::codec::decoded_rows_estimate(&rows).unwrap();
            drop(cache.get_or_decode(k.clone(), size, || Ok(rows)).unwrap());
            drop(
                cache
                    .get_or_load_authority(k.clone(), 16, || Ok(columns(tag, 16)))
                    .unwrap(),
            );
        };
        load_both(&original, 11);
        let before = cache.usage().unwrap();
        let clock = cache.shared.state.lock().unwrap().logical_clock;
        let miss = |other: &RowGroupCacheKey| {
            assert!(cache.get(other).unwrap().is_none());
            assert!(cache.get_authority(other).unwrap().is_none());
        };
        for byte in 0..original.segment_digest.len() {
            for bit in 0..8 {
                let mut other = original.clone();
                other.segment_digest[byte] ^= 1 << bit;
                miss(&other);
            }
        }
        for bit in 0..usize::BITS {
            let mut other = original.clone();
            other.first_row ^= 1 << bit;
            miss(&other);
        }
        let after = cache.usage().unwrap();
        let expected = 256 + u64::from(usize::BITS);
        assert_eq!(after.misses - before.misses, expected);
        assert_eq!(
            after.authority_metadata_misses - before.authority_metadata_misses,
            expected
        );
        assert_eq!(cache.shared.state.lock().unwrap().logical_clock, clock);

        let hit = |k: &RowGroupCacheKey, tag| {
            let rows = cache.get(k).unwrap().unwrap();
            assert_eq!(rows[0].payload[0], tag);
            let last = || {
                cache
                    .shared
                    .state
                    .lock()
                    .unwrap()
                    .recency
                    .last()
                    .unwrap()
                    .1
                    .clone()
            };
            assert_eq!(last(), ResidentCacheKey::Decoded(k.clone()));
            let metadata = cache.get_authority(k).unwrap().unwrap();
            assert_eq!(metadata.columns()[0][0], tag);
            assert_eq!(last(), ResidentCacheKey::Authority(k.clone()));
        };
        hit(&original, 11);
        let mut second = original.clone();
        second.first_row += 1;
        load_both(&second, 22);
        hit(&original, 11);
        hit(&second, 22);
    }

    #[test]
    fn one_authority_resident() {
        let cache = RowGroupCachePool::new(16, 8192).unwrap();
        let k = key(1);
        drop(
            cache
                .get_or_load_authority(k.clone(), 16, || Ok(columns(7, 16)))
                .unwrap(),
        );
        let before = cache.usage().unwrap();
        for _ in 0..32768 {
            let found = cache.get_authority(&k).unwrap().unwrap();
            std::hint::black_box(&found);
        }
        let after = cache.usage().unwrap();
        assert_eq!(
            after.authority_metadata_hits - before.authority_metadata_hits,
            32768
        );
        assert_eq!(
            after.authority_metadata_misses,
            before.authority_metadata_misses
        );
        assert_eq!(
            after.resident_memory_used_bytes,
            before.resident_memory_used_bytes
        );
        assert_eq!(after.authority_metadata_evictions, 0);
    }

    #[test]
    fn repeated_authority_load_reuses_owned_columns() {
        let cache = RowGroupCachePool::new(2, 1024).unwrap();
        let loads = AtomicUsize::new(0);
        let first = cache
            .get_or_load_authority(key(1), 128, || {
                loads.fetch_add(1, Ordering::Relaxed);
                Ok(columns(7, 128))
            })
            .unwrap();
        drop(first);
        let second = cache
            .get_or_load_authority(key(1), 128, || {
                loads.fetch_add(1, Ordering::Relaxed);
                Ok(columns(8, 128))
            })
            .unwrap();
        assert_eq!(second.columns()[0].as_ref(), vec![7; 128]);
        assert_eq!(loads.load(Ordering::Relaxed), 1);
        let usage = cache.usage().unwrap();
        assert_eq!(usage.groups, 1);
        assert_eq!(usage.estimated_bytes, 128);
        assert_eq!(usage.authority_metadata_entries, 1);
        assert_eq!(usage.authority_metadata_hits, 1);
        assert_eq!(usage.authority_metadata_misses, 1);
        assert_eq!(usage.authority_metadata_insertions, 1);
    }

    #[test]
    fn footprint_mismatch_is_not_published() {
        let cache = RowGroupCachePool::new(1, 1024).unwrap();
        let error = cache
            .get_or_load_authority(key(1), 127, || Ok(columns(7, 128)))
            .unwrap_err();
        assert_eq!(error.code, "COLUMNAR_CACHE_LIMIT");
        let usage = cache.usage().unwrap();
        assert_eq!(usage.groups, 0);
        assert_eq!(usage.estimated_bytes, 0);
        assert_eq!(usage.authority_metadata_loader_failures, 1);
        assert_eq!(usage.resident_memory_used_bytes, 0);
    }

    #[test]
    fn authority_and_decoded_entries_share_one_lru_and_entry_limit() {
        let cache = RowGroupCachePool::new(1, 1024).unwrap();
        let rows = decoded_row("decoded");
        let estimate = crate::codec::decoded_rows_estimate(&rows).unwrap();
        drop(cache.get_or_decode(key(1), estimate, || Ok(rows)).unwrap());
        drop(
            cache
                .get_or_load_authority(key(2), 128, || Ok(columns(7, 128)))
                .unwrap(),
        );
        let usage = cache.usage().unwrap();
        assert_eq!(usage.groups, 1);
        assert_eq!(usage.authority_metadata_entries, 1);
        assert_eq!(usage.evictions, 1);
        assert!(usage.estimated_bytes <= usage.resident_memory_limit_bytes);
    }

    #[test]
    fn single_hits_then_mixed_entries_preserve_shared_eviction_order() {
        fn load(cache: &RowGroupCachePool, byte: u8, authority: bool) {
            if authority {
                drop(
                    cache
                        .get_or_load_authority(key(byte), 128, || Ok(columns(byte, 128)))
                        .unwrap(),
                );
            } else {
                let rows = decoded_row("decoded");
                let bytes = crate::codec::decoded_rows_estimate(&rows).unwrap();
                drop(cache.get_or_decode(key(byte), bytes, || Ok(rows)).unwrap());
            }
        }

        fn hit(cache: &RowGroupCachePool, byte: u8, authority: bool) -> bool {
            if authority {
                cache.get_authority(&key(byte)).unwrap().is_some()
            } else {
                cache.get(&key(byte)).unwrap().is_some()
            }
        }

        for first_authority in [false, true] {
            let parent = SharedMemoryBudget::new(2048);
            let cache = RowGroupCachePool::with_memory(2, 2048, 0, 0, parent.clone()).unwrap();
            load(&cache, 1, first_authority);
            for _ in 0..64 {
                assert!(hit(&cache, 1, first_authority));
            }
            load(&cache, 2, !first_authority);
            assert!(hit(&cache, 1, first_authority));
            load(&cache, 3, !first_authority);
            assert!(!hit(&cache, 2, !first_authority));
            assert!(hit(&cache, 1, first_authority));
            assert!(hit(&cache, 3, !first_authority));
            let usage = cache.usage().unwrap();
            assert_eq!(usage.groups, 2);
            assert_eq!(usage.authority_metadata_entries, 1);
            assert_eq!(usage.evictions + usage.authority_metadata_evictions, 1);
            assert!(parent.usage().used <= 2048);
            drop(cache);
            assert_eq!(parent.usage().used, 0);
        }
    }

    #[test]
    fn single_authority_hits_preserve_mixed_key_order_at_clock_saturation() {
        for (hits, authority_survives) in [(1, false), (2, true), (3, true)] {
            let cache = RowGroupCachePool::new(2, 2048).unwrap();
            drop(
                cache
                    .get_or_load_authority(key(2), 128, || Ok(columns(2, 128)))
                    .unwrap(),
            );
            cache.shared.state.lock().unwrap().logical_clock = u64::MAX - 2;
            for _ in 0..hits {
                assert!(cache.get_authority(&key(2)).unwrap().is_some());
            }
            let rows = decoded_row("decoded");
            let bytes = crate::codec::decoded_rows_estimate(&rows).unwrap();
            drop(cache.get_or_decode(key(1), bytes, || Ok(rows)).unwrap());
            drop(
                cache
                    .get_or_load_authority(key(3), 128, || Ok(columns(3, 128)))
                    .unwrap(),
            );
            // At MAX, the original shared ordering puts Decoded before
            // Authority; before MAX the first authority entry is older.
            assert_eq!(
                cache.get_authority(&key(2)).unwrap().is_some(),
                authority_survives
            );
            assert_eq!(cache.get(&key(1)).unwrap().is_some(), !authority_survives);
            assert!(cache.get_authority(&key(3)).unwrap().is_some());
            let state = cache.shared.state.lock().unwrap();
            assert_eq!(state.logical_clock, u64::MAX);
            assert_eq!(state.recency.len(), state.entry_count());
        }
    }

    #[test]
    fn pinned_decoded_entry_forces_transient_authority_owner() {
        let cache = RowGroupCachePool::new(1, 1024).unwrap();
        let rows = decoded_row("pinned");
        let estimate = crate::codec::decoded_rows_estimate(&rows).unwrap();
        let pinned = cache.get_or_decode(key(1), estimate, || Ok(rows)).unwrap();
        let metadata = cache
            .get_or_load_authority(key(2), 128, || Ok(columns(7, 128)))
            .unwrap();
        let usage = cache.usage().unwrap();
        assert_eq!(usage.groups, 1);
        assert_eq!(usage.authority_metadata_entries, 0);
        assert_eq!(usage.authority_metadata_capacity_bypasses, 1);
        assert_eq!(usage.authority_metadata_transient_loads, 1);
        assert_eq!(usage.lazy_decode_memory.used, 128);
        drop(metadata);
        assert_eq!(cache.usage().unwrap().lazy_decode_memory.used, 0);
        drop(pinned);
    }

    #[test]
    fn segment_unregister_releases_directory_before_last_metadata_pin() {
        let cache = RowGroupCachePool::new(2, 1024).unwrap();
        let registration = cache.register_segment([1; 32], 1, 2048).unwrap();
        let metadata = cache
            .get_or_load_authority(key(1), 128, || Ok(columns(7, 128)))
            .unwrap();
        assert_eq!(cache.usage().unwrap().resident_memory_used_bytes, 128);
        drop(registration);
        let unregistered = cache.usage().unwrap();
        assert_eq!(unregistered.groups, 0);
        assert_eq!(unregistered.authority_metadata_entries, 0);
        assert_eq!(unregistered.resident_memory_used_bytes, 128);
        drop(metadata);
        assert_eq!(cache.usage().unwrap().resident_memory_used_bytes, 0);
    }

    #[test]
    fn parent_rejection_precedes_authority_loader() {
        let parent = SharedMemoryBudget::new(127);
        let cache = RowGroupCachePool::with_memory(1, 128, 0, 0, parent.clone()).unwrap();
        let loads = AtomicUsize::new(0);
        let error = cache
            .get_or_load_authority(key(1), 128, || {
                loads.fetch_add(1, Ordering::Relaxed);
                Ok(columns(7, 128))
            })
            .unwrap_err();
        assert_eq!(error.code, "COLUMNAR_READ_MEMORY");
        assert_eq!(loads.load(Ordering::Relaxed), 0);
        assert_eq!(parent.usage().used, 0);
        assert_eq!(
            cache.usage().unwrap().authority_metadata_memory_rejections,
            1
        );
    }

    #[test]
    fn loader_failure_does_not_publish_or_leak() {
        let cache = RowGroupCachePool::new(1, 1024).unwrap();
        let error = cache
            .get_or_load_authority(key(1), 128, || {
                Err(StableError::new("INJECTED", "authority loader failed"))
            })
            .unwrap_err();
        assert_eq!(error.code, "INJECTED");
        let usage = cache.usage().unwrap();
        assert_eq!(usage.groups, 0);
        assert_eq!(usage.resident_memory_used_bytes, 0);
        assert_eq!(usage.authority_metadata_loader_failures, 1);
    }

    #[test]
    fn concurrent_duplicate_loaders_publish_one_owner() {
        const WORKERS: usize = 4;
        let cache = RowGroupCachePool::new(WORKERS, 1024).unwrap();
        let barrier = Arc::new(Barrier::new(WORKERS));
        let mut workers = Vec::new();
        for _ in 0..WORKERS {
            let cache = cache.clone();
            let barrier = Arc::clone(&barrier);
            workers.push(std::thread::spawn(move || {
                cache
                    .get_or_load_authority(key(1), 128, || {
                        barrier.wait();
                        Ok(columns(7, 128))
                    })
                    .unwrap()
            }));
        }
        let metadata = workers
            .into_iter()
            .map(|worker| worker.join().unwrap())
            .collect::<Vec<_>>();
        assert!(
            metadata
                .iter()
                .all(|value| Arc::ptr_eq(value, &metadata[0]))
        );
        drop(metadata);
        let usage = cache.usage().unwrap();
        assert_eq!(usage.groups, 1);
        assert_eq!(usage.authority_metadata_entries, 1);
        assert_eq!(usage.authority_metadata_duplicate_loads, WORKERS as u64 - 1);
        assert_eq!(usage.resident_memory_used_bytes, 128);
    }
}
