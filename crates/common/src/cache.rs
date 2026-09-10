//! Bounded content cache: loaders and externally pinned values share one ledger.
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Deref;
use std::sync::{Arc, Mutex, MutexGuard};

use crate::{MemoryReservation, MemoryUsage, Result, SharedMemoryBudget, StableError};

/// Reserve a conservative full-node allowance even for sparsely occupied trees.
/// This remains an allocation estimate, not a claim about allocator RSS.
const ENTRY_OVERHEAD: usize = 512;
const TREE_NODE_SLOT_ALLOWANCE: usize = 12;

#[derive(Debug)]
pub struct Cached<V> {
    value: V,
    _reservation: MemoryReservation,
}

impl<V> Deref for Cached<V> {
    type Target = V;
    fn deref(&self) -> &V {
        &self.value
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize)]
pub struct CacheUsage {
    pub entries: usize,
    pub used_bytes: usize,
    pub peak_bytes: usize,
    pub limit_bytes: usize,
    pub hits: u64,
    pub misses: u64,
    pub loads: u64,
    pub load_errors: u64,
    pub duplicate_loads: u64,
    pub evictions: u64,
    pub bypasses: u64,
}

#[derive(Debug)]
struct Entry<V> {
    value: Arc<Cached<V>>,
    access: u64,
}

#[derive(Debug)]
struct State<K, V> {
    entries: BTreeMap<K, Entry<V>>,
    recency: BTreeSet<(u64, K)>,
    clock: u64,
    usage: CacheUsage,
}

/// Keys must own no variable-size allocation. `heap_bytes` passed to a loader
/// bounds all heap allocations owned by its resulting value, including scratch.
#[derive(Debug)]
pub struct BoundedCache<K, V> {
    state: Arc<Mutex<State<K, V>>>,
    budget: SharedMemoryBudget,
    max_entries: usize,
}

impl<K, V> Clone for BoundedCache<K, V> {
    fn clone(&self) -> Self {
        Self {
            state: self.state.clone(),
            budget: self.budget.clone(),
            max_entries: self.max_entries,
        }
    }
}

impl<K: Copy + Ord, V> BoundedCache<K, V> {
    pub fn new(max_entries: usize, max_bytes: usize) -> Self {
        Self::with_budget(max_entries, SharedMemoryBudget::new(max_bytes))
    }

    /// Builds a cache whose resident and externally pinned values remain
    /// charged to the supplied budget until their last owner is dropped.
    pub fn with_budget(max_entries: usize, budget: SharedMemoryBudget) -> Self {
        Self {
            state: Arc::new(Mutex::new(State {
                entries: BTreeMap::new(),
                recency: BTreeSet::new(),
                clock: 0,
                usage: CacheUsage::default(),
            })),
            budget,
            max_entries,
        }
    }

    pub fn usage(&self) -> Result<CacheUsage> {
        let state = self.lock()?;
        let MemoryUsage { used, peak, limit } = self.budget.usage();
        Ok(CacheUsage {
            entries: state.entries.len(),
            used_bytes: used,
            peak_bytes: peak,
            limit_bytes: limit,
            ..state.usage
        })
    }

    pub fn get(&self, key: &K) -> Result<Option<Arc<Cached<V>>>> {
        let mut state = self.lock()?;
        let access = state.next_access();
        let Some(entry) = state.entries.get_mut(key) else {
            state.usage.misses = state.usage.misses.saturating_add(1);
            return Ok(None);
        };
        let previous = entry.access;
        entry.access = access;
        let value = entry.value.clone();
        state.recency.remove(&(previous, *key));
        state.recency.insert((access, *key));
        state.usage.hits = state.usage.hits.saturating_add(1);
        Ok(Some(value))
    }

    /// None means admission bypass, not a negative lookup. No loader runs before
    /// its complete allowance is reserved. I/O and decoding never hold the lock.
    pub fn get_or_load(
        &self,
        key: K,
        heap_bytes: usize,
        loader: impl FnOnce() -> Result<V>,
    ) -> Result<Option<Arc<Cached<V>>>> {
        if let Some(value) = self.get(&key)? {
            return Ok(Some(value));
        }
        let directory_bytes = std::mem::size_of::<(K, Entry<V>)>()
            .checked_add(std::mem::size_of::<(u64, K)>())
            .and_then(|n| n.checked_mul(TREE_NODE_SLOT_ALLOWANCE));
        let charge = std::mem::size_of::<Cached<V>>()
            .checked_add(4 * std::mem::size_of::<usize>())
            .and_then(|n| n.checked_add(directory_bytes?))
            .and_then(|n| n.checked_add(ENTRY_OVERHEAD))
            .and_then(|n| n.checked_add(heap_bytes))
            .ok_or_else(|| {
                StableError::new("CACHE_SIZE_OVERFLOW", "cache allocation estimate overflow")
            })?;
        let reservation = {
            let mut state = self.lock()?;
            if self.max_entries == 0 || charge > self.budget.usage().limit {
                state.usage.bypasses = state.usage.bypasses.saturating_add(1);
                return Ok(None);
            }
            loop {
                if state.entries.len() < self.max_entries {
                    if let Ok(reservation) = self.budget.reserve(charge) {
                        break reservation;
                    }
                }
                if !state.evict_unpinned() {
                    state.usage.bypasses = state.usage.bypasses.saturating_add(1);
                    return Ok(None);
                }
            }
        };
        {
            let mut state = self.lock()?;
            state.usage.loads = state.usage.loads.saturating_add(1);
        }
        let value = match loader() {
            Ok(value) => Arc::new(Cached {
                value,
                _reservation: reservation,
            }),
            Err(error) => {
                let mut state = self.lock()?;
                state.usage.load_errors = state.usage.load_errors.saturating_add(1);
                return Err(error);
            }
        };
        let mut state = self.lock()?;
        if let Some(existing) = state.entries.get(&key).map(|entry| entry.value.clone()) {
            state.usage.duplicate_loads = state.usage.duplicate_loads.saturating_add(1);
            return Ok(Some(existing));
        }
        while state.entries.len() >= self.max_entries {
            if !state.evict_unpinned() {
                // The caller can use this already charged value without adding
                // an entry. Its reservation survives until the last pin drops.
                state.usage.bypasses = state.usage.bypasses.saturating_add(1);
                return Ok(Some(value));
            }
        }
        let access = state.next_access();
        state.entries.insert(
            key,
            Entry {
                value: value.clone(),
                access,
            },
        );
        state.recency.insert((access, key));
        Ok(Some(value))
    }

    pub fn clear(&self) -> Result<()> {
        self.lock()?.clear();
        Ok(())
    }

    fn lock(&self) -> Result<MutexGuard<'_, State<K, V>>> {
        self.state
            .lock()
            .map_err(|_| StableError::new("LOCK_POISONED", "content cache lock poisoned"))
    }
}

impl<K: Copy + Ord, V> State<K, V> {
    fn next_access(&mut self) -> u64 {
        if self.clock == u64::MAX {
            self.clear();
            self.clock = 0;
        }
        self.clock += 1;
        self.clock
    }

    fn clear(&mut self) {
        self.usage.evictions = self
            .usage
            .evictions
            .saturating_add(self.entries.len() as u64);
        self.entries.clear();
        self.recency.clear();
    }

    fn evict_unpinned(&mut self) -> bool {
        let candidate = self
            .recency
            .iter()
            .find(|(_, key)| {
                self.entries
                    .get(key)
                    .is_some_and(|entry| Arc::strong_count(&entry.value) == 1)
            })
            .copied();
        let Some((access, key)) = candidate else {
            return false;
        };
        self.recency.remove(&(access, key));
        self.entries.remove(&key);
        self.usage.evictions = self.usage.evictions.saturating_add(1);
        true
    }
}

#[cfg(test)]
mod tests;
