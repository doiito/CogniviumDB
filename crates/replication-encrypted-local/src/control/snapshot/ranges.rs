//! Per-source, parent-sponsored reusable physical catalog range leases.
use cognivium_common::{MemoryReservation, Result, SharedMemoryBudget};

use super::{RuntimeOwner, allocation, lock_error, untrusted};

#[derive(Clone, Copy)]
pub(in crate::control) struct CatalogRangeToken {
    index: usize,
    id: u64,
}

impl std::fmt::Debug for CatalogRangeToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CatalogRangeToken").finish_non_exhaustive()
    }
}

struct Range {
    id: u64,
    first: u64,
    last: u64,
    historical: bool,
}
struct Slot {
    range: Option<Range>,
    _memory: MemoryReservation,
}

#[derive(Default)]
pub(super) struct CatalogRanges {
    slots: Vec<Slot>,
    active: u64,
    historical: u64,
    minimum: Option<u64>,
}

impl std::fmt::Debug for CatalogRanges {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CatalogRanges")
            .field("active", &self.active)
            .field("historical", &self.historical)
            .finish_non_exhaustive()
    }
}

impl CatalogRanges {
    fn install(
        &mut self,
        first: u64,
        last: u64,
        historical: bool,
        id: u64,
        memory: &SharedMemoryBudget,
    ) -> Result<CatalogRangeToken> {
        if first == 0 || first > last {
            return Err(untrusted());
        }
        let active = self.active.checked_add(1).ok_or_else(untrusted)?;
        let count = self
            .historical
            .checked_add(u64::from(historical))
            .ok_or_else(untrusted)?;
        let index = match self.slots.iter().position(|slot| slot.range.is_none()) {
            Some(index) => index,
            None => {
                let needed = self.slots.len().checked_add(1).ok_or_else(untrusted)?;
                // Keep existing slot sponsorship while the replacement buffer
                // is allocated. Its complete transient size is paid first.
                let slot_memory = memory.reserve(size_of::<Slot>())?;
                let bytes = needed
                    .checked_mul(size_of::<Slot>())
                    .ok_or_else(untrusted)?;
                let _replacement = memory.reserve(bytes)?;
                let mut next = Vec::new();
                next.try_reserve_exact(needed)
                    .map_err(|_| allocation("catalog lease slot allocation failed"))?;
                if next.capacity() > needed {
                    return Err(allocation("catalog lease slots exceeded admission"));
                }
                next.append(&mut self.slots);
                next.push(Slot {
                    range: None,
                    _memory: slot_memory,
                });
                let old = std::mem::replace(&mut self.slots, next);
                drop(old);
                needed - 1
            }
        };
        self.slots[index].range = Some(Range {
            id,
            first,
            last,
            historical,
        });
        self.active = active;
        self.historical = count;
        self.minimum = Some(self.minimum.map_or(first, |old| old.min(first)));
        Ok(CatalogRangeToken { index, id })
    }

    fn remove(&mut self, token: CatalogRangeToken) -> Result<Vec<Slot>> {
        let slot = self.slots.get_mut(token.index).ok_or_else(untrusted)?;
        let range = slot.range.as_ref().ok_or_else(untrusted)?;
        if range.id != token.id || range.first > range.last {
            return Err(untrusted());
        }
        let active = self.active.checked_sub(1).ok_or_else(untrusted)?;
        let historical = self
            .historical
            .checked_sub(u64::from(range.historical))
            .ok_or_else(untrusted)?;
        slot.range = None;
        self.active = active;
        self.historical = historical;
        self.minimum = self
            .slots
            .iter()
            .filter_map(|s| s.range.as_ref().map(|r| r.first))
            .min();
        if self.active == 0 {
            if self.minimum.is_some() || self.historical != 0 {
                return Err(untrusted());
            }
            return Ok(std::mem::take(&mut self.slots));
        }
        if self.minimum.is_none() {
            return Err(untrusted());
        }
        Ok(Vec::new())
    }
}

impl RuntimeOwner {
    pub(in crate::control) fn register_catalog_range(
        &self,
        first: u64,
        last: u64,
        historical: bool,
        memory: &SharedMemoryBudget,
    ) -> Result<CatalogRangeToken> {
        let mut leases = self.leases.lock().map_err(lock_error)?;
        if leases.invalid {
            return Err(untrusted());
        }
        let Some(epoch) = leases.epoch.checked_add(1) else {
            leases.invalid = true;
            return Err(untrusted());
        };
        match leases
            .ranges
            .install(first, last, historical, epoch, memory)
        {
            Ok(token) => {
                leases.epoch = epoch;
                Ok(token)
            }
            Err(error) => {
                leases.invalid |= error.code == "REPLICATION_SOURCE_SNAPSHOT_UNTRUSTED";
                Err(error)
            }
        }
    }

    pub(in crate::control) fn release_catalog_range(&self, token: CatalogRangeToken) {
        let Ok(mut leases) = self.leases.lock() else {
            return;
        };
        if leases.invalid {
            return;
        }
        let Some(epoch) = leases.epoch.checked_add(1) else {
            leases.invalid = true;
            return;
        };
        let retired = match leases.ranges.remove(token) {
            Ok(retired) => retired,
            Err(_) => {
                leases.invalid = true;
                return;
            }
        };
        leases.epoch = epoch;
        drop(leases);
        // Only metadata remains here; all physical/model inputs were released
        // by the owner before its pin and retirement fact became visible.
        drop(retired);
    }

    pub(in crate::control) fn catalog_pin_floor(&self) -> Result<Option<u64>> {
        let leases = self.leases.lock().map_err(lock_error)?;
        if leases.invalid {
            return Err(untrusted());
        }
        Ok(leases.ranges.minimum)
    }

    pub(in crate::control) fn lease_dependency_capture(&self) -> Result<(u64, u64, u64)> {
        let leases = self.leases.lock().map_err(lock_error)?;
        if leases.invalid {
            return Err(untrusted());
        }
        Ok((leases.historical, leases.ranges.historical, leases.epoch))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slots_admit_exact_transient_growth_reuse_and_refund_after_last_range() {
        let width = size_of::<Slot>();
        let short = SharedMemoryBudget::new(width * 2 - 1);
        let mut ranges = CatalogRanges::default();
        assert_eq!(
            ranges.install(11, 16, false, 1, &short).unwrap_err().code,
            "MEMORY_BUDGET_EXCEEDED"
        );
        assert_eq!(short.usage().used, 0);
        let memory = SharedMemoryBudget::new(width * 4);
        let first = ranges.install(15, 16, false, 1, &memory).unwrap();
        assert_eq!(memory.usage().used, width);
        let second = ranges.install(11, 20, true, 2, &memory).unwrap();
        assert_eq!(memory.usage().used, width * 2);
        assert_eq!(ranges.minimum, Some(11));
        drop(ranges.remove(second).unwrap());
        let pressure = memory
            .reserve(memory.usage().limit - memory.usage().used)
            .unwrap();
        let reused = ranges.install(17, 18, true, 3, &memory).unwrap();
        assert_eq!(reused.index, second.index);
        assert_eq!(ranges.minimum, Some(15));
        assert!(
            ranges.remove(second).is_err(),
            "stale token cannot erase reused slot"
        );
        drop(pressure);
        drop(ranges.remove(first).unwrap());
        assert_eq!(ranges.minimum, Some(17));
        drop(ranges.remove(reused).unwrap());
        assert_eq!(memory.usage().used, 0);
        assert!(ranges.slots.is_empty());
    }

    #[test]
    fn range_count_overflow_fences_runtime_and_all_reclamation_before_io() {
        use crate::control::tests::{KEY_ID, Provider, open_store, seed};
        use cognivium_common::{Deadline, Digest};
        use std::{sync::Arc, time::Duration};
        let root = crate::test_root::FailureRoot::new(tempfile::tempdir().unwrap());
        let memory = SharedMemoryBudget::new(256 * 1024 * 1024);
        let provider = Arc::new(Provider::default());
        let store = open_store(root.path(), provider.clone(), memory.clone());
        let control = crate::EncryptedSourceControl::initialize(
            store.clone(),
            vec![KEY_ID.into()],
            Digest::blake3(b"range-registry-fence"),
            seed(),
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
        let baseline = memory.usage().used;
        control.runtime.leases.lock().unwrap().ranges.active = u64::MAX;
        assert!(
            control
                .runtime
                .register_catalog_range(11, 12, false, &memory)
                .is_err()
        );
        assert!(control.runtime.leases.lock().unwrap().invalid);
        assert_eq!(
            control
                .reclaim_acknowledged_prefix(Deadline::after(Duration::from_secs(30)))
                .unwrap_err()
                .code,
            "REPLICATION_SOURCE_SNAPSHOT_UNTRUSTED"
        );
        assert_eq!(
            control.key_dependency_capture().unwrap_err().code,
            "REPLICATION_SOURCE_SNAPSHOT_UNTRUSTED"
        );
        assert_eq!(memory.usage().used, baseline);
    }
}
