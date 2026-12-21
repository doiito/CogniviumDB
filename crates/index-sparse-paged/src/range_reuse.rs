//! Verified, generation-private replay. Never retain a decoded query buffer.
use crate::source_io::{PagedSparseReadBudget, allocate_range, source_error};
use cognivium_common::Result;
use cognivium_index_api::ArtifactByteSource;
use std::io;
use std::sync::{
    Arc, RwLock, RwLockWriteGuard,
    atomic::{AtomicUsize, Ordering},
};

const SLOTS: usize = 4;
const MAX_RANGE: usize = 64 * 1024;

#[derive(Clone, Copy, Debug)]
pub(crate) struct Plan {
    maximum: usize,
    capacity: usize,
}

impl Plan {
    pub(crate) fn for_source(source: &dyn ArtifactByteSource, limit: u64) -> Option<Self> {
        let maximum = source.len().min(limit).min(MAX_RANGE as u64) as usize;
        if maximum == 0 {
            return None;
        }
        let capacity = source.range_reuse()?.entry_capacity(maximum)?;
        (1..=3 * MAX_RANGE)
            .contains(&capacity)
            .then_some(Self { maximum, capacity })
    }

    pub(crate) fn bytes(self) -> u64 {
        // Includes lock/tag slots, Arc handles, vector headers and allocation overhead.
        (1024 + SLOTS * (self.capacity + 128)) as u64
    }

    pub(crate) fn allocate(self, source: &Arc<dyn ArtifactByteSource>) -> Option<Box<Cache>> {
        let mut slots = Vec::new();
        slots.try_reserve_exact(SLOTS).ok()?;
        if slots.capacity() != SLOTS {
            return None;
        }
        for _ in 0..SLOTS {
            let mut bytes = Vec::new();
            bytes.try_reserve_exact(self.capacity).ok()?;
            if bytes.capacity() != self.capacity {
                return None;
            }
            bytes.resize(self.capacity, 0);
            slots.push(RwLock::new(Slot { tag: None, bytes }));
        }
        Some(Box::new(Cache {
            source: source.clone(),
            plan: self,
            slots,
            next: AtomicUsize::new(0),
        }))
    }
}

struct Slot {
    tag: Option<Tag>,
    bytes: Vec<u8>,
}

#[derive(Clone, Copy)]
struct Tag {
    offset: u64,
    length: usize,
    used: usize,
}

pub(crate) struct Cache {
    source: Arc<dyn ArtifactByteSource>,
    plan: Plan,
    slots: Vec<RwLock<Slot>>,
    next: AtomicUsize,
}

impl std::fmt::Debug for Cache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Cache")
            .field("plan", &self.plan)
            .finish_non_exhaustive()
    }
}

pub(crate) struct Pending<'a> {
    slot: RwLockWriteGuard<'a, Slot>,
    tag: Tag,
}

impl Pending<'_> {
    /// Only after checking the entire captured range, including later terms.
    pub(crate) fn publish(mut self) {
        self.slot.tag = Some(self.tag);
    }
}

impl Cache {
    pub(crate) fn bytes(&self) -> u64 {
        self.plan.bytes()
    }
    pub(crate) fn fits(&self, len: usize) -> bool {
        (1..=self.plan.maximum).contains(&len)
    }

    pub(crate) fn read(
        &self,
        offset: u64,
        length: usize,
        budget: &mut PagedSparseReadBudget<'_>,
    ) -> Result<(Vec<u8>, Option<Pending<'_>>)> {
        debug_assert!(self.fits(length));
        let mut output = allocate_range(self.source.as_ref(), offset, length, budget)?;
        let invalid = || source_error(io::ErrorKind::InvalidData.into());
        let reader = self.source.range_reuse().ok_or_else(invalid)?;
        for slot in &self.slots {
            if let Ok(slot) = slot.try_read()
                && let Some(tag) = slot.tag
                && (tag.offset, tag.length) == (offset, length)
            {
                reader
                    .replay(
                        offset,
                        &mut output,
                        &slot.bytes[..tag.used],
                        budget.deadline(),
                    )
                    .map_err(source_error)?;
                budget.check_deadline()?;
                return Ok((output, None));
            }
        }
        let index = self.next.fetch_add(1, Ordering::Relaxed) % SLOTS;
        let Ok(mut slot) = self.slots[index].try_write() else {
            // Never wait for a concurrent reader or a validator of a previous run.
            self.source
                .read_exact_at(offset, &mut output)
                .map_err(source_error)?;
            return Ok((output, None));
        };
        slot.tag = None;
        let used = reader
            .capture(offset, &mut output, &mut slot.bytes)
            .map_err(source_error)?;
        if used == 0 || used > slot.bytes.len() {
            return Err(invalid());
        }
        budget.check_deadline()?;
        Ok((
            output,
            Some(Pending {
                slot,
                tag: Tag {
                    offset,
                    length,
                    used,
                },
            }),
        ))
    }
}
