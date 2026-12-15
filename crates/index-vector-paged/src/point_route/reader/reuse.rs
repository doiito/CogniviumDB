//! Index-local reuse. A cold writer publishes its tag only after fence checks.
use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{RwLock, RwLockWriteGuard};

use cognivium_common::{Deadline, Result};
use cognivium_index_api::ArtifactByteSource;

use super::{NodeLocator, limit};

const MAX_RANGE: usize = 64 * 1024;
const MAX_ENTRY: usize = 3 * MAX_RANGE;

/// Runtime policy for verified, immutable point route sources.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum PointRouteReuse {
    #[default]
    Disabled,
    Root,
    /// Pin the root and rotate three other slots in insertion order.
    RootAndHot,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ReusePlan {
    pub(crate) policy: PointRouteReuse,
    maximum_range: usize,
    entry_bytes: usize,
    slots: usize,
}

impl ReusePlan {
    pub(crate) fn new(
        source: &dyn ArtifactByteSource,
        maximum_node: usize,
        policy: PointRouteReuse,
    ) -> Self {
        let maximum_range = maximum_node.min(MAX_RANGE);
        let mut plan = Self {
            policy,
            maximum_range,
            entry_bytes: 0,
            slots: 0,
        };
        let slots = match policy {
            PointRouteReuse::Disabled => return plan,
            PointRouteReuse::Root => 1,
            PointRouteReuse::RootAndHot => 4,
        };
        if let Some(size) = source
            .range_reuse()
            .and_then(|source| source.entry_capacity(maximum_range))
            .filter(|size| (1..=MAX_ENTRY).contains(size))
        {
            plan.entry_bytes = size;
            plan.slots = slots;
        }
        plan
    }

    pub(crate) fn resident_bytes(self) -> u64 {
        if self.slots == 0 {
            return 0;
        }
        // At most four slots, each bounded by MAX_ENTRY.
        (size_of::<Cache>() + self.slots * (size_of::<RwLock<Slot>>() + self.entry_bytes)) as u64
    }

    pub(super) fn allocate(self) -> Result<Option<Box<Cache>>> {
        if self.slots == 0 {
            return Ok(None);
        }
        let mut slots = reserved(self.slots)?;
        for _ in 0..self.slots {
            let mut entry = reserved(self.entry_bytes)?;
            entry.resize(self.entry_bytes, 0);
            slots.push(RwLock::new(Slot { tag: None, entry }));
        }
        Ok(Some(Box::new(Cache {
            maximum_range: self.maximum_range,
            slots,
            next: AtomicUsize::new(0),
        })))
    }
}

fn reserved<T>(count: usize) -> Result<Vec<T>> {
    let mut values = Vec::new();
    values
        .try_reserve_exact(count)
        .map_err(|_| limit("point-route reuse allocation failed"))?;
    if values.capacity() != count {
        return Err(limit("point-route allocation exceeds admitted capacity"));
    }
    Ok(values)
}

pub(super) struct Cache {
    maximum_range: usize,
    slots: Vec<RwLock<Slot>>,
    next: AtomicUsize,
}

impl std::fmt::Debug for Cache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Cache")
            .field("slots", &self.slots.len())
            .finish_non_exhaustive()
    }
}

pub(super) struct Slot {
    tag: Option<(NodeLocator, usize)>,
    entry: Vec<u8>,
}

pub(super) enum Access<'a> {
    Direct,
    Replayed,
    Pending(RwLockWriteGuard<'a, Slot>, usize),
}

impl Access<'_> {
    pub(super) fn publish(self, locator: NodeLocator) {
        if let Self::Pending(mut slot, size) = self {
            slot.tag = Some((locator, size));
        }
    }
}

impl Cache {
    pub(super) fn read(
        &self,
        source: &dyn ArtifactByteSource,
        locator: NodeLocator,
        is_root: bool,
        output: &mut [u8],
        deadline: Deadline,
    ) -> io::Result<Access<'_>> {
        let slots = if is_root {
            &self.slots[..1]
        } else {
            &self.slots[1..]
        };
        if !slots.is_empty() && output.len() <= self.maximum_range {
            let reader = source.range_reuse().ok_or(io::ErrorKind::InvalidData)?;
            for slot in slots {
                if let Ok(slot) = slot.try_read()
                    && let Some((tag, size)) = slot.tag
                    && tag == locator
                {
                    reader.replay(locator.offset, output, &slot.entry[..size], deadline)?;
                    return Ok(Access::Replayed);
                }
            }
            let target = if is_root {
                0
            } else {
                self.next.fetch_add(1, Ordering::Relaxed) % slots.len()
            };
            if let Ok(mut slot) = slots[target].try_write() {
                slot.tag = None;
                let used = reader.capture(locator.offset, output, &mut slot.entry)?;
                if used == 0 || used > slot.entry.len() {
                    return Err(io::ErrorKind::InvalidData.into());
                }
                return Ok(Access::Pending(slot, used));
            }
        }
        source.read_exact_at(locator.offset, output)?;
        Ok(Access::Direct)
    }
}
