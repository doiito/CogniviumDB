//! In-memory-only admission derived from validated V3 authority dictionaries.
use crate::{ColumnarLimits, LazyPhysicalRow, RowHeader};
use cognivium_common::{Result, StableError};
use std::num::NonZeroUsize;

// Arc controls, payload-reader and read-pool bookkeeping. Row/header arrays,
// dictionaries and strings are accounted separately below.
pub(crate) const BOOKKEEPING_BYTES: usize = 4096;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct HeaderMemoryPlan {
    // Nonzero niche keeps Option<HeaderMemoryPlan> the same size as the former
    // Option<usize>, including on 32-bit targets.
    peak: NonZeroUsize,
    retained: usize,
}
impl HeaderMemoryPlan {
    pub(crate) const fn peak_bytes(self) -> usize {
        self.peak.get()
    }
    pub(crate) const fn retained_bytes(self) -> usize {
        self.retained
    }
}

pub(crate) fn header_memory_plan(
    ids: &[u8],
    types: &[u8],
    rows: usize,
    limits: &ColumnarLimits,
) -> Result<HeaderMemoryPlan> {
    let maximum_id =
        crate::dictionary::maximum_value_bytes(ids, rows, limits.max_resource_id_bytes)?;
    let maximum_type =
        crate::dictionary::maximum_value_bytes(types, rows, limits.max_type_url_bytes)?;
    let overflow = || StableError::new("COLUMNAR_LIMIT", "cursor header memory plan overflows");
    // Two copies cover decode arrays/ordinals/RLE growth, lazy-row conversion
    // and dictionary/header string overlap. The fixed 128 bytes per row also
    // cover canonical non-dictionary authority buffers and allocation overhead.
    let arrays = size_of::<RowHeader>()
        .checked_add(size_of::<LazyPhysicalRow>())
        .and_then(|n| n.checked_add(2 * size_of::<String>() + 128))
        .and_then(|n| n.checked_mul(2))
        .ok_or_else(overflow)?;
    let strings = maximum_id
        .checked_add(maximum_type)
        .and_then(|n| n.checked_mul(2))
        .ok_or_else(overflow)?;
    let dictionaries = ids
        .len()
        .checked_add(types.len())
        .and_then(|n| n.checked_mul(4))
        .ok_or_else(overflow)?;
    let peak = arrays
        .checked_add(strings)
        .and_then(|n| n.checked_mul(rows))
        .and_then(|n| n.checked_add(dictionaries))
        .and_then(|n| n.checked_add(BOOKKEEPING_BYTES))
        .ok_or_else(overflow)?;
    let retained = size_of::<LazyPhysicalRow>()
        .checked_add(maximum_id)
        .and_then(|n| n.checked_add(maximum_type))
        .and_then(|n| n.checked_add(4 * size_of::<usize>()))
        .and_then(|n| n.checked_mul(rows))
        .and_then(|n| n.checked_add(BOOKKEEPING_BYTES))
        .filter(|n| *n <= peak)
        .ok_or_else(overflow)?;
    Ok(HeaderMemoryPlan {
        peak: NonZeroUsize::new(peak).ok_or_else(overflow)?,
        retained,
    })
}

#[cfg(test)]
mod tests;
