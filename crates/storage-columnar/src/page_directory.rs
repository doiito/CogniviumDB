//! Shared page metadata keeps its admission after escaping the segment reader.
use std::ops::Deref;
use std::sync::Arc;

use cognivium_common::{MemoryReservation, Result, StableError};

use crate::model::V3PayloadPage;
use crate::read_memory::ReadMemoryPool;

#[derive(Debug)]
pub(crate) struct PageDirectory {
    entries: Box<[V3PayloadPage]>,
    // Private codec-only callers may lack a resource context. Reader parsers
    // always supply one; the original parent follows every shared page owner.
    _reservation: Option<MemoryReservation>,
}

impl PageDirectory {
    #[cfg(test)]
    pub(crate) fn heap_capacity_bytes(&self) -> usize {
        2 * size_of::<usize>()
            + size_of::<Self>()
            + size_of_val(self.entries.as_ref())
            + self._reservation.as_ref().map_or(0, |r| {
                r.metadata_heap_bytes().expect("validated token ancestry")
            })
    }
}

impl Deref for PageDirectory {
    type Target = [V3PayloadPage];
    fn deref(&self) -> &Self::Target {
        &self.entries
    }
}
impl PartialEq for PageDirectory {
    fn eq(&self, other: &Self) -> bool {
        self.entries == other.entries
    }
}
impl Eq for PageDirectory {}

#[derive(Debug)]
pub(crate) struct PageDirectoryBuilder {
    entries: Vec<V3PayloadPage>,
    expected: usize,
    reservation: Option<MemoryReservation>,
}

impl PageDirectoryBuilder {
    pub(crate) fn new(expected: usize, memory: Option<&ReadMemoryPool>) -> Result<Self> {
        // The exact-capacity buffer transfers directly into its shared owner.
        let (retained, staging) = allocation_plan(expected)?;
        let peak = retained.checked_add(staging).ok_or_else(overflow)?;
        let reservation = memory
            .map(|memory| memory.reserve_directory_pages(peak))
            .transpose()?;
        let mut entries = Vec::new();
        entries
            .try_reserve_exact(expected)
            .map_err(|_| overflow())?;
        // Never silently grow from a count quoted before parsing untrusted entries.
        if entries.capacity() != expected {
            return Err(overflow());
        }
        Ok(Self {
            entries,
            expected,
            reservation,
        })
    }

    pub(crate) fn push(&mut self, page: V3PayloadPage) -> Result<()> {
        if self.entries.len() == self.expected {
            return Err(overflow());
        }
        self.entries.push(page);
        Ok(())
    }

    pub(crate) fn finish(self) -> Result<Arc<PageDirectory>> {
        if self.entries.len() != self.expected || self.entries.capacity() != self.expected {
            return Err(StableError::new(
                "COLUMNAR_CORRUPT",
                "payload page count or capacity differs from its allocation plan",
            ));
        }
        let entries = self.entries.into_boxed_slice();
        // len == capacity: boxing keeps this admitted allocation, without a
        // second buffer or a per-directory budget refund (as in directory_owner).
        Ok(Arc::new(PageDirectory {
            entries,
            _reservation: self.reservation,
        }))
    }
}

// Requested/capacity costs, including conservative owner/control overhead as in
// common::Retained; these are not allocator-bin or process-RSS measurements.
pub(crate) fn allocation_plan(count: usize) -> Result<(usize, usize)> {
    let array = count
        .checked_mul(size_of::<V3PayloadPage>())
        .ok_or_else(overflow)?;
    let retained = array
        .checked_add(size_of::<PageDirectory>())
        .and_then(|n| n.checked_add(4 * size_of::<usize>()))
        .ok_or_else(overflow)?;
    Ok((retained, 0))
}

fn overflow() -> StableError {
    StableError::new(
        "COLUMNAR_LIMIT",
        "payload page allocation plan exceeds address space",
    )
}

#[cfg(test)]
mod tests;
