//! Source-local requests over the sorted, unique IDs of one lazy lookup.
use std::ops::Range;

use cognivium_common::{Deadline, Result};
use cognivium_storage_columnar::{LazyPhysicalRow, LazyReadOperationObserver, SegmentReader};
use cognivium_types::{CommitSeq, ResourceId};

pub(super) struct SourceBatch<'a> {
    ids: &'a [&'a ResourceId],
    contiguous: Range<usize>,
    positions: Vec<usize>,
    sparse: Vec<&'a ResourceId>,
}

impl<'a> SourceBatch<'a> {
    pub(super) fn new(ids: &'a [&'a ResourceId]) -> Self {
        Self {
            ids,
            contiguous: 0..0,
            positions: Vec::new(),
            sparse: Vec::new(),
        }
    }

    pub(super) fn clear(&mut self) {
        self.contiguous = 0..0;
        self.positions.clear();
        self.sparse.clear();
    }

    /// The caller considers each position at most once, in ascending order.
    pub(super) fn push(&mut self, index: usize) -> Result<()> {
        debug_assert!(index < self.ids.len());
        if self.contiguous.is_empty() {
            self.contiguous.start = index;
            self.contiguous.end = index + 1;
        } else if self.positions.is_empty() && index == self.contiguous.end {
            self.contiguous.end += 1;
        } else {
            // At the first gap, retain the leading range as explicit positions.
            if self.positions.is_empty() {
                self.positions
                    .try_reserve_exact(self.ids.len())
                    .map_err(|_| crate::limit("point batch source allocation failed"))?;
                self.positions.extend(self.contiguous.clone());
            }
            debug_assert!(self.positions.last().is_some_and(|last| *last < index));
            self.positions.push(index);
        }
        Ok(())
    }

    fn request(&mut self) -> Result<&[&'a ResourceId]> {
        if self.positions.is_empty() {
            return Ok(&self.ids[self.contiguous.clone()]);
        }
        self.sparse.clear();
        self.sparse
            .try_reserve_exact(self.positions.len())
            .map_err(|_| crate::limit("point batch source allocation failed"))?;
        self.sparse
            .extend(self.positions.iter().map(|&i| self.ids[i]));
        Ok(&self.sparse)
    }

    fn position(&self, slot: usize) -> usize {
        if self.positions.is_empty() {
            self.contiguous.start + slot
        } else {
            self.positions[slot]
        }
    }

    pub(super) fn read(
        &mut self,
        reader: &SegmentReader,
        snapshot: CommitSeq,
        deadline: Option<Deadline>,
        operation: Option<&LazyReadOperationObserver>,
    ) -> Result<impl Iterator<Item = (usize, Option<LazyPhysicalRow>)> + '_> {
        let request = self.request()?;
        let rows = if request.is_empty() {
            Vec::new()
        } else if let Some(operation) = operation {
            reader.visible_lazy_batch_observed(request, snapshot, deadline, operation.clone())?
        } else {
            reader.visible_lazy_batch(request, snapshot, deadline)?
        };
        Ok(rows
            .into_iter()
            .enumerate()
            .map(|(slot, row)| (self.position(slot), row)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn contiguous_requests_borrow_and_sparse_requests_reuse_both_buffers() {
        let keys = ["a", "b", "c", "d", "e", "f"].map(|k| ResourceId::parse(k).unwrap());
        let ids = keys.each_ref();
        let mut batch = SourceBatch::new(&ids);
        let mut capacities = None;
        for positions in [
            &[1, 2, 3][..],
            &[0, 1, 3, 5],
            &[],
            &[2],
            &[1, 3, 4],
            &[4, 5],
        ] {
            batch.clear();
            for &i in positions {
                batch.push(i).unwrap();
            }
            let request = batch.request().unwrap();
            assert_eq!(request.len(), positions.len());
            for (&id, &index) in request.iter().zip(positions) {
                assert!(std::ptr::eq(id, ids[index]));
            }
            if positions.windows(2).all(|p| p[0] + 1 == p[1]) {
                let start = positions.first().copied().unwrap_or(0);
                assert_eq!(request.as_ptr(), ids[start..].as_ptr());
            }
            for (slot, &index) in positions.iter().enumerate() {
                assert_eq!(batch.position(slot), index);
            }
            let current = (batch.positions.capacity(), batch.sparse.capacity());
            if let Some(saved) = capacities {
                assert_eq!(current, saved);
            } else if batch.positions.is_empty() {
                assert_eq!(current, (0, 0));
            } else {
                capacities = Some(current);
            }
        }
        assert!(capacities.is_some());
    }
}
