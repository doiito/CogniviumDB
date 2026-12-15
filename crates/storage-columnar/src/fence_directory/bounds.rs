//! One owner for both endpoints; views borrow its validated UTF-8 block.
use super::{FULL, KeyBlock, Slot, compare_chunks};
use std::cmp::Ordering;
use std::fmt;
use std::sync::Arc;

#[derive(Clone)]
pub(crate) struct FenceBounds {
    block: Arc<KeyBlock>,
    min: Slot,
    max: Slot,
}

impl FenceBounds {
    pub(super) fn from_slots(block: Arc<KeyBlock>, min: Slot, max: Slot) -> Self {
        Self { block, min, max }
    }

    #[inline]
    pub(crate) fn min(&self) -> FenceKey<'_> {
        self.view(self.min)
    }

    #[inline]
    pub(crate) fn max(&self) -> FenceKey<'_> {
        self.view(self.max)
    }

    #[inline]
    pub(crate) fn contains(&self, target: &str) -> bool {
        // All versions of one ID can share a full endpoint. Equality rejects
        // different lengths without scanning a common prefix.
        if self.max.length & FULL != 0
            && self.min.start == self.max.start
            && self.min.length == self.max.length
        {
            return self.max().value_bytes() == target.as_bytes();
        }
        match self.max().cmp_str(target) {
            Ordering::Less => false,
            Ordering::Equal => true,
            Ordering::Greater => !self.min().cmp_str(target).is_gt(),
        }
    }

    pub(super) fn is_full(&self) -> bool {
        self.min.length & FULL != 0 && self.max.length & FULL != 0
    }

    #[cfg(test)]
    pub(super) fn block(&self) -> &Arc<KeyBlock> {
        &self.block
    }

    #[inline]
    fn view(&self, slot: Slot) -> FenceKey<'_> {
        FenceKey {
            block: &self.block,
            start: slot.start,
            length: slot.length,
        }
    }
}

impl fmt::Debug for FenceBounds {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FenceBounds")
            .field("min", &self.min())
            .field("max", &self.max())
            .finish()
    }
}
impl PartialEq for FenceBounds {
    fn eq(&self, other: &Self) -> bool {
        self.min() == other.min() && self.max() == other.max()
    }
}
impl Eq for FenceBounds {}

#[derive(Clone, Copy)]
pub(crate) struct FenceKey<'a> {
    pub(super) block: &'a KeyBlock,
    pub(super) start: u32,
    pub(super) length: u32,
}

impl<'a> FenceKey<'a> {
    #[cfg(test)]
    pub(crate) fn storage_id(&self) -> usize {
        self.block as *const KeyBlock as usize
    }
    #[cfg(test)]
    pub(crate) fn allocation_bytes(&self) -> usize {
        2 * size_of::<usize>()
            + size_of::<KeyBlock>()
            + self.block.data.len()
            + self.block._reservation.as_ref().map_or(0, |r| {
                r.metadata_heap_bytes().expect("validated token ancestry")
            })
    }

    fn value(self) -> &'a str {
        let start = self.start as usize;
        &self.block.data[start..start + (self.length & !FULL) as usize]
    }

    #[inline]
    fn value_bytes(self) -> &'a [u8] {
        let start = self.start as usize;
        &self.block.data.as_bytes()[start..start + (self.length & !FULL) as usize]
    }

    pub(super) fn parts(self) -> (&'a [u8], &'a [u8]) {
        let prefix = if self.length & FULL != 0 {
            &[][..]
        } else {
            &self.block.data.as_bytes()[..self.block.prefix_len]
        };
        (prefix, self.value_bytes())
    }

    pub(crate) fn contiguous_str(self) -> Option<&'a str> {
        (self.length & FULL != 0 || self.block.prefix_len == 0).then(|| self.value())
    }

    #[inline(always)]
    pub(crate) fn cmp_str(self, target: &str) -> Ordering {
        if self.length & FULL != 0 {
            // UTF-8 order is byte order. Bounds were checked during packing;
            // byte slices avoid rechecking character boundaries per lookup.
            return self.value_bytes().cmp(target.as_bytes());
        }
        let (prefix, suffix) = self.parts();
        let target = target.as_bytes();
        let common = prefix.len().min(target.len());
        let order = prefix[..common].cmp(&target[..common]);
        if order != Ordering::Equal {
            return order;
        }
        if target.len() < prefix.len() {
            return Ordering::Greater;
        }
        suffix.cmp(&target[prefix.len()..])
    }
}

impl fmt::Debug for FenceKey<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (prefix, suffix) = self.parts();
        f.debug_struct("FenceKey")
            .field("prefix", &prefix)
            .field("suffix", &suffix)
            .finish()
    }
}
impl PartialEq for FenceKey<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}
impl Eq for FenceKey<'_> {}
impl PartialOrd for FenceKey<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for FenceKey<'_> {
    fn cmp(&self, other: &Self) -> Ordering {
        if std::ptr::eq(self.block, other.block) && (self.length & FULL) == (other.length & FULL) {
            return self.value_bytes().cmp(other.value_bytes());
        }
        let (a, b) = self.parts();
        let (c, d) = other.parts();
        compare_chunks([a, b], [c, d])
    }
}

#[cfg(test)]
mod tests;
