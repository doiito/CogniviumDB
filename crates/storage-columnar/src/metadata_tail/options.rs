//! Open-scoped metadata buffering; no file-format or retained-reader policy.
use cognivium_common::Result;

use super::wire::corrupt;

const COMPACT_BYTES: usize = 4096;
const ALIGNED_BYTES: usize = 64 * 1024;

/// Explicit source-read policy for a native metadata-tail open.
///
/// The default preserves the compact 4KiB window. A larger window is admitted
/// against the same parent before allocation or metadata reads. A resident
/// source still borrows its original backing without a window allocation.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MetadataTailReadOptions {
    source_aligned: bool,
}

impl MetadataTailReadOptions {
    /// Use reads ending at 64KiB boundaries in the supplied ByteSource.
    ///
    /// This describes source offsets, not arbitrary adapter backing offsets or
    /// device sectors. Current immutable encrypted sources use logical origin0.
    /// A rejected admission fails; it does not retry the compact policy.
    pub const fn source_aligned_64k() -> Self {
        Self {
            source_aligned: true,
        }
    }

    pub(super) const fn capacity(self) -> usize {
        if self.source_aligned {
            ALIGNED_BYTES
        } else {
            COMPACT_BYTES
        }
    }

    pub(super) fn read_bytes(self, offset: u64, end: u64) -> Result<usize> {
        let remaining = end
            .checked_sub(offset)
            .filter(|remaining| *remaining != 0)
            .ok_or_else(|| corrupt("metadata read plan is empty or outside its range"))?;
        let count = remaining.min(self.capacity() as u64);
        let count = if self.source_aligned {
            count.min(ALIGNED_BYTES as u64 - offset % ALIGNED_BYTES as u64)
        } else {
            count
        };
        Ok(count as usize)
    }
}
