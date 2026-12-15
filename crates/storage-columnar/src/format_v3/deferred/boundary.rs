//! One bounded, unvalidated next header carried across contiguous row groups.
use super::*;

pub(super) struct BoundaryReads<'a> {
    source: &'a dyn ByteSource,
    region: &'a Range<u64>,
    memory: &'a ReadMemoryPool,
    following: Option<usize>,
    pending: Option<(usize, [u8; BLOCK_HEADER_LEN])>,
}

impl<'a> BoundaryReads<'a> {
    pub(super) fn new(
        source: &'a dyn ByteSource,
        region: &'a Range<u64>,
        memory: &'a ReadMemoryPool,
    ) -> Self {
        Self {
            source,
            region,
            memory,
            following: None,
            pending: None,
        }
    }

    pub(super) fn expect_following(&mut self, offset: Option<usize>) {
        self.following = offset;
    }

    pub(super) fn header(&mut self, offset: usize) -> Result<[u8; BLOCK_HEADER_LEN]> {
        if let Some((expected, header)) = self.pending.take() {
            if expected != offset {
                return Err(corrupt("prefetched group header offset is invalid"));
            }
            return Ok(header);
        }
        let loaded = read_region(
            self.source,
            self.region,
            offset,
            BLOCK_HEADER_LEN,
            self.memory,
        )?;
        loaded
            .as_ref()
            .try_into()
            .map_err(|_| corrupt("v3 row group header is truncated"))
    }

    pub(super) fn footer(&mut self, offset: usize) -> Result<[u8; BLOCK_FOOTER_LEN]> {
        let end = offset
            .checked_add(BLOCK_FOOTER_LEN)
            .ok_or_else(|| corrupt("v3 footer range overflow"))?;
        let adjacent = self.following == Some(end);
        let length = BLOCK_FOOTER_LEN + if adjacent { BLOCK_HEADER_LEN } else { 0 };
        let loaded = read_region(self.source, self.region, offset, length, self.memory)?;
        let footer = loaded[..BLOCK_FOOTER_LEN]
            .try_into()
            .map_err(|_| corrupt("v3 row group footer is truncated"))?;
        if adjacent {
            let header = loaded[BLOCK_FOOTER_LEN..]
                .try_into()
                .map_err(|_| corrupt("v3 next group header is truncated"))?;
            self.pending = Some((end, header));
        }
        Ok(footer)
    }
}

/// Optional optimization proof. Invalid next entries fall back to the original
/// loop's validation and error path, without prefetching their header.
pub(super) fn following_header(
    directory: &[u8],
    next_index: usize,
    expected_offset: usize,
    expected_first_row: usize,
    directory_offset: usize,
    limits: &ColumnarLimits,
) -> Option<usize> {
    let start = next_index
        .checked_mul(DIRECTORY_ENTRY_LEN)?
        .checked_add(DIRECTORY_HEADER_LEN)?;
    // The last group has no successor. Avoid constructing a truncation error
    // on that normal path, and never plan a read from a partial entry.
    let entry = directory.get(start..start.checked_add(DIRECTORY_ENTRY_LEN)?)?;
    let offset = usize::try_from(read_u64_at(entry, 0).ok()?).ok()?;
    let length = usize::try_from(read_u64_at(entry, 8).ok()?).ok()?;
    let first_row = usize::try_from(read_u64_at(entry, 16).ok()?).ok()?;
    let rows = usize::try_from(read_u32_at(entry, 24).ok()?).ok()?;
    if offset != expected_offset
        || first_row != expected_first_row
        || rows == 0
        || rows > limits.row_group_rows
        || length < BLOCK_HEADER_LEN + BLOCK_FOOTER_LEN
        || length > limits.max_row_group_bytes
        || offset.checked_add(length)? > directory_offset
        || offset.checked_add(BLOCK_HEADER_LEN)? > directory_offset
    {
        return None;
    }
    Some(offset)
}

#[cfg(test)]
mod tests {
    use super::*;
    use cognivium_common::SharedMemoryBudget;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    #[derive(Debug)]
    struct Source {
        bytes: Vec<u8>,
        calls: AtomicUsize,
        fail: AtomicBool,
    }
    impl ByteSource for Source {
        fn len(&self) -> u64 {
            self.bytes.len() as u64
        }
        fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> std::io::Result<()> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            if self.fail.load(Ordering::Relaxed) {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "boundary failure",
                ));
            }
            output.copy_from_slice(&self.bytes[offset as usize..offset as usize + output.len()]);
            Ok(())
        }
    }
    fn source() -> Source {
        Source {
            bytes: (0..256).map(|i| i as u8).collect(),
            calls: AtomicUsize::new(0),
            fail: AtomicBool::new(false),
        }
    }

    #[test]
    fn boundary_admission_short_one_precedes_io_and_retry_releases() {
        let source = source();
        let parent = SharedMemoryBudget::new(120);
        let memory = ReadMemoryPool::new(&parent);
        let region = 0..256;
        let held = parent.reserve(1).unwrap();
        let mut reads = BoundaryReads::new(&source, &region, &memory);
        reads.expect_following(Some(56));
        assert_eq!(reads.footer(0).unwrap_err().code, "COLUMNAR_READ_MEMORY");
        assert_eq!(source.calls.load(Ordering::Relaxed), 0);
        assert_eq!(parent.usage().used, 1);
        drop(held);
        assert_eq!(reads.footer(0).unwrap().as_slice(), &source.bytes[..56]);
        assert_eq!(parent.usage().used, 0);
        assert_eq!(reads.header(56).unwrap().as_slice(), &source.bytes[56..120]);
        assert_eq!(source.calls.load(Ordering::Relaxed), 1);
        reads.expect_following(None);
        reads.footer(120).unwrap();
        assert_eq!(parent.usage().used, 0);
        assert_eq!(parent.usage().peak, 120);
    }

    #[test]
    fn boundary_failure_and_region_overflow_do_not_retain_a_header_or_reservation() {
        let source = source();
        let parent = SharedMemoryBudget::new(256);
        let memory = ReadMemoryPool::new(&parent);
        let region = 0..256;
        let mut reads = BoundaryReads::new(&source, &region, &memory);
        reads.expect_following(Some(56));
        source.fail.store(true, Ordering::Relaxed);
        assert_eq!(reads.footer(0).unwrap_err().code, "COLUMNAR_CORRUPT");
        assert!(reads.pending.is_none());
        assert_eq!(parent.usage().used, 0);
        source.fail.store(false, Ordering::Relaxed);
        reads.expect_following(Some(256));
        assert_eq!(reads.footer(200).unwrap_err().code, "COLUMNAR_CORRUPT");
        assert!(reads.pending.is_none());
        assert_eq!(parent.usage().used, 0);
    }

    #[test]
    fn absent_or_truncated_next_entry_is_never_a_prefetch_hint() {
        let limits = ColumnarLimits::default();
        let start = DIRECTORY_HEADER_LEN + DIRECTORY_ENTRY_LEN;
        let mut directory = vec![0; start + DIRECTORY_ENTRY_LEN];
        put_u64(&mut directory, start, 100);
        put_u64(&mut directory, start + 8, 120);
        put_u64(&mut directory, start + 16, 7);
        put_u32(&mut directory, start + 24, 1);

        // The old last-group probe attempted this decode and discarded its error.
        let discarded = read_u64_at(&directory[..start], start).unwrap_err();
        assert_eq!(discarded.code, "COLUMNAR_CORRUPT");
        assert_eq!(discarded.message, "encoded integer is truncated");
        for available in 0..DIRECTORY_ENTRY_LEN {
            let partial = &directory[..start + available];
            assert_eq!(
                following_header(partial, 1, 100, 7, 220, &limits),
                None,
                "next entry has only {available} bytes"
            );
        }
        assert_eq!(
            following_header(&directory, 1, 100, 7, 220, &limits),
            Some(100)
        );
        assert_eq!(following_header(&directory, 2, 100, 7, 220, &limits), None);
    }

    #[test]
    fn only_canonical_following_directory_entries_can_prefetch() {
        let mut directory = vec![0; DIRECTORY_HEADER_LEN + DIRECTORY_ENTRY_LEN];
        put_u64(&mut directory, 16, 100);
        put_u64(&mut directory, 24, 120);
        put_u64(&mut directory, 32, 7);
        put_u32(&mut directory, 40, 1);
        let limits = ColumnarLimits::default();
        assert_eq!(
            following_header(&directory, 0, 100, 7, 220, &limits),
            Some(100)
        );
        for (field, value) in [
            (16, 99u64),
            (24, 119),
            (24, u64::MAX),
            (32, 8),
            (40, 0),
            (40, u32::MAX as u64),
        ] {
            let mut changed = directory.clone();
            if field == 40 {
                put_u32(&mut changed, field, value as u32);
            } else {
                put_u64(&mut changed, field, value);
            }
            assert_eq!(following_header(&changed, 0, 100, 7, 220, &limits), None);
        }
        assert_eq!(following_header(&directory, 1, 100, 7, 220, &limits), None);
        assert_eq!(
            following_header(&directory, usize::MAX, 100, 7, 220, &limits),
            None
        );
    }
}
