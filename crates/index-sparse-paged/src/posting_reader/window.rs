//! Sequential, prepaid reads. Carry less than one page limit across refills.
use cognivium_common::Result;
use cognivium_index_api::ArtifactByteSource;

use super::{PagedSparseReadBudget, corrupt, limit};
use crate::source_io::{read_source, source_error};

// Keep intermediate boundaries on the original file's 64 KiB frame grid.
// Even after carrying a page and rounding down, a refill can always progress.
const FRAME: usize = 64 * 1024;
const BLOCK: usize = 4 * FRAME;

pub(super) enum ReadMode {
    Complete,
    Windowed,
}

pub(super) struct ExtentBytes<'a> {
    source: &'a dyn ArtifactByteSource,
    offset: u64,
    length: usize,
    page_limit: usize,
    buffer: Vec<u8>,
    // Extent-relative range currently in buffer[0..end-start].
    start: usize,
    end: usize,
    failed: bool,
}

impl<'a> ExtentBytes<'a> {
    pub(super) fn read(
        source: &'a dyn ArtifactByteSource,
        offset: u64,
        length: usize,
        page_limit: usize,
        mode: ReadMode,
        budget: &mut PagedSparseReadBudget<'_>,
    ) -> Result<Self> {
        // The reader validated the absolute end and the 4 MiB page cap.
        let capacity = BLOCK + page_limit;
        let complete = matches!(mode, ReadMode::Complete) || length <= capacity;
        let buffer = if complete {
            read_source(source, offset, length, budget)?
        } else {
            if offset + length as u64 > source.len() {
                return Err(corrupt("artifact source is truncated"));
            }
            let mut buffer = Vec::new();
            buffer
                .try_reserve_exact(capacity)
                .map_err(|_| limit("artifact range allocation failed"))?;
            buffer.resize(capacity, 0);
            budget.consume_io(length as u64)?;
            buffer
        };
        let mut result = Self {
            source,
            offset,
            length,
            page_limit,
            buffer,
            start: 0,
            end: if complete { length } else { 0 },
            failed: false,
        };
        if !complete {
            result.refill(0)?;
        }
        Ok(result)
    }

    pub(super) fn remaining(
        &mut self,
        position: usize,
        budget: &PagedSparseReadBudget<'_>,
    ) -> Result<&[u8]> {
        if !(self.start..=self.end).contains(&position) {
            return Err(corrupt("posting page offset is outside its extent"));
        }
        if self.end < self.length && self.end - position < self.page_limit {
            budget.check_deadline()?;
            self.refill(position)?;
        }
        Ok(&self.buffer[position - self.start..self.end - self.start])
    }

    pub(super) fn finish_reads(&mut self, budget: &PagedSparseReadBudget<'_>) -> Result<()> {
        while !self.failed && self.end < self.length {
            budget.check_deadline()?;
            self.refill(self.end)?;
        }
        Ok(())
    }

    fn refill(&mut self, position: usize) -> Result<()> {
        let carry = self.end - position;
        debug_assert!(carry < self.page_limit);
        let mut next = position.saturating_add(self.buffer.len()).min(self.length);
        if next < self.length {
            next -= ((self.offset + next as u64) % FRAME as u64) as usize;
        }
        debug_assert!(next > self.end);
        if self.end != 0 {
            self.buffer
                .copy_within(position - self.start..self.end - self.start, 0);
            self.buffer[carry..next - position].fill(0);
        }
        let target = &mut self.buffer[carry..next - position];
        if let Err(error) = self
            .source
            .read_exact_at(self.offset + self.end as u64, target)
        {
            self.failed = true;
            return Err(source_error(error));
        }
        self.start = position;
        self.end = next;
        Ok(())
    }
}
