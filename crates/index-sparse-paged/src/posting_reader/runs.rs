//! One prepaid contiguous read, decoded through strictly bounded extents.
use super::{
    PagedSparseReadBudget, PagedWeightedPosting, PostingExtent, PostingExtentReader, PostingSpan,
    Result, TermKey, VerifiedPostingSummary, corrupt,
};
use crate::range_reuse::{Cache, Pending};
use crate::source_io::read_source;

const MAX_RUN: u64 = 256 * 1024;

struct Run<'a> {
    pending: Option<Pending<'a>>,
    start: u64,
    consumed: usize,
    bytes: Vec<u8>,
}

pub(crate) struct RunReader<'a> {
    reader: &'a PostingExtentReader,
    cache: Option<&'a Cache>,
    run: Option<Run<'a>>,
}

impl PostingExtentReader {
    pub(crate) fn run_reader(&self) -> RunReader<'_> {
        RunReader {
            reader: self,
            cache: None,
            run: None,
        }
    }
}

impl<'source> RunReader<'source> {
    pub(crate) fn with_cache(mut self, cache: Option<&'source Cache>) -> Self {
        self.cache = cache;
        self
    }
    // Stop before a questionable successor. Its error belongs to its turn.
    fn run_length(
        &self,
        first: PostingSpan,
        following: impl Iterator<Item = PostingSpan>,
        leaf_charge: u64,
        remaining_io: u64,
    ) -> Result<usize> {
        let cap = MAX_RUN.min(self.reader.limits.maximum_extent_bytes);
        let mut length = self.reader.extent_length(first)?;
        let mut previous = first;
        let mut available = remaining_io;
        for next in following {
            // Lookahead cannot spend the directory charges due on later hits.
            // Only the posting bytes are actually debited by read_source.
            let Some(balance) = available.checked_sub(leaf_charge) else {
                break;
            };
            let Some(total) = (length as u64).checked_add(next.length) else {
                break;
            };
            if total > cap.min(balance)
                || previous.offset.checked_add(previous.length) != Some(next.offset)
                || previous
                    .first_page_ordinal
                    .checked_add(u64::from(previous.page_count))
                    != Some(next.first_page_ordinal)
            {
                break;
            }
            let Ok(additional) = self.reader.extent_length(next) else {
                break;
            };
            length += additional;
            available = balance;
            previous = next;
        }
        Ok(length)
    }

    pub(crate) fn visit<I: Iterator<Item = PostingSpan>>(
        &mut self,
        key: &TermKey,
        extent: &PostingExtent,
        following: impl FnOnce() -> I,
        leaf_charge: u64,
        budget: &mut PagedSparseReadBudget<'_>,
        visitor: impl FnMut(PagedWeightedPosting, &PagedSparseReadBudget<'_>),
    ) -> Result<VerifiedPostingSummary> {
        budget.check_deadline()?;
        let mut run = if let Some(run) = self.run.take() {
            run
        } else {
            let length = self.run_length(
                extent.span(),
                following(),
                leaf_charge,
                budget.remaining_io(),
            )?;
            let (bytes, pending) = match self.cache.filter(|c| c.fits(length)) {
                Some(cache) => cache.read(extent.offset, length, budget)?,
                None if length as u64 == extent.length => {
                    return self.reader.visit_verified(key, extent, budget, visitor);
                }
                None => (
                    read_source(&*self.reader.source, extent.offset, length, budget)?,
                    None,
                ),
            };
            Run {
                start: extent.offset,
                consumed: 0,
                bytes,
                pending,
            }
        };
        if run.start.checked_add(run.consumed as u64) != Some(extent.offset) {
            return Err(corrupt("posting run offset is inconsistent"));
        }
        let end = run
            .consumed
            .checked_add(self.reader.extent_length(extent.span())?)
            .ok_or_else(|| corrupt("posting run length overflows"))?;
        // Never expose the next term's bytes to a damaged page length.
        let mut slice = run
            .bytes
            .get(run.consumed..end)
            .ok_or_else(|| corrupt("posting extent exceeds its read buffer"))?;
        let summary = self
            .reader
            .scan_extent(key, extent, &mut slice, budget, visitor)?;
        run.consumed = end;
        if end < run.bytes.len() {
            self.run = Some(run);
        } else if let Some(pending) = run.pending {
            pending.publish();
        }
        Ok(summary)
    }
}
