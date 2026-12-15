//! Full verification consumes every term in a validated leaf in order.
use super::{
    PagedSparseReadBudget, PagedWeightedPosting, PostingExtentReader, Result,
    VerifiedPostingSummary, runs::RunReader,
};
use crate::term_directory::TermDirectoryEntry;

pub(crate) struct ScrubReader<'a> {
    runs: RunReader<'a>,
    vocabulary_size: u32,
}

impl PostingExtentReader {
    pub(crate) fn scrub_reader(&self, vocabulary_size: u32) -> ScrubReader<'_> {
        ScrubReader {
            runs: self.run_reader(),
            vocabulary_size,
        }
    }
}

impl ScrubReader<'_> {
    pub(crate) fn visit_verified(
        &mut self,
        entry: &TermDirectoryEntry,
        following: &[TermDirectoryEntry],
        budget: &mut PagedSparseReadBudget<'_>,
        visitor: impl FnMut(PagedWeightedPosting, &PagedSparseReadBudget<'_>),
    ) -> Result<VerifiedPostingSummary> {
        let vocabulary_size = self.vocabulary_size;
        self.runs.visit(
            &entry.key,
            &entry.extent,
            || {
                following
                    .iter()
                    .take_while(|next| {
                        next.key.tenant == entry.key.tenant && next.key.term_id < vocabulary_size
                    })
                    .map(|next| next.extent.span())
            },
            0,
            budget,
            visitor,
        )
    }
}
