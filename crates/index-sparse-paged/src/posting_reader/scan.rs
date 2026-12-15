use cognivium_common::Result;
use cognivium_types::ResourceId;

use super::{
    ExtentBytes, PagedSparseReadBudget, PagedWeightedPosting, PostingExtent, PostingExtentReader,
    TermKey, VerifiedPostingSummary, corrupt, decode_posting_page, posting_page_chain_crc,
    posting_page_total_bytes,
};

pub(super) trait ScanInput {
    fn remaining(&mut self, position: usize, budget: &PagedSparseReadBudget<'_>) -> Result<&[u8]>;
}

impl ScanInput for ExtentBytes<'_> {
    fn remaining(&mut self, position: usize, budget: &PagedSparseReadBudget<'_>) -> Result<&[u8]> {
        ExtentBytes::remaining(self, position, budget)
    }
}

impl ScanInput for &[u8] {
    fn remaining(&mut self, position: usize, _budget: &PagedSparseReadBudget<'_>) -> Result<&[u8]> {
        self.get(position..)
            .ok_or_else(|| corrupt("posting page offset is outside its extent"))
    }
}

impl PostingExtentReader {
    pub(super) fn scan_extent(
        &self,
        key: &TermKey,
        extent: &PostingExtent,
        bytes: &mut impl ScanInput,
        budget: &mut PagedSparseReadBudget<'_>,
        mut visitor: impl FnMut(PagedWeightedPosting, &PagedSparseReadBudget<'_>),
    ) -> Result<VerifiedPostingSummary> {
        let mut position = 0_usize;
        let mut previous_crc = extent.first_previous_page_crc;
        let mut expected_ordinal = extent.first_page_ordinal;
        let mut first_resource_id = None::<ResourceId>;
        let mut last_resource_id = None::<ResourceId>;
        let mut records = 0_usize;
        for page_index in 0..extent.page_count {
            budget.check_deadline()?;
            let remaining = bytes.remaining(position, budget)?;
            let page_bytes = posting_page_total_bytes(remaining)?;
            let end = position
                .checked_add(page_bytes)
                .ok_or_else(|| corrupt("posting page range overflows"))?;
            let page_slice = remaining
                .get(..page_bytes)
                .ok_or_else(|| corrupt("posting page is truncated inside its extent"))?;
            let page = decode_posting_page(page_slice, self.limits.page)?;
            if page.identity.tenant != key.tenant
                || page.identity.term_id != key.term_id
                || page.identity.page_ordinal != expected_ordinal
                || page.identity.previous_page_crc != previous_crc
                || page.identity.continuation != (page_index != 0)
            {
                return Err(corrupt("posting page identity or chain is invalid"));
            }
            let first = page
                .postings
                .first()
                .ok_or_else(|| corrupt("posting page contains no records"))?;
            if last_resource_id
                .as_ref()
                .is_some_and(|last| last >= &first.resource_id)
            {
                return Err(corrupt("posting IDs are not increasing across pages"));
            }
            first_resource_id.get_or_insert_with(|| first.resource_id.clone());
            last_resource_id = page
                .postings
                .last()
                .map(|posting| posting.resource_id.clone());
            records = records
                .checked_add(page.postings.len())
                .ok_or_else(|| corrupt("posting record count overflows"))?;
            for posting in page.postings {
                visitor(posting, budget);
            }
            previous_crc = posting_page_chain_crc(page_slice);
            expected_ordinal = expected_ordinal
                .checked_add(1)
                .ok_or_else(|| corrupt("posting page ordinal overflows"))?;
            position = end;
        }
        if position as u64 != extent.length
            || records != extent.posting_count as usize
            || first_resource_id.as_ref() != Some(&extent.first_resource_id)
            || last_resource_id.as_ref() != Some(&extent.last_resource_id)
        {
            return Err(corrupt(
                "posting extent count, length or fences are inconsistent",
            ));
        }
        Ok(VerifiedPostingSummary {
            page_count: extent.page_count,
            final_page_crc: previous_crc,
        })
    }
}
