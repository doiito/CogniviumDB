use cognivium_common::{ResourceBudget, Result, StableError};
use serde::{Deserialize, Serialize};

use crate::format::{
    DataIndex, DataPageLocator, DataReadSession, MAX_COALESCED_DATA_BYTES,
    MAX_COALESCED_DATA_PAGES, RetentionRecord, TreeIndex, TreeLeafCursor, TreeReadSession,
};

use super::RetentionRange;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetentionRangeLimits {
    pub maximum_pages: u64,
    pub maximum_records: u64,
    pub maximum_coalesced_pages: u16,
    pub maximum_coalesced_bytes: u64,
}

impl RetentionRangeLimits {
    pub fn validate(self) -> Result<()> {
        if self.maximum_pages == 0
            || self.maximum_records == 0
            || self.maximum_coalesced_pages == 0
            || self.maximum_coalesced_pages > MAX_COALESCED_DATA_PAGES
            || u64::from(self.maximum_coalesced_pages) > self.maximum_pages
            || self.maximum_coalesced_bytes == 0
            || self.maximum_coalesced_bytes > MAX_COALESCED_DATA_BYTES
        {
            return Err(limit(
                "retention range limits are outside the bounded coalescing contract",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum RetentionRangeStatus {
    #[default]
    Active,
    TreeExhausted,
    UpperBound,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RetentionRangeReceipt {
    pub pages: u64,
    pub records: u64,
    pub leaf_transitions: u64,
    pub status: RetentionRangeStatus,
}

#[derive(Debug)]
pub struct RetentionRangeCursor<'a> {
    range: RetentionRange,
    leaf: TreeLeafCursor<'a>,
    data: &'a DataIndex,
    tree_reads: &'a mut TreeReadSession,
    data_reads: &'a mut DataReadSession,
    limits: RetentionRangeLimits,
    receipt: RetentionRangeReceipt,
    records: std::vec::IntoIter<RetentionRecord>,
    first_page: bool,
    pending_locator: Option<DataPageLocator>,
    terminal_after_records: Option<RetentionRangeStatus>,
    initial_leaf_transitions: u64,
}

impl<'a> RetentionRangeCursor<'a> {
    pub fn open(
        range: RetentionRange,
        tree: &'a TreeIndex,
        data: &'a DataIndex,
        budget: &mut ResourceBudget,
        tree_reads: &'a mut TreeReadSession,
        data_reads: &'a mut DataReadSession,
        limits: RetentionRangeLimits,
    ) -> Result<Self> {
        limits.validate()?;
        validate_identity(&range, tree, data)?;
        let leaf = tree.leaf_cursor(range.start(), budget, tree_reads)?;
        let initial_leaf_transitions = tree_reads.receipt().leaf_transitions;
        Ok(Self {
            range,
            leaf,
            data,
            tree_reads,
            data_reads,
            limits,
            receipt: RetentionRangeReceipt::default(),
            records: Vec::new().into_iter(),
            first_page: true,
            pending_locator: None,
            terminal_after_records: None,
            initial_leaf_transitions,
        })
    }

    pub fn receipt(&self) -> RetentionRangeReceipt {
        let mut receipt = self.receipt;
        receipt.leaf_transitions = self
            .tree_reads
            .receipt()
            .leaf_transitions
            .saturating_sub(self.initial_leaf_transitions);
        receipt
    }

    pub fn next_record(&mut self, budget: &mut ResourceBudget) -> Result<Option<RetentionRecord>> {
        if self.receipt.status != RetentionRangeStatus::Active {
            return Ok(None);
        }
        loop {
            budget.check_deadline()?;
            if let Some(record) = self.records.next() {
                let key = record.encode_key()?;
                if key.as_slice() < self.range.start() {
                    return Err(corrupt(
                        "retention range cursor moved before its lower bound",
                    ));
                }
                if key.as_slice() >= self.range.end() {
                    self.receipt.status = RetentionRangeStatus::UpperBound;
                    return Ok(None);
                }
                if self.receipt.records >= self.limits.maximum_records {
                    return Err(limit("retention range record limit exceeded"));
                }
                budget.consume_candidates(1)?;
                self.receipt.records = self
                    .receipt
                    .records
                    .checked_add(1)
                    .ok_or_else(|| limit("retention range record count overflow"))?;
                return Ok(Some(record));
            }
            if let Some(status) = self.terminal_after_records.take() {
                self.receipt.status = status;
                return Ok(None);
            }
            if self.receipt.records >= self.limits.maximum_records {
                return Err(limit("retention range record limit exceeded"));
            }
            let locators = self.next_extent(budget)?;
            if locators.is_empty() {
                return Ok(None);
            }
            let pages = self.data.read_pages(&locators, budget, self.data_reads)?;
            let record_capacity = pages.iter().try_fold(0_usize, |total, page| {
                total
                    .checked_add(page.records.len())
                    .ok_or_else(|| limit("retention range decoded record capacity overflow"))
            })?;
            let mut decoded = Vec::new();
            decoded
                .try_reserve_exact(record_capacity)
                .map_err(|_| limit("retention range decoded record allocation failed"))?;
            for page in pages {
                let start = if self.first_page {
                    lower_bound(&page.records, self.range.start())?
                } else {
                    0
                };
                self.first_page = false;
                decoded.extend(page.records.into_iter().skip(start));
            }
            self.records = decoded.into_iter();
            self.receipt.pages = self
                .receipt
                .pages
                .checked_add(locators.len() as u64)
                .ok_or_else(|| limit("retention range page count overflow"))?;
        }
    }

    fn next_extent(&mut self, budget: &mut ResourceBudget) -> Result<Vec<DataPageLocator>> {
        if self.receipt.pages >= self.limits.maximum_pages {
            let next = if let Some(locator) = self.pending_locator.take() {
                Some(locator)
            } else {
                self.leaf.next_locator(budget, self.tree_reads)?
            };
            let Some(next) = next else {
                self.receipt.status = RetentionRangeStatus::TreeExhausted;
                return Ok(Vec::new());
            };
            self.validate_locator_range(&next)?;
            if next.first_key.as_slice() >= self.range.end() {
                self.receipt.status = RetentionRangeStatus::UpperBound;
                return Ok(Vec::new());
            }
            self.pending_locator = Some(next);
            return Err(limit("retention range page limit exceeded"));
        }
        let first = if let Some(locator) = self.pending_locator.take() {
            Some(locator)
        } else {
            self.leaf.next_locator(budget, self.tree_reads)?
        };
        let Some(first) = first else {
            self.receipt.status = RetentionRangeStatus::TreeExhausted;
            return Ok(Vec::new());
        };
        self.validate_locator_range(&first)?;
        if first.first_key.as_slice() >= self.range.end() {
            self.receipt.status = RetentionRangeStatus::UpperBound;
            return Ok(Vec::new());
        }
        if u64::from(first.bytes) > self.limits.maximum_coalesced_bytes {
            return Err(limit(
                "retention first data page exceeds the coalesced byte limit",
            ));
        }
        if budget.remaining_candidates() == 0 {
            return Err(StableError::new(
                "BUDGET_EXCEEDED",
                "candidate budget exceeded",
            ));
        }
        let mut encoded_bytes = u64::from(first.bytes);
        let mut declared_records = u64::from(first.record_count);
        let candidate_records = u64::try_from(budget.remaining_candidates()).unwrap_or(u64::MAX);
        let remaining_records = self
            .limits
            .maximum_records
            .saturating_sub(self.receipt.records)
            .min(candidate_records);
        let mut expected_offset = first
            .offset
            .checked_add(u64::from(first.bytes))
            .ok_or_else(|| corrupt("retention data page range overflow"))?;
        let mut expected_ordinal = first
            .ordinal
            .checked_add(1)
            .ok_or_else(|| corrupt("retention data page ordinal overflow"))?;
        let mut locators = Vec::new();
        locators
            .try_reserve_exact(usize::from(self.limits.maximum_coalesced_pages))
            .map_err(|_| limit("retention coalesced locator allocation failed"))?;
        locators.push(first);
        if locators[0].last_key.as_slice() >= self.range.end() {
            self.terminal_after_records = Some(RetentionRangeStatus::UpperBound);
            return Ok(locators);
        }
        while locators.len() < usize::from(self.limits.maximum_coalesced_pages)
            && self.receipt.pages + (locators.len() as u64) < self.limits.maximum_pages
        {
            let Some(next) = self.leaf.next_locator(budget, self.tree_reads)? else {
                self.terminal_after_records = Some(RetentionRangeStatus::TreeExhausted);
                break;
            };
            self.validate_locator_range(&next)?;
            if next.first_key.as_slice() >= self.range.end() {
                self.terminal_after_records = Some(RetentionRangeStatus::UpperBound);
                break;
            }
            let next_encoded_bytes = encoded_bytes
                .checked_add(u64::from(next.bytes))
                .ok_or_else(|| limit("retention coalesced byte count overflow"))?;
            let next_declared_records = declared_records
                .checked_add(u64::from(next.record_count))
                .ok_or_else(|| limit("retention coalesced record count overflow"))?;
            if next.offset != expected_offset
                || next.ordinal != expected_ordinal
                || next_encoded_bytes > self.limits.maximum_coalesced_bytes
                || next_declared_records > remaining_records
            {
                self.pending_locator = Some(next);
                break;
            }
            expected_offset = next
                .offset
                .checked_add(u64::from(next.bytes))
                .ok_or_else(|| corrupt("retention data page range overflow"))?;
            expected_ordinal = next
                .ordinal
                .checked_add(1)
                .ok_or_else(|| corrupt("retention data page ordinal overflow"))?;
            encoded_bytes = next_encoded_bytes;
            declared_records = next_declared_records;
            locators.push(next);
            if locators
                .last()
                .is_some_and(|locator| locator.last_key.as_slice() >= self.range.end())
            {
                self.terminal_after_records = Some(RetentionRangeStatus::UpperBound);
                break;
            }
        }
        Ok(locators)
    }

    fn validate_locator_range(&self, locator: &DataPageLocator) -> Result<()> {
        if locator.last_key.as_slice() < self.range.start() {
            return Err(corrupt(
                "retention leaf cursor returned a page before its target",
            ));
        }
        Ok(())
    }
}

fn lower_bound(records: &[RetentionRecord], target: &[u8]) -> Result<usize> {
    let mut left = 0;
    let mut right = records.len();
    while left < right {
        let middle = left + (right - left) / 2;
        if records[middle].encode_key()?.as_slice() < target {
            left = middle + 1;
        } else {
            right = middle;
        }
    }
    Ok(left)
}

fn validate_identity(range: &RetentionRange, tree: &TreeIndex, data: &DataIndex) -> Result<()> {
    let tree = tree.header();
    let data = data.header();
    if range.table() != tree.table
        || range.table() != data.table
        || tree.generation != data.generation
        || tree.base_seq != data.base_seq
        || tree.delta_seq != data.delta_seq
        || tree.data_page_count != data.page_count
    {
        return Err(corrupt(
            "retention range tree and data identities do not match",
        ));
    }
    Ok(())
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_RETENTION_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_RETENTION_READ_LIMIT", message)
}
