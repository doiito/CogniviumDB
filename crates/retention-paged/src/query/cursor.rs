use cognivium_common::{ResourceBudget, Result, StableError};

use crate::format::{
    DataIndex, DataReadSession, RetentionRecord, TreeIndex, TreeLeafCursor, TreeReadSession,
};

use super::RetentionRange;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetentionRangeLimits {
    pub maximum_pages: u64,
    pub maximum_records: u64,
}

impl RetentionRangeLimits {
    pub fn validate(self) -> Result<()> {
        if self.maximum_pages == 0 || self.maximum_records == 0 {
            return Err(limit("retention range limits must be non-zero"));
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
    budget: &'a mut ResourceBudget,
    tree_reads: &'a mut TreeReadSession,
    data_reads: &'a mut DataReadSession,
    limits: RetentionRangeLimits,
    receipt: RetentionRangeReceipt,
    records: std::vec::IntoIter<RetentionRecord>,
    first_page: bool,
    initial_leaf_transitions: u64,
}

impl<'a> RetentionRangeCursor<'a> {
    pub fn open(
        range: RetentionRange,
        tree: &'a TreeIndex,
        data: &'a DataIndex,
        budget: &'a mut ResourceBudget,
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
            budget,
            tree_reads,
            data_reads,
            limits,
            receipt: RetentionRangeReceipt::default(),
            records: Vec::new().into_iter(),
            first_page: true,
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

    pub fn next_record(&mut self) -> Result<Option<RetentionRecord>> {
        if self.receipt.status != RetentionRangeStatus::Active {
            return Ok(None);
        }
        loop {
            self.budget.check_deadline()?;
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
                self.budget.consume_candidates(1)?;
                self.receipt.records = self
                    .receipt
                    .records
                    .checked_add(1)
                    .ok_or_else(|| limit("retention range record count overflow"))?;
                return Ok(Some(record));
            }

            let Some(locator) = self.leaf.next_locator(self.budget, self.tree_reads)? else {
                self.receipt.status = RetentionRangeStatus::TreeExhausted;
                return Ok(None);
            };
            if locator.last_key.as_slice() < self.range.start() {
                return Err(corrupt(
                    "retention leaf cursor returned a page before its target",
                ));
            }
            if locator.first_key.as_slice() >= self.range.end() {
                self.receipt.status = RetentionRangeStatus::UpperBound;
                return Ok(None);
            }
            if self.receipt.pages >= self.limits.maximum_pages {
                return Err(limit("retention range page limit exceeded"));
            }
            let page = self
                .data
                .read_page(&locator, self.budget, self.data_reads)?;
            let start = if self.first_page {
                lower_bound(&page.records, self.range.start())?
            } else {
                0
            };
            self.first_page = false;
            let mut records = page.records.into_iter();
            for _ in 0..start {
                let _ = records.next();
            }
            self.records = records;
            self.receipt.pages = self
                .receipt
                .pages
                .checked_add(1)
                .ok_or_else(|| limit("retention range page count overflow"))?;
        }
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
