use std::fmt::Debug;

use cognivium_common::Result;

use super::{
    PartitionDataPageIdentity, PartitionDataPageSummary, PartitionDataRecord, contract, corrupt,
};

/// Borrowed, zero-copy description of a page produced by the final emitter.
/// It is valid only for the duration of `observe_page`.
#[derive(Debug, Clone, Copy)]
pub struct PartitionDataPageObservation<'a> {
    pub identity: PartitionDataPageIdentity,
    pub records: &'a [PartitionDataRecord],
    pub summary: PartitionDataPageSummary,
}

impl PartitionDataPageObservation<'_> {
    pub fn validate(self) -> Result<Self> {
        self.identity.validate()?;
        let first = self
            .records
            .first()
            .ok_or_else(|| contract("partition data page observation cannot be empty"))?;
        let count = u32::try_from(self.records.len())
            .map_err(|_| contract("partition data page observation record count exceeds u32"))?;
        let expected_next = self
            .summary
            .page_offset
            .checked_add(u64::from(self.summary.page_bytes))
            .ok_or_else(|| corrupt("partition data page observation offset overflows"))?;
        if count != self.summary.record_count
            || self.summary.page_bytes == 0
            || self.summary.header_bytes == 0
            || self.summary.header_bytes > self.summary.page_bytes
            || expected_next != self.summary.next_page_offset
            || first.key.partition_ordinal >= self.identity.partition_count
        {
            return Err(corrupt(
                "partition data page observation summary is invalid",
            ));
        }
        let mut previous = None;
        for record in self.records {
            record.validate(self.identity)?;
            if record.key.tenant != first.key.tenant
                || record.key.partition_ordinal != first.key.partition_ordinal
                || previous.is_some_and(|value: &super::PartitionDataKey| value >= &record.key)
            {
                return Err(corrupt(
                    "partition data page observation crosses a boundary or is unordered",
                ));
            }
            previous = Some(&record.key);
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionDataObservationSummary {
    pub record_count: u64,
    pub page_count: u64,
    pub tenant_count: u64,
    pub nonempty_partition_count: u64,
    pub page_region_bytes: u64,
    pub locality_layout_digest: [u8; 32],
    pub pages_digest: [u8; 32],
}

/// Transaction-local sink for records derived from the exact final page
/// layout. Results must not be made visible unless `finish` succeeds.
pub trait PartitionDataPageObserver: Debug {
    fn observe_page(&mut self, observation: PartitionDataPageObservation<'_>) -> Result<()>;
    fn finish(&mut self, summary: PartitionDataObservationSummary) -> Result<()>;
}
