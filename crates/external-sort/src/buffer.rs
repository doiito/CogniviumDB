//! Shared exact-source and duplicate semantics for resident and spilled runs.
use cognivium_common::Result;

use crate::{DuplicatePolicy, SortPlan, SortRecord, corrupt, invalid, limit};

#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct SourceProgress {
    pub(crate) records: u64,
    key_bytes: u64,
    value_bytes: u64,
    maximum_key_bytes: u32,
    maximum_value_bytes: u32,
}

impl SourceProgress {
    pub(crate) fn admit(self, record: &SortRecord, plan: SortPlan) -> Result<Self> {
        if record.owned_memory_bytes()? > plan.policy.run_memory_bytes {
            return Err(limit("one owned record exceeds run memory"));
        }
        if record.key.capacity() > plan.shape.maximum_key_bytes as usize
            || record.value.capacity() > plan.shape.maximum_value_bytes as usize
        {
            return Err(limit(
                "sort record capacity exceeds its architecture-stable source shape",
            ));
        }
        let records = self
            .records
            .checked_add(1)
            .ok_or_else(|| limit("external sort source record count overflows"))?;
        let key_bytes = self
            .key_bytes
            .checked_add(record.key.len() as u64)
            .ok_or_else(|| limit("external sort source key bytes overflow"))?;
        let value_bytes = self
            .value_bytes
            .checked_add(record.value.len() as u64)
            .ok_or_else(|| limit("external sort source value bytes overflow"))?;
        if records > plan.shape.records
            || key_bytes > plan.shape.key_bytes
            || value_bytes > plan.shape.value_bytes
            || record.key.is_empty()
            || record.key.len() > plan.shape.maximum_key_bytes as usize
            || record.value.len() > plan.shape.maximum_value_bytes as usize
        {
            return Err(limit("external sort source exceeds its frozen shape"));
        }
        Ok(Self {
            records,
            key_bytes,
            value_bytes,
            maximum_key_bytes: self.maximum_key_bytes.max(record.key.len() as u32),
            maximum_value_bytes: self.maximum_value_bytes.max(record.value.len() as u32),
        })
    }

    pub(crate) fn finish(self, plan: SortPlan) -> Result<()> {
        if self.records != plan.shape.records
            || self.key_bytes != plan.shape.key_bytes
            || self.value_bytes != plan.shape.value_bytes
            || self.maximum_key_bytes != plan.shape.maximum_key_bytes
            || self.maximum_value_bytes != plan.shape.maximum_value_bytes
        {
            return Err(invalid(
                "external sort source did not reproduce its frozen shape",
            ));
        }
        Ok(())
    }
}

#[derive(Debug)]
pub(crate) struct BufferedRecord {
    pub(crate) ordinal: u64,
    pub(crate) record: SortRecord,
}

pub(crate) fn sort_and_compact(
    records: &mut Vec<BufferedRecord>,
    policy: DuplicatePolicy,
) -> Result<()> {
    records.sort_unstable_by(|left, right| {
        left.record
            .key
            .cmp(&right.record.key)
            .then_with(|| left.ordinal.cmp(&right.ordinal))
    });
    let mut write = 0_usize;
    for read in 0..records.len() {
        if write == 0 || records[write - 1].record.key != records[read].record.key {
            if write != read {
                records.swap(write, read);
            }
            write += 1;
            continue;
        }
        match policy {
            DuplicatePolicy::Reject => {
                return Err(corrupt("external sort encountered a duplicate key"));
            }
            DuplicatePolicy::Identical => {
                if records[write - 1].record.value != records[read].record.value {
                    return Err(corrupt(
                        "external sort duplicate key has conflicting values",
                    ));
                }
            }
            DuplicatePolicy::KeepFirst => {}
            DuplicatePolicy::KeepLast => records.swap(write - 1, read),
        }
    }
    records.truncate(write);
    Ok(())
}
