use cognivium_common::Result;

use crate::plan::{RECORD_OWNER_ENVELOPE_BYTES, RECORD_PREFIX_CRC_BYTES};
use crate::{SortPlan, invalid, limit};

/// Opaque, exactly-owned external-sort record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SortRecord {
    pub(crate) key: Vec<u8>,
    pub(crate) value: Vec<u8>,
}

impl SortRecord {
    /// Builds a record with exact-capacity owned fields so caller-side spare
    /// capacity cannot escape the sort plan's memory accounting contract.
    pub fn new(key: Vec<u8>, value: Vec<u8>) -> Result<Self> {
        if key.is_empty() {
            return Err(invalid("sort record key must be nonempty"));
        }
        Ok(Self {
            key: key.into_boxed_slice().into_vec(),
            value: value.into_boxed_slice().into_vec(),
        })
    }

    pub fn key(&self) -> &[u8] {
        &self.key
    }

    pub fn value(&self) -> &[u8] {
        &self.value
    }

    pub fn into_parts(self) -> (Vec<u8>, Vec<u8>) {
        (self.key, self.value)
    }

    pub fn encoded_bytes(&self) -> Result<u64> {
        u64::try_from(self.key.len())
            .ok()
            .and_then(|key| key.checked_add(self.value.len() as u64))
            .and_then(|bytes| bytes.checked_add(RECORD_PREFIX_CRC_BYTES))
            .ok_or_else(|| limit("sort record encoded size overflows"))
    }

    pub(crate) fn owned_memory_bytes(&self) -> Result<usize> {
        self.key
            .capacity()
            .checked_add(self.value.capacity())
            .and_then(|bytes| bytes.checked_add(RECORD_OWNER_ENVELOPE_BYTES as usize))
            .ok_or_else(|| limit("sort record owned memory overflows"))
    }
}

pub(crate) fn validate_record(plan: SortPlan, record: &SortRecord) -> Result<()> {
    if record.key.is_empty()
        || record.key.len() > plan.shape.maximum_key_bytes as usize
        || record.value.len() > plan.shape.maximum_value_bytes as usize
        || record.encoded_bytes()? > plan.record_encoded_bytes
    {
        return Err(invalid("sort record exceeds its frozen plan"));
    }
    Ok(())
}
