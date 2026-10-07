use std::sync::Arc;

use cognivium_common::{Deadline, Result, StableError};

use crate::format::{MAX_KEY_BYTES, MAX_VALUE_BYTES, RetentionRecord, RetentionTable};

pub use cognivium_retention_api::source::{
    RetentionExternalRecordSink, RetentionExternalRecordSource,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetentionExternalTableSourceShape {
    pub table: RetentionTable,
    pub snapshot: u64,
    pub records: u64,
    pub key_bytes: u64,
    pub value_bytes: u64,
    pub maximum_key_bytes: u32,
    pub maximum_value_bytes: u32,
}

impl RetentionExternalTableSourceShape {
    pub(super) fn empty(table: RetentionTable, snapshot: u64) -> Self {
        Self {
            table,
            snapshot,
            records: 0,
            key_bytes: 0,
            value_bytes: 0,
            maximum_key_bytes: 0,
            maximum_value_bytes: 0,
        }
    }

    pub(super) fn observe(&mut self, record: &RetentionRecord) -> Result<()> {
        if record.table() != self.table {
            return Err(contract(
                "retention external source contains the wrong table",
            ));
        }
        let key = record.encode_key()?;
        let value = record.encode_value()?;
        self.records = self
            .records
            .checked_add(1)
            .ok_or_else(|| limit("retention external source record count overflow"))?;
        self.key_bytes = self
            .key_bytes
            .checked_add(key.len() as u64)
            .ok_or_else(|| limit("retention external source key bytes overflow"))?;
        self.value_bytes = self
            .value_bytes
            .checked_add(value.len() as u64)
            .ok_or_else(|| limit("retention external source value bytes overflow"))?;
        self.maximum_key_bytes = self.maximum_key_bytes.max(key.len() as u32);
        self.maximum_value_bytes = self.maximum_value_bytes.max(value.len() as u32);
        Ok(())
    }

    pub fn validate(self) -> Result<Self> {
        let empty = self.records == 0;
        if self.snapshot == 0
            || empty
                != (self.key_bytes == 0
                    && self.value_bytes == 0
                    && self.maximum_key_bytes == 0
                    && self.maximum_value_bytes == 0)
            || (!empty
                && (self.maximum_key_bytes == 0
                    || self.maximum_value_bytes == 0
                    || u64::from(self.maximum_key_bytes) > self.key_bytes
                    || u64::from(self.maximum_value_bytes) > self.value_bytes
                    || self.key_bytes < self.records
                    || self.value_bytes < self.records))
            || self.maximum_key_bytes as usize > MAX_KEY_BYTES
            || self.maximum_value_bytes as usize > MAX_VALUE_BYTES
        {
            return Err(contract("retention external source shape is invalid"));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone)]
pub struct RetentionExternalTableSource {
    shape: RetentionExternalTableSourceShape,
    records: Arc<dyn RetentionExternalRecordSource>,
}

impl RetentionExternalTableSource {
    pub fn from_shape(
        shape: RetentionExternalTableSourceShape,
        records: Arc<dyn RetentionExternalRecordSource>,
    ) -> Result<Self> {
        Ok(Self {
            shape: shape.validate()?,
            records,
        })
    }

    pub const fn shape(&self) -> RetentionExternalTableSourceShape {
        self.shape
    }

    pub fn records(&self) -> &Arc<dyn RetentionExternalRecordSource> {
        &self.records
    }
}

pub fn profile_external_retention_source(
    table: RetentionTable,
    snapshot: u64,
    records: Arc<dyn RetentionExternalRecordSource>,
    deadline: Deadline,
) -> Result<RetentionExternalTableSource> {
    if snapshot == 0 {
        return Err(contract("retention external source snapshot is zero"));
    }
    let mut shape = RetentionExternalTableSourceShape::empty(table, snapshot);
    records.scan(deadline, &mut |record| {
        shape.observe(&record)?;
        Ok(true)
    })?;
    RetentionExternalTableSource::from_shape(shape.validate()?, records)
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_RETENTION_EXTERNAL_SOURCE_CONTRACT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_RETENTION_EXTERNAL_SOURCE_LIMIT", message)
}
