use std::sync::Arc;

use cognivium_common::{Deadline, Result, StableError};

use crate::format::{MAX_KEY_BYTES, MAX_VALUE_BYTES, RetentionRecord, RetentionTable};

pub type RetentionExternalRecordSink<'a> = dyn FnMut(RetentionRecord) -> Result<bool> + Send + 'a;

pub trait RetentionExternalRecordSource: std::fmt::Debug + Send + Sync {
    fn scan(&self, deadline: Deadline, sink: &mut RetentionExternalRecordSink<'_>) -> Result<()>;
}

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
    let mut shape = RetentionExternalTableSourceShape {
        table,
        snapshot,
        records: 0,
        key_bytes: 0,
        value_bytes: 0,
        maximum_key_bytes: 0,
        maximum_value_bytes: 0,
    };
    records.scan(deadline, &mut |record| {
        if record.table() != table {
            return Err(contract(
                "retention external source contains the wrong table",
            ));
        }
        let key = record.encode_key()?;
        let value = record.encode_value()?;
        shape.records = shape
            .records
            .checked_add(1)
            .ok_or_else(|| limit("retention external source record count overflow"))?;
        shape.key_bytes = shape
            .key_bytes
            .checked_add(key.len() as u64)
            .ok_or_else(|| limit("retention external source key bytes overflow"))?;
        shape.value_bytes = shape
            .value_bytes
            .checked_add(value.len() as u64)
            .ok_or_else(|| limit("retention external source value bytes overflow"))?;
        shape.maximum_key_bytes = shape.maximum_key_bytes.max(key.len() as u32);
        shape.maximum_value_bytes = shape.maximum_value_bytes.max(value.len() as u32);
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
