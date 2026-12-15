use std::io::{self, Write};

use cognivium_common::{MemoryReservation, SharedMemoryBudget};
use cognivium_replication_api::MAX_REPLICATION_RECORD_BYTES;

use super::*;

#[derive(Debug)]
pub(in crate::engine) struct CanonicalRecordBuffer {
    bytes: Vec<u8>,
    maximum: usize,
    _memory: MemoryReservation,
}

impl CanonicalRecordBuffer {
    pub(in crate::engine) fn new(memory: &SharedMemoryBudget) -> Result<Self> {
        let maximum = MAX_REPLICATION_RECORD_BYTES as usize;
        let reservation = memory.reserve(maximum).map_err(replication_error)?;
        Ok(Self {
            bytes: Vec::new(),
            maximum,
            _memory: reservation,
        })
    }

    pub(in crate::engine) fn encode(&mut self, record: &DurableRecord) -> Result<&[u8]> {
        self.bytes.clear();
        serde_json::to_writer(&mut *self, record).map_err(|value| {
            Error::InvalidInput(format!(
                "canonical replication record serialization failed: {value}"
            ))
        })?;
        Ok(&self.bytes)
    }
}

impl Write for CanonicalRecordBuffer {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let next = self
            .bytes
            .len()
            .checked_add(bytes.len())
            .filter(|length| *length <= self.maximum)
            .ok_or_else(|| io::Error::other("canonical replication record exceeds WAL limit"))?;
        self.bytes
            .try_reserve_exact(next - self.bytes.len())
            .map_err(|_| io::Error::other("canonical replication record allocation failed"))?;
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
