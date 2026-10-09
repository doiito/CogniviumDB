//! Shared allocation-free JSON sizing and fixed-capacity emission primitives.
use std::io;

use bytes::Bytes;
use cognivium_common::{Deadline, MemoryReservation, SharedMemoryBudget};
use serde::Serialize;

use crate::{Error, Result};

pub(crate) const OWNER_POLICY_BYTES: usize = 256;

struct GovernedJsonOwner {
    bytes: Vec<u8>,
    _reservation: MemoryReservation,
}

impl AsRef<[u8]> for GovernedJsonOwner {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

/// Two passes over an immutable response, no growing serialization buffer.
/// Reservation survives Bytes clones and Database destruction until last owner.
pub(crate) fn encode_governed(
    value: &impl Serialize,
    memory: &SharedMemoryBudget,
    maximum_bytes: usize,
    deadline: Deadline,
) -> Result<Bytes> {
    deadline.check().map_err(|_| Error::DeadlineExceeded)?;
    let length = encoded_len(value)?;
    if length > maximum_bytes {
        return Err(Error::InvalidInput(
            "response exceeds its encoded byte limit".into(),
        ));
    }
    let upper = length
        .checked_mul(2)
        .and_then(|n| n.checked_add(OWNER_POLICY_BYTES))
        .ok_or_else(|| memory_error("wire allocation size overflow"))?;
    let mut reservation = memory
        .reserve(upper)
        .map_err(|e| memory_error(&e.message))?;
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(length)
        .map_err(|_| memory_error("wire allocation failed"))?;
    let retained = bytes
        .capacity()
        .checked_add(OWNER_POLICY_BYTES)
        .filter(|n| *n <= upper)
        .ok_or_else(|| contract_error("wire allocation exceeds admission"))?;
    bytes.resize(length, 0);
    let mut writer = FixedSliceWriter::new(&mut bytes);
    if let Err(error) = serde_json::to_writer(&mut writer, value) {
        if writer.overflowed {
            return Err(contract_error("wire length increased between passes"));
        }
        return Err(Error::Serialization(error));
    }
    if writer.position != length {
        return Err(contract_error("wire length changed between passes"));
    }
    reservation
        .shrink(upper - retained)
        .map_err(|_| contract_error("wire reservation shrink failed"))?;
    deadline.check().map_err(|_| Error::DeadlineExceeded)?;
    Ok(Bytes::from_owner(GovernedJsonOwner {
        bytes,
        _reservation: reservation,
    }))
}

pub(crate) fn encoded_len(value: &impl Serialize) -> Result<usize> {
    let mut writer = CountingWriter::default();
    serde_json::to_writer(&mut writer, value).map_err(Error::Serialization)?;
    Ok(writer.bytes)
}

#[derive(Default)]
struct CountingWriter {
    bytes: usize,
}

impl io::Write for CountingWriter {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        self.bytes = self
            .bytes
            .checked_add(buffer.len())
            .ok_or_else(|| io::Error::other("wire encoded length overflow"))?;
        Ok(buffer.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(crate) struct FixedSliceWriter<'a> {
    bytes: &'a mut [u8],
    pub(crate) position: usize,
    pub(crate) overflowed: bool,
}

impl<'a> FixedSliceWriter<'a> {
    pub(crate) fn new(bytes: &'a mut [u8]) -> Self {
        Self {
            bytes,
            position: 0,
            overflowed: false,
        }
    }
}

impl io::Write for FixedSliceWriter<'_> {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        let Some(end) = self.position.checked_add(buffer.len()) else {
            self.overflowed = true;
            return Err(io::Error::other("wire position overflow"));
        };
        let Some(destination) = self.bytes.get_mut(self.position..end) else {
            self.overflowed = true;
            return Err(io::Error::other("wire exceeded fixed buffer"));
        };
        destination.copy_from_slice(buffer);
        self.position = end;
        Ok(buffer.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn memory_error(message: &str) -> Error {
    Error::Backpressure {
        code: "CONTROL_WIRE_MEMORY".into(),
        message: message.into(),
    }
}

fn contract_error(reason: &str) -> Error {
    Error::Corruption {
        offset: 0,
        reason: reason.into(),
    }
}

#[cfg(test)]
mod tests;
