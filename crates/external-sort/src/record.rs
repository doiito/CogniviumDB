use cognivium_common::{Result, checksum};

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

    /// Architecture-stable ownership charge used by bounded spill adapters.
    /// The record constructor removes caller spare capacity before this value
    /// is observed.
    pub fn owned_memory_bytes(&self) -> Result<usize> {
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

pub(crate) fn append_wire(record: &SortRecord, output: &mut Vec<u8>) -> Result<usize> {
    let key_len =
        u32::try_from(record.key.len()).map_err(|_| limit("run key length exceeds u32"))?;
    let value_len =
        u32::try_from(record.value.len()).map_err(|_| limit("run value length exceeds u32"))?;
    let encoded = usize::try_from(record.encoded_bytes()?)
        .map_err(|_| limit("run record wire length exceeds address space"))?;
    output
        .try_reserve(encoded)
        .map_err(|_| limit("run record wire allocation failed"))?;
    let start = output.len();
    output.extend_from_slice(&key_len.to_le_bytes());
    output.extend_from_slice(&value_len.to_le_bytes());
    output.extend_from_slice(&record.key);
    output.extend_from_slice(&record.value);
    let crc = checksum::hash(&output[start..]);
    output.extend_from_slice(&crc.to_le_bytes());
    Ok(encoded)
}

pub(crate) fn decode_wire(
    bytes: &[u8],
    offset: usize,
    plan: SortPlan,
) -> Result<(SortRecord, usize)> {
    let prefix = bytes
        .get(
            offset
                ..offset
                    .checked_add(8)
                    .ok_or_else(|| crate::corrupt("run record prefix offset overflows"))?,
        )
        .ok_or_else(|| crate::corrupt("run record prefix is truncated"))?;
    let key_len = u32::from_le_bytes(
        prefix[..4]
            .try_into()
            .map_err(|_| crate::corrupt("run key length has the wrong width"))?,
    ) as usize;
    let value_len = u32::from_le_bytes(
        prefix[4..]
            .try_into()
            .map_err(|_| crate::corrupt("run value length has the wrong width"))?,
    ) as usize;
    if key_len == 0
        || key_len > plan.shape.maximum_key_bytes as usize
        || value_len > plan.shape.maximum_value_bytes as usize
    {
        return Err(crate::corrupt("run record lengths exceed the sort plan"));
    }
    let payload = key_len
        .checked_add(value_len)
        .ok_or_else(|| crate::corrupt("run record payload length overflows"))?;
    let encoded = payload
        .checked_add(RECORD_PREFIX_CRC_BYTES as usize)
        .ok_or_else(|| crate::corrupt("run record wire length overflows"))?;
    let end = offset
        .checked_add(encoded)
        .ok_or_else(|| crate::corrupt("run record end offset overflows"))?;
    let wire = bytes
        .get(offset..end)
        .ok_or_else(|| crate::corrupt("run record bytes are truncated"))?;
    let crc_offset = encoded - 4;
    let expected = u32::from_le_bytes(
        wire[crc_offset..]
            .try_into()
            .map_err(|_| crate::corrupt("run record CRC has the wrong width"))?,
    );
    if checksum::hash(&wire[..crc_offset]) != expected {
        return Err(crate::corrupt("run record CRC is invalid"));
    }
    let key_start = 8;
    let value_start = key_start + key_len;
    Ok((
        SortRecord {
            key: wire[key_start..value_start].to_vec(),
            value: wire[value_start..crc_offset].to_vec(),
        },
        encoded,
    ))
}
