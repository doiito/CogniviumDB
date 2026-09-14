use cognivium_common::{Result, checksum};
use serde::{Deserialize, Serialize};

use super::bytes::{Reader, overwrite_u32, put_u16, put_u32, put_u64};
use super::{MAX_KEY_BYTES, RetentionTable, corrupt, limit};

const MAGIC: &[u8; 8] = b"CGRTND01";
const MAJOR: u16 = 1;
const MINOR: u16 = 0;
pub(super) const HEADER_BYTES: usize = 96;
pub(super) const ENTRY_FIXED_BYTES: usize = 44;
const HEADER_CRC_OFFSET: usize = 68;
const RESERVED_BYTES: usize = 24;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeLimits {
    pub maximum_entries: usize,
    pub maximum_node_bytes: usize,
}

impl Default for NodeLimits {
    fn default() -> Self {
        Self {
            maximum_entries: 4_096,
            maximum_node_bytes: 64 * 1_024,
        }
    }
}

impl NodeLimits {
    pub fn validate(self) -> Result<()> {
        if self.maximum_entries == 0
            || self.maximum_node_bytes < HEADER_BYTES + ENTRY_FIXED_BYTES + 2
            || self.maximum_node_bytes > u32::MAX as usize
        {
            return Err(limit("retention tree node limits are invalid"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RouteEntry {
    pub first_key: Vec<u8>,
    pub last_key: Vec<u8>,
    pub offset: u64,
    pub bytes: u32,
    pub ordinal: u64,
    pub record_count: u64,
    pub child_crc: u32,
}

impl RouteEntry {
    pub fn validate(&self) -> Result<()> {
        if self.first_key.is_empty()
            || self.first_key.len() > MAX_KEY_BYTES
            || self.last_key.is_empty()
            || self.last_key.len() > MAX_KEY_BYTES
            || self.first_key > self.last_key
            || self.offset < 128
            || self.bytes == 0
            || self.ordinal == 0
            || self.record_count == 0
        {
            return Err(corrupt("retention tree route entry is invalid"));
        }
        Ok(())
    }

    pub(super) fn encoded_bytes(&self) -> Result<usize> {
        ENTRY_FIXED_BYTES
            .checked_add(self.first_key.len())
            .and_then(|bytes| bytes.checked_add(self.last_key.len()))
            .ok_or_else(|| limit("retention tree route entry size overflow"))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TreeNode {
    pub table: RetentionTable,
    pub level: u8,
    pub ordinal: u64,
    pub next_leaf_offset: u64,
    pub next_leaf_bytes: u32,
    pub entries: Vec<RouteEntry>,
}

impl TreeNode {
    fn validate(&self, limits: NodeLimits) -> Result<usize> {
        limits.validate()?;
        if self.ordinal == 0
            || self.entries.is_empty()
            || self.entries.len() > limits.maximum_entries
            || (self.level != 0 && (self.next_leaf_offset != 0 || self.next_leaf_bytes != 0))
            || ((self.next_leaf_offset == 0) != (self.next_leaf_bytes == 0))
            || (self.next_leaf_offset != 0 && self.next_leaf_offset < 128)
        {
            return Err(corrupt("retention tree node shape is invalid"));
        }
        let mut payload_bytes = 0_usize;
        let mut previous: Option<&RouteEntry> = None;
        for entry in &self.entries {
            entry.validate()?;
            if let Some(item) = previous {
                if item.last_key >= entry.first_key {
                    return Err(corrupt(
                        "retention tree route entries overlap or are out of order",
                    ));
                }
                if item.offset.checked_add(u64::from(item.bytes)) != Some(entry.offset) {
                    return Err(corrupt(
                        "retention tree child ranges are not physically contiguous",
                    ));
                }
            }
            payload_bytes = payload_bytes
                .checked_add(entry.encoded_bytes()?)
                .ok_or_else(|| limit("retention tree node payload size overflow"))?;
            previous = Some(entry);
        }
        let node_bytes = HEADER_BYTES
            .checked_add(payload_bytes)
            .ok_or_else(|| limit("retention tree node size overflow"))?;
        if node_bytes > limits.maximum_node_bytes {
            return Err(limit("retention tree node exceeds its hard limit"));
        }
        Ok(payload_bytes)
    }
}

pub fn encode_tree_node(node: &TreeNode, limits: NodeLimits) -> Result<Vec<u8>> {
    let payload_bytes = node.validate(limits)?;
    let mut payload = Vec::new();
    payload
        .try_reserve_exact(payload_bytes)
        .map_err(|_| limit("retention tree node payload allocation failed"))?;
    let mut first_locator = (0_u32, 0_u32);
    let mut last_locator = (0_u32, 0_u32);
    for (index, entry) in node.entries.iter().enumerate() {
        put_u32(&mut payload, to_u32(entry.first_key.len(), "first key")?);
        put_u32(&mut payload, to_u32(entry.last_key.len(), "last key")?);
        put_u64(&mut payload, entry.offset);
        put_u32(&mut payload, entry.bytes);
        put_u64(&mut payload, entry.ordinal);
        put_u64(&mut payload, entry.record_count);
        put_u32(&mut payload, entry.child_crc);
        put_u32(&mut payload, 0);
        let first_offset = to_u32(payload.len(), "first key offset")?;
        payload.extend_from_slice(&entry.first_key);
        let last_offset = to_u32(payload.len(), "last key offset")?;
        payload.extend_from_slice(&entry.last_key);
        if index == 0 {
            first_locator = (first_offset, to_u32(entry.first_key.len(), "first key")?);
        }
        last_locator = (last_offset, to_u32(entry.last_key.len(), "last key")?);
    }
    if payload.len() != payload_bytes {
        return Err(corrupt("retention tree payload width disagrees with plan"));
    }
    let node_bytes = HEADER_BYTES + payload_bytes;
    let mut output = Vec::new();
    output
        .try_reserve_exact(node_bytes)
        .map_err(|_| limit("retention tree node allocation failed"))?;
    output.extend_from_slice(MAGIC);
    put_u16(&mut output, MAJOR);
    put_u16(&mut output, MINOR);
    output.push(node.table as u8);
    output.push(node.level);
    put_u16(&mut output, 0);
    put_u64(&mut output, node.ordinal);
    put_u32(&mut output, to_u32(node.entries.len(), "entry count")?);
    put_u32(&mut output, to_u32(payload_bytes, "payload bytes")?);
    put_u32(&mut output, first_locator.0);
    put_u32(&mut output, first_locator.1);
    put_u32(&mut output, last_locator.0);
    put_u32(&mut output, last_locator.1);
    put_u64(&mut output, node.next_leaf_offset);
    put_u32(&mut output, node.next_leaf_bytes);
    put_u32(&mut output, to_u32(node_bytes, "node bytes")?);
    put_u32(&mut output, checksum::hash(&payload));
    put_u32(&mut output, 0);
    output.extend_from_slice(&[0; RESERVED_BYTES]);
    if output.len() != HEADER_BYTES {
        return Err(corrupt("retention tree node header width is inconsistent"));
    }
    let header_crc = checksum::hash(&output);
    overwrite_u32(&mut output, HEADER_CRC_OFFSET, header_crc)?;
    output.extend_from_slice(&payload);
    Ok(output)
}

pub fn decode_tree_node(
    bytes: &[u8],
    expected_table: RetentionTable,
    limits: NodeLimits,
) -> Result<TreeNode> {
    limits.validate()?;
    if bytes.len() < HEADER_BYTES || bytes.len() > limits.maximum_node_bytes {
        return Err(corrupt("retention tree node physical length is invalid"));
    }
    let mut canonical_header = bytes[..HEADER_BYTES].to_vec();
    let stored_header_crc = u32::from_be_bytes(
        canonical_header[HEADER_CRC_OFFSET..HEADER_CRC_OFFSET + 4]
            .try_into()
            .map_err(|_| corrupt("retention tree header CRC width is invalid"))?,
    );
    overwrite_u32(&mut canonical_header, HEADER_CRC_OFFSET, 0)?;
    if checksum::hash(&canonical_header) != stored_header_crc {
        return Err(corrupt("retention tree node header CRC mismatch"));
    }
    let mut reader = Reader::new(&bytes[..HEADER_BYTES]);
    if reader.take(8)? != MAGIC || reader.u16()? != MAJOR || reader.u16()? != MINOR {
        return Err(corrupt("retention tree node identity is invalid"));
    }
    let table = RetentionTable::decode(reader.u8()?)?;
    let level = reader.u8()?;
    if reader.u16()? != 0 {
        return Err(corrupt("retention tree node flags are non-zero"));
    }
    let ordinal = reader.u64()?;
    let entry_count = usize::try_from(reader.u32()?)
        .map_err(|_| corrupt("retention tree entry count does not fit platform"))?;
    let payload_bytes = usize::try_from(reader.u32()?)
        .map_err(|_| corrupt("retention tree payload length does not fit platform"))?;
    let first_locator = (reader.u32()?, reader.u32()?);
    let last_locator = (reader.u32()?, reader.u32()?);
    let next_leaf_offset = reader.u64()?;
    let next_leaf_bytes = reader.u32()?;
    let node_bytes = usize::try_from(reader.u32()?)
        .map_err(|_| corrupt("retention tree node length does not fit platform"))?;
    let payload_crc = reader.u32()?;
    if reader.u32()? != stored_header_crc || reader.take(RESERVED_BYTES)? != [0; RESERVED_BYTES] {
        return Err(corrupt("retention tree node header trailer is invalid"));
    }
    reader.finish()?;
    if table != expected_table
        || entry_count == 0
        || entry_count > limits.maximum_entries
        || node_bytes != bytes.len()
        || HEADER_BYTES.checked_add(payload_bytes) != Some(node_bytes)
    {
        return Err(corrupt("retention tree node header contract is invalid"));
    }
    let payload = &bytes[HEADER_BYTES..];
    if checksum::hash(payload) != payload_crc {
        return Err(corrupt("retention tree node payload CRC mismatch"));
    }
    let mut payload_reader = Reader::new(payload);
    let mut entries = Vec::new();
    entries
        .try_reserve_exact(entry_count)
        .map_err(|_| limit("retention tree entry allocation failed"))?;
    for _ in 0..entry_count {
        let first_bytes = usize::try_from(payload_reader.u32()?)
            .map_err(|_| corrupt("first key length does not fit platform"))?;
        let last_bytes = usize::try_from(payload_reader.u32()?)
            .map_err(|_| corrupt("last key length does not fit platform"))?;
        let offset = payload_reader.u64()?;
        let child_bytes = payload_reader.u32()?;
        let child_ordinal = payload_reader.u64()?;
        let record_count = payload_reader.u64()?;
        let child_crc = payload_reader.u32()?;
        if payload_reader.u32()? != 0 {
            return Err(corrupt("retention tree route reserved bytes are non-zero"));
        }
        let first_key = payload_reader.take(first_bytes)?.to_vec();
        let last_key = payload_reader.take(last_bytes)?.to_vec();
        entries.push(RouteEntry {
            first_key,
            last_key,
            offset,
            bytes: child_bytes,
            ordinal: child_ordinal,
            record_count,
            child_crc,
        });
    }
    payload_reader.finish()?;
    verify_locator(payload, first_locator, &entries[0].first_key)?;
    verify_locator(payload, last_locator, &entries[entries.len() - 1].last_key)?;
    let node = TreeNode {
        table,
        level,
        ordinal,
        next_leaf_offset,
        next_leaf_bytes,
        entries,
    };
    node.validate(limits)?;
    Ok(node)
}

fn verify_locator(payload: &[u8], locator: (u32, u32), expected: &[u8]) -> Result<()> {
    let start = usize::try_from(locator.0).map_err(|_| corrupt("tree key offset overflow"))?;
    let length = usize::try_from(locator.1).map_err(|_| corrupt("tree key length overflow"))?;
    let end = start
        .checked_add(length)
        .ok_or_else(|| corrupt("tree key locator overflow"))?;
    if payload.get(start..end) != Some(expected) {
        return Err(corrupt("retention tree key locator mismatch"));
    }
    Ok(())
}

fn to_u32(value: usize, field: &'static str) -> Result<u32> {
    u32::try_from(value).map_err(|_| limit(format!("retention tree {field} exceeds u32")))
}
