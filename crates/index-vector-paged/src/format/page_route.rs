use cognivium_common::{Result, checksum};
use cognivium_types::ResourceId;

use crate::config::MAX_STRING_BYTES;

use super::bytes::{SliceReader, overwrite_u32, put_u16, put_u32, put_u64, resource_digest};
use super::data::PageFence;
use super::{corrupt, incompatible, limit};

const MAGIC: &[u8; 8] = b"CGVPRTN1";
const MAJOR: u16 = 1;
const MINOR: u16 = 0;
const FIXED_HEADER_BYTES: usize = 160;
const HEADER_CRC_OFFSET: usize = 144;
pub(crate) const ROUTE_NODE_PREFIX_BYTES: usize = 40;
pub(crate) const RESTART_INTERVAL: usize = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u16)]
pub(crate) enum RouteNodeKind {
    Leaf = 0,
    Internal = 1,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RouteChild {
    pub(crate) first_resource: String,
    pub(crate) last_resource: String,
    pub(crate) child_offset: u64,
    pub(crate) child_bytes: u32,
    pub(crate) child_level: u16,
    pub(crate) entry_count: u32,
    pub(crate) child_crc32: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RouteNodeEntry {
    Leaf(PageFence),
    Internal(RouteChild),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DecodedRouteNode {
    pub(crate) tenant_digest: [u8; 32],
    pub(crate) kind: RouteNodeKind,
    pub(crate) level: u16,
    pub(crate) first_resource: String,
    pub(crate) last_resource: String,
    pub(crate) next_leaf_offset: u64,
    pub(crate) entries: Vec<RouteNodeEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct EncodedRouteNode {
    pub(crate) bytes: Vec<u8>,
    pub(crate) first_resource: String,
    pub(crate) last_resource: String,
    pub(crate) level: u16,
    pub(crate) entry_count: u32,
    pub(crate) crc32: u32,
}

impl DecodedRouteNode {
    pub(crate) fn route(&self, resource: &ResourceId) -> Option<&RouteNodeEntry> {
        let key = resource.as_str();
        let index = self
            .entries
            .partition_point(|entry| entry_first(entry) <= key)
            .checked_sub(1)?;
        let entry = &self.entries[index];
        (key <= entry_last(entry)).then_some(entry)
    }
}

pub(crate) fn encode_leaf_node(
    tenant_digest: [u8; 32],
    entries: &[PageFence],
    next_leaf_offset: u64,
    maximum_node_bytes: usize,
) -> Result<EncodedRouteNode> {
    validate_leaf_entries(tenant_digest, entries)?;
    encode_node(
        tenant_digest,
        RouteNodeKind::Leaf,
        0,
        entries.iter().map(RouteEntryRef::Leaf),
        entries.len(),
        next_leaf_offset,
        maximum_node_bytes,
    )
}

pub(crate) fn encode_internal_node(
    tenant_digest: [u8; 32],
    level: u16,
    entries: &[RouteChild],
    maximum_node_bytes: usize,
) -> Result<EncodedRouteNode> {
    if level == 0 {
        return Err(corrupt("internal route node has leaf level"));
    }
    validate_internal_entries(entries, level)?;
    encode_node(
        tenant_digest,
        RouteNodeKind::Internal,
        level,
        entries.iter().map(RouteEntryRef::Internal),
        entries.len(),
        0,
        maximum_node_bytes,
    )
}

pub(crate) fn decode_route_node(
    bytes: &[u8],
    expected_tenant: [u8; 32],
    maximum_node_bytes: usize,
) -> Result<DecodedRouteNode> {
    if bytes.len() < FIXED_HEADER_BYTES || bytes.len() > maximum_node_bytes {
        return Err(corrupt("route node byte length is outside its limit"));
    }
    if bytes[..8] != MAGIC[..] {
        return Err(corrupt("route node magic is invalid"));
    }
    let mut header = SliceReader::new(&bytes[8..FIXED_HEADER_BYTES]);
    let major = header.u16()?;
    let minor = header.u16()?;
    if major != MAJOR || minor != MINOR {
        return Err(incompatible("route node version is unsupported"));
    }
    let header_bytes = header.u32()? as usize;
    let kind = decode_kind(header.u16()?)?;
    let level = header.u16()?;
    let entry_count = header.u32()? as usize;
    let entries_bytes = header.u32()? as usize;
    let restart_count = header.u32()? as usize;
    let restart_offset = header.u32()? as usize;
    let node_bytes = header.u32()? as usize;
    let tenant_digest: [u8; 32] = header
        .take(32)?
        .try_into()
        .map_err(|_| corrupt("route tenant digest is truncated"))?;
    let first_digest: [u8; 32] = header
        .take(32)?
        .try_into()
        .map_err(|_| corrupt("route first digest is truncated"))?;
    let last_digest: [u8; 32] = header
        .take(32)?
        .try_into()
        .map_err(|_| corrupt("route last digest is truncated"))?;
    let first_bytes = header.u16()? as usize;
    let last_bytes = header.u16()? as usize;
    let payload_crc32 = header.u32()?;
    let header_crc32 = header.u32()?;
    let next_leaf_offset = header.u64()?;
    let reserved = header.u32()?;
    header.finish()?;

    let expected_header = FIXED_HEADER_BYTES
        .checked_add(first_bytes)
        .and_then(|value| value.checked_add(last_bytes))
        .ok_or_else(|| corrupt("route header byte count overflow"))?;
    let expected_restart_count = entry_count.div_ceil(RESTART_INTERVAL);
    let restart_bytes = restart_count
        .checked_mul(4)
        .ok_or_else(|| corrupt("route restart byte count overflow"))?;
    let expected_restart_offset = header_bytes
        .checked_add(entries_bytes)
        .ok_or_else(|| corrupt("route restart offset overflow"))?;
    let expected_node_bytes = expected_restart_offset
        .checked_add(restart_bytes)
        .ok_or_else(|| corrupt("route node byte count overflow"))?;
    if tenant_digest != expected_tenant
        || header_bytes != expected_header
        || node_bytes != bytes.len()
        || node_bytes != expected_node_bytes
        || restart_offset != expected_restart_offset
        || entry_count == 0
        || restart_count != expected_restart_count
        || first_bytes == 0
        || last_bytes == 0
        || first_bytes > MAX_STRING_BYTES
        || last_bytes > MAX_STRING_BYTES
        || reserved != 0
        || (kind == RouteNodeKind::Leaf) != (level == 0)
        || (kind == RouteNodeKind::Internal && next_leaf_offset != 0)
    {
        return Err(corrupt("route node header shape is invalid"));
    }
    if header_crc(bytes, header_bytes)? != header_crc32 {
        return Err(corrupt("route node header checksum is invalid"));
    }
    let first_resource = decode_resource(&bytes[FIXED_HEADER_BYTES..][..first_bytes])?;
    let last_start = FIXED_HEADER_BYTES + first_bytes;
    let last_resource = decode_resource(&bytes[last_start..header_bytes])?;
    if first_resource > last_resource
        || resource_digest(&first_resource) != first_digest
        || resource_digest(&last_resource) != last_digest
    {
        return Err(corrupt("route node key fence is invalid"));
    }
    let payload = &bytes[header_bytes..];
    if checksum::hash(payload) != payload_crc32 {
        return Err(corrupt("route node payload checksum is invalid"));
    }
    let entry_payload = &bytes[header_bytes..restart_offset];
    let restart_payload = &bytes[restart_offset..];
    let restarts = decode_restarts(restart_payload, entries_bytes, restart_count)?;
    let entries = decode_entries(
        entry_payload,
        &restarts,
        entry_count,
        tenant_digest,
        kind,
        level,
    )?;
    let (decoded_first, decoded_last) = entry_fence(&entries)?;
    if decoded_first != first_resource || decoded_last != last_resource {
        return Err(corrupt("route node entries disagree with header fence"));
    }
    Ok(DecodedRouteNode {
        tenant_digest,
        kind,
        level,
        first_resource,
        last_resource,
        next_leaf_offset,
        entries,
    })
}

/// Reads only the fixed leading fields needed to size a bounded route-node
/// read. The complete decoder remains the integrity authority.
pub(crate) fn inspect_route_node_bytes(bytes: &[u8], maximum_node_bytes: usize) -> Result<usize> {
    if bytes.len() != ROUTE_NODE_PREFIX_BYTES || bytes[..8] != MAGIC[..] {
        return Err(corrupt("route node sizing prefix is invalid"));
    }
    let mut header = SliceReader::new(&bytes[8..]);
    if header.u16()? != MAJOR || header.u16()? != MINOR {
        return Err(incompatible("route node version is unsupported"));
    }
    let header_bytes = header.u32()? as usize;
    let _kind = decode_kind(header.u16()?)?;
    let _level = header.u16()?;
    let entry_count = header.u32()?;
    let _entries_bytes = header.u32()?;
    let restart_count = header.u32()?;
    let _restart_offset = header.u32()?;
    let node_bytes = header.u32()? as usize;
    header.finish()?;
    if entry_count == 0
        || restart_count == 0
        || header_bytes < FIXED_HEADER_BYTES
        || header_bytes > node_bytes
        || node_bytes > maximum_node_bytes
    {
        return Err(corrupt("route node sizing fields are invalid"));
    }
    Ok(node_bytes)
}

enum RouteEntryRef<'a> {
    Leaf(&'a PageFence),
    Internal(&'a RouteChild),
}

impl RouteEntryRef<'_> {
    fn first(&self) -> &str {
        match self {
            Self::Leaf(value) => &value.first_resource,
            Self::Internal(value) => &value.first_resource,
        }
    }

    fn last(&self) -> &str {
        match self {
            Self::Leaf(value) => &value.last_resource,
            Self::Internal(value) => &value.last_resource,
        }
    }
}

fn encode_node<'a>(
    tenant_digest: [u8; 32],
    kind: RouteNodeKind,
    level: u16,
    entries: impl Iterator<Item = RouteEntryRef<'a>>,
    entry_count: usize,
    next_leaf_offset: u64,
    maximum_node_bytes: usize,
) -> Result<EncodedRouteNode> {
    if entry_count == 0 {
        return Err(corrupt("cannot encode an empty route node"));
    }
    let entries: Vec<_> = entries.collect();
    if entries.len() != entry_count {
        return Err(corrupt("route entry iterator count changed"));
    }
    let first_resource = entries[0].first().to_owned();
    let last_resource = entries[entry_count - 1].last().to_owned();
    let header_bytes = FIXED_HEADER_BYTES
        .checked_add(first_resource.len())
        .and_then(|value| value.checked_add(last_resource.len()))
        .ok_or_else(|| limit("route header byte count overflow"))?;
    let mut payload = Vec::new();
    let mut restarts = Vec::with_capacity(entry_count.div_ceil(RESTART_INTERVAL));
    let mut previous_first = "";
    let mut previous_last = "";
    for (index, entry) in entries.iter().enumerate() {
        if index % RESTART_INTERVAL == 0 {
            restarts.push(
                u32::try_from(payload.len()).map_err(|_| limit("route restart exceeds u32"))?,
            );
        }
        let restart = index % RESTART_INTERVAL == 0;
        let first_shared = if restart {
            0
        } else {
            common_prefix(previous_first.as_bytes(), entry.first().as_bytes())
        };
        let last_shared = if restart {
            0
        } else {
            common_prefix(previous_last.as_bytes(), entry.last().as_bytes())
        };
        encode_entry(&mut payload, entry, first_shared, last_shared, kind, level)?;
        previous_first = entry.first();
        previous_last = entry.last();
    }
    let entries_bytes = payload.len();
    for restart in &restarts {
        put_u32(&mut payload, *restart);
    }
    let restart_offset = header_bytes
        .checked_add(entries_bytes)
        .ok_or_else(|| limit("route restart offset overflow"))?;
    let node_bytes = header_bytes
        .checked_add(payload.len())
        .ok_or_else(|| limit("route node byte count overflow"))?;
    if node_bytes > maximum_node_bytes {
        return Err(limit("route node exceeds configured byte limit"));
    }
    let mut header = Vec::with_capacity(header_bytes);
    header.extend_from_slice(MAGIC);
    put_u16(&mut header, MAJOR);
    put_u16(&mut header, MINOR);
    put_u32(&mut header, checked_u32(header_bytes, "route header")?);
    put_u16(&mut header, kind as u16);
    put_u16(&mut header, level);
    put_u32(&mut header, checked_u32(entry_count, "route entry count")?);
    put_u32(&mut header, checked_u32(entries_bytes, "route entries")?);
    put_u32(&mut header, checked_u32(restarts.len(), "route restarts")?);
    put_u32(
        &mut header,
        checked_u32(restart_offset, "route restart offset")?,
    );
    put_u32(&mut header, checked_u32(node_bytes, "route node")?);
    header.extend_from_slice(&tenant_digest);
    header.extend_from_slice(&resource_digest(&first_resource));
    header.extend_from_slice(&resource_digest(&last_resource));
    put_u16(
        &mut header,
        u16::try_from(first_resource.len()).map_err(|_| limit("route first key exceeds u16"))?,
    );
    put_u16(
        &mut header,
        u16::try_from(last_resource.len()).map_err(|_| limit("route last key exceeds u16"))?,
    );
    put_u32(&mut header, checksum::hash(&payload));
    put_u32(&mut header, 0);
    put_u64(&mut header, next_leaf_offset);
    put_u32(&mut header, 0);
    header.extend_from_slice(first_resource.as_bytes());
    header.extend_from_slice(last_resource.as_bytes());
    if header.len() != header_bytes {
        return Err(corrupt("route header encoder length is invalid"));
    }
    let crc = header_crc(&header, header_bytes)?;
    overwrite_u32(&mut header, HEADER_CRC_OFFSET, crc)?;
    header.extend_from_slice(&payload);
    let crc32 = checksum::hash(&header);
    Ok(EncodedRouteNode {
        bytes: header,
        first_resource,
        last_resource,
        level,
        entry_count: checked_u32(entry_count, "route entry count")?,
        crc32,
    })
}

fn encode_entry(
    output: &mut Vec<u8>,
    entry: &RouteEntryRef<'_>,
    first_shared: usize,
    last_shared: usize,
    kind: RouteNodeKind,
    level: u16,
) -> Result<()> {
    let first_suffix = &entry.first().as_bytes()[first_shared..];
    let last_suffix = &entry.last().as_bytes()[last_shared..];
    put_u16(output, checked_u16(first_shared, "route first prefix")?);
    put_u16(
        output,
        checked_u16(first_suffix.len(), "route first suffix")?,
    );
    put_u16(output, checked_u16(last_shared, "route last prefix")?);
    put_u16(output, checked_u16(last_suffix.len(), "route last suffix")?);
    match (kind, entry) {
        (RouteNodeKind::Leaf, RouteEntryRef::Leaf(value)) => {
            put_u64(output, value.data_offset);
            put_u32(output, value.data_bytes);
            put_u32(output, value.record_count);
            put_u32(output, value.data_header_crc32);
            put_u32(output, 0);
        }
        (RouteNodeKind::Internal, RouteEntryRef::Internal(value)) => {
            if value.child_level.checked_add(1) != Some(level) {
                return Err(corrupt("route child level does not match its parent"));
            }
            put_u64(output, value.child_offset);
            put_u32(output, value.child_bytes);
            put_u16(output, value.child_level);
            put_u16(output, 0);
            put_u32(output, value.entry_count);
            put_u32(output, value.child_crc32);
        }
        _ => return Err(corrupt("route node kind and entry kind disagree")),
    }
    output.extend_from_slice(first_suffix);
    output.extend_from_slice(last_suffix);
    Ok(())
}

fn decode_entries(
    bytes: &[u8],
    restarts: &[u32],
    entry_count: usize,
    tenant_digest: [u8; 32],
    kind: RouteNodeKind,
    level: u16,
) -> Result<Vec<RouteNodeEntry>> {
    let mut reader = SliceReader::new(bytes);
    let mut entries = Vec::with_capacity(entry_count);
    let mut previous_first = String::new();
    let mut previous_last = String::new();
    let mut previous_data_end = None;
    let mut previous_child_end = None;
    for index in 0..entry_count {
        let offset = bytes.len() - reader.remaining();
        if index % RESTART_INTERVAL == 0
            && restarts.get(index / RESTART_INTERVAL).copied() != Some(offset as u32)
        {
            return Err(corrupt("route restart does not identify an entry"));
        }
        let first_shared = reader.u16()? as usize;
        let first_suffix = reader.u16()? as usize;
        let last_shared = reader.u16()? as usize;
        let last_suffix = reader.u16()? as usize;
        if index % RESTART_INTERVAL == 0 && (first_shared != 0 || last_shared != 0) {
            return Err(corrupt("route restart entry uses a shared prefix"));
        }
        let locator = decode_locator(&mut reader, kind, level)?;
        let first = rebuild_key(&previous_first, first_shared, reader.take(first_suffix)?)?;
        let last = rebuild_key(&previous_last, last_shared, reader.take(last_suffix)?)?;
        validate_resource_range(&first, &last)?;
        if entries
            .last()
            .is_some_and(|entry| entry_last(entry) >= first.as_str())
        {
            return Err(corrupt("route entry key ranges overlap or are unordered"));
        }
        let entry = match locator {
            DecodedLocator::Leaf {
                data_offset,
                data_bytes,
                record_count,
                data_header_crc32,
            } => {
                if data_bytes == 0
                    || record_count == 0
                    || previous_data_end.is_some_and(|end| end != data_offset)
                {
                    return Err(corrupt("route leaf data range is invalid"));
                }
                previous_data_end = data_offset.checked_add(u64::from(data_bytes));
                RouteNodeEntry::Leaf(PageFence {
                    tenant_digest,
                    first_resource: first.clone(),
                    last_resource: last.clone(),
                    data_offset,
                    data_bytes,
                    record_count,
                    data_header_crc32,
                })
            }
            DecodedLocator::Internal(value) => {
                if value.child_bytes == 0
                    || value.entry_count == 0
                    || previous_child_end.is_some_and(|end| end > value.child_offset)
                {
                    return Err(corrupt("route child range is invalid"));
                }
                previous_child_end = value.child_offset.checked_add(u64::from(value.child_bytes));
                RouteNodeEntry::Internal(RouteChild {
                    first_resource: first.clone(),
                    last_resource: last.clone(),
                    ..value
                })
            }
        };
        entries.push(entry);
        previous_first = first;
        previous_last = last;
    }
    reader.finish()?;
    Ok(entries)
}

enum DecodedLocator {
    Leaf {
        data_offset: u64,
        data_bytes: u32,
        record_count: u32,
        data_header_crc32: u32,
    },
    Internal(RouteChild),
}

fn decode_locator(
    reader: &mut SliceReader<'_>,
    kind: RouteNodeKind,
    level: u16,
) -> Result<DecodedLocator> {
    let offset = reader.u64()?;
    let bytes = reader.u32()?;
    match kind {
        RouteNodeKind::Leaf => {
            let record_count = reader.u32()?;
            let data_header_crc32 = reader.u32()?;
            if reader.u32()? != 0 {
                return Err(corrupt("route leaf reserved field is non-zero"));
            }
            Ok(DecodedLocator::Leaf {
                data_offset: offset,
                data_bytes: bytes,
                record_count,
                data_header_crc32,
            })
        }
        RouteNodeKind::Internal => {
            let child_level = reader.u16()?;
            if reader.u16()? != 0 {
                return Err(corrupt("route child reserved field is non-zero"));
            }
            let entry_count = reader.u32()?;
            let child_crc32 = reader.u32()?;
            if child_level.checked_add(1) != Some(level) {
                return Err(corrupt("route child level is invalid"));
            }
            Ok(DecodedLocator::Internal(RouteChild {
                first_resource: String::new(),
                last_resource: String::new(),
                child_offset: offset,
                child_bytes: bytes,
                child_level,
                entry_count,
                child_crc32,
            }))
        }
    }
}

fn decode_restarts(bytes: &[u8], entries_bytes: usize, count: usize) -> Result<Vec<u32>> {
    if bytes.len() != count.saturating_mul(4) {
        return Err(corrupt("route restart table length is invalid"));
    }
    let mut reader = SliceReader::new(bytes);
    let mut result = Vec::with_capacity(count);
    for index in 0..count {
        let offset = reader.u32()?;
        if (index == 0 && offset != 0)
            || offset as usize >= entries_bytes
            || result.last().is_some_and(|previous| *previous >= offset)
        {
            return Err(corrupt("route restart offsets are invalid"));
        }
        result.push(offset);
    }
    reader.finish()?;
    Ok(result)
}

fn validate_leaf_entries(tenant_digest: [u8; 32], entries: &[PageFence]) -> Result<()> {
    let mut previous_last = None::<&str>;
    let mut previous_end = None;
    for entry in entries {
        validate_resource_range(&entry.first_resource, &entry.last_resource)?;
        if entry.tenant_digest != tenant_digest
            || entry.data_bytes == 0
            || entry.record_count == 0
            || previous_last.is_some_and(|value| value >= entry.first_resource.as_str())
            || previous_end.is_some_and(|value| value != entry.data_offset)
        {
            return Err(corrupt("route leaf entries are inconsistent"));
        }
        previous_last = Some(&entry.last_resource);
        previous_end = entry.data_offset.checked_add(u64::from(entry.data_bytes));
        if previous_end.is_none() {
            return Err(corrupt("route leaf data offset overflows"));
        }
    }
    Ok(())
}

fn validate_internal_entries(entries: &[RouteChild], level: u16) -> Result<()> {
    let mut previous_last = None::<&str>;
    let mut previous_end = None;
    for entry in entries {
        validate_resource_range(&entry.first_resource, &entry.last_resource)?;
        if entry.child_level.checked_add(1) != Some(level)
            || entry.child_bytes == 0
            || entry.entry_count == 0
            || previous_last.is_some_and(|value| value >= entry.first_resource.as_str())
            || previous_end.is_some_and(|value| value > entry.child_offset)
        {
            return Err(corrupt("route internal entries are inconsistent"));
        }
        previous_last = Some(&entry.last_resource);
        previous_end = entry.child_offset.checked_add(u64::from(entry.child_bytes));
        if previous_end.is_none() {
            return Err(corrupt("route child offset overflows"));
        }
    }
    Ok(())
}

fn validate_resource_range(first: &str, last: &str) -> Result<()> {
    if first.is_empty()
        || last.is_empty()
        || first.len() > MAX_STRING_BYTES
        || last.len() > MAX_STRING_BYTES
        || first > last
        || ResourceId::parse(first.to_owned()).is_err()
        || ResourceId::parse(last.to_owned()).is_err()
    {
        return Err(corrupt("route resource fence is invalid"));
    }
    Ok(())
}

fn decode_resource(bytes: &[u8]) -> Result<String> {
    let value = std::str::from_utf8(bytes)
        .map_err(|_| corrupt("route resource fence is not UTF-8"))?
        .to_owned();
    ResourceId::parse(value.clone()).map_err(|_| corrupt("route resource fence is invalid"))?;
    Ok(value)
}

fn rebuild_key(previous: &str, shared: usize, suffix: &[u8]) -> Result<String> {
    let prefix = previous
        .as_bytes()
        .get(..shared)
        .ok_or_else(|| corrupt("route shared prefix exceeds previous key"))?;
    let mut bytes = Vec::with_capacity(prefix.len().saturating_add(suffix.len()));
    bytes.extend_from_slice(prefix);
    bytes.extend_from_slice(suffix);
    decode_resource(&bytes)
}

fn entry_fence(entries: &[RouteNodeEntry]) -> Result<(String, String)> {
    let first = entries
        .first()
        .ok_or_else(|| corrupt("route node has no entries"))?;
    let last = entries
        .last()
        .ok_or_else(|| corrupt("route node has no entries"))?;
    Ok((entry_first(first).to_owned(), entry_last(last).to_owned()))
}

fn entry_first(entry: &RouteNodeEntry) -> &str {
    match entry {
        RouteNodeEntry::Leaf(value) => &value.first_resource,
        RouteNodeEntry::Internal(value) => &value.first_resource,
    }
}

fn entry_last(entry: &RouteNodeEntry) -> &str {
    match entry {
        RouteNodeEntry::Leaf(value) => &value.last_resource,
        RouteNodeEntry::Internal(value) => &value.last_resource,
    }
}

fn decode_kind(value: u16) -> Result<RouteNodeKind> {
    match value {
        0 => Ok(RouteNodeKind::Leaf),
        1 => Ok(RouteNodeKind::Internal),
        _ => Err(corrupt("route node kind is invalid")),
    }
}

fn header_crc(bytes: &[u8], header_bytes: usize) -> Result<u32> {
    if header_bytes > bytes.len() || header_bytes < HEADER_CRC_OFFSET + 4 {
        return Err(corrupt("route header checksum range is invalid"));
    }
    let mut hasher = checksum::Hasher::new();
    hasher.update(&bytes[..HEADER_CRC_OFFSET]);
    hasher.update(&[0; 4]);
    hasher.update(&bytes[HEADER_CRC_OFFSET + 4..header_bytes]);
    Ok(hasher.finalize())
}

fn common_prefix(left: &[u8], right: &[u8]) -> usize {
    left.iter()
        .zip(right)
        .take_while(|(left, right)| left == right)
        .count()
}

fn checked_u16(value: usize, field: &str) -> Result<u16> {
    u16::try_from(value).map_err(|_| limit(format!("{field} exceeds u16")))
}

fn checked_u32(value: usize, field: &str) -> Result<u32> {
    u32::try_from(value).map_err(|_| limit(format!("{field} exceeds u32")))
}

#[cfg(test)]
mod tests {
    use super::*;

    const TENANT: [u8; 32] = [7; 32];

    fn fence(index: u64, first: &str, last: &str) -> PageFence {
        PageFence {
            tenant_digest: TENANT,
            first_resource: first.to_owned(),
            last_resource: last.to_owned(),
            data_offset: 96 + index * 1_000,
            data_bytes: 1_000,
            record_count: 4,
            data_header_crc32: index as u32 + 41,
        }
    }

    #[test]
    fn leaf_round_trip_routes_full_resource_fences() {
        let entries = vec![
            fence(0, "resource-0000", "resource-0003"),
            fence(1, "resource-0004", "resource-0007"),
            fence(2, "resource-0008", "resource-0011"),
        ];
        let encoded = encode_leaf_node(TENANT, &entries, 9_999, 64 * 1024).unwrap();
        let decoded = decode_route_node(&encoded.bytes, TENANT, 64 * 1024).unwrap();
        assert_eq!(decoded.kind, RouteNodeKind::Leaf);
        assert_eq!(decoded.next_leaf_offset, 9_999);
        assert_eq!(decoded.entries.len(), entries.len());
        let key = ResourceId::parse("resource-0006").unwrap();
        assert_eq!(decoded.route(&key), Some(&decoded.entries[1]));
        assert!(
            decoded
                .route(&ResourceId::parse("resource-9999").unwrap())
                .is_none()
        );
        assert_eq!(encoded.crc32, checksum::hash(&encoded.bytes));
    }

    #[test]
    fn internal_round_trip_binds_child_level_and_crc() {
        let children = vec![
            RouteChild {
                first_resource: "resource-0000".into(),
                last_resource: "resource-0011".into(),
                child_offset: 96,
                child_bytes: 1_000,
                child_level: 0,
                entry_count: 3,
                child_crc32: 71,
            },
            RouteChild {
                first_resource: "resource-0012".into(),
                last_resource: "resource-0023".into(),
                child_offset: 1_096,
                child_bytes: 1_000,
                child_level: 0,
                entry_count: 3,
                child_crc32: 72,
            },
        ];
        let encoded = encode_internal_node(TENANT, 1, &children, 64 * 1024).unwrap();
        let decoded = decode_route_node(&encoded.bytes, TENANT, 64 * 1024).unwrap();
        assert_eq!(decoded.level, 1);
        assert_eq!(
            decoded.entries[0],
            RouteNodeEntry::Internal(children[0].clone())
        );
        assert_eq!(
            decoded.route(&ResourceId::parse("resource-0020").unwrap()),
            Some(&decoded.entries[1])
        );
    }

    #[test]
    fn restart_prefixes_and_maximum_resource_ids_round_trip() {
        let mut entries = Vec::new();
        let common = "r".repeat(240);
        for index in 0..35_u64 {
            let first = format!("{common}-{index:04}-a");
            let last = format!("{common}-{index:04}-z");
            entries.push(fence(index, &first, &last));
        }
        let encoded = encode_leaf_node(TENANT, &entries, 0, 256 * 1024).unwrap();
        let decoded = decode_route_node(&encoded.bytes, TENANT, 256 * 1024).unwrap();
        assert_eq!(decoded.entries.len(), 35);
        assert!(encoded.bytes.len() < entries.len() * (common.len() * 2 + 64));
    }

    #[test]
    fn header_payload_restart_and_locator_corruption_fail_closed() {
        let entries = vec![
            fence(0, "resource-0000", "resource-0003"),
            fence(1, "resource-0004", "resource-0007"),
        ];
        let encoded = encode_leaf_node(TENANT, &entries, 0, 64 * 1024).unwrap();
        for offset in [40_usize, 136, 144, encoded.bytes.len() - 1] {
            let mut damaged = encoded.bytes.clone();
            damaged[offset] ^= 0x40;
            assert!(decode_route_node(&damaged, TENANT, 64 * 1024).is_err());
        }
        assert!(decode_route_node(&encoded.bytes, [8; 32], 64 * 1024).is_err());
    }

    #[test]
    fn unordered_overlapping_and_noncontiguous_entries_are_rejected() {
        let mut entries = vec![
            fence(0, "resource-0000", "resource-0005"),
            fence(1, "resource-0004", "resource-0007"),
        ];
        assert!(encode_leaf_node(TENANT, &entries, 0, 64 * 1024).is_err());
        entries[1].first_resource = "resource-0006".into();
        entries[1].data_offset += 1;
        assert!(encode_leaf_node(TENANT, &entries, 0, 64 * 1024).is_err());
        entries[1].data_offset -= 1;
        entries[1].tenant_digest = [9; 32];
        assert!(encode_leaf_node(TENANT, &entries, 0, 64 * 1024).is_err());
    }

    #[test]
    fn configured_node_limit_is_enforced_before_publication() {
        let entries = vec![fence(0, "resource-0000", "resource-0003")];
        assert!(encode_leaf_node(TENANT, &entries, 0, 64).is_err());
    }
}
