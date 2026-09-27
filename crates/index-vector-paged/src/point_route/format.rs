use cognivium_common::{Result, StableError, checksum};
use cognivium_types::{ResourceId, TenantId};

use super::{PointLocator, PointRouteKey, PointRouteRecord, corrupt, limit};

const MAGIC: &[u8; 8] = b"CGVPTRN1";
const MAJOR: u16 = 1;
const MINOR: u16 = 0;
const FIXED_HEADER_BYTES: usize = 192;
pub(super) const POINT_ROUTE_NODE_PREFIX_BYTES: usize = FIXED_HEADER_BYTES;
const HEADER_CRC_OFFSET: usize = 120;
const RESTART_INTERVAL: usize = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u16)]
pub enum PointRouteNodeKind {
    Leaf = 0,
    Internal = 1,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PointRouteChild {
    pub first_key: PointRouteKey,
    pub last_key: PointRouteKey,
    pub child_offset: u64,
    pub child_bytes: u32,
    pub child_level: u16,
    pub entry_count: u32,
    pub child_crc32: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PointRouteNodeEntry {
    Leaf(PointRouteRecord),
    Internal(PointRouteChild),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PointRouteNode {
    pub kind: PointRouteNodeKind,
    pub level: u16,
    pub first_key: PointRouteKey,
    pub last_key: PointRouteKey,
    pub next_leaf_offset: u64,
    pub entries: Vec<PointRouteNodeEntry>,
}

impl PointRouteNode {
    pub fn route(&self, key: &PointRouteKey) -> Option<&PointRouteNodeEntry> {
        match self.kind {
            PointRouteNodeKind::Leaf => self
                .entries
                .binary_search_by(|entry| entry_first(entry).cmp(key))
                .ok()
                .map(|index| &self.entries[index]),
            PointRouteNodeKind::Internal => {
                let index = self
                    .entries
                    .partition_point(|entry| entry_first(entry) <= key)
                    .checked_sub(1)?;
                let entry = &self.entries[index];
                (key <= entry_last(entry)).then_some(entry)
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncodedPointRouteNode {
    pub bytes: Vec<u8>,
    pub first_key: PointRouteKey,
    pub last_key: PointRouteKey,
    pub level: u16,
    pub entry_count: u32,
    pub subtree_entry_count: u32,
    pub crc32: u32,
}

pub fn encode_point_route_leaf(
    records: &[PointRouteRecord],
    next_leaf_offset: u64,
    maximum_node_bytes: usize,
) -> Result<EncodedPointRouteNode> {
    validate_node_limit(maximum_node_bytes)?;
    if records.is_empty() {
        return Err(corrupt("point-route leaf is empty"));
    }
    for record in records {
        record.key.validate()?;
        if record.locator.fp32_page_bytes == 0 {
            return Err(corrupt("point-route locator page is empty"));
        }
    }
    if records.windows(2).any(|pair| pair[0].key >= pair[1].key) {
        return Err(corrupt("point-route leaf keys are not strictly ordered"));
    }
    encode_node(
        PointRouteNodeKind::Leaf,
        0,
        records.iter().map(EntryRef::Leaf).collect(),
        next_leaf_offset,
        maximum_node_bytes,
    )
}

pub fn encode_point_route_internal(
    level: u16,
    children: &[PointRouteChild],
    maximum_node_bytes: usize,
) -> Result<EncodedPointRouteNode> {
    validate_node_limit(maximum_node_bytes)?;
    if level == 0 || children.is_empty() {
        return Err(corrupt("point-route internal node shape is invalid"));
    }
    for child in children {
        child.first_key.validate()?;
        child.last_key.validate()?;
        if child.first_key > child.last_key
            || child.child_bytes == 0
            || child.entry_count == 0
            || child.child_level.checked_add(1) != Some(level)
        {
            return Err(corrupt("point-route child shape is invalid"));
        }
    }
    if children
        .windows(2)
        .any(|pair| pair[0].last_key >= pair[1].first_key)
    {
        return Err(corrupt("point-route child ranges overlap or are unordered"));
    }
    encode_node(
        PointRouteNodeKind::Internal,
        level,
        children.iter().map(EntryRef::Internal).collect(),
        0,
        maximum_node_bytes,
    )
}

pub fn decode_point_route_node(bytes: &[u8], maximum_node_bytes: usize) -> Result<PointRouteNode> {
    validate_node_limit(maximum_node_bytes)?;
    if bytes.len() < FIXED_HEADER_BYTES
        || bytes.len() > maximum_node_bytes
        || bytes[..8] != MAGIC[..]
    {
        return Err(corrupt("point-route node length or magic is invalid"));
    }
    let mut header = Reader::new(&bytes[8..FIXED_HEADER_BYTES]);
    if header.u16()? != MAJOR || header.u16()? != MINOR {
        return Err(StableError::new(
            "INCOMPATIBLE_FORMAT",
            "point-route node version is unsupported",
        ));
    }
    let header_bytes = header.u32()? as usize;
    let kind = decode_kind(header.u16()?)?;
    let level = header.u16()?;
    let entry_count = header.u32()? as usize;
    let entries_bytes = header.u32()? as usize;
    let restart_count = header.u32()? as usize;
    let restart_offset = header.u32()? as usize;
    let node_bytes = header.u32()? as usize;
    let reserved = header.u32()?;
    let first_digest: [u8; 32] = header.take(32)?.try_into().unwrap();
    let last_digest: [u8; 32] = header.take(32)?.try_into().unwrap();
    let first_tenant_bytes = header.u16()? as usize;
    let first_id_bytes = header.u16()? as usize;
    let last_tenant_bytes = header.u16()? as usize;
    let last_id_bytes = header.u16()? as usize;
    let payload_crc = header.u32()?;
    let stored_header_crc = header.u32()?;
    let next_leaf_offset = header.u64()?;
    if reserved != 0 || header.remaining().iter().any(|byte| *byte != 0) {
        return Err(corrupt("point-route node reserved fields are nonzero"));
    }
    let key_bytes = first_tenant_bytes
        .checked_add(first_id_bytes)
        .and_then(|value| value.checked_add(last_tenant_bytes))
        .and_then(|value| value.checked_add(last_id_bytes))
        .ok_or_else(|| corrupt("point-route header key length overflows"))?;
    let expected_header = FIXED_HEADER_BYTES
        .checked_add(key_bytes)
        .ok_or_else(|| corrupt("point-route header length overflows"))?;
    let restart_bytes = restart_count
        .checked_mul(4)
        .ok_or_else(|| corrupt("point-route restart bytes overflow"))?;
    let expected_restart_offset = header_bytes
        .checked_add(entries_bytes)
        .ok_or_else(|| corrupt("point-route restart offset overflows"))?;
    let expected_node_bytes = restart_offset
        .checked_add(restart_bytes)
        .ok_or_else(|| corrupt("point-route node bytes overflow"))?;
    if header_bytes != expected_header
        || entry_count == 0
        || restart_count != entry_count.div_ceil(RESTART_INTERVAL)
        || restart_offset != expected_restart_offset
        || node_bytes != expected_node_bytes
        || node_bytes != bytes.len()
        || (kind == PointRouteNodeKind::Leaf) != (level == 0)
        || (kind == PointRouteNodeKind::Internal && next_leaf_offset != 0)
    {
        return Err(corrupt("point-route node header shape is invalid"));
    }
    if header_crc(&bytes[..header_bytes])? != stored_header_crc {
        return Err(corrupt("point-route node header checksum is invalid"));
    }
    let mut key_reader = Reader::new(&bytes[FIXED_HEADER_BYTES..header_bytes]);
    let first_key = decode_full_key(&mut key_reader, first_tenant_bytes, first_id_bytes)?;
    let last_key = decode_full_key(&mut key_reader, last_tenant_bytes, last_id_bytes)?;
    key_reader.finish()?;
    if first_key > last_key
        || key_digest(&first_key) != first_digest
        || key_digest(&last_key) != last_digest
    {
        return Err(corrupt("point-route node key fence is invalid"));
    }
    let payload = &bytes[header_bytes..];
    if checksum::hash(payload) != payload_crc {
        return Err(corrupt("point-route node payload checksum is invalid"));
    }
    let restarts = decode_restarts(&bytes[restart_offset..], entries_bytes, restart_count)?;
    let entries = decode_entries(
        &bytes[header_bytes..restart_offset],
        &restarts,
        entry_count,
        kind,
        level,
    )?;
    if entry_first(&entries[0]) != &first_key || entry_last(entries.last().unwrap()) != &last_key {
        return Err(corrupt("point-route entries disagree with the node fence"));
    }
    Ok(PointRouteNode {
        kind,
        level,
        first_key,
        last_key,
        next_leaf_offset,
        entries,
    })
}

pub(super) fn inspect_point_route_node_bytes(
    prefix: &[u8],
    maximum_node_bytes: usize,
) -> Result<usize> {
    validate_node_limit(maximum_node_bytes)?;
    if prefix.len() != FIXED_HEADER_BYTES || prefix[..8] != MAGIC[..] {
        return Err(corrupt("point-route node sizing prefix is invalid"));
    }
    let major = u16::from_le_bytes(prefix[8..10].try_into().unwrap());
    let minor = u16::from_le_bytes(prefix[10..12].try_into().unwrap());
    if major != MAJOR || minor != MINOR {
        return Err(StableError::new(
            "INCOMPATIBLE_FORMAT",
            "point-route node version is unsupported",
        ));
    }
    let header_bytes = u32::from_le_bytes(prefix[12..16].try_into().unwrap()) as usize;
    let node_bytes = u32::from_le_bytes(prefix[36..40].try_into().unwrap()) as usize;
    if !(FIXED_HEADER_BYTES..=maximum_node_bytes).contains(&header_bytes)
        || !(header_bytes..=maximum_node_bytes).contains(&node_bytes)
    {
        return Err(corrupt("point-route node sizing fields are invalid"));
    }
    Ok(node_bytes)
}

enum EntryRef<'a> {
    Leaf(&'a PointRouteRecord),
    Internal(&'a PointRouteChild),
}

impl EntryRef<'_> {
    fn first(&self) -> &PointRouteKey {
        match self {
            Self::Leaf(value) => &value.key,
            Self::Internal(value) => &value.first_key,
        }
    }
    fn last(&self) -> &PointRouteKey {
        match self {
            Self::Leaf(value) => &value.key,
            Self::Internal(value) => &value.last_key,
        }
    }
}

fn encode_node(
    kind: PointRouteNodeKind,
    level: u16,
    entries: Vec<EntryRef<'_>>,
    next_leaf_offset: u64,
    maximum_node_bytes: usize,
) -> Result<EncodedPointRouteNode> {
    let first_key = entries.first().unwrap().first().clone();
    let last_key = entries.last().unwrap().last().clone();
    let key_bytes = key_encoded_len(&first_key)?
        .checked_add(key_encoded_len(&last_key)?)
        .ok_or_else(|| limit("point-route header key bytes overflow"))?;
    let header_bytes = FIXED_HEADER_BYTES
        .checked_add(key_bytes)
        .ok_or_else(|| limit("point-route header bytes overflow"))?;
    let mut payload = Vec::new();
    let mut restarts = Vec::new();
    let mut previous_first = None;
    let mut previous_last = None;
    for (index, entry) in entries.iter().enumerate() {
        let restart = index % RESTART_INTERVAL == 0;
        if restart {
            restarts.push(u32::try_from(payload.len()).map_err(|_| limit("restart exceeds u32"))?);
        }
        encode_compressed_key(&mut payload, entry.first(), previous_first, restart)?;
        match entry {
            EntryRef::Leaf(record) => encode_locator(&mut payload, record.locator),
            EntryRef::Internal(child) => {
                encode_compressed_key(&mut payload, entry.last(), previous_last, restart)?;
                put_u64(&mut payload, child.child_offset);
                put_u32(&mut payload, child.child_bytes);
                put_u16(&mut payload, child.child_level);
                put_u16(&mut payload, 0);
                put_u32(&mut payload, child.entry_count);
                put_u32(&mut payload, child.child_crc32);
                put_u32(&mut payload, 0);
            }
        }
        previous_first = Some(entry.first());
        previous_last = Some(entry.last());
    }
    let entries_bytes = payload.len();
    for restart in &restarts {
        put_u32(&mut payload, *restart);
    }
    let restart_offset = header_bytes
        .checked_add(entries_bytes)
        .ok_or_else(|| limit("point-route restart offset overflows"))?;
    let node_bytes = header_bytes
        .checked_add(payload.len())
        .ok_or_else(|| limit("point-route node bytes overflow"))?;
    if node_bytes > maximum_node_bytes {
        return Err(limit("point-route node exceeds configured byte limit"));
    }
    let mut output = Vec::with_capacity(node_bytes);
    output.extend_from_slice(MAGIC);
    put_u16(&mut output, MAJOR);
    put_u16(&mut output, MINOR);
    put_u32(&mut output, checked_u32(header_bytes)?);
    put_u16(&mut output, kind as u16);
    put_u16(&mut output, level);
    put_u32(&mut output, checked_u32(entries.len())?);
    put_u32(&mut output, checked_u32(entries_bytes)?);
    put_u32(&mut output, checked_u32(restarts.len())?);
    put_u32(&mut output, checked_u32(restart_offset)?);
    put_u32(&mut output, checked_u32(node_bytes)?);
    put_u32(&mut output, 0);
    output.extend_from_slice(&key_digest(&first_key));
    output.extend_from_slice(&key_digest(&last_key));
    encode_key_lengths(&mut output, &first_key)?;
    encode_key_lengths(&mut output, &last_key)?;
    put_u32(&mut output, checksum::hash(&payload));
    put_u32(&mut output, 0);
    put_u64(&mut output, next_leaf_offset);
    output.resize(FIXED_HEADER_BYTES, 0);
    encode_full_key(&mut output, &first_key);
    encode_full_key(&mut output, &last_key);
    let crc = header_crc(&output)?;
    output[HEADER_CRC_OFFSET..HEADER_CRC_OFFSET + 4].copy_from_slice(&crc.to_le_bytes());
    output.extend_from_slice(&payload);
    Ok(EncodedPointRouteNode {
        crc32: checksum::hash(&output),
        bytes: output,
        first_key,
        last_key,
        level,
        entry_count: checked_u32(entries.len())?,
        subtree_entry_count: match kind {
            PointRouteNodeKind::Leaf => checked_u32(entries.len())?,
            PointRouteNodeKind::Internal => entries.iter().try_fold(0_u32, |total, entry| {
                let EntryRef::Internal(child) = entry else {
                    return Err(corrupt("internal point-route node contains a leaf"));
                };
                total
                    .checked_add(child.entry_count)
                    .ok_or_else(|| limit("point-route subtree entry count overflows"))
            })?,
        },
    })
}

fn decode_entries(
    bytes: &[u8],
    restarts: &[u32],
    count: usize,
    kind: PointRouteNodeKind,
    level: u16,
) -> Result<Vec<PointRouteNodeEntry>> {
    let mut reader = Reader::new(bytes);
    let mut entries = Vec::new();
    entries
        .try_reserve_exact(count)
        .map_err(|_| limit("entry allocation failed"))?;
    let mut previous_first = None;
    let mut previous_last = None;
    for index in 0..count {
        let restart = index % RESTART_INTERVAL == 0;
        if restart && restarts[index / RESTART_INTERVAL] as usize != reader.position {
            return Err(corrupt(
                "point-route restart does not match an entry boundary",
            ));
        }
        let first = decode_compressed_key(&mut reader, previous_first.as_ref(), restart)?;
        let entry = match kind {
            PointRouteNodeKind::Leaf => PointRouteNodeEntry::Leaf(PointRouteRecord {
                key: first.clone(),
                locator: decode_locator(&mut reader)?,
            }),
            PointRouteNodeKind::Internal => {
                let last = decode_compressed_key(&mut reader, previous_last.as_ref(), restart)?;
                let child_offset = reader.u64()?;
                let child_bytes = reader.u32()?;
                let child_level = reader.u16()?;
                let reserved = reader.u16()?;
                let entry_count = reader.u32()?;
                let child_crc32 = reader.u32()?;
                let trailing = reader.u32()?;
                let child = PointRouteChild {
                    first_key: first.clone(),
                    last_key: last.clone(),
                    child_offset,
                    child_bytes,
                    child_level,
                    entry_count,
                    child_crc32,
                };
                if reserved != 0
                    || trailing != 0
                    || child.first_key > child.last_key
                    || child.child_bytes == 0
                    || child.entry_count == 0
                    || child.child_level.checked_add(1) != Some(level)
                {
                    return Err(corrupt("point-route child is invalid"));
                }
                previous_last = Some(last);
                PointRouteNodeEntry::Internal(child)
            }
        };
        if entries
            .last()
            .is_some_and(|prior| entry_last(prior) >= entry_first(&entry))
        {
            return Err(corrupt("point-route entries overlap or are unordered"));
        }
        previous_first = Some(first);
        entries.push(entry);
    }
    reader.finish()?;
    Ok(entries)
}

fn encode_compressed_key(
    output: &mut Vec<u8>,
    key: &PointRouteKey,
    previous: Option<&PointRouteKey>,
    restart: bool,
) -> Result<()> {
    let tenant = key.tenant.as_str().as_bytes();
    let id = key.resource_id.as_str().as_bytes();
    let tenant_shared = if restart {
        0
    } else {
        common_prefix(
            previous.map_or(&[], |value| value.tenant.as_str().as_bytes()),
            tenant,
        )
    };
    let id_shared = if restart {
        0
    } else {
        common_prefix(
            previous.map_or(&[], |value| value.resource_id.as_str().as_bytes()),
            id,
        )
    };
    put_u16(output, checked_u16(tenant_shared)?);
    put_u16(output, checked_u16(tenant.len() - tenant_shared)?);
    put_u16(output, checked_u16(id_shared)?);
    put_u16(output, checked_u16(id.len() - id_shared)?);
    output.extend_from_slice(&tenant[tenant_shared..]);
    output.extend_from_slice(&id[id_shared..]);
    Ok(())
}

fn decode_compressed_key(
    reader: &mut Reader<'_>,
    previous: Option<&PointRouteKey>,
    restart: bool,
) -> Result<PointRouteKey> {
    let tenant_shared = reader.u16()? as usize;
    let tenant_suffix = reader.u16()? as usize;
    let id_shared = reader.u16()? as usize;
    let id_suffix = reader.u16()? as usize;
    if restart && (tenant_shared != 0 || id_shared != 0) {
        return Err(corrupt("point-route restart key has a shared prefix"));
    }
    let tenant_bytes = tenant_shared
        .checked_add(tenant_suffix)
        .ok_or_else(|| corrupt("point-route tenant length overflows"))?;
    let id_bytes = id_shared
        .checked_add(id_suffix)
        .ok_or_else(|| corrupt("point-route ID length overflows"))?;
    if tenant_bytes > crate::config::MAX_STRING_BYTES || id_bytes > crate::config::MAX_STRING_BYTES
    {
        return Err(limit("point-route decoded key exceeds its string limit"));
    }
    let prior_tenant = previous.map_or(&[][..], |value| value.tenant.as_str().as_bytes());
    let prior_id = previous.map_or(&[][..], |value| value.resource_id.as_str().as_bytes());
    let tenant_prefix = prior_tenant
        .get(..tenant_shared)
        .ok_or_else(|| corrupt("point-route tenant prefix exceeds the prior key"))?;
    let id_prefix = prior_id
        .get(..id_shared)
        .ok_or_else(|| corrupt("point-route ID prefix exceeds the prior key"))?;
    let mut tenant = tenant_prefix.to_vec();
    tenant.extend_from_slice(reader.take(tenant_suffix)?);
    let mut id = id_prefix.to_vec();
    id.extend_from_slice(reader.take(id_suffix)?);
    decode_key(&tenant, &id)
}

fn encode_locator(output: &mut Vec<u8>, locator: PointLocator) {
    put_u32(output, locator.partition_ordinal);
    put_u64(output, locator.fp32_page_offset);
    put_u32(output, locator.fp32_page_bytes);
    put_u32(output, locator.record_ordinal);
    put_u32(output, locator.page_header_crc32);
    put_u32(output, 0);
}

fn decode_locator(reader: &mut Reader<'_>) -> Result<PointLocator> {
    let value = PointLocator {
        partition_ordinal: reader.u32()?,
        fp32_page_offset: reader.u64()?,
        fp32_page_bytes: reader.u32()?,
        record_ordinal: reader.u32()?,
        page_header_crc32: reader.u32()?,
    };
    if reader.u32()? != 0 || value.fp32_page_bytes == 0 {
        return Err(corrupt("point-route locator is invalid"));
    }
    Ok(value)
}

fn decode_restarts(bytes: &[u8], entries_bytes: usize, count: usize) -> Result<Vec<u32>> {
    if bytes.len()
        != count
            .checked_mul(4)
            .ok_or_else(|| corrupt("restart length overflows"))?
    {
        return Err(corrupt("point-route restart table length is invalid"));
    }
    let values = bytes
        .as_chunks::<4>()
        .0
        .iter()
        .map(|chunk| u32::from_le_bytes(*chunk))
        .collect::<Vec<_>>();
    if values.first() != Some(&0)
        || values.windows(2).any(|pair| pair[0] >= pair[1])
        || values
            .last()
            .is_some_and(|value| *value as usize >= entries_bytes)
    {
        return Err(corrupt("point-route restart table is invalid"));
    }
    Ok(values)
}

fn entry_first(entry: &PointRouteNodeEntry) -> &PointRouteKey {
    match entry {
        PointRouteNodeEntry::Leaf(value) => &value.key,
        PointRouteNodeEntry::Internal(value) => &value.first_key,
    }
}

fn entry_last(entry: &PointRouteNodeEntry) -> &PointRouteKey {
    match entry {
        PointRouteNodeEntry::Leaf(value) => &value.key,
        PointRouteNodeEntry::Internal(value) => &value.last_key,
    }
}

fn key_digest(key: &PointRouteKey) -> [u8; 32] {
    let mut hash = blake3::Hasher::new();
    hash.update(&(key.tenant.as_str().len() as u32).to_le_bytes());
    hash.update(key.tenant.as_str().as_bytes());
    hash.update(&(key.resource_id.as_str().len() as u32).to_le_bytes());
    hash.update(key.resource_id.as_str().as_bytes());
    *hash.finalize().as_bytes()
}

fn key_encoded_len(key: &PointRouteKey) -> Result<usize> {
    key.tenant
        .as_str()
        .len()
        .checked_add(key.resource_id.as_str().len())
        .ok_or_else(|| limit("key length overflows"))
}

fn encode_key_lengths(output: &mut Vec<u8>, key: &PointRouteKey) -> Result<()> {
    put_u16(output, checked_u16(key.tenant.as_str().len())?);
    put_u16(output, checked_u16(key.resource_id.as_str().len())?);
    Ok(())
}

fn encode_full_key(output: &mut Vec<u8>, key: &PointRouteKey) {
    output.extend_from_slice(key.tenant.as_str().as_bytes());
    output.extend_from_slice(key.resource_id.as_str().as_bytes());
}

fn decode_full_key(
    reader: &mut Reader<'_>,
    tenant_bytes: usize,
    id_bytes: usize,
) -> Result<PointRouteKey> {
    let tenant = reader.take(tenant_bytes)?.to_vec();
    let id = reader.take(id_bytes)?.to_vec();
    decode_key(&tenant, &id)
}

fn decode_key(tenant: &[u8], id: &[u8]) -> Result<PointRouteKey> {
    let tenant =
        std::str::from_utf8(tenant).map_err(|_| corrupt("point-route tenant is not UTF-8"))?;
    let id = std::str::from_utf8(id).map_err(|_| corrupt("point-route ID is not UTF-8"))?;
    let key = PointRouteKey::new(
        TenantId::parse(tenant).map_err(|_| corrupt("point-route tenant is invalid"))?,
        ResourceId::parse(id).map_err(|_| corrupt("point-route ID is invalid"))?,
    );
    key.validate()?;
    Ok(key)
}

fn validate_node_limit(maximum_node_bytes: usize) -> Result<()> {
    if !(16 * 1024..=4 * 1024 * 1024).contains(&maximum_node_bytes) {
        return Err(limit(
            "point-route node byte limit is outside the supported range",
        ));
    }
    Ok(())
}

fn header_crc(bytes: &[u8]) -> Result<u32> {
    if bytes.len() < HEADER_CRC_OFFSET + 4 {
        return Err(corrupt("point-route header is truncated"));
    }
    let mut copy = bytes.to_vec();
    copy[HEADER_CRC_OFFSET..HEADER_CRC_OFFSET + 4].fill(0);
    Ok(checksum::hash(&copy))
}

fn decode_kind(value: u16) -> Result<PointRouteNodeKind> {
    match value {
        0 => Ok(PointRouteNodeKind::Leaf),
        1 => Ok(PointRouteNodeKind::Internal),
        _ => Err(corrupt("point-route node kind is invalid")),
    }
}

fn common_prefix(left: &[u8], right: &[u8]) -> usize {
    left.iter()
        .zip(right)
        .take_while(|(left, right)| left == right)
        .count()
}

fn checked_u16(value: usize) -> Result<u16> {
    u16::try_from(value).map_err(|_| limit("point-route value exceeds u16"))
}
fn checked_u32(value: usize) -> Result<u32> {
    u32::try_from(value).map_err(|_| limit("point-route value exceeds u32"))
}
fn put_u16(output: &mut Vec<u8>, value: u16) {
    output.extend_from_slice(&value.to_le_bytes());
}
fn put_u32(output: &mut Vec<u8>, value: u32) {
    output.extend_from_slice(&value.to_le_bytes());
}
fn put_u64(output: &mut Vec<u8>, value: u64) {
    output.extend_from_slice(&value.to_le_bytes());
}

struct Reader<'a> {
    bytes: &'a [u8],
    position: usize,
}

impl<'a> Reader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, position: 0 }
    }
    fn remaining(&self) -> &'a [u8] {
        &self.bytes[self.position..]
    }
    fn take(&mut self, count: usize) -> Result<&'a [u8]> {
        let end = self
            .position
            .checked_add(count)
            .ok_or_else(|| corrupt("point-route offset overflows"))?;
        let value = self
            .bytes
            .get(self.position..end)
            .ok_or_else(|| corrupt("point-route node is truncated"))?;
        self.position = end;
        Ok(value)
    }
    fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_le_bytes(self.take(2)?.try_into().unwrap()))
    }
    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }
    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }
    fn finish(self) -> Result<()> {
        if self.position == self.bytes.len() {
            Ok(())
        } else {
            Err(corrupt("point-route entry payload has trailing bytes"))
        }
    }
}
