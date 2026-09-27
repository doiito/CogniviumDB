use cognivium_common::{Result, StableError, checksum};
use cognivium_types::TenantId;

use super::{PartitionDirectoryKey, PartitionDirectoryRecord, PartitionRange, corrupt, limit};

const MAGIC: &[u8; 8] = b"CGVPDN1\0";
const MAJOR: u16 = 1;
const MINOR: u16 = 0;
const FIXED_HEADER_BYTES: usize = 160;
pub(super) const PARTITION_DIRECTORY_NODE_PREFIX_BYTES: usize = FIXED_HEADER_BYTES;
const HEADER_CRC_OFFSET: usize = 124;
const RESTART_INTERVAL: usize = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u16)]
pub enum PartitionDirectoryNodeKind {
    Leaf = 0,
    Internal = 1,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionDirectoryChild {
    pub first_key: PartitionDirectoryKey,
    pub last_key: PartitionDirectoryKey,
    pub child_offset: u64,
    pub child_bytes: u32,
    pub child_level: u16,
    pub entry_count: u64,
    pub record_count: u64,
    pub child_crc32: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PartitionDirectoryNodeEntry {
    Leaf(PartitionDirectoryRecord),
    Internal(PartitionDirectoryChild),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionDirectoryNode {
    pub kind: PartitionDirectoryNodeKind,
    pub level: u16,
    pub first_key: PartitionDirectoryKey,
    pub last_key: PartitionDirectoryKey,
    pub next_leaf_offset: u64,
    pub entries: Vec<PartitionDirectoryNodeEntry>,
}

impl PartitionDirectoryNode {
    pub fn route(&self, key: &PartitionDirectoryKey) -> Option<&PartitionDirectoryNodeEntry> {
        match self.kind {
            PartitionDirectoryNodeKind::Leaf => self
                .entries
                .binary_search_by(|entry| entry_first(entry).cmp(key))
                .ok()
                .map(|index| &self.entries[index]),
            PartitionDirectoryNodeKind::Internal => {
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
pub struct EncodedPartitionDirectoryNode {
    pub bytes: Vec<u8>,
    pub first_key: PartitionDirectoryKey,
    pub last_key: PartitionDirectoryKey,
    pub level: u16,
    pub direct_entry_count: u32,
    pub subtree_entry_count: u64,
    pub subtree_record_count: u64,
    pub crc32: u32,
}

pub fn encode_partition_directory_leaf(
    records: &[PartitionDirectoryRecord],
    next_leaf_offset: u64,
    maximum_node_bytes: usize,
) -> Result<EncodedPartitionDirectoryNode> {
    validate_node_limit(maximum_node_bytes)?;
    if records.is_empty() {
        return Err(corrupt("partition-directory leaf is empty"));
    }
    for record in records {
        record.key.validate()?;
        validate_range_shape(record.range)?;
    }
    if records.windows(2).any(|pair| pair[0].key >= pair[1].key) {
        return Err(corrupt(
            "partition-directory leaf keys are not strictly ordered",
        ));
    }
    encode_node(
        PartitionDirectoryNodeKind::Leaf,
        0,
        records.iter().map(EntryRef::Leaf).collect(),
        next_leaf_offset,
        maximum_node_bytes,
    )
}

pub fn encode_partition_directory_internal(
    level: u16,
    children: &[PartitionDirectoryChild],
    maximum_node_bytes: usize,
) -> Result<EncodedPartitionDirectoryNode> {
    validate_node_limit(maximum_node_bytes)?;
    if level == 0 || children.is_empty() {
        return Err(corrupt(
            "partition-directory internal node shape is invalid",
        ));
    }
    for child in children {
        child.first_key.validate()?;
        child.last_key.validate()?;
        if child.first_key > child.last_key
            || child.child_bytes == 0
            || child.entry_count == 0
            || child.record_count == 0
            || child.child_level.checked_add(1) != Some(level)
        {
            return Err(corrupt("partition-directory child shape is invalid"));
        }
    }
    if children
        .windows(2)
        .any(|pair| pair[0].last_key >= pair[1].first_key)
    {
        return Err(corrupt(
            "partition-directory child ranges overlap or are unordered",
        ));
    }
    encode_node(
        PartitionDirectoryNodeKind::Internal,
        level,
        children.iter().map(EntryRef::Internal).collect(),
        0,
        maximum_node_bytes,
    )
}

pub fn decode_partition_directory_node(
    bytes: &[u8],
    maximum_node_bytes: usize,
) -> Result<PartitionDirectoryNode> {
    validate_node_limit(maximum_node_bytes)?;
    if bytes.len() < FIXED_HEADER_BYTES
        || bytes.len() > maximum_node_bytes
        || bytes[..8] != MAGIC[..]
    {
        return Err(corrupt(
            "partition-directory node length or magic is invalid",
        ));
    }
    let mut header = Reader::new(&bytes[8..FIXED_HEADER_BYTES]);
    if header.u16()? != MAJOR || header.u16()? != MINOR {
        return Err(StableError::new(
            "INCOMPATIBLE_FORMAT",
            "partition-directory node version is unsupported",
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
    let first_digest = header.array::<32>()?;
    let last_digest = header.array::<32>()?;
    let first_tenant_bytes = header.u16()? as usize;
    let last_tenant_bytes = header.u16()? as usize;
    let first_partition = header.u32()?;
    let last_partition = header.u32()?;
    let payload_crc = header.u32()?;
    let stored_header_crc = header.u32()?;
    let next_leaf_offset = header.u64()?;
    if reserved != 0 || header.remaining().iter().any(|byte| *byte != 0) {
        return Err(corrupt(
            "partition-directory node reserved fields are nonzero",
        ));
    }
    let key_bytes = first_tenant_bytes
        .checked_add(last_tenant_bytes)
        .ok_or_else(|| corrupt("partition-directory header key length overflows"))?;
    let expected_header = FIXED_HEADER_BYTES
        .checked_add(key_bytes)
        .ok_or_else(|| corrupt("partition-directory header length overflows"))?;
    let restart_bytes = restart_count
        .checked_mul(4)
        .ok_or_else(|| corrupt("partition-directory restart bytes overflow"))?;
    let expected_restart_offset = header_bytes
        .checked_add(entries_bytes)
        .ok_or_else(|| corrupt("partition-directory restart offset overflows"))?;
    let expected_node_bytes = restart_offset
        .checked_add(restart_bytes)
        .ok_or_else(|| corrupt("partition-directory node bytes overflow"))?;
    if header_bytes != expected_header
        || entry_count == 0
        || restart_count != entry_count.div_ceil(RESTART_INTERVAL)
        || restart_offset != expected_restart_offset
        || node_bytes != expected_node_bytes
        || node_bytes != bytes.len()
        || (kind == PartitionDirectoryNodeKind::Leaf) != (level == 0)
        || (kind == PartitionDirectoryNodeKind::Internal && next_leaf_offset != 0)
    {
        return Err(corrupt("partition-directory node header shape is invalid"));
    }
    if header_crc(&bytes[..header_bytes])? != stored_header_crc {
        return Err(corrupt(
            "partition-directory node header checksum is invalid",
        ));
    }
    let mut key_reader = Reader::new(&bytes[FIXED_HEADER_BYTES..header_bytes]);
    let first_key = decode_full_key(&mut key_reader, first_tenant_bytes, first_partition)?;
    let last_key = decode_full_key(&mut key_reader, last_tenant_bytes, last_partition)?;
    key_reader.finish()?;
    if first_key > last_key
        || key_digest(&first_key) != first_digest
        || key_digest(&last_key) != last_digest
    {
        return Err(corrupt("partition-directory node key fence is invalid"));
    }
    let payload = &bytes[header_bytes..];
    if checksum::hash(payload) != payload_crc {
        return Err(corrupt(
            "partition-directory node payload checksum is invalid",
        ));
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
        return Err(corrupt(
            "partition-directory entries disagree with the node fence",
        ));
    }
    Ok(PartitionDirectoryNode {
        kind,
        level,
        first_key,
        last_key,
        next_leaf_offset,
        entries,
    })
}

pub(super) fn inspect_partition_directory_node_bytes(
    prefix: &[u8],
    maximum_node_bytes: usize,
) -> Result<usize> {
    validate_node_limit(maximum_node_bytes)?;
    if prefix.len() != FIXED_HEADER_BYTES || prefix[..8] != MAGIC[..] {
        return Err(corrupt("partition-directory node sizing prefix is invalid"));
    }
    let major = u16::from_le_bytes(prefix[8..10].try_into().unwrap());
    let minor = u16::from_le_bytes(prefix[10..12].try_into().unwrap());
    if major != MAJOR || minor != MINOR {
        return Err(StableError::new(
            "INCOMPATIBLE_FORMAT",
            "partition-directory node version is unsupported",
        ));
    }
    let header_bytes = u32::from_le_bytes(prefix[12..16].try_into().unwrap()) as usize;
    let node_bytes = u32::from_le_bytes(prefix[36..40].try_into().unwrap()) as usize;
    if !(FIXED_HEADER_BYTES..=maximum_node_bytes).contains(&header_bytes)
        || !(header_bytes..=maximum_node_bytes).contains(&node_bytes)
    {
        return Err(corrupt(
            "partition-directory node sizing fields are invalid",
        ));
    }
    Ok(node_bytes)
}

enum EntryRef<'a> {
    Leaf(&'a PartitionDirectoryRecord),
    Internal(&'a PartitionDirectoryChild),
}

impl EntryRef<'_> {
    fn first(&self) -> &PartitionDirectoryKey {
        match self {
            Self::Leaf(value) => &value.key,
            Self::Internal(value) => &value.first_key,
        }
    }
    fn last(&self) -> &PartitionDirectoryKey {
        match self {
            Self::Leaf(value) => &value.key,
            Self::Internal(value) => &value.last_key,
        }
    }
}

fn encode_node(
    kind: PartitionDirectoryNodeKind,
    level: u16,
    entries: Vec<EntryRef<'_>>,
    next_leaf_offset: u64,
    maximum_node_bytes: usize,
) -> Result<EncodedPartitionDirectoryNode> {
    let first_key = entries.first().unwrap().first().clone();
    let last_key = entries.last().unwrap().last().clone();
    let header_bytes = FIXED_HEADER_BYTES
        .checked_add(first_key.tenant.as_str().len())
        .and_then(|value| value.checked_add(last_key.tenant.as_str().len()))
        .ok_or_else(|| limit("partition-directory header bytes overflow"))?;
    let mut payload = Vec::new();
    let mut restarts = Vec::new();
    let mut previous_first = None;
    let mut previous_last = None;
    for (index, entry) in entries.iter().enumerate() {
        let restart = index % RESTART_INTERVAL == 0;
        if restart {
            restarts.push(
                u32::try_from(payload.len())
                    .map_err(|_| limit("partition-directory restart exceeds u32"))?,
            );
        }
        encode_compressed_key(&mut payload, entry.first(), previous_first, restart)?;
        match entry {
            EntryRef::Leaf(record) => encode_range(&mut payload, record.range),
            EntryRef::Internal(child) => {
                encode_compressed_key(&mut payload, entry.last(), previous_last, restart)?;
                put_u64(&mut payload, child.child_offset);
                put_u32(&mut payload, child.child_bytes);
                put_u16(&mut payload, child.child_level);
                put_u16(&mut payload, 0);
                put_u64(&mut payload, child.entry_count);
                put_u64(&mut payload, child.record_count);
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
        .ok_or_else(|| limit("partition-directory restart offset overflows"))?;
    let node_bytes = header_bytes
        .checked_add(payload.len())
        .ok_or_else(|| limit("partition-directory node bytes overflow"))?;
    if node_bytes > maximum_node_bytes {
        return Err(limit(
            "partition-directory node exceeds configured byte limit",
        ));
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
    put_u16(&mut output, checked_u16(first_key.tenant.as_str().len())?);
    put_u16(&mut output, checked_u16(last_key.tenant.as_str().len())?);
    put_u32(&mut output, first_key.partition_ordinal);
    put_u32(&mut output, last_key.partition_ordinal);
    put_u32(&mut output, checksum::hash(&payload));
    put_u32(&mut output, 0);
    put_u64(&mut output, next_leaf_offset);
    output.resize(FIXED_HEADER_BYTES, 0);
    output.extend_from_slice(first_key.tenant.as_str().as_bytes());
    output.extend_from_slice(last_key.tenant.as_str().as_bytes());
    let crc = header_crc(&output)?;
    output[HEADER_CRC_OFFSET..HEADER_CRC_OFFSET + 4].copy_from_slice(&crc.to_le_bytes());
    output.extend_from_slice(&payload);
    let (subtree_entry_count, subtree_record_count) = match kind {
        PartitionDirectoryNodeKind::Leaf => (
            entries.len() as u64,
            entries.iter().try_fold(0_u64, |total, entry| {
                let EntryRef::Leaf(record) = entry else {
                    return Err(corrupt(
                        "partition-directory leaf contains an internal child",
                    ));
                };
                total
                    .checked_add(record.range.record_count)
                    .ok_or_else(|| limit("partition-directory record count overflows"))
            })?,
        ),
        PartitionDirectoryNodeKind::Internal => {
            entries
                .iter()
                .try_fold((0_u64, 0_u64), |(entry_total, record_total), entry| {
                    let EntryRef::Internal(child) = entry else {
                        return Err(corrupt("partition-directory internal node contains a leaf"));
                    };
                    Ok((
                        entry_total
                            .checked_add(child.entry_count)
                            .ok_or_else(|| limit("partition-directory entry count overflows"))?,
                        record_total
                            .checked_add(child.record_count)
                            .ok_or_else(|| limit("partition-directory record count overflows"))?,
                    ))
                })?
        }
    };
    Ok(EncodedPartitionDirectoryNode {
        crc32: checksum::hash(&output),
        bytes: output,
        first_key,
        last_key,
        level,
        direct_entry_count: checked_u32(entries.len())?,
        subtree_entry_count,
        subtree_record_count,
    })
}

fn decode_entries(
    bytes: &[u8],
    restarts: &[u32],
    count: usize,
    kind: PartitionDirectoryNodeKind,
    level: u16,
) -> Result<Vec<PartitionDirectoryNodeEntry>> {
    let mut reader = Reader::new(bytes);
    let mut entries = Vec::new();
    entries
        .try_reserve_exact(count)
        .map_err(|_| limit("partition-directory entry allocation failed"))?;
    let mut previous_first = None;
    let mut previous_last = None;
    for index in 0..count {
        let restart = index % RESTART_INTERVAL == 0;
        if restart && restarts[index / RESTART_INTERVAL] as usize != reader.position {
            return Err(corrupt(
                "partition-directory restart does not match an entry boundary",
            ));
        }
        let first = decode_compressed_key(&mut reader, previous_first.as_ref(), restart)?;
        let entry = match kind {
            PartitionDirectoryNodeKind::Leaf => {
                PartitionDirectoryNodeEntry::Leaf(PartitionDirectoryRecord {
                    key: first.clone(),
                    range: decode_range(&mut reader)?,
                })
            }
            PartitionDirectoryNodeKind::Internal => {
                let last = decode_compressed_key(&mut reader, previous_last.as_ref(), restart)?;
                let child = PartitionDirectoryChild {
                    first_key: first.clone(),
                    last_key: last.clone(),
                    child_offset: reader.u64()?,
                    child_bytes: reader.u32()?,
                    child_level: reader.u16()?,
                    entry_count: {
                        let reserved = reader.u16()?;
                        if reserved != 0 {
                            return Err(corrupt(
                                "partition-directory child reserved field is nonzero",
                            ));
                        }
                        reader.u64()?
                    },
                    record_count: reader.u64()?,
                    child_crc32: reader.u32()?,
                };
                let trailing = reader.u32()?;
                if trailing != 0
                    || child.first_key > child.last_key
                    || child.child_bytes == 0
                    || child.entry_count == 0
                    || child.record_count == 0
                    || child.child_level.checked_add(1) != Some(level)
                {
                    return Err(corrupt("partition-directory child is invalid"));
                }
                previous_last = Some(last);
                PartitionDirectoryNodeEntry::Internal(child)
            }
        };
        if entries
            .last()
            .is_some_and(|prior| entry_last(prior) >= entry_first(&entry))
        {
            return Err(corrupt(
                "partition-directory entries overlap or are unordered",
            ));
        }
        previous_first = Some(first);
        entries.push(entry);
    }
    reader.finish()?;
    Ok(entries)
}

fn encode_compressed_key(
    output: &mut Vec<u8>,
    key: &PartitionDirectoryKey,
    previous: Option<&PartitionDirectoryKey>,
    restart: bool,
) -> Result<()> {
    let tenant = key.tenant.as_str().as_bytes();
    let shared = if restart {
        0
    } else {
        common_prefix(
            previous.map_or(&[], |value| value.tenant.as_str().as_bytes()),
            tenant,
        )
    };
    put_u16(output, checked_u16(shared)?);
    put_u16(output, checked_u16(tenant.len() - shared)?);
    output.extend_from_slice(&tenant[shared..]);
    put_u32(output, key.partition_ordinal);
    Ok(())
}

fn decode_compressed_key(
    reader: &mut Reader<'_>,
    previous: Option<&PartitionDirectoryKey>,
    restart: bool,
) -> Result<PartitionDirectoryKey> {
    let shared = reader.u16()? as usize;
    let suffix = reader.u16()? as usize;
    if restart && shared != 0 {
        return Err(corrupt(
            "partition-directory restart key has a shared prefix",
        ));
    }
    let tenant_bytes = shared
        .checked_add(suffix)
        .ok_or_else(|| corrupt("partition-directory tenant length overflows"))?;
    if tenant_bytes > crate::config::MAX_STRING_BYTES {
        return Err(limit(
            "partition-directory decoded tenant exceeds its string limit",
        ));
    }
    let prior = previous.map_or(&[][..], |value| value.tenant.as_str().as_bytes());
    let prefix = prior
        .get(..shared)
        .ok_or_else(|| corrupt("partition-directory prefix exceeds the prior key"))?;
    let mut tenant = prefix.to_vec();
    tenant.extend_from_slice(reader.take(suffix)?);
    decode_key(&tenant, reader.u32()?)
}

fn encode_range(output: &mut Vec<u8>, range: PartitionRange) {
    put_u64(output, range.record_count);
    put_u64(output, range.fp32_offset);
    put_u64(output, range.fp32_bytes);
    put_u32(output, range.fp32_page_count);
    put_u32(output, range.fp32_first_page_crc32);
    put_u64(output, range.quant_offset);
    put_u64(output, range.quant_bytes);
    put_u32(output, range.quant_page_count);
    put_u32(output, range.quant_first_page_crc32);
}

fn decode_range(reader: &mut Reader<'_>) -> Result<PartitionRange> {
    let range = PartitionRange {
        record_count: reader.u64()?,
        fp32_offset: reader.u64()?,
        fp32_bytes: reader.u64()?,
        fp32_page_count: reader.u32()?,
        fp32_first_page_crc32: reader.u32()?,
        quant_offset: reader.u64()?,
        quant_bytes: reader.u64()?,
        quant_page_count: reader.u32()?,
        quant_first_page_crc32: reader.u32()?,
    };
    validate_range_shape(range)?;
    Ok(range)
}

fn validate_range_shape(range: PartitionRange) -> Result<()> {
    if range.record_count == 0
        || range.fp32_bytes == 0
        || range.fp32_page_count == 0
        || range.quant_bytes == 0
        || range.quant_page_count == 0
        || range.fp32_offset.checked_add(range.fp32_bytes).is_none()
        || range.quant_offset.checked_add(range.quant_bytes).is_none()
    {
        return Err(corrupt("partition-directory range shape is invalid"));
    }
    Ok(())
}

fn decode_restarts(bytes: &[u8], entries_bytes: usize, count: usize) -> Result<Vec<u32>> {
    if bytes.len()
        != count
            .checked_mul(4)
            .ok_or_else(|| corrupt("partition-directory restart length overflows"))?
    {
        return Err(corrupt(
            "partition-directory restart table length is invalid",
        ));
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
        return Err(corrupt("partition-directory restart table is invalid"));
    }
    Ok(values)
}

fn entry_first(entry: &PartitionDirectoryNodeEntry) -> &PartitionDirectoryKey {
    match entry {
        PartitionDirectoryNodeEntry::Leaf(value) => &value.key,
        PartitionDirectoryNodeEntry::Internal(value) => &value.first_key,
    }
}

fn entry_last(entry: &PartitionDirectoryNodeEntry) -> &PartitionDirectoryKey {
    match entry {
        PartitionDirectoryNodeEntry::Leaf(value) => &value.key,
        PartitionDirectoryNodeEntry::Internal(value) => &value.last_key,
    }
}

fn key_digest(key: &PartitionDirectoryKey) -> [u8; 32] {
    let mut hash = blake3::Hasher::new();
    hash.update(&(key.tenant.as_str().len() as u32).to_le_bytes());
    hash.update(key.tenant.as_str().as_bytes());
    hash.update(&key.partition_ordinal.to_le_bytes());
    *hash.finalize().as_bytes()
}

fn decode_full_key(
    reader: &mut Reader<'_>,
    tenant_bytes: usize,
    partition_ordinal: u32,
) -> Result<PartitionDirectoryKey> {
    let tenant = reader.take(tenant_bytes)?.to_vec();
    decode_key(&tenant, partition_ordinal)
}

fn decode_key(tenant: &[u8], partition_ordinal: u32) -> Result<PartitionDirectoryKey> {
    let tenant = std::str::from_utf8(tenant)
        .map_err(|_| corrupt("partition-directory tenant is not UTF-8"))?;
    let key = PartitionDirectoryKey::new(
        TenantId::parse(tenant).map_err(|_| corrupt("partition-directory tenant is invalid"))?,
        partition_ordinal,
    );
    key.validate()?;
    Ok(key)
}

fn validate_node_limit(maximum_node_bytes: usize) -> Result<()> {
    if !(16 * 1024..=4 * 1024 * 1024).contains(&maximum_node_bytes) {
        return Err(limit(
            "partition-directory node byte limit is outside the supported range",
        ));
    }
    Ok(())
}

fn header_crc(bytes: &[u8]) -> Result<u32> {
    if bytes.len() < HEADER_CRC_OFFSET + 4 {
        return Err(corrupt("partition-directory header is truncated"));
    }
    let mut copy = bytes.to_vec();
    copy[HEADER_CRC_OFFSET..HEADER_CRC_OFFSET + 4].fill(0);
    Ok(checksum::hash(&copy))
}

fn decode_kind(value: u16) -> Result<PartitionDirectoryNodeKind> {
    match value {
        0 => Ok(PartitionDirectoryNodeKind::Leaf),
        1 => Ok(PartitionDirectoryNodeKind::Internal),
        _ => Err(corrupt("partition-directory node kind is invalid")),
    }
}

fn common_prefix(left: &[u8], right: &[u8]) -> usize {
    left.iter()
        .zip(right)
        .take_while(|(left, right)| left == right)
        .count()
}

fn checked_u16(value: usize) -> Result<u16> {
    u16::try_from(value).map_err(|_| limit("partition-directory value exceeds u16"))
}
fn checked_u32(value: usize) -> Result<u32> {
    u32::try_from(value).map_err(|_| limit("partition-directory value exceeds u32"))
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
            .ok_or_else(|| corrupt("partition-directory offset overflows"))?;
        let value = self
            .bytes
            .get(self.position..end)
            .ok_or_else(|| corrupt("partition-directory node is truncated"))?;
        self.position = end;
        Ok(value)
    }
    fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
        self.take(N)?
            .try_into()
            .map_err(|_| corrupt("partition-directory node array is truncated"))
    }
    fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_le_bytes(self.array()?))
    }
    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.array()?))
    }
    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.array()?))
    }
    fn finish(self) -> Result<()> {
        if self.position == self.bytes.len() {
            Ok(())
        } else {
            Err(corrupt(
                "partition-directory entry payload has trailing bytes",
            ))
        }
    }
}
