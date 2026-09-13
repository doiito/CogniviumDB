use std::sync::Arc;

use cognivium_common::{ResourceBudget, Result, checksum};
use cognivium_index_api::ArtifactByteSource;

use crate::config::{MAX_COLLISION_LEAVES, MAX_STRING_BYTES, MAX_TOP_BYTES, PagedFullTextConfig};
use crate::metrics::PagedFullTextMetrics;

use super::bytes::{
    SliceReader, key_digest, overwrite_u32, put_u16, put_u32, put_u64, read_source, read_source_vec,
};
use super::{ReadBudget, corrupt, incompatible, limit};

const MAGIC: &[u8; 8] = b"CGFTDIR1";
pub(super) const BRANCH_MAGIC: &[u8; 8] = b"CGFTBRN1";
const LEAF_MAGIC: &[u8; 8] = b"CGFTLEF1";
const MAJOR: u16 = 1;
const MINOR: u16 = 0;
pub(super) const HEADER_BYTES: usize = 128;
pub(super) const NODE_HEADER_BYTES: usize = 96;
pub(super) const ROUTE_BYTES: usize = 88;
const ENTRY_FIXED_BYTES: usize = 88;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum EntryKind {
    Tenant = 1,
    Term = 2,
    Document = 3,
}

impl EntryKind {
    pub(crate) fn decode(value: u8) -> Result<Self> {
        match value {
            1 => Ok(Self::Tenant),
            2 => Ok(Self::Term),
            3 => Ok(Self::Document),
            _ => Err(corrupt("directory entry kind is invalid")),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct EntryKey {
    pub(crate) kind: EntryKind,
    pub(crate) tenant: String,
    pub(crate) value: String,
}

impl EntryKey {
    pub(crate) fn tenant(tenant: &str) -> Self {
        Self {
            kind: EntryKind::Tenant,
            tenant: tenant.to_owned(),
            value: String::new(),
        }
    }

    pub(crate) fn term(tenant: &str, term: &str) -> Self {
        Self {
            kind: EntryKind::Term,
            tenant: tenant.to_owned(),
            value: term.to_owned(),
        }
    }

    pub(crate) fn document(tenant: &str, id: &str) -> Self {
        Self {
            kind: EntryKind::Document,
            tenant: tenant.to_owned(),
            value: id.to_owned(),
        }
    }

    pub(crate) fn digest(&self) -> [u8; 32] {
        key_digest(self.kind as u8, &self.tenant, &self.value)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DirectoryEntry {
    pub(crate) key: EntryKey,
    pub(crate) data_start: u64,
    pub(crate) data_end: u64,
    pub(crate) page_count: u32,
    pub(crate) record_count: u64,
    pub(crate) auxiliary_one: u64,
    pub(crate) auxiliary_two: u64,
}

#[derive(Debug, Clone, Copy)]
pub(super) struct Route {
    first: [u8; 32],
    last: [u8; 32],
    offset: u64,
    bytes: u32,
    count: u32,
    crc32: u32,
}

#[derive(Debug)]
pub(crate) struct DirectoryIndex {
    source: Arc<dyn ArtifactByteSource>,
    top: Vec<Route>,
    leaf_start: u64,
    file_bytes: u64,
    entry_count: u64,
    leaf_count: u64,
    leaf_bytes_limit: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DirectoryScrubReport {
    pub(crate) checked_entries: u64,
    pub(crate) checked_bytes: u64,
}

#[derive(Debug)]
pub(super) struct EncodedNode {
    pub(super) bytes: Vec<u8>,
    pub(super) first: [u8; 32],
    pub(super) last: [u8; 32],
    pub(super) count: u32,
}

pub(crate) fn build_directory(
    mut entries: Vec<DirectoryEntry>,
    config: &PagedFullTextConfig,
) -> Result<Vec<u8>> {
    for entry in &entries {
        validate_entry(entry)?;
    }
    entries.sort_by(|left, right| {
        left.key
            .digest()
            .cmp(&right.key.digest())
            .then_with(|| left.key.cmp(&right.key))
    });
    if entries.windows(2).any(|pair| pair[0].key == pair[1].key) {
        return Err(corrupt("directory contains a duplicate logical key"));
    }
    if entries.is_empty() {
        return encode_header(
            0,
            0,
            0,
            0,
            0,
            0,
            HEADER_BYTES as u64,
            config.directory_leaf_bytes,
            checksum::hash(&[]),
        );
    }
    let leaves = encode_leaves(&entries, config.directory_leaf_bytes)?;
    let leaves_per_branch = config
        .directory_leaf_bytes
        .saturating_sub(NODE_HEADER_BYTES)
        .checked_div(ROUTE_BYTES)
        .filter(|count| *count != 0)
        .ok_or_else(|| limit("directory branch cannot hold a route"))?;
    let branch_count = leaves.len().max(1).div_ceil(leaves_per_branch);
    let top_bytes = branch_count
        .checked_mul(ROUTE_BYTES)
        .ok_or_else(|| limit("directory top byte count overflow"))?;
    if top_bytes > MAX_TOP_BYTES {
        return Err(limit("directory top exceeds its resident hard limit"));
    }
    let branch_bytes = leaves
        .chunks(leaves_per_branch)
        .try_fold(0_usize, |total, chunk| {
            total
                .checked_add(NODE_HEADER_BYTES + chunk.len() * ROUTE_BYTES)
                .ok_or_else(|| limit("directory branch bytes overflow"))
        })?;
    let leaf_bytes = leaves.iter().try_fold(0_usize, |total, leaf| {
        total
            .checked_add(leaf.bytes.len())
            .ok_or_else(|| limit("directory leaf bytes overflow"))
    })?;
    let branch_start = HEADER_BYTES
        .checked_add(top_bytes)
        .ok_or_else(|| limit("directory branch offset overflow"))?;
    let leaf_start = branch_start
        .checked_add(branch_bytes)
        .ok_or_else(|| limit("directory leaf offset overflow"))?;
    let file_bytes = leaf_start
        .checked_add(leaf_bytes)
        .ok_or_else(|| limit("directory file bytes overflow"))?;

    let mut leaf_routes = Vec::with_capacity(leaves.len());
    let mut offset = leaf_start as u64;
    for leaf in &leaves {
        leaf_routes.push(route_for(leaf, offset)?);
        offset = offset
            .checked_add(leaf.bytes.len() as u64)
            .ok_or_else(|| limit("directory leaf range overflow"))?;
    }
    if offset != file_bytes as u64 {
        return Err(corrupt("directory leaf layout disagrees with its plan"));
    }

    let mut branches = Vec::with_capacity(branch_count);
    for chunk in leaf_routes.chunks(leaves_per_branch) {
        branches.push(encode_route_node(BRANCH_MAGIC, chunk)?);
    }
    let mut top = Vec::with_capacity(top_bytes);
    let mut branch_offset = branch_start as u64;
    for branch in &branches {
        encode_route(&mut top, route_for(branch, branch_offset)?)?;
        branch_offset = branch_offset
            .checked_add(branch.bytes.len() as u64)
            .ok_or_else(|| limit("directory branch range overflow"))?;
    }
    if branch_offset != leaf_start as u64 || top.len() != top_bytes {
        return Err(corrupt("directory branch layout disagrees with its plan"));
    }
    let mut output = encode_header(
        entries.len() as u64,
        leaves.len() as u64,
        branches.len() as u64,
        top.len() as u64,
        branch_bytes as u64,
        leaf_bytes as u64,
        file_bytes as u64,
        config.directory_leaf_bytes,
        checksum::hash(&top),
    )?;
    output.extend_from_slice(&top);
    for branch in branches {
        output.extend_from_slice(&branch.bytes);
    }
    for leaf in leaves {
        output.extend_from_slice(&leaf.bytes);
    }
    if output.len() != file_bytes {
        return Err(corrupt(
            "directory emitted byte count disagrees with its header",
        ));
    }
    Ok(output)
}

pub(crate) fn maximum_directory_bytes(
    entries: &[DirectoryEntry],
    config: &PagedFullTextConfig,
) -> Result<u64> {
    let payload = entries.iter().try_fold(0_usize, |total, entry| {
        total
            .checked_add(entry_bytes(entry)?)
            .and_then(|bytes| bytes.checked_add(NODE_HEADER_BYTES + 2 * ROUTE_BYTES))
            .ok_or_else(|| limit("maximum directory bytes overflow"))
    })?;
    u64::try_from(HEADER_BYTES)
        .ok()
        .and_then(|header| header.checked_add(payload as u64))
        .and_then(|bytes| bytes.checked_add(MAX_TOP_BYTES as u64))
        .filter(|_| config.directory_leaf_bytes != 0)
        .ok_or_else(|| limit("maximum directory bytes overflow"))
}

pub(crate) fn inspect_root_memory(
    source: &dyn ArtifactByteSource,
    config: &PagedFullTextConfig,
) -> Result<u64> {
    let bytes = read_source::<HEADER_BYTES>(source, 0)?;
    let shape = parse_header(&bytes, source.len(), config)?;
    let routes = shape
        .branch_count
        .checked_mul(std::mem::size_of::<Route>() as u64)
        .ok_or_else(|| limit("directory root memory overflow"))?;
    (HEADER_BYTES as u64)
        .checked_add(routes)
        .ok_or_else(|| limit("directory root memory overflow"))
}

impl DirectoryIndex {
    pub(crate) fn open(
        source: Arc<dyn ArtifactByteSource>,
        config: &PagedFullTextConfig,
    ) -> Result<Self> {
        let bytes = read_source::<HEADER_BYTES>(source.as_ref(), 0)?;
        let shape = parse_header(&bytes, source.len(), config)?;
        let top_bytes = usize::try_from(shape.top_bytes)
            .map_err(|_| limit("directory top exceeds address space"))?;
        let top_raw = read_source_vec(source.as_ref(), HEADER_BYTES as u64, top_bytes)?;
        if checksum::hash(&top_raw) != shape.top_crc32 {
            return Err(corrupt("directory top checksum is invalid"));
        }
        let top = parse_routes(
            &top_raw,
            shape.branch_count,
            shape.branch_start,
            shape.branch_end,
            true,
        )?;
        Ok(Self {
            source,
            top,
            leaf_start: shape.leaf_start,
            file_bytes: shape.file_bytes,
            entry_count: shape.entry_count,
            leaf_count: shape.leaf_count,
            leaf_bytes_limit: config.directory_leaf_bytes,
        })
    }

    pub(crate) fn lookup(
        &self,
        key: &EntryKey,
        budget: &mut ReadBudget<'_>,
        metrics: &PagedFullTextMetrics,
    ) -> Result<Option<DirectoryEntry>> {
        let digest = key.digest();
        let top_matches = matching_routes(&self.top, &digest);
        if top_matches.len() > MAX_COLLISION_LEAVES {
            return Err(corrupt("directory digest collision fanout exceeds limit"));
        }
        for top in top_matches {
            let branch = self.read_node(top, BRANCH_MAGIC, budget, metrics)?;
            let routes = parse_routes(
                &branch,
                u64::from(top.count),
                self.leaf_start,
                self.file_bytes,
                false,
            )?;
            let leaf_matches = matching_routes(&routes, &digest);
            if leaf_matches.len() > MAX_COLLISION_LEAVES {
                return Err(corrupt("directory leaf collision fanout exceeds limit"));
            }
            for leaf in leaf_matches {
                let bytes = self.read_node(leaf, LEAF_MAGIC, budget, metrics)?;
                if let Some(entry) = parse_leaf_entries(&bytes, leaf.count, key)? {
                    return Ok(Some(entry));
                }
            }
        }
        Ok(None)
    }

    pub(crate) fn root_memory_bytes(&self) -> u64 {
        (HEADER_BYTES + self.top.capacity() * std::mem::size_of::<Route>()) as u64
    }

    pub(crate) const fn entry_count(&self) -> u64 {
        self.entry_count
    }

    pub(crate) const fn file_bytes(&self) -> u64 {
        self.file_bytes
    }

    pub(crate) fn scrub(
        &self,
        caller: &mut ResourceBudget,
        metrics: &PagedFullTextMetrics,
        mut visitor: impl FnMut(&DirectoryEntry) -> Result<()>,
    ) -> Result<DirectoryScrubReport> {
        if self.top.is_empty() {
            if self.entry_count != 0 || self.leaf_count != 0 || self.leaf_start != self.file_bytes {
                return Err(corrupt("empty directory physical shape is invalid"));
            }
            return Ok(DirectoryScrubReport {
                checked_entries: 0,
                checked_bytes: 0,
            });
        }

        let mut budget = ReadBudget::new(caller, u64::MAX);
        let mut declared_leaves = blake3::Hasher::new();
        let mut expected_leaf_offset = self.leaf_start;
        let mut previous_leaf_last = None;
        let mut leaf_count = 0_u64;
        let mut checked_bytes = 0_u64;
        for branch in &self.top {
            budget.check_deadline()?;
            let payload = self.read_node(branch, BRANCH_MAGIC, &mut budget, metrics)?;
            checked_bytes = checked_bytes
                .checked_add(u64::from(branch.bytes))
                .ok_or_else(|| corrupt("directory scrub byte count overflows"))?;
            let routes = parse_routes(
                &payload,
                u64::from(branch.count),
                self.leaf_start,
                self.file_bytes,
                false,
            )?;
            for route in routes {
                if route.offset != expected_leaf_offset
                    || previous_leaf_last.is_some_and(|last| last >= route.first)
                {
                    return Err(corrupt("directory leaf routes are not globally canonical"));
                }
                hash_route(&mut declared_leaves, &route);
                expected_leaf_offset = route
                    .offset
                    .checked_add(u64::from(route.bytes))
                    .ok_or_else(|| corrupt("directory leaf route range overflows"))?;
                previous_leaf_last = Some(route.last);
                leaf_count = leaf_count
                    .checked_add(1)
                    .ok_or_else(|| corrupt("directory leaf count overflows"))?;
            }
        }
        if expected_leaf_offset != self.file_bytes || leaf_count != self.leaf_count {
            return Err(corrupt(
                "directory leaf routes do not cover the leaf region",
            ));
        }

        let mut observed_leaves = blake3::Hasher::new();
        let mut offset = self.leaf_start;
        let mut observed_entries = 0_u64;
        let mut observed_leaf_count = 0_u64;
        let mut observed_last = None;
        while offset < self.file_bytes {
            budget.check_deadline()?;
            budget.consume_io(NODE_HEADER_BYTES as u64)?;
            let header = read_source_vec(self.source.as_ref(), offset, NODE_HEADER_BYTES)?;
            metrics.directory_read(NODE_HEADER_BYTES);
            let payload_bytes = node_payload_bytes(&header, LEAF_MAGIC)?;
            let node_bytes = NODE_HEADER_BYTES
                .checked_add(payload_bytes)
                .ok_or_else(|| corrupt("directory leaf span overflows"))?;
            if node_bytes > self.leaf_bytes_limit.saturating_add(NODE_HEADER_BYTES) {
                return Err(corrupt("directory leaf exceeds configured byte limit"));
            }
            let payload_offset = offset
                .checked_add(NODE_HEADER_BYTES as u64)
                .ok_or_else(|| corrupt("directory leaf payload offset overflows"))?;
            budget.consume_io(payload_bytes as u64)?;
            let payload = read_source_vec(self.source.as_ref(), payload_offset, payload_bytes)?;
            metrics.directory_read(payload_bytes);
            let mut node = header;
            node.extend_from_slice(&payload);
            let route = physical_route(&node, LEAF_MAGIC, offset)?;
            let range = visit_leaf_entries(&payload, route.count, |_, entry| visitor(entry))?;
            if range.first != route.first
                || range.last != route.last
                || observed_last.is_some_and(|last| last >= range.first)
            {
                return Err(corrupt("directory leaf fences disagree with its entries"));
            }
            observed_last = Some(range.last);
            hash_route(&mut observed_leaves, &route);
            observed_entries = observed_entries
                .checked_add(u64::from(route.count))
                .ok_or_else(|| corrupt("directory entry count overflows"))?;
            observed_leaf_count = observed_leaf_count
                .checked_add(1)
                .ok_or_else(|| corrupt("directory leaf count overflows"))?;
            checked_bytes = checked_bytes
                .checked_add(u64::from(route.bytes))
                .ok_or_else(|| corrupt("directory scrub byte count overflows"))?;
            offset = offset
                .checked_add(u64::from(route.bytes))
                .ok_or_else(|| corrupt("directory leaf offset overflows"))?;
        }
        if offset != self.file_bytes
            || observed_entries != self.entry_count
            || observed_leaf_count != self.leaf_count
            || declared_leaves.finalize() != observed_leaves.finalize()
        {
            return Err(corrupt(
                "directory physical leaves disagree with their routes",
            ));
        }
        Ok(DirectoryScrubReport {
            checked_entries: observed_entries,
            checked_bytes,
        })
    }

    fn read_node(
        &self,
        route: &Route,
        magic: &[u8; 8],
        budget: &mut ReadBudget<'_>,
        metrics: &PagedFullTextMetrics,
    ) -> Result<Vec<u8>> {
        let bytes = route.bytes as usize;
        if bytes > self.leaf_bytes_limit.saturating_add(NODE_HEADER_BYTES) {
            return Err(corrupt("directory node exceeds configured byte limit"));
        }
        budget.consume_io(u64::from(route.bytes))?;
        let value = read_source_vec(self.source.as_ref(), route.offset, bytes)?;
        metrics.directory_read(bytes);
        if checksum::hash(&value) != route.crc32 {
            return Err(corrupt("directory node checksum is invalid"));
        }
        validate_node(&value, magic, route)?;
        Ok(value[NODE_HEADER_BYTES..].to_vec())
    }
}

#[derive(Debug, Clone, Copy)]
struct HeaderShape {
    entry_count: u64,
    leaf_count: u64,
    branch_count: u64,
    top_bytes: u64,
    branch_start: u64,
    branch_end: u64,
    leaf_start: u64,
    file_bytes: u64,
    top_crc32: u32,
}

fn parse_header(
    bytes: &[u8; HEADER_BYTES],
    file_length: u64,
    config: &PagedFullTextConfig,
) -> Result<HeaderShape> {
    if bytes[..8] != MAGIC[..] {
        return Err(corrupt("directory magic is invalid"));
    }
    let mut reader = SliceReader::new(&bytes[8..88]);
    let major = reader.u16()?;
    let minor = reader.u16()?;
    let header_bytes = reader.u32()?;
    let entry_count = reader.u64()?;
    let leaf_count = reader.u64()?;
    let branch_count = reader.u64()?;
    let top_bytes = reader.u64()?;
    let branch_bytes = reader.u64()?;
    let leaf_bytes = reader.u64()?;
    let declared_file_bytes = reader.u64()?;
    let leaf_target = reader.u32()?;
    let route_bytes = reader.u32()?;
    let top_crc32 = reader.u32()?;
    let header_crc32 = reader.u32()?;
    reader.finish()?;
    if major != MAJOR {
        return Err(incompatible("directory major version is unsupported"));
    }
    let calculated_header_crc = header_crc(bytes)?;
    let branch_start = (HEADER_BYTES as u64)
        .checked_add(top_bytes)
        .ok_or_else(|| corrupt("directory branch offset overflow"))?;
    let branch_end = branch_start
        .checked_add(branch_bytes)
        .ok_or_else(|| corrupt("directory branch range overflow"))?;
    let file_bytes = branch_end
        .checked_add(leaf_bytes)
        .ok_or_else(|| corrupt("directory file range overflow"))?;
    if minor != MINOR
        || header_bytes as usize != HEADER_BYTES
        || (entry_count == 0) != (branch_count == 0 && leaf_count == 0)
        || (entry_count != 0 && (branch_count == 0 || leaf_count == 0))
        || top_bytes != branch_count.saturating_mul(ROUTE_BYTES as u64)
        || top_bytes > MAX_TOP_BYTES as u64
        || leaf_target as usize != config.directory_leaf_bytes
        || route_bytes as usize != ROUTE_BYTES
        || declared_file_bytes != file_bytes
        || file_bytes != file_length
        || header_crc32 != calculated_header_crc
    {
        return Err(corrupt("directory header shape or checksum is invalid"));
    }
    Ok(HeaderShape {
        entry_count,
        leaf_count,
        branch_count,
        top_bytes,
        branch_start,
        branch_end,
        leaf_start: branch_end,
        file_bytes,
        top_crc32,
    })
}

#[allow(clippy::too_many_arguments)]
pub(super) fn encode_header(
    entry_count: u64,
    leaf_count: u64,
    branch_count: u64,
    top_bytes: u64,
    branch_bytes: u64,
    leaf_bytes: u64,
    file_bytes: u64,
    leaf_target: usize,
    top_crc32: u32,
) -> Result<Vec<u8>> {
    let mut bytes = Vec::with_capacity(HEADER_BYTES);
    bytes.extend_from_slice(MAGIC);
    put_u16(&mut bytes, MAJOR);
    put_u16(&mut bytes, MINOR);
    put_u32(&mut bytes, HEADER_BYTES as u32);
    put_u64(&mut bytes, entry_count);
    put_u64(&mut bytes, leaf_count);
    put_u64(&mut bytes, branch_count);
    put_u64(&mut bytes, top_bytes);
    put_u64(&mut bytes, branch_bytes);
    put_u64(&mut bytes, leaf_bytes);
    put_u64(&mut bytes, file_bytes);
    put_u32(&mut bytes, leaf_target as u32);
    put_u32(&mut bytes, ROUTE_BYTES as u32);
    put_u32(&mut bytes, top_crc32);
    put_u32(&mut bytes, 0);
    bytes.resize(HEADER_BYTES, 0);
    let crc = header_crc(&bytes)?;
    overwrite_u32(&mut bytes, 84, crc)?;
    Ok(bytes)
}

fn header_crc(bytes: &[u8]) -> Result<u32> {
    if bytes.len() != HEADER_BYTES {
        return Err(corrupt("directory header length is invalid"));
    }
    let mut hasher = checksum::Hasher::new();
    hasher.update(&bytes[..84]);
    hasher.update(&[0; 4]);
    hasher.update(&bytes[88..]);
    Ok(hasher.finalize())
}

fn encode_leaves(entries: &[DirectoryEntry], target: usize) -> Result<Vec<EncodedNode>> {
    if entries.is_empty() {
        return Ok(vec![encode_leaf(&[])?]);
    }
    let mut output = Vec::new();
    let mut start = 0;
    let mut payload_bytes = 0_usize;
    for end in 0..entries.len() {
        let bytes = entry_bytes(&entries[end])?;
        let next = payload_bytes
            .checked_add(bytes)
            .ok_or_else(|| limit("directory leaf payload overflow"))?;
        if end > start
            && NODE_HEADER_BYTES.saturating_add(next) > target
            && entries[end - 1].key.digest() != entries[end].key.digest()
        {
            output.push(encode_leaf(&entries[start..end])?);
            start = end;
            payload_bytes = bytes;
        } else {
            payload_bytes = next;
        }
        if NODE_HEADER_BYTES.saturating_add(payload_bytes) > target {
            return Err(limit("single directory entry exceeds leaf byte limit"));
        }
    }
    output.push(encode_leaf(&entries[start..])?);
    Ok(output)
}

pub(super) fn encode_leaf(entries: &[DirectoryEntry]) -> Result<EncodedNode> {
    let mut payload = Vec::new();
    for entry in entries {
        encode_entry(&mut payload, entry)?;
    }
    let first = entries.first().map_or([0; 32], |entry| entry.key.digest());
    let last = entries.last().map_or([0; 32], |entry| entry.key.digest());
    encode_node(LEAF_MAGIC, &payload, first, last, entries.len())
}

pub(super) fn encode_route_node(magic: &[u8; 8], routes: &[Route]) -> Result<EncodedNode> {
    let mut payload = Vec::with_capacity(routes.len() * ROUTE_BYTES);
    for route in routes {
        encode_route(&mut payload, *route)?;
    }
    let first = routes.first().map_or([0; 32], |route| route.first);
    let last = routes.last().map_or([0; 32], |route| route.last);
    encode_node(magic, &payload, first, last, routes.len())
}

fn encode_node(
    magic: &[u8; 8],
    payload: &[u8],
    first: [u8; 32],
    last: [u8; 32],
    count: usize,
) -> Result<EncodedNode> {
    let count = u32::try_from(count).map_err(|_| limit("directory node count exceeds u32"))?;
    let mut bytes = Vec::with_capacity(NODE_HEADER_BYTES + payload.len());
    bytes.extend_from_slice(magic);
    put_u16(&mut bytes, MAJOR);
    put_u16(&mut bytes, MINOR);
    put_u32(&mut bytes, NODE_HEADER_BYTES as u32);
    put_u32(&mut bytes, count);
    put_u32(&mut bytes, payload.len() as u32);
    bytes.extend_from_slice(&first);
    bytes.extend_from_slice(&last);
    put_u32(&mut bytes, checksum::hash(payload));
    put_u32(&mut bytes, 0);
    let crc = node_header_crc(&bytes)?;
    overwrite_u32(&mut bytes, 92, crc)?;
    bytes.extend_from_slice(payload);
    Ok(EncodedNode {
        bytes,
        first,
        last,
        count,
    })
}

fn validate_node(bytes: &[u8], magic: &[u8; 8], route: &Route) -> Result<()> {
    if bytes.len() < NODE_HEADER_BYTES || bytes[..8] != magic[..] {
        return Err(corrupt("directory node magic or length is invalid"));
    }
    let mut reader = SliceReader::new(&bytes[8..NODE_HEADER_BYTES]);
    let major = reader.u16()?;
    let minor = reader.u16()?;
    let header_bytes = reader.u32()?;
    let count = reader.u32()?;
    let payload_bytes = reader.u32()? as usize;
    let first: [u8; 32] = reader
        .take(32)?
        .try_into()
        .map_err(|_| corrupt("first fence"))?;
    let last: [u8; 32] = reader
        .take(32)?
        .try_into()
        .map_err(|_| corrupt("last fence"))?;
    let payload_crc = reader.u32()?;
    let header_crc = reader.u32()?;
    reader.finish()?;
    let payload = &bytes[NODE_HEADER_BYTES..];
    if major != MAJOR
        || minor != MINOR
        || header_bytes as usize != NODE_HEADER_BYTES
        || count != route.count
        || payload_bytes != payload.len()
        || first != route.first
        || last != route.last
        || payload_crc != checksum::hash(payload)
        || header_crc != node_header_crc(&bytes[..NODE_HEADER_BYTES])?
    {
        return Err(corrupt("directory node header or payload is invalid"));
    }
    Ok(())
}

fn node_header_crc(bytes: &[u8]) -> Result<u32> {
    if bytes.len() != NODE_HEADER_BYTES {
        return Err(corrupt("directory node header length is invalid"));
    }
    let mut hasher = checksum::Hasher::new();
    hasher.update(&bytes[..92]);
    hasher.update(&[0; 4]);
    Ok(hasher.finalize())
}

pub(super) fn route_for(node: &EncodedNode, offset: u64) -> Result<Route> {
    Ok(Route {
        first: node.first,
        last: node.last,
        offset,
        bytes: u32::try_from(node.bytes.len())
            .map_err(|_| limit("directory node bytes exceed u32"))?,
        count: node.count,
        crc32: checksum::hash(&node.bytes),
    })
}

pub(super) fn encode_route(output: &mut Vec<u8>, route: Route) -> Result<()> {
    output.extend_from_slice(&route.first);
    output.extend_from_slice(&route.last);
    put_u64(output, route.offset);
    put_u32(output, route.bytes);
    put_u32(output, route.count);
    put_u32(output, route.crc32);
    put_u32(output, 0);
    Ok(())
}

fn parse_routes(
    bytes: &[u8],
    count: u64,
    start: u64,
    end: u64,
    cover_region: bool,
) -> Result<Vec<Route>> {
    let count = usize::try_from(count).map_err(|_| limit("route count exceeds address space"))?;
    if bytes.len() != count.saturating_mul(ROUTE_BYTES) {
        return Err(corrupt("route payload length is invalid"));
    }
    let mut reader = SliceReader::new(bytes);
    let mut output = Vec::with_capacity(count);
    let mut expected_offset = None;
    for _ in 0..count {
        let first = reader
            .take(32)?
            .try_into()
            .map_err(|_| corrupt("route first fence"))?;
        let last = reader
            .take(32)?
            .try_into()
            .map_err(|_| corrupt("route last fence"))?;
        let offset = reader.u64()?;
        let bytes = reader.u32()?;
        let entry_count = reader.u32()?;
        let crc32 = reader.u32()?;
        let reserved = reader.u32()?;
        let next = offset
            .checked_add(u64::from(bytes))
            .ok_or_else(|| corrupt("route range overflow"))?;
        if first > last
            || bytes as usize <= NODE_HEADER_BYTES
            || entry_count == 0
            || reserved != 0
            || offset < start
            || expected_offset.is_some_and(|expected| offset != expected)
            || next > end
            || output
                .last()
                .is_some_and(|previous: &Route| previous.last >= first)
        {
            return Err(corrupt("directory routes are not canonical"));
        }
        output.push(Route {
            first,
            last,
            offset,
            bytes,
            count: entry_count,
            crc32,
        });
        expected_offset = Some(next);
    }
    reader.finish()?;
    let coverage_invalid = if output.is_empty() {
        start != end
    } else {
        output.first().map(|route| route.offset) != Some(start) || expected_offset != Some(end)
    };
    if cover_region && coverage_invalid {
        return Err(corrupt("directory routes do not cover their region"));
    }
    Ok(output)
}

fn matching_routes<'a>(routes: &'a [Route], digest: &[u8; 32]) -> Vec<&'a Route> {
    routes
        .iter()
        .filter(|route| route.first <= *digest && *digest <= route.last)
        .collect()
}

pub(super) fn entry_bytes(entry: &DirectoryEntry) -> Result<usize> {
    ENTRY_FIXED_BYTES
        .checked_add(entry.key.tenant.len())
        .and_then(|bytes| bytes.checked_add(entry.key.value.len()))
        .ok_or_else(|| limit("directory entry bytes overflow"))
}

fn encode_entry(output: &mut Vec<u8>, entry: &DirectoryEntry) -> Result<()> {
    output.extend_from_slice(&entry.key.digest());
    output.push(entry.key.kind as u8);
    output.push(0);
    put_u16(output, entry.key.tenant.len() as u16);
    put_u16(output, entry.key.value.len() as u16);
    put_u16(output, 0);
    put_u64(output, entry.data_start);
    put_u64(output, entry.data_end);
    put_u32(output, entry.page_count);
    put_u32(output, 0);
    put_u64(output, entry.record_count);
    put_u64(output, entry.auxiliary_one);
    put_u64(output, entry.auxiliary_two);
    output.extend_from_slice(entry.key.tenant.as_bytes());
    output.extend_from_slice(entry.key.value.as_bytes());
    Ok(())
}

fn parse_leaf_entries(
    bytes: &[u8],
    count: u32,
    expected: &EntryKey,
) -> Result<Option<DirectoryEntry>> {
    let expected_digest = expected.digest();
    let mut found = None;
    visit_leaf_entries(bytes, count, |digest, entry| {
        if digest == expected_digest && entry.key == *expected {
            found = Some(entry.clone());
        }
        Ok(())
    })?;
    Ok(found)
}

#[derive(Debug, Clone, Copy)]
struct LeafEntryRange {
    first: [u8; 32],
    last: [u8; 32],
}

fn visit_leaf_entries(
    bytes: &[u8],
    count: u32,
    mut visitor: impl FnMut([u8; 32], &DirectoryEntry) -> Result<()>,
) -> Result<LeafEntryRange> {
    if count == 0 {
        return Err(corrupt("directory leaf entry count is zero"));
    }
    let mut reader = SliceReader::new(bytes);
    let mut previous: Option<([u8; 32], EntryKey)> = None;
    let mut first = None;
    let mut last = None;
    for _ in 0..count {
        let digest = reader
            .take(32)?
            .try_into()
            .map_err(|_| corrupt("entry digest"))?;
        let kind = EntryKind::decode(reader.u8()?)?;
        if reader.u8()? != 0 {
            return Err(corrupt("directory entry reserved byte is non-zero"));
        }
        let tenant_bytes = usize::from(reader.u16()?);
        let value_bytes = usize::from(reader.u16()?);
        if reader.u16()? != 0 {
            return Err(corrupt("directory entry reserved field is non-zero"));
        }
        let data_start = reader.u64()?;
        let data_end = reader.u64()?;
        let page_count = reader.u32()?;
        if reader.u32()? != 0 {
            return Err(corrupt("directory entry reserved field is non-zero"));
        }
        let record_count = reader.u64()?;
        let auxiliary_one = reader.u64()?;
        let auxiliary_two = reader.u64()?;
        let tenant = std::str::from_utf8(reader.take(tenant_bytes)?)
            .map_err(|_| corrupt("directory tenant is not UTF-8"))?
            .to_owned();
        let value = std::str::from_utf8(reader.take(value_bytes)?)
            .map_err(|_| corrupt("directory value is not UTF-8"))?
            .to_owned();
        let key = EntryKey {
            kind,
            tenant,
            value,
        };
        let entry = DirectoryEntry {
            key: key.clone(),
            data_start,
            data_end,
            page_count,
            record_count,
            auxiliary_one,
            auxiliary_two,
        };
        validate_entry(&entry)?;
        if digest != key.digest()
            || previous
                .as_ref()
                .is_some_and(|prior| (prior.0, &prior.1) >= (digest, &key))
        {
            return Err(corrupt("directory leaf entries are not canonical"));
        }
        visitor(digest, &entry)?;
        first.get_or_insert(digest);
        last = Some(digest);
        previous = Some((digest, key));
    }
    reader.finish()?;
    Ok(LeafEntryRange {
        first: first.ok_or_else(|| corrupt("directory leaf is empty"))?,
        last: last.ok_or_else(|| corrupt("directory leaf is empty"))?,
    })
}

fn node_payload_bytes(header: &[u8], magic: &[u8; 8]) -> Result<usize> {
    if header.len() != NODE_HEADER_BYTES || header[..8] != magic[..] {
        return Err(corrupt("directory node prefix is invalid"));
    }
    let bytes: [u8; 4] = header[20..24]
        .try_into()
        .map_err(|_| corrupt("directory node payload length is invalid"))?;
    Ok(u32::from_le_bytes(bytes) as usize)
}

fn physical_route(bytes: &[u8], magic: &[u8; 8], offset: u64) -> Result<Route> {
    if bytes.len() < NODE_HEADER_BYTES || bytes[..8] != magic[..] {
        return Err(corrupt("directory physical node is invalid"));
    }
    let mut reader = SliceReader::new(&bytes[8..NODE_HEADER_BYTES]);
    let major = reader.u16()?;
    let minor = reader.u16()?;
    let header_bytes = reader.u32()?;
    let count = reader.u32()?;
    let payload_bytes = reader.u32()? as usize;
    let first = reader
        .take(32)?
        .try_into()
        .map_err(|_| corrupt("directory physical first fence is invalid"))?;
    let last = reader
        .take(32)?
        .try_into()
        .map_err(|_| corrupt("directory physical last fence is invalid"))?;
    let _payload_crc = reader.u32()?;
    let _header_crc = reader.u32()?;
    reader.finish()?;
    if major != MAJOR
        || minor != MINOR
        || header_bytes as usize != NODE_HEADER_BYTES
        || count == 0
        || first > last
        || payload_bytes != bytes.len().saturating_sub(NODE_HEADER_BYTES)
    {
        return Err(corrupt("directory physical node shape is invalid"));
    }
    let route = Route {
        first,
        last,
        offset,
        bytes: u32::try_from(bytes.len())
            .map_err(|_| corrupt("directory physical node exceeds u32"))?,
        count,
        crc32: checksum::hash(bytes),
    };
    validate_node(bytes, magic, &route)?;
    Ok(route)
}

fn hash_route(hasher: &mut blake3::Hasher, route: &Route) {
    hasher.update(&route.first);
    hasher.update(&route.last);
    hasher.update(&route.offset.to_le_bytes());
    hasher.update(&route.bytes.to_le_bytes());
    hasher.update(&route.count.to_le_bytes());
    hasher.update(&route.crc32.to_le_bytes());
}

pub(crate) fn validate_entry(entry: &DirectoryEntry) -> Result<()> {
    if entry.key.tenant.is_empty()
        || entry.key.tenant.len() > MAX_STRING_BYTES
        || entry.key.value.len() > MAX_STRING_BYTES
        || (entry.key.kind != EntryKind::Tenant && entry.key.value.is_empty())
        || (entry.key.kind == EntryKind::Tenant && !entry.key.value.is_empty())
    {
        return Err(limit("directory logical key exceeds its limit"));
    }
    match entry.key.kind {
        EntryKind::Tenant => {
            if entry.data_start != 0
                || entry.data_end != 0
                || entry.page_count != 0
                || entry.record_count == 0
                || entry.auxiliary_one != entry.record_count
            {
                return Err(corrupt("tenant statistics entry shape is invalid"));
            }
        }
        EntryKind::Term | EntryKind::Document => {
            if entry.data_start >= entry.data_end
                || entry.page_count == 0
                || entry.record_count == 0
                || (entry.key.kind == EntryKind::Term
                    && (entry.auxiliary_one != entry.record_count
                        || entry.auxiliary_two < entry.record_count))
                || (entry.key.kind == EntryKind::Document && entry.record_count != 1)
            {
                return Err(corrupt("data directory entry range is invalid"));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::io;

    use cognivium_common::{Deadline, ResourceBudget};
    use cognivium_index_api::ArtifactByteSource;

    use super::*;
    use crate::format::ReadBudget;

    #[derive(Debug)]
    struct BytesSource(Vec<u8>);

    impl ArtifactByteSource for BytesSource {
        fn len(&self) -> u64 {
            self.0.len() as u64
        }

        fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
            let start = offset as usize;
            let end = start
                .checked_add(output.len())
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "range"))?;
            output.copy_from_slice(
                self.0
                    .get(start..end)
                    .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "range"))?,
            );
            Ok(())
        }
    }

    fn config() -> PagedFullTextConfig {
        PagedFullTextConfig {
            directory_leaf_bytes: 16 * 1024,
            ..PagedFullTextConfig::default()
        }
    }

    fn lookup(index: &DirectoryIndex, key: &EntryKey) -> Option<DirectoryEntry> {
        let mut caller = ResourceBudget::new(
            usize::MAX,
            u64::MAX,
            Deadline::after(std::time::Duration::from_secs(5)),
        );
        let mut budget = ReadBudget::new(&mut caller, u64::MAX);
        index
            .lookup(key, &mut budget, &PagedFullTextMetrics::default())
            .unwrap()
    }

    #[test]
    fn empty_and_multi_branch_directories_route_exact_keys() {
        let config = config();
        let empty = build_directory(Vec::new(), &config).unwrap();
        let empty = DirectoryIndex::open(Arc::new(BytesSource(empty)), &config).unwrap();
        assert_eq!(empty.entry_count(), 0);
        assert!(lookup(&empty, &EntryKey::term("tenant", "missing")).is_none());

        let entries = (0..30_000)
            .map(|value| DirectoryEntry {
                key: EntryKey::term("tenant", &format!("term-{value:05}")),
                data_start: 96 + value * 64,
                data_end: 96 + (value + 1) * 64,
                page_count: 1,
                record_count: 1,
                auxiliary_one: 1,
                auxiliary_two: 1,
            })
            .collect::<Vec<_>>();
        let bytes = build_directory(entries, &config).unwrap();
        let index = DirectoryIndex::open(Arc::new(BytesSource(bytes)), &config).unwrap();
        assert!(
            index.top.len() > 1,
            "fixture must exercise multiple branches"
        );
        for value in [0, 14_999, 29_999] {
            let key = EntryKey::term("tenant", &format!("term-{value:05}"));
            assert_eq!(lookup(&index, &key).unwrap().key, key);
        }
        let mut caller = ResourceBudget::new(
            usize::MAX,
            u64::MAX,
            Deadline::after(std::time::Duration::from_secs(5)),
        );
        let mut observed = 0_u64;
        let report = index
            .scrub(&mut caller, &PagedFullTextMetrics::default(), |_| {
                observed += 1;
                Ok(())
            })
            .unwrap();
        assert_eq!(observed, 30_000);
        assert_eq!(report.checked_entries, 30_000);
        assert!(report.checked_bytes > 0);
    }

    #[test]
    fn top_checksum_corruption_is_rejected() {
        let config = config();
        let mut bytes = build_directory(
            vec![DirectoryEntry {
                key: EntryKey::term("tenant", "term"),
                data_start: 96,
                data_end: 160,
                page_count: 1,
                record_count: 1,
                auxiliary_one: 1,
                auxiliary_two: 1,
            }],
            &config,
        )
        .unwrap();
        bytes[HEADER_BYTES] ^= 1;
        assert_eq!(
            DirectoryIndex::open(Arc::new(BytesSource(bytes)), &config)
                .unwrap_err()
                .code,
            "PAGED_FULLTEXT_CORRUPT"
        );
    }
}
