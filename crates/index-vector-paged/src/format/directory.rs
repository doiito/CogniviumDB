use std::cmp::Ordering;
use std::io::Write;
use std::sync::Arc;

use cognivium_common::{ResourceBudget, Result, checksum};
use cognivium_index_api::ArtifactByteSource;
use cognivium_types::TenantId;

use crate::config::{
    DIRECT_ROOT_TARGET_BYTES, MAX_COLLISION_LEAVES, MAX_ROOT_BYTES, MAX_STRING_BYTES,
    PagedVectorConfig,
};
use crate::metrics::PagedVectorMetrics;
use crate::model::{RouteLocation, TenantLocation};

use super::bytes::{
    SliceReader, overwrite_u32, put_u16, put_u32, put_u64, read_source, read_source_vec,
    tenant_digest,
};
use super::{corrupt, incompatible, limit};

const MAGIC: &[u8; 8] = b"CGVPDIR1";
const LEAF_MAGIC: &[u8; 8] = b"CGVPLEF1";
const BRANCH_MAGIC: &[u8; 8] = b"CGVPBRN1";
const MAJOR: u16 = 1;
const DIRECT_MINOR: u16 = 0;
const HIERARCHICAL_MINOR: u16 = 1;
const ROUTED_DIRECT_MINOR: u16 = 2;
const ROUTED_HIERARCHICAL_MINOR: u16 = 3;
const MAX_MINOR: u16 = ROUTED_HIERARCHICAL_MINOR;
const LEGACY_LEAF_MINOR: u16 = 0;
const ROUTED_LEAF_MINOR: u16 = 1;
const ROUTE_LOCATION_BYTES: u64 = 40;
pub(super) const HEADER_BYTES: usize = 96;
pub(super) const ROOT_ENTRY_BYTES: usize = 88;
pub(super) const LEAF_HEADER_BYTES: usize = 32;
pub(super) const BRANCH_HEADER_BYTES: usize = 96;

#[derive(Debug, Clone, Copy)]
struct RootEntry {
    first_digest: [u8; 32],
    last_digest: [u8; 32],
    leaf_offset: u64,
    leaf_bytes: u32,
    entry_count: u32,
    leaf_crc32: u32,
}

#[derive(Debug, Clone)]
pub(crate) struct EncodedDirectoryLeaf {
    pub(crate) bytes: Vec<u8>,
    pub(crate) first_digest: [u8; 32],
    pub(crate) last_digest: [u8; 32],
    pub(crate) entry_count: u32,
    pub(crate) minor: u16,
}

#[derive(Debug, Clone, Copy)]
struct LeafPlan {
    start: usize,
    end: usize,
    first_digest: [u8; 32],
    last_digest: [u8; 32],
    bytes: u32,
    entry_count: u32,
    crc32: u32,
}

#[derive(Debug, Clone)]
pub(crate) struct EncodedDirectoryBranch {
    pub(crate) bytes: Vec<u8>,
    pub(crate) first_digest: [u8; 32],
    pub(crate) last_digest: [u8; 32],
    pub(crate) entry_count: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DirectoryLayout {
    Direct,
    Hierarchical,
}

#[derive(Debug)]
pub(crate) struct DirectoryIndex {
    source: Arc<dyn ArtifactByteSource>,
    roots: Vec<RootEntry>,
    layout: DirectoryLayout,
    leaf_offset: u64,
    maximum_leaf_bytes: usize,
    leaf_minor: u16,
    pub(crate) tenant_count: u64,
    pub(crate) record_count: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct DirectoryVisitSummary {
    pub(crate) tenant_count: u64,
    pub(crate) record_count: u64,
    pub(crate) leaf_count: u64,
    pub(crate) checked_bytes: u64,
}

pub(crate) fn write_directory(
    locations: &[(String, TenantLocation)],
    config: &PagedVectorConfig,
    record_count: u64,
    output: &mut dyn Write,
) -> Result<u64> {
    write_directory_versioned(locations, config, record_count, false, output)
}

pub(crate) fn write_routed_directory(
    locations: &[(String, TenantLocation)],
    config: &PagedVectorConfig,
    record_count: u64,
    output: &mut dyn Write,
) -> Result<u64> {
    write_directory_versioned(locations, config, record_count, true, output)
}

fn write_directory_versioned(
    locations: &[(String, TenantLocation)],
    config: &PagedVectorConfig,
    record_count: u64,
    routed: bool,
    output: &mut dyn Write,
) -> Result<u64> {
    write_directory_with_root_limit(
        locations,
        config,
        record_count,
        DIRECT_ROOT_TARGET_BYTES,
        config.directory_leaf_bytes,
        routed,
        output,
    )
}

fn write_directory_with_root_limit(
    locations: &[(String, TenantLocation)],
    config: &PagedVectorConfig,
    record_count: u64,
    direct_root_limit: usize,
    branch_page_bytes: usize,
    routed: bool,
    output: &mut dyn Write,
) -> Result<u64> {
    if locations.len() > usize::try_from(config.max_tenants).unwrap_or(usize::MAX) {
        return Err(limit("tenant count exceeds configured limit"));
    }
    validate_route_mode(locations, routed)?;
    let leaves = plan_leaves(locations, config, routed)?;
    let root_bytes = leaves
        .len()
        .checked_mul(ROOT_ENTRY_BYTES)
        .ok_or_else(|| limit("directory root byte count overflow"))?;
    if root_bytes > direct_root_limit {
        return write_hierarchical_directory(
            locations,
            config,
            record_count,
            leaves,
            branch_page_bytes,
            routed,
            output,
        );
    }
    if root_bytes > MAX_ROOT_BYTES {
        return Err(limit("directory root exceeds resident byte limit"));
    }
    let leaf_start = HEADER_BYTES
        .checked_add(root_bytes)
        .ok_or_else(|| limit("directory offset overflow"))?;
    let leaf_bytes = leaves.iter().try_fold(0_usize, |total, leaf| {
        total
            .checked_add(leaf.bytes as usize)
            .ok_or_else(|| limit("directory byte count overflow"))
    })?;
    let file_bytes = leaf_start
        .checked_add(leaf_bytes)
        .ok_or_else(|| limit("directory file byte count overflow"))?;
    let mut root = Vec::with_capacity(root_bytes);
    let mut offset = leaf_start as u64;
    for leaf in &leaves {
        root.extend_from_slice(&leaf.first_digest);
        root.extend_from_slice(&leaf.last_digest);
        put_u64(&mut root, offset);
        put_u32(&mut root, leaf.bytes);
        put_u32(&mut root, leaf.entry_count);
        put_u32(&mut root, leaf.crc32);
        put_u32(&mut root, 0);
        offset = offset
            .checked_add(u64::from(leaf.bytes))
            .ok_or_else(|| limit("directory leaf offset overflow"))?;
    }
    let header = encode_direct_header(
        leaves.len() as u64,
        locations.len() as u64,
        record_count,
        &root,
        leaf_bytes as u64,
        config,
        routed,
    )?;
    write_all(output, &header)?;
    write_all(output, &root)?;
    for leaf in leaves {
        let encoded = encode_leaf_range(&locations[leaf.start..leaf.end], routed)?;
        if encoded.bytes.len() != leaf.bytes as usize
            || checksum::hash(&encoded.bytes) != leaf.crc32
        {
            return Err(corrupt(
                "directory leaf changed between planning and emission",
            ));
        }
        write_all(output, &encoded.bytes)?;
    }
    Ok(file_bytes as u64)
}

fn write_hierarchical_directory(
    locations: &[(String, TenantLocation)],
    config: &PagedVectorConfig,
    record_count: u64,
    leaves: Vec<LeafPlan>,
    branch_page_bytes: usize,
    routed: bool,
    output: &mut dyn Write,
) -> Result<u64> {
    let entries_per_branch = branch_page_bytes
        .checked_sub(BRANCH_HEADER_BYTES)
        .map(|bytes| bytes / ROOT_ENTRY_BYTES)
        .filter(|count| *count != 0)
        .ok_or_else(|| limit("directory branch cannot hold a route entry"))?;
    let branch_count = leaves.len().div_ceil(entries_per_branch);
    let top_bytes = branch_count
        .checked_mul(ROOT_ENTRY_BYTES)
        .ok_or_else(|| limit("directory top root bytes overflow"))?;
    if top_bytes > MAX_ROOT_BYTES {
        return Err(limit("directory top root exceeds resident byte limit"));
    }
    let branch_bytes = leaves
        .len()
        .checked_mul(ROOT_ENTRY_BYTES)
        .and_then(|bytes| bytes.checked_add(branch_count.checked_mul(BRANCH_HEADER_BYTES)?))
        .ok_or_else(|| limit("directory branch bytes overflow"))?;
    let branch_start = HEADER_BYTES
        .checked_add(top_bytes)
        .ok_or_else(|| limit("directory branch offset overflow"))?;
    let leaf_start = branch_start
        .checked_add(branch_bytes)
        .ok_or_else(|| limit("directory leaf offset overflow"))?;
    let mut leaf_offsets = Vec::new();
    leaf_offsets
        .try_reserve_exact(leaves.len())
        .map_err(|_| limit("directory leaf offsets exceed address space"))?;
    let mut next_leaf = leaf_start as u64;
    for leaf in &leaves {
        leaf_offsets.push(next_leaf);
        next_leaf = next_leaf
            .checked_add(u64::from(leaf.bytes))
            .ok_or_else(|| limit("directory leaf range overflow"))?;
    }
    let file_bytes = next_leaf;
    let mut branches = Vec::new();
    branches
        .try_reserve_exact(branch_count)
        .map_err(|_| limit("directory branches exceed address space"))?;
    for start in (0..leaves.len()).step_by(entries_per_branch) {
        let end = start.saturating_add(entries_per_branch).min(leaves.len());
        branches.push(encode_branch(&leaves, &leaf_offsets, start, end)?);
    }
    let mut root = Vec::with_capacity(top_bytes);
    let mut branch_offset = branch_start as u64;
    for branch in &branches {
        encode_route(
            &mut root,
            branch.first_digest,
            branch.last_digest,
            branch_offset,
            branch.bytes.len(),
            branch.entry_count,
            checksum::hash(&branch.bytes),
        )?;
        branch_offset = branch_offset
            .checked_add(branch.bytes.len() as u64)
            .ok_or_else(|| limit("directory branch range overflow"))?;
    }
    if branch_offset != leaf_start as u64 || root.len() != top_bytes {
        return Err(corrupt(
            "directory hierarchical plan changed during emission",
        ));
    }
    let header = encode_hierarchical_header(
        branches.len() as u64,
        leaves.len() as u64,
        locations.len() as u64,
        record_count,
        &root,
        branch_bytes as u64,
        next_leaf
            .checked_sub(leaf_start as u64)
            .ok_or_else(|| corrupt("directory leaf byte count underflow"))?,
        config,
        routed,
    )?;
    write_all(output, &header)?;
    write_all(output, &root)?;
    for branch in &branches {
        write_all(output, &branch.bytes)?;
    }
    for leaf in leaves {
        let encoded = encode_leaf_range(&locations[leaf.start..leaf.end], routed)?;
        if encoded.bytes.len() != leaf.bytes as usize
            || checksum::hash(&encoded.bytes) != leaf.crc32
        {
            return Err(corrupt(
                "directory leaf changed between planning and emission",
            ));
        }
        write_all(output, &encoded.bytes)?;
    }
    Ok(file_bytes)
}

fn encode_branch(
    leaves: &[LeafPlan],
    leaf_offsets: &[u64],
    start: usize,
    end: usize,
) -> Result<EncodedDirectoryBranch> {
    let selected = leaves
        .get(start..end)
        .filter(|entries| !entries.is_empty())
        .ok_or_else(|| corrupt("cannot encode an empty directory branch"))?;
    let mut payload = Vec::with_capacity(selected.len().saturating_mul(ROOT_ENTRY_BYTES));
    for (relative, leaf) in selected.iter().enumerate() {
        let offset = *leaf_offsets
            .get(start + relative)
            .ok_or_else(|| corrupt("directory branch leaf offset is missing"))?;
        encode_route(
            &mut payload,
            leaf.first_digest,
            leaf.last_digest,
            offset,
            leaf.bytes as usize,
            leaf.entry_count,
            leaf.crc32,
        )?;
    }
    let first_digest = selected[0].first_digest;
    let last_digest = selected[selected.len() - 1].last_digest;
    let entry_count =
        u32::try_from(selected.len()).map_err(|_| limit("directory branch entries exceed u32"))?;
    finish_branch(payload, first_digest, last_digest, entry_count)
}

pub(super) fn finish_branch(
    payload: Vec<u8>,
    first_digest: [u8; 32],
    last_digest: [u8; 32],
    entry_count: u32,
) -> Result<EncodedDirectoryBranch> {
    if entry_count == 0 || payload.len() != entry_count as usize * ROOT_ENTRY_BYTES {
        return Err(corrupt("directory branch payload shape is invalid"));
    }
    let mut bytes = Vec::with_capacity(BRANCH_HEADER_BYTES + payload.len());
    bytes.extend_from_slice(BRANCH_MAGIC);
    put_u16(&mut bytes, MAJOR);
    put_u16(&mut bytes, HIERARCHICAL_MINOR);
    put_u32(&mut bytes, BRANCH_HEADER_BYTES as u32);
    put_u32(&mut bytes, entry_count);
    put_u32(&mut bytes, 0);
    bytes.extend_from_slice(&first_digest);
    bytes.extend_from_slice(&last_digest);
    put_u32(&mut bytes, checksum::hash(&payload));
    put_u32(&mut bytes, 0);
    let header_crc = checksum::hash(&bytes[..92]);
    overwrite_u32(&mut bytes, 92, header_crc)?;
    bytes.extend_from_slice(&payload);
    Ok(EncodedDirectoryBranch {
        bytes,
        first_digest,
        last_digest,
        entry_count,
    })
}

pub(crate) fn validate_encoded_directory_branch(
    branch: &EncodedDirectoryBranch,
    maximum_leaf_bytes: usize,
) -> Result<()> {
    let bytes = &branch.bytes;
    if bytes.len() < BRANCH_HEADER_BYTES || bytes[..8] != BRANCH_MAGIC[..] {
        return Err(corrupt("encoded directory branch is truncated"));
    }
    let mut header = SliceReader::new(&bytes[8..BRANCH_HEADER_BYTES]);
    let major = header.u16()?;
    let minor = header.u16()?;
    let header_bytes = header.u32()? as usize;
    let entry_count = header.u32()?;
    let reserved = header.u32()?;
    let first_digest = header
        .take(32)?
        .try_into()
        .map_err(|_| corrupt("encoded branch first digest is invalid"))?;
    let last_digest = header
        .take(32)?
        .try_into()
        .map_err(|_| corrupt("encoded branch last digest is invalid"))?;
    let payload_crc = header.u32()?;
    let header_crc = header.u32()?;
    header.finish()?;
    let payload = &bytes[BRANCH_HEADER_BYTES..];
    if major != MAJOR
        || minor != HIERARCHICAL_MINOR
        || header_bytes != BRANCH_HEADER_BYTES
        || entry_count != branch.entry_count
        || entry_count == 0
        || reserved != 0
        || first_digest != branch.first_digest
        || last_digest != branch.last_digest
        || first_digest > last_digest
        || checksum::hash(&bytes[..92]) != header_crc
        || checksum::hash(payload) != payload_crc
        || payload.len() != entry_count as usize * ROOT_ENTRY_BYTES
    {
        return Err(corrupt("encoded directory branch header is invalid"));
    }
    let routes = parse_leaf_routes(payload, None, u64::MAX, maximum_leaf_bytes)?;
    if routes.len() != entry_count as usize
        || routes.first().map(|route| route.first_digest) != Some(first_digest)
        || routes.last().map(|route| route.last_digest) != Some(last_digest)
    {
        return Err(corrupt("encoded directory branch routes are invalid"));
    }
    Ok(())
}

pub(super) fn encode_route(
    output: &mut Vec<u8>,
    first_digest: [u8; 32],
    last_digest: [u8; 32],
    offset: u64,
    bytes: usize,
    entry_count: u32,
    crc32: u32,
) -> Result<()> {
    output.extend_from_slice(&first_digest);
    output.extend_from_slice(&last_digest);
    put_u64(output, offset);
    put_u32(
        output,
        u32::try_from(bytes).map_err(|_| limit("directory route bytes exceed u32"))?,
    );
    put_u32(output, entry_count);
    put_u32(output, crc32);
    put_u32(output, 0);
    Ok(())
}

pub(crate) fn maximum_directory_bytes(
    locations: &[(String, TenantLocation)],
    config: &PagedVectorConfig,
) -> Result<u64> {
    maximum_directory_bytes_versioned(locations, config, false)
}

pub(crate) fn maximum_routed_directory_bytes(
    locations: &[(String, TenantLocation)],
    config: &PagedVectorConfig,
) -> Result<u64> {
    maximum_directory_bytes_versioned(locations, config, true)
}

fn maximum_directory_bytes_versioned(
    locations: &[(String, TenantLocation)],
    config: &PagedVectorConfig,
    routed: bool,
) -> Result<u64> {
    validate_route_mode(locations, routed)?;
    let entries = locations.iter().try_fold(0_u64, |total, (tenant, _)| {
        total
            .checked_add(
                68_u64
                    .saturating_add(tenant.len() as u64)
                    .saturating_add(if routed { ROUTE_LOCATION_BYTES } else { 0 }),
            )
            .ok_or_else(|| limit("maximum directory entry bytes overflow"))
    })?;
    maximum_directory_shape(entries, locations.len() as u64, config)
}

pub(crate) fn maximum_directory_shape(
    entry_bytes: u64,
    tenant_count: u64,
    config: &PagedVectorConfig,
) -> Result<u64> {
    let entries_per_branch = config
        .directory_leaf_bytes
        .checked_sub(BRANCH_HEADER_BYTES)
        .map(|bytes| bytes / ROOT_ENTRY_BYTES)
        .filter(|count| *count != 0)
        .ok_or_else(|| limit("directory branch cannot hold a route entry"))?
        as u64;
    let maximum_branches = tenant_count.div_ceil(entries_per_branch);
    (HEADER_BYTES as u64)
        .checked_add(entry_bytes)
        .and_then(|bytes| {
            bytes.checked_add(
                tenant_count.checked_mul((ROOT_ENTRY_BYTES + LEAF_HEADER_BYTES) as u64)?,
            )
        })
        .and_then(|bytes| {
            bytes.checked_add(
                maximum_branches.checked_mul((ROOT_ENTRY_BYTES + BRANCH_HEADER_BYTES) as u64)?,
            )
        })
        .ok_or_else(|| limit("maximum directory file bytes overflow"))
}

fn plan_leaves(
    locations: &[(String, TenantLocation)],
    config: &PagedVectorConfig,
    routed: bool,
) -> Result<Vec<LeafPlan>> {
    let mut plans = Vec::new();
    let mut start = 0_usize;
    let mut payload_bytes = 0_usize;
    for (index, (tenant, location)) in locations.iter().enumerate() {
        let entry = encode_leaf_entry(tenant_digest(tenant), tenant, *location, routed)?;
        if LEAF_HEADER_BYTES
            .checked_add(payload_bytes)
            .and_then(|bytes| bytes.checked_add(entry.len()))
            .is_none_or(|bytes| bytes > config.directory_leaf_bytes)
            && payload_bytes != 0
        {
            plans.push(leaf_plan(locations, start, index, routed)?);
            start = index;
            payload_bytes = 0;
        }
        if LEAF_HEADER_BYTES + entry.len() > config.directory_leaf_bytes {
            return Err(limit("tenant directory entry exceeds leaf byte limit"));
        }
        payload_bytes = payload_bytes
            .checked_add(entry.len())
            .ok_or_else(|| limit("tenant directory leaf bytes overflow"))?;
    }
    if start < locations.len() {
        plans.push(leaf_plan(locations, start, locations.len(), routed)?);
    }
    Ok(plans)
}

fn leaf_plan(
    locations: &[(String, TenantLocation)],
    start: usize,
    end: usize,
    routed: bool,
) -> Result<LeafPlan> {
    let leaf = encode_leaf_range(&locations[start..end], routed)?;
    Ok(LeafPlan {
        start,
        end,
        first_digest: leaf.first_digest,
        last_digest: leaf.last_digest,
        bytes: u32::try_from(leaf.bytes.len()).map_err(|_| limit("directory leaf exceeds u32"))?,
        entry_count: leaf.entry_count,
        crc32: checksum::hash(&leaf.bytes),
    })
}

fn encode_leaf_range(
    locations: &[(String, TenantLocation)],
    routed: bool,
) -> Result<EncodedDirectoryLeaf> {
    let mut payload = Vec::new();
    let mut first = None;
    let mut last = [0_u8; 32];
    for (tenant, location) in locations {
        let digest = tenant_digest(tenant);
        first.get_or_insert(digest);
        last = digest;
        payload.extend_from_slice(&encode_leaf_entry(digest, tenant, *location, routed)?);
    }
    finish_leaf(
        payload,
        first.ok_or_else(|| corrupt("cannot encode an empty tenant leaf"))?,
        last,
        u32::try_from(locations.len()).map_err(|_| limit("tenant leaf entries exceed u32"))?,
        leaf_minor(routed),
    )
}

pub(super) fn write_all(output: &mut dyn Write, bytes: &[u8]) -> Result<()> {
    output
        .write_all(bytes)
        .map_err(|value| super::corrupt(format!("artifact stream write failed: {value}")))
}

pub(super) fn encode_direct_header(
    leaf_count: u64,
    tenant_count: u64,
    record_count: u64,
    root: &[u8],
    leaf_bytes: u64,
    config: &PagedVectorConfig,
    routed: bool,
) -> Result<Vec<u8>> {
    let root_count = u32::try_from(leaf_count).map_err(|_| limit("root count exceeds u32"))?;
    let root_bytes = leaf_count
        .checked_mul(ROOT_ENTRY_BYTES as u64)
        .ok_or_else(|| limit("directory root byte count overflow"))?;
    if root.len() as u64 != root_bytes || root_bytes > MAX_ROOT_BYTES as u64 {
        return Err(limit("directory direct root exceeds its byte limit"));
    }
    let leaf_start = (HEADER_BYTES as u64)
        .checked_add(root_bytes)
        .ok_or_else(|| limit("directory leaf offset overflow"))?;
    let file_bytes = leaf_start
        .checked_add(leaf_bytes)
        .ok_or_else(|| limit("directory file byte count overflow"))?;
    let mut header = Vec::with_capacity(HEADER_BYTES);
    header.extend_from_slice(MAGIC);
    put_u16(&mut header, MAJOR);
    put_u16(
        &mut header,
        directory_minor(DirectoryLayout::Direct, routed),
    );
    put_u32(&mut header, HEADER_BYTES as u32);
    put_u32(&mut header, root_count);
    put_u32(&mut header, root_count);
    put_u64(&mut header, tenant_count);
    put_u64(&mut header, record_count);
    put_u64(&mut header, HEADER_BYTES as u64);
    put_u64(&mut header, root_bytes);
    put_u64(&mut header, leaf_start);
    put_u64(&mut header, file_bytes);
    put_u32(
        &mut header,
        u32::try_from(config.directory_leaf_bytes)
            .map_err(|_| limit("leaf byte limit exceeds u32"))?,
    );
    put_u32(&mut header, checksum::hash(root));
    put_u32(&mut header, 0);
    header.resize(HEADER_BYTES, 0);
    let header_crc = checksum::hash(&header[..80]);
    overwrite_u32(&mut header, 80, header_crc)?;
    Ok(header)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn encode_hierarchical_header(
    branch_count: u64,
    leaf_count: u64,
    tenant_count: u64,
    record_count: u64,
    root: &[u8],
    branch_bytes: u64,
    leaf_bytes: u64,
    config: &PagedVectorConfig,
    routed: bool,
) -> Result<Vec<u8>> {
    let root_count =
        u32::try_from(branch_count).map_err(|_| limit("top route count exceeds u32"))?;
    let leaf_count = u32::try_from(leaf_count).map_err(|_| limit("leaf count exceeds u32"))?;
    let top_bytes = branch_count
        .checked_mul(ROOT_ENTRY_BYTES as u64)
        .ok_or_else(|| limit("directory top root bytes overflow"))?;
    if root.len() as u64 != top_bytes || top_bytes > MAX_ROOT_BYTES as u64 {
        return Err(limit("directory top root exceeds resident byte limit"));
    }
    let leaf_start = (HEADER_BYTES as u64)
        .checked_add(top_bytes)
        .and_then(|bytes| bytes.checked_add(branch_bytes))
        .ok_or_else(|| limit("directory leaf offset overflow"))?;
    let file_bytes = leaf_start
        .checked_add(leaf_bytes)
        .ok_or_else(|| limit("directory file byte count overflow"))?;
    let mut header = Vec::with_capacity(HEADER_BYTES);
    header.extend_from_slice(MAGIC);
    put_u16(&mut header, MAJOR);
    put_u16(
        &mut header,
        directory_minor(DirectoryLayout::Hierarchical, routed),
    );
    put_u32(&mut header, HEADER_BYTES as u32);
    put_u32(&mut header, root_count);
    put_u32(&mut header, leaf_count);
    put_u64(&mut header, tenant_count);
    put_u64(&mut header, record_count);
    put_u64(&mut header, HEADER_BYTES as u64);
    put_u64(&mut header, top_bytes);
    put_u64(&mut header, leaf_start);
    put_u64(&mut header, file_bytes);
    put_u32(
        &mut header,
        u32::try_from(config.directory_leaf_bytes)
            .map_err(|_| limit("leaf byte limit exceeds u32"))?,
    );
    put_u32(&mut header, checksum::hash(root));
    put_u32(&mut header, 0);
    header.resize(HEADER_BYTES, 0);
    let header_crc = checksum::hash(&header[..80]);
    overwrite_u32(&mut header, 80, header_crc)?;
    Ok(header)
}

pub(crate) fn inspect_root_memory(
    source: &dyn ArtifactByteSource,
    config: &PagedVectorConfig,
) -> Result<u64> {
    let header = read_source::<HEADER_BYTES>(source, 0)?;
    let shape = parse_header(&header, source.len(), config)?;
    u64::from(shape.root_count)
        .checked_mul(160)
        .and_then(|bytes| bytes.checked_add(512))
        .ok_or_else(|| limit("directory root memory estimate overflow"))
}

impl DirectoryIndex {
    pub(crate) fn open(
        source: Arc<dyn ArtifactByteSource>,
        config: &PagedVectorConfig,
    ) -> Result<Self> {
        let header = read_source::<HEADER_BYTES>(source.as_ref(), 0)?;
        let shape = parse_header(&header, source.len(), config)?;
        let root_bytes = usize::try_from(shape.root_bytes)
            .map_err(|_| limit("directory root exceeds address space"))?;
        let root = read_source_vec(source.as_ref(), HEADER_BYTES as u64, root_bytes)?;
        if checksum::hash(&root) != shape.root_crc32 {
            return Err(corrupt("directory root checksum is invalid"));
        }
        let roots = match shape.layout {
            DirectoryLayout::Direct => {
                let roots = parse_leaf_routes(
                    &root,
                    Some((shape.leaf_offset, source.len())),
                    source.len(),
                    config.directory_leaf_bytes,
                )?;
                if roots.len() != shape.leaf_count as usize {
                    return Err(corrupt("directory root and leaf counts disagree"));
                }
                roots
            }
            DirectoryLayout::Hierarchical => {
                let branch_start = HEADER_BYTES as u64 + shape.root_bytes;
                let roots = parse_branch_routes(
                    &root,
                    branch_start,
                    shape.leaf_offset,
                    shape.leaf_count,
                    config.directory_leaf_bytes,
                )?;
                validate_branch_leaf_coverage(
                    source.as_ref(),
                    &roots,
                    shape.leaf_offset,
                    source.len(),
                    shape.leaf_count,
                    config.directory_leaf_bytes,
                )?;
                roots
            }
        };
        if roots.len() != shape.root_count as usize {
            return Err(corrupt("directory resident root count is invalid"));
        }
        Ok(Self {
            source,
            roots,
            layout: shape.layout,
            leaf_offset: shape.leaf_offset,
            maximum_leaf_bytes: config.directory_leaf_bytes,
            leaf_minor: shape.leaf_minor,
            tenant_count: shape.tenant_count,
            record_count: shape.record_count,
        })
    }

    pub(crate) fn root_memory_bytes(&self) -> u64 {
        u64::try_from(self.roots.capacity())
            .unwrap_or(u64::MAX)
            .saturating_mul(160)
            .saturating_add(512)
    }

    pub(crate) fn find_tenant_budgeted(
        &self,
        tenant: &TenantId,
        budget: &mut ResourceBudget,
        metrics: &PagedVectorMetrics,
    ) -> Result<Option<TenantLocation>> {
        let digest = tenant_digest(tenant.as_str());
        let root_range = matching_range(&self.roots, &digest)?;
        if self.layout == DirectoryLayout::Direct {
            let leaves = &self.roots[root_range];
            budget.consume_io(route_bytes(leaves)?)?;
            return find_in_leaves(
                self.source.as_ref(),
                leaves,
                tenant,
                self.leaf_minor,
                metrics,
            );
        }
        let branches = &self.roots[root_range];
        budget.consume_io(route_bytes(branches)?)?;
        let mut matching_leaves = Vec::new();
        for branch in branches {
            metrics.record_directory_read(u64::from(branch.leaf_bytes));
            let bytes = read_source_vec(
                self.source.as_ref(),
                branch.leaf_offset,
                branch.leaf_bytes as usize,
            )?;
            metrics.record_checksum(bytes.len());
            if checksum::hash(&bytes) != branch.leaf_crc32 {
                metrics.record_checksum_failure();
                return Err(corrupt("directory branch checksum is invalid"));
            }
            let leaves = parse_branch_page(
                &bytes,
                branch,
                self.leaf_offset,
                self.source.len(),
                self.maximum_leaf_bytes,
                Some(metrics),
            )?;
            let range = matching_range(&leaves, &digest)?;
            matching_leaves.extend_from_slice(&leaves[range]);
            if matching_leaves.len() > MAX_COLLISION_LEAVES {
                return Err(corrupt("tenant digest spans too many directory leaves"));
            }
        }
        budget.consume_io(route_bytes(&matching_leaves)?)?;
        find_in_leaves(
            self.source.as_ref(),
            &matching_leaves,
            tenant,
            self.leaf_minor,
            metrics,
        )
    }

    /// Visits every tenant in physical leaf order without retaining the full
    /// directory. This is the bounded-memory foundation for an administrative
    /// artifact scrub; normal point lookups continue to use the resident root.
    pub(crate) fn visit_tenants(
        &self,
        budget: &mut ResourceBudget,
        metrics: &PagedVectorMetrics,
        mut visitor: impl FnMut([u8; 32], &str, TenantLocation, &mut ResourceBudget) -> Result<()>,
    ) -> Result<DirectoryVisitSummary> {
        let mut previous = None::<([u8; 32], String)>;
        let mut summary = DirectoryVisitSummary::default();
        let mut expected_leaf_offset = self.leaf_offset;

        match self.layout {
            DirectoryLayout::Direct => self.visit_leaf_routes(
                &self.roots,
                &mut expected_leaf_offset,
                budget,
                metrics,
                &mut previous,
                &mut summary,
                &mut visitor,
            )?,
            DirectoryLayout::Hierarchical => {
                for branch in &self.roots {
                    let branch_bytes = u64::from(branch.leaf_bytes);
                    budget.consume_io(branch_bytes)?;
                    metrics.record_directory_read(branch_bytes);
                    let bytes = read_source_vec(
                        self.source.as_ref(),
                        branch.leaf_offset,
                        branch.leaf_bytes as usize,
                    )?;
                    summary.checked_bytes = summary
                        .checked_bytes
                        .checked_add(branch_bytes)
                        .ok_or_else(|| limit("directory scrub byte count overflow"))?;
                    metrics.record_checksum(bytes.len());
                    if checksum::hash(&bytes) != branch.leaf_crc32 {
                        metrics.record_checksum_failure();
                        return Err(corrupt("directory branch checksum is invalid"));
                    }
                    let leaves = parse_branch_page(
                        &bytes,
                        branch,
                        self.leaf_offset,
                        self.source.len(),
                        self.maximum_leaf_bytes,
                        Some(metrics),
                    )?;
                    self.visit_leaf_routes(
                        &leaves,
                        &mut expected_leaf_offset,
                        budget,
                        metrics,
                        &mut previous,
                        &mut summary,
                        &mut visitor,
                    )?;
                }
            }
        }

        if expected_leaf_offset != self.source.len()
            || summary.tenant_count != self.tenant_count
            || summary.record_count != self.record_count
        {
            return Err(corrupt(
                "directory scrub counts or physical coverage do not match the header",
            ));
        }
        Ok(summary)
    }

    #[allow(clippy::too_many_arguments)]
    fn visit_leaf_routes(
        &self,
        leaves: &[RootEntry],
        expected_leaf_offset: &mut u64,
        budget: &mut ResourceBudget,
        metrics: &PagedVectorMetrics,
        previous: &mut Option<([u8; 32], String)>,
        summary: &mut DirectoryVisitSummary,
        visitor: &mut impl FnMut([u8; 32], &str, TenantLocation, &mut ResourceBudget) -> Result<()>,
    ) -> Result<()> {
        for root in leaves {
            if root.leaf_offset != *expected_leaf_offset {
                return Err(corrupt("directory scrub found a leaf coverage gap"));
            }
            let leaf_bytes = u64::from(root.leaf_bytes);
            budget.consume_io(leaf_bytes)?;
            metrics.record_directory_read(leaf_bytes);
            let bytes = read_source_vec(
                self.source.as_ref(),
                root.leaf_offset,
                root.leaf_bytes as usize,
            )?;
            metrics.record_checksum(bytes.len());
            if checksum::hash(&bytes) != root.leaf_crc32 {
                metrics.record_checksum_failure();
                return Err(corrupt("tenant directory leaf checksum is invalid"));
            }
            visit_leaf(&bytes, root, self.leaf_minor, |digest, tenant, location| {
                if previous.as_ref().is_some_and(|value| {
                    value
                        .0
                        .cmp(&digest)
                        .then_with(|| value.1.as_str().cmp(tenant))
                        != Ordering::Less
                }) {
                    return Err(corrupt("tenant directory entries are not globally ordered"));
                }
                *previous = Some((digest, tenant.to_owned()));
                summary.tenant_count = summary
                    .tenant_count
                    .checked_add(1)
                    .ok_or_else(|| limit("directory scrub tenant count overflow"))?;
                summary.record_count = summary
                    .record_count
                    .checked_add(location.record_count)
                    .ok_or_else(|| limit("directory scrub record count overflow"))?;
                visitor(digest, tenant, location, budget)
            })?;
            summary.leaf_count = summary
                .leaf_count
                .checked_add(1)
                .ok_or_else(|| limit("directory scrub leaf count overflow"))?;
            summary.checked_bytes = summary
                .checked_bytes
                .checked_add(leaf_bytes)
                .ok_or_else(|| limit("directory scrub byte count overflow"))?;
            *expected_leaf_offset = route_end(root)?;
        }
        Ok(())
    }
}

fn find_in_leaves(
    source: &dyn ArtifactByteSource,
    leaves: &[RootEntry],
    tenant: &TenantId,
    leaf_minor: u16,
    metrics: &PagedVectorMetrics,
) -> Result<Option<TenantLocation>> {
    let mut found = None;
    for root in leaves {
        metrics.record_directory_read(u64::from(root.leaf_bytes));
        let bytes = read_source_vec(source, root.leaf_offset, root.leaf_bytes as usize)?;
        metrics.record_checksum(bytes.len());
        if checksum::hash(&bytes) != root.leaf_crc32 {
            metrics.record_checksum_failure();
            return Err(corrupt("tenant directory leaf checksum is invalid"));
        }
        let value = parse_leaf(&bytes, root, tenant, leaf_minor)?;
        if value.is_some() && found.replace(value.expect("checked some")).is_some() {
            return Err(corrupt("tenant is duplicated across directory leaves"));
        }
    }
    Ok(found)
}

fn matching_range(entries: &[RootEntry], digest: &[u8; 32]) -> Result<std::ops::Range<usize>> {
    let upper = entries.partition_point(|entry| entry.first_digest <= *digest);
    let mut start = upper.saturating_sub(1);
    while start > 0 && entries[start - 1].last_digest >= *digest {
        start -= 1;
    }
    let mut end = upper;
    while end < entries.len() && entries[end].first_digest <= *digest {
        end += 1;
    }
    while end < entries.len() && entries[end].first_digest == *digest {
        end += 1;
    }
    if end.saturating_sub(start) > MAX_COLLISION_LEAVES {
        return Err(corrupt("tenant digest spans too many directory leaves"));
    }
    while start < end && entries[start].last_digest < *digest {
        start += 1;
    }
    while end > start && entries[end - 1].first_digest > *digest {
        end -= 1;
    }
    Ok(start..end)
}

fn route_bytes(routes: &[RootEntry]) -> Result<u64> {
    routes.iter().try_fold(0_u64, |total, route| {
        total
            .checked_add(u64::from(route.leaf_bytes))
            .ok_or_else(|| limit("tenant directory read byte count overflow"))
    })
}

#[derive(Debug, Clone, Copy)]
struct DirectoryShape {
    layout: DirectoryLayout,
    leaf_minor: u16,
    root_count: u32,
    leaf_count: u32,
    tenant_count: u64,
    record_count: u64,
    root_bytes: u64,
    leaf_offset: u64,
    root_crc32: u32,
}

fn parse_header(
    header: &[u8; HEADER_BYTES],
    source_len: u64,
    config: &PagedVectorConfig,
) -> Result<DirectoryShape> {
    if header[..8] != MAGIC[..] {
        return Err(incompatible("paged vector directory magic is unsupported"));
    }
    let mut reader = SliceReader::new(&header[8..]);
    let major = reader.u16()?;
    let minor = reader.u16()?;
    let header_bytes = reader.u32()?;
    let root_count = reader.u32()?;
    let leaf_count = reader.u32()?;
    let tenant_count = reader.u64()?;
    let record_count = reader.u64()?;
    let root_offset = reader.u64()?;
    let root_bytes = reader.u64()?;
    let leaf_offset = reader.u64()?;
    let file_bytes = reader.u64()?;
    let maximum_leaf_bytes = reader.u32()?;
    let root_crc32 = reader.u32()?;
    let header_crc32 = reader.u32()?;
    if major != MAJOR || minor > MAX_MINOR {
        return Err(incompatible(
            "paged vector directory version is unsupported",
        ));
    }
    let expected_root_bytes = u64::from(root_count)
        .checked_mul(ROOT_ENTRY_BYTES as u64)
        .ok_or_else(|| corrupt("directory root bytes overflow"))?;
    let (layout, leaf_minor) = decode_directory_minor(minor)?;
    let expected_leaf_offset = match layout {
        DirectoryLayout::Direct => root_offset
            .checked_add(root_bytes)
            .ok_or_else(|| corrupt("directory direct leaf offset overflow"))?,
        DirectoryLayout::Hierarchical => root_offset
            .checked_add(root_bytes)
            .and_then(|value| {
                value.checked_add(u64::from(root_count).checked_mul(BRANCH_HEADER_BYTES as u64)?)
            })
            .and_then(|value| {
                value.checked_add(u64::from(leaf_count).checked_mul(ROOT_ENTRY_BYTES as u64)?)
            })
            .ok_or_else(|| corrupt("directory hierarchical leaf offset overflow"))?,
    };
    if header_bytes as usize != HEADER_BYTES
        || (layout == DirectoryLayout::Direct && root_count != leaf_count)
        || (layout == DirectoryLayout::Hierarchical && (root_count == 0 || root_count > leaf_count))
        || tenant_count > config.max_tenants
        || record_count > config.max_documents
        || u64::from(root_count) > config.max_tenants
        || u64::from(leaf_count) > tenant_count
        || root_offset != HEADER_BYTES as u64
        || root_bytes != expected_root_bytes
        || root_bytes > MAX_ROOT_BYTES as u64
        || leaf_offset != expected_leaf_offset
        || file_bytes != source_len
        || maximum_leaf_bytes as usize != config.directory_leaf_bytes
        || checksum::hash(&header[..80]) != header_crc32
        || header[84..].iter().any(|byte| *byte != 0)
        || (tenant_count == 0) != (root_count == 0)
    {
        return Err(corrupt("paged vector directory header is invalid"));
    }
    Ok(DirectoryShape {
        layout,
        leaf_minor,
        root_count,
        leaf_count,
        tenant_count,
        record_count,
        root_bytes,
        leaf_offset,
        root_crc32,
    })
}

fn parse_leaf_routes(
    bytes: &[u8],
    expected_range: Option<(u64, u64)>,
    file_bytes: u64,
    maximum_leaf_bytes: usize,
) -> Result<Vec<RootEntry>> {
    if !bytes.len().is_multiple_of(ROOT_ENTRY_BYTES) {
        return Err(corrupt("directory root bytes are misaligned"));
    }
    let mut roots = Vec::new();
    roots
        .try_reserve_exact(bytes.len() / ROOT_ENTRY_BYTES)
        .map_err(|_| limit("directory roots exceed address space"))?;
    let mut reader = SliceReader::new(bytes);
    let mut previous_last = None;
    let mut expected_leaf_offset = expected_range.map(|range| range.0);
    while reader.remaining() != 0 {
        let first_digest: [u8; 32] = reader
            .take(32)?
            .try_into()
            .map_err(|_| corrupt("root first digest is invalid"))?;
        let last_digest: [u8; 32] = reader
            .take(32)?
            .try_into()
            .map_err(|_| corrupt("root last digest is invalid"))?;
        let leaf_offset = reader.u64()?;
        let leaf_bytes = reader.u32()?;
        let entry_count = reader.u32()?;
        let leaf_crc32 = reader.u32()?;
        let reserved = reader.u32()?;
        let leaf_end = leaf_offset
            .checked_add(u64::from(leaf_bytes))
            .ok_or_else(|| corrupt("directory leaf range overflow"))?;
        if first_digest > last_digest
            || previous_last.is_some_and(|last| last > first_digest)
            || expected_leaf_offset.is_some_and(|expected| leaf_offset != expected)
            || leaf_bytes as usize > maximum_leaf_bytes
            || leaf_bytes as usize <= LEAF_HEADER_BYTES
            || entry_count == 0
            || leaf_end > file_bytes
            || reserved != 0
        {
            return Err(corrupt("directory root entry is invalid"));
        }
        previous_last = Some(last_digest);
        expected_leaf_offset = Some(leaf_end);
        roots.push(RootEntry {
            first_digest,
            last_digest,
            leaf_offset,
            leaf_bytes,
            entry_count,
            leaf_crc32,
        });
    }
    if expected_range.is_some_and(|range| expected_leaf_offset != Some(range.1)) {
        return Err(corrupt("directory leaves do not cover the file"));
    }
    Ok(roots)
}

fn parse_branch_routes(
    bytes: &[u8],
    mut expected_offset: u64,
    branch_end: u64,
    expected_leaf_count: u32,
    maximum_leaf_bytes: usize,
) -> Result<Vec<RootEntry>> {
    if !bytes.len().is_multiple_of(ROOT_ENTRY_BYTES) {
        return Err(corrupt("directory top root bytes are misaligned"));
    }
    let mut roots = Vec::new();
    roots
        .try_reserve_exact(bytes.len() / ROOT_ENTRY_BYTES)
        .map_err(|_| limit("directory top routes exceed address space"))?;
    let mut reader = SliceReader::new(bytes);
    let mut previous_last = None;
    let mut leaf_count = 0_u32;
    while reader.remaining() != 0 {
        let route = read_route(&mut reader)?;
        let route_end = route_end(&route)?;
        if route.first_digest > route.last_digest
            || previous_last.is_some_and(|last| last > route.first_digest)
            || route.leaf_offset != expected_offset
            || route.leaf_bytes as usize > maximum_leaf_bytes
            || route.leaf_bytes as usize <= BRANCH_HEADER_BYTES
            || route.entry_count == 0
            || route_end > branch_end
        {
            return Err(corrupt("directory top route is invalid"));
        }
        leaf_count = leaf_count
            .checked_add(route.entry_count)
            .ok_or_else(|| corrupt("directory top leaf count overflow"))?;
        previous_last = Some(route.last_digest);
        expected_offset = route_end;
        roots.push(route);
    }
    if expected_offset != branch_end || leaf_count != expected_leaf_count {
        return Err(corrupt("directory branches do not match header coverage"));
    }
    Ok(roots)
}

fn validate_branch_leaf_coverage(
    source: &dyn ArtifactByteSource,
    branches: &[RootEntry],
    leaf_start: u64,
    file_bytes: u64,
    expected_leaf_count: u32,
    maximum_leaf_bytes: usize,
) -> Result<()> {
    let mut expected_offset = leaf_start;
    let mut leaf_count = 0_u32;
    for branch in branches {
        let bytes = read_source_vec(source, branch.leaf_offset, branch.leaf_bytes as usize)?;
        if checksum::hash(&bytes) != branch.leaf_crc32 {
            return Err(corrupt("directory branch checksum is invalid"));
        }
        let leaves = parse_branch_page(
            &bytes,
            branch,
            leaf_start,
            file_bytes,
            maximum_leaf_bytes,
            None,
        )?;
        if leaves
            .first()
            .is_none_or(|leaf| leaf.leaf_offset != expected_offset)
        {
            return Err(corrupt("directory branch leaf coverage has a gap"));
        }
        expected_offset = route_end(
            leaves
                .last()
                .ok_or_else(|| corrupt("directory branch has no leaf routes"))?,
        )?;
        leaf_count = leaf_count
            .checked_add(branch.entry_count)
            .ok_or_else(|| corrupt("directory validated leaf count overflow"))?;
    }
    if expected_offset != file_bytes || leaf_count != expected_leaf_count {
        return Err(corrupt("directory leaf routes do not cover the file"));
    }
    Ok(())
}

fn parse_branch_page(
    bytes: &[u8],
    parent: &RootEntry,
    leaf_start: u64,
    file_bytes: u64,
    maximum_leaf_bytes: usize,
    metrics: Option<&PagedVectorMetrics>,
) -> Result<Vec<RootEntry>> {
    if bytes.len() < BRANCH_HEADER_BYTES || bytes[..8] != BRANCH_MAGIC[..] {
        return Err(corrupt("directory branch is truncated"));
    }
    let mut header = SliceReader::new(&bytes[8..BRANCH_HEADER_BYTES]);
    let major = header.u16()?;
    let minor = header.u16()?;
    let header_bytes = header.u32()? as usize;
    let entry_count = header.u32()?;
    let reserved = header.u32()?;
    let first_digest: [u8; 32] = header
        .take(32)?
        .try_into()
        .map_err(|_| corrupt("branch first digest is invalid"))?;
    let last_digest: [u8; 32] = header
        .take(32)?
        .try_into()
        .map_err(|_| corrupt("branch last digest is invalid"))?;
    let payload_crc32 = header.u32()?;
    let header_crc32 = header.u32()?;
    header.finish()?;
    if let Some(metrics) = metrics {
        metrics.record_checksum(92);
    }
    if checksum::hash(&bytes[..92]) != header_crc32 {
        if let Some(metrics) = metrics {
            metrics.record_checksum_failure();
        }
        return Err(corrupt("directory branch header checksum is invalid"));
    }
    let payload = &bytes[BRANCH_HEADER_BYTES..];
    if let Some(metrics) = metrics {
        metrics.record_checksum(payload.len());
    }
    if checksum::hash(payload) != payload_crc32 {
        if let Some(metrics) = metrics {
            metrics.record_checksum_failure();
        }
        return Err(corrupt("directory branch payload checksum is invalid"));
    }
    if major != MAJOR
        || minor != HIERARCHICAL_MINOR
        || header_bytes != BRANCH_HEADER_BYTES
        || entry_count != parent.entry_count
        || reserved != 0
        || first_digest != parent.first_digest
        || last_digest != parent.last_digest
        || payload.len() != entry_count as usize * ROOT_ENTRY_BYTES
    {
        return Err(corrupt("directory branch header is invalid"));
    }
    let leaves = parse_leaf_routes(payload, None, file_bytes, maximum_leaf_bytes)?;
    if leaves.len() != entry_count as usize
        || leaves.first().map(|leaf| leaf.first_digest) != Some(first_digest)
        || leaves.last().map(|leaf| leaf.last_digest) != Some(last_digest)
        || leaves.iter().any(|leaf| leaf.leaf_offset < leaf_start)
    {
        return Err(corrupt("directory branch bounds are invalid"));
    }
    Ok(leaves)
}

fn read_route(reader: &mut SliceReader<'_>) -> Result<RootEntry> {
    let first_digest = reader
        .take(32)?
        .try_into()
        .map_err(|_| corrupt("route first digest is invalid"))?;
    let last_digest = reader
        .take(32)?
        .try_into()
        .map_err(|_| corrupt("route last digest is invalid"))?;
    let leaf_offset = reader.u64()?;
    let leaf_bytes = reader.u32()?;
    let entry_count = reader.u32()?;
    let leaf_crc32 = reader.u32()?;
    if reader.u32()? != 0 {
        return Err(corrupt("directory route reserved field is non-zero"));
    }
    Ok(RootEntry {
        first_digest,
        last_digest,
        leaf_offset,
        leaf_bytes,
        entry_count,
        leaf_crc32,
    })
}

fn route_end(route: &RootEntry) -> Result<u64> {
    route
        .leaf_offset
        .checked_add(u64::from(route.leaf_bytes))
        .ok_or_else(|| corrupt("directory route range overflow"))
}

fn validate_route_mode(locations: &[(String, TenantLocation)], routed: bool) -> Result<()> {
    if locations
        .iter()
        .any(|(_, location)| location.route.is_some() != routed)
    {
        return Err(corrupt(
            "tenant directory entries mix routed and legacy locations",
        ));
    }
    Ok(())
}

fn leaf_minor(routed: bool) -> u16 {
    if routed {
        ROUTED_LEAF_MINOR
    } else {
        LEGACY_LEAF_MINOR
    }
}

fn directory_minor(layout: DirectoryLayout, routed: bool) -> u16 {
    match (layout, routed) {
        (DirectoryLayout::Direct, false) => DIRECT_MINOR,
        (DirectoryLayout::Hierarchical, false) => HIERARCHICAL_MINOR,
        (DirectoryLayout::Direct, true) => ROUTED_DIRECT_MINOR,
        (DirectoryLayout::Hierarchical, true) => ROUTED_HIERARCHICAL_MINOR,
    }
}

fn decode_directory_minor(minor: u16) -> Result<(DirectoryLayout, u16)> {
    match minor {
        DIRECT_MINOR => Ok((DirectoryLayout::Direct, LEGACY_LEAF_MINOR)),
        HIERARCHICAL_MINOR => Ok((DirectoryLayout::Hierarchical, LEGACY_LEAF_MINOR)),
        ROUTED_DIRECT_MINOR => Ok((DirectoryLayout::Direct, ROUTED_LEAF_MINOR)),
        ROUTED_HIERARCHICAL_MINOR => Ok((DirectoryLayout::Hierarchical, ROUTED_LEAF_MINOR)),
        _ => Err(incompatible(
            "paged vector directory version is unsupported",
        )),
    }
}

fn validate_route_location(route: RouteLocation, page_count: u32) -> Result<()> {
    let root_end = route
        .root_offset
        .checked_add(u64::from(route.root_bytes))
        .ok_or_else(|| corrupt("tenant route root range overflows"))?;
    if route.route_start >= route.route_end
        || route.root_offset < route.route_start
        || root_end > route.route_end
        || route.root_bytes == 0
        || !(1..=8).contains(&route.height)
        || route.leaf_count == 0
        || route.entry_count != page_count
    {
        return Err(corrupt("tenant route location is invalid"));
    }
    Ok(())
}

fn decode_tenant_location(reader: &mut SliceReader<'_>, leaf_minor: u16) -> Result<TenantLocation> {
    let data_start = reader.u64()?;
    let data_end = reader.u64()?;
    let page_count = reader.u32()?;
    if reader.u32()? != 0 {
        return Err(corrupt("tenant directory reserved field is non-zero"));
    }
    let record_count = reader.u64()?;
    let route = match leaf_minor {
        LEGACY_LEAF_MINOR => None,
        ROUTED_LEAF_MINOR => {
            let route = RouteLocation {
                route_start: reader.u64()?,
                route_end: reader.u64()?,
                root_offset: reader.u64()?,
                root_bytes: reader.u32()?,
                height: reader.u16()?,
                leaf_count: {
                    if reader.u16()? != 0 {
                        return Err(corrupt("tenant route reserved field is non-zero"));
                    }
                    reader.u32()?
                },
                entry_count: reader.u32()?,
            };
            validate_route_location(route, page_count)?;
            Some(route)
        }
        _ => return Err(incompatible("tenant directory leaf version is unsupported")),
    };
    Ok(TenantLocation {
        data_start,
        data_end,
        page_count,
        record_count,
        route,
    })
}

pub(super) fn encode_leaf_entry(
    digest: [u8; 32],
    tenant: &str,
    location: TenantLocation,
    routed: bool,
) -> Result<Vec<u8>> {
    if tenant.is_empty()
        || tenant.len() > MAX_STRING_BYTES
        || location.data_start >= location.data_end
    {
        return Err(limit("tenant directory entry is outside format limits"));
    }
    if location.route.is_some() != routed {
        return Err(corrupt("tenant directory route mode is inconsistent"));
    }
    let mut output = Vec::with_capacity(68 + tenant.len() + if routed { 40 } else { 0 });
    output.extend_from_slice(&digest);
    put_u16(
        &mut output,
        u16::try_from(tenant.len()).map_err(|_| limit("tenant ID exceeds u16"))?,
    );
    put_u16(&mut output, 0);
    output.extend_from_slice(tenant.as_bytes());
    put_u64(&mut output, location.data_start);
    put_u64(&mut output, location.data_end);
    put_u32(&mut output, location.page_count);
    put_u32(&mut output, 0);
    put_u64(&mut output, location.record_count);
    if let Some(route) = location.route {
        validate_route_location(route, location.page_count)?;
        put_u64(&mut output, route.route_start);
        put_u64(&mut output, route.route_end);
        put_u64(&mut output, route.root_offset);
        put_u32(&mut output, route.root_bytes);
        put_u16(&mut output, route.height);
        put_u16(&mut output, 0);
        put_u32(&mut output, route.leaf_count);
        put_u32(&mut output, route.entry_count);
    }
    Ok(output)
}

pub(super) fn finish_leaf(
    payload: Vec<u8>,
    first_digest: [u8; 32],
    last_digest: [u8; 32],
    entry_count: u32,
    minor: u16,
) -> Result<EncodedDirectoryLeaf> {
    if minor > ROUTED_LEAF_MINOR {
        return Err(incompatible("tenant directory leaf version is unsupported"));
    }
    let mut bytes = Vec::with_capacity(LEAF_HEADER_BYTES + payload.len());
    bytes.extend_from_slice(LEAF_MAGIC);
    put_u16(&mut bytes, MAJOR);
    put_u16(&mut bytes, minor);
    put_u32(&mut bytes, LEAF_HEADER_BYTES as u32);
    put_u32(&mut bytes, entry_count);
    put_u32(
        &mut bytes,
        u32::try_from(payload.len()).map_err(|_| limit("leaf payload exceeds u32"))?,
    );
    put_u64(&mut bytes, 0);
    bytes.extend_from_slice(&payload);
    Ok(EncodedDirectoryLeaf {
        bytes,
        first_digest,
        last_digest,
        entry_count,
        minor,
    })
}

pub(crate) fn validate_encoded_directory_leaf(leaf: &EncodedDirectoryLeaf) -> Result<()> {
    let bytes = &leaf.bytes;
    if bytes.len() < LEAF_HEADER_BYTES || bytes[..8] != LEAF_MAGIC[..] {
        return Err(corrupt("encoded tenant directory leaf is truncated"));
    }
    let mut header = SliceReader::new(&bytes[8..LEAF_HEADER_BYTES]);
    if header.u16()? != MAJOR
        || header.u16()? != leaf.minor
        || header.u32()? as usize != LEAF_HEADER_BYTES
        || header.u32()? != leaf.entry_count
        || header.u32()? as usize != bytes.len() - LEAF_HEADER_BYTES
        || header.u64()? != 0
        || leaf.entry_count == 0
    {
        return Err(corrupt("encoded tenant directory leaf header is invalid"));
    }
    let mut reader = SliceReader::new(&bytes[LEAF_HEADER_BYTES..]);
    let mut previous = None::<([u8; 32], String)>;
    let mut first = None;
    let mut last = None;
    for _ in 0..leaf.entry_count {
        let digest: [u8; 32] = reader
            .take(32)?
            .try_into()
            .map_err(|_| corrupt("encoded tenant digest is invalid"))?;
        let tenant_bytes = usize::from(reader.u16()?);
        if reader.u16()? != 0 || tenant_bytes == 0 || tenant_bytes > MAX_STRING_BYTES {
            return Err(corrupt("encoded tenant string header is invalid"));
        }
        let tenant = std::str::from_utf8(reader.take(tenant_bytes)?)
            .map_err(|_| corrupt("encoded tenant ID is not UTF-8"))?;
        TenantId::parse(tenant).map_err(|_| corrupt("encoded tenant ID is invalid"))?;
        if tenant_digest(tenant) != digest {
            return Err(corrupt("encoded tenant digest does not bind its ID"));
        }
        let location = decode_tenant_location(&mut reader, leaf.minor)?;
        if location.data_start >= location.data_end
            || location.page_count == 0
            || location.record_count == 0
        {
            return Err(corrupt("encoded tenant data location is invalid"));
        }
        if previous.as_ref().is_some_and(|value| {
            value
                .0
                .cmp(&digest)
                .then_with(|| value.1.as_str().cmp(tenant))
                != Ordering::Less
        }) {
            return Err(corrupt(
                "encoded tenant directory entries are not strictly ordered",
            ));
        }
        previous = Some((digest, tenant.to_owned()));
        first.get_or_insert(digest);
        last = Some(digest);
    }
    reader.finish()?;
    if first != Some(leaf.first_digest) || last != Some(leaf.last_digest) {
        return Err(corrupt(
            "encoded tenant leaf bounds do not match its descriptor",
        ));
    }
    Ok(())
}

fn parse_leaf(
    bytes: &[u8],
    root: &RootEntry,
    target: &TenantId,
    expected_minor: u16,
) -> Result<Option<TenantLocation>> {
    let target_digest = tenant_digest(target.as_str());
    let mut found = None;
    visit_leaf(bytes, root, expected_minor, |digest, tenant, location| {
        if digest == target_digest && tenant == target.as_str() && found.replace(location).is_some()
        {
            return Err(corrupt("tenant directory contains a duplicate ID"));
        }
        Ok(())
    })?;
    Ok(found)
}

fn visit_leaf(
    bytes: &[u8],
    root: &RootEntry,
    expected_minor: u16,
    mut visitor: impl FnMut([u8; 32], &str, TenantLocation) -> Result<()>,
) -> Result<()> {
    if bytes.len() < LEAF_HEADER_BYTES || bytes[..8] != LEAF_MAGIC[..] {
        return Err(corrupt("tenant directory leaf is truncated"));
    }
    let mut header = SliceReader::new(&bytes[8..LEAF_HEADER_BYTES]);
    if header.u16()? != MAJOR
        || header.u16()? != expected_minor
        || header.u32()? as usize != LEAF_HEADER_BYTES
        || header.u32()? != root.entry_count
        || header.u32()? as usize != bytes.len() - LEAF_HEADER_BYTES
        || header.u64()? != 0
    {
        return Err(corrupt("tenant directory leaf header is invalid"));
    }
    let mut reader = SliceReader::new(&bytes[LEAF_HEADER_BYTES..]);
    let mut previous: Option<([u8; 32], String)> = None;
    let mut first = None;
    let mut last = None;
    for _ in 0..root.entry_count {
        let digest: [u8; 32] = reader
            .take(32)?
            .try_into()
            .map_err(|_| corrupt("tenant digest is invalid"))?;
        let tenant_bytes = usize::from(reader.u16()?);
        if reader.u16()? != 0 || tenant_bytes == 0 || tenant_bytes > MAX_STRING_BYTES {
            return Err(corrupt("tenant directory string header is invalid"));
        }
        let tenant = std::str::from_utf8(reader.take(tenant_bytes)?)
            .map_err(|_| corrupt("tenant directory ID is not UTF-8"))?;
        TenantId::parse(tenant).map_err(|_| corrupt("tenant directory ID is invalid"))?;
        if tenant_digest(tenant) != digest {
            return Err(corrupt("tenant directory digest does not bind its ID"));
        }
        let location = decode_tenant_location(&mut reader, expected_minor)?;
        if location.data_start >= location.data_end
            || location.page_count == 0
            || location.record_count == 0
        {
            return Err(corrupt("tenant data location is invalid"));
        }
        if previous.as_ref().is_some_and(|value| {
            value
                .0
                .cmp(&digest)
                .then_with(|| value.1.as_str().cmp(tenant))
                != Ordering::Less
        }) {
            return Err(corrupt("tenant directory entries are not strictly ordered"));
        }
        let owned = tenant.to_owned();
        previous = Some((digest, owned));
        first.get_or_insert(digest);
        last = Some(digest);
        visitor(digest, tenant, location)?;
    }
    reader.finish()?;
    if first != Some(root.first_digest) || last != Some(root.last_digest) {
        return Err(corrupt("tenant leaf bounds do not match the root"));
    }
    Ok(())
}

#[cfg(test)]
#[path = "directory_tests.rs"]
mod tests;
