use std::cmp::Ordering;
use std::io::Write;
use std::sync::Arc;

use cognivium_common::{ResourceBudget, Result, checksum};
use cognivium_index_api::ArtifactByteSource;
use cognivium_types::TenantId;

use crate::config::{MAX_COLLISION_LEAVES, MAX_ROOT_BYTES, MAX_STRING_BYTES, PagedVectorConfig};
use crate::metrics::PagedVectorMetrics;
use crate::model::TenantLocation;

use super::bytes::{
    SliceReader, overwrite_u32, put_u16, put_u32, put_u64, read_source, read_source_vec,
    tenant_digest,
};
use super::{corrupt, incompatible, limit};

const MAGIC: &[u8; 8] = b"CGVPDIR1";
const LEAF_MAGIC: &[u8; 8] = b"CGVPLEF1";
const MAJOR: u16 = 1;
const MINOR: u16 = 0;
const HEADER_BYTES: usize = 96;
const ROOT_ENTRY_BYTES: usize = 88;
const LEAF_HEADER_BYTES: usize = 32;

#[derive(Debug, Clone, Copy)]
struct RootEntry {
    first_digest: [u8; 32],
    last_digest: [u8; 32],
    leaf_offset: u64,
    leaf_bytes: u32,
    entry_count: u32,
    leaf_crc32: u32,
}

#[derive(Debug)]
struct LeafBuild {
    bytes: Vec<u8>,
    first_digest: [u8; 32],
    last_digest: [u8; 32],
    entry_count: u32,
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

#[derive(Debug)]
pub(crate) struct DirectoryIndex {
    source: Arc<dyn ArtifactByteSource>,
    roots: Vec<RootEntry>,
    pub(crate) tenant_count: u64,
    pub(crate) record_count: u64,
}

pub(crate) fn write_directory(
    locations: &[(String, TenantLocation)],
    config: &PagedVectorConfig,
    record_count: u64,
    output: &mut dyn Write,
) -> Result<u64> {
    if locations.len() > usize::try_from(config.max_tenants).unwrap_or(usize::MAX) {
        return Err(limit("tenant count exceeds configured limit"));
    }
    let leaves = plan_leaves(locations, config)?;
    let root_bytes = leaves
        .len()
        .checked_mul(ROOT_ENTRY_BYTES)
        .ok_or_else(|| limit("directory root byte count overflow"))?;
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
    let mut header = Vec::with_capacity(HEADER_BYTES);
    header.extend_from_slice(MAGIC);
    put_u16(&mut header, MAJOR);
    put_u16(&mut header, MINOR);
    put_u32(&mut header, HEADER_BYTES as u32);
    put_u32(
        &mut header,
        u32::try_from(leaves.len()).map_err(|_| limit("root count exceeds u32"))?,
    );
    put_u32(
        &mut header,
        u32::try_from(leaves.len()).map_err(|_| limit("leaf count exceeds u32"))?,
    );
    put_u64(
        &mut header,
        u64::try_from(locations.len()).map_err(|_| limit("tenant count exceeds u64"))?,
    );
    put_u64(&mut header, record_count);
    put_u64(&mut header, HEADER_BYTES as u64);
    put_u64(
        &mut header,
        u64::try_from(root_bytes).map_err(|_| limit("root bytes exceed u64"))?,
    );
    put_u64(
        &mut header,
        u64::try_from(leaf_start).map_err(|_| limit("leaf offset exceeds u64"))?,
    );
    put_u64(
        &mut header,
        u64::try_from(file_bytes).map_err(|_| limit("directory bytes exceed u64"))?,
    );
    put_u32(
        &mut header,
        u32::try_from(config.directory_leaf_bytes)
            .map_err(|_| limit("leaf byte limit exceeds u32"))?,
    );
    put_u32(&mut header, checksum::hash(&root));
    put_u32(&mut header, 0);
    header.resize(HEADER_BYTES, 0);
    let header_crc = checksum::hash(&header[..80]);
    overwrite_u32(&mut header, 80, header_crc)?;
    write_all(output, &header)?;
    write_all(output, &root)?;
    for leaf in leaves {
        let encoded = encode_leaf_range(&locations[leaf.start..leaf.end])?;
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

pub(crate) fn maximum_directory_bytes(locations: &[(String, TenantLocation)]) -> Result<u64> {
    let entries = locations.iter().try_fold(0_u64, |total, (tenant, _)| {
        total
            .checked_add(68_u64.saturating_add(tenant.len() as u64))
            .ok_or_else(|| limit("maximum directory entry bytes overflow"))
    })?;
    let count = locations.len() as u64;
    (HEADER_BYTES as u64)
        .checked_add(entries)
        .and_then(|bytes| {
            bytes.checked_add(count.checked_mul((ROOT_ENTRY_BYTES + LEAF_HEADER_BYTES) as u64)?)
        })
        .ok_or_else(|| limit("maximum directory file bytes overflow"))
}

fn plan_leaves(
    locations: &[(String, TenantLocation)],
    config: &PagedVectorConfig,
) -> Result<Vec<LeafPlan>> {
    let mut plans = Vec::new();
    let mut start = 0_usize;
    let mut payload_bytes = 0_usize;
    for (index, (tenant, location)) in locations.iter().enumerate() {
        let entry = encode_leaf_entry(tenant_digest(tenant), tenant, *location)?;
        if LEAF_HEADER_BYTES
            .checked_add(payload_bytes)
            .and_then(|bytes| bytes.checked_add(entry.len()))
            .is_none_or(|bytes| bytes > config.directory_leaf_bytes)
            && payload_bytes != 0
        {
            plans.push(leaf_plan(locations, start, index)?);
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
        plans.push(leaf_plan(locations, start, locations.len())?);
    }
    Ok(plans)
}

fn leaf_plan(locations: &[(String, TenantLocation)], start: usize, end: usize) -> Result<LeafPlan> {
    let leaf = encode_leaf_range(&locations[start..end])?;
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

fn encode_leaf_range(locations: &[(String, TenantLocation)]) -> Result<LeafBuild> {
    let mut payload = Vec::new();
    let mut first = None;
    let mut last = [0_u8; 32];
    for (tenant, location) in locations {
        let digest = tenant_digest(tenant);
        first.get_or_insert(digest);
        last = digest;
        payload.extend_from_slice(&encode_leaf_entry(digest, tenant, *location)?);
    }
    finish_leaf(
        payload,
        first.ok_or_else(|| corrupt("cannot encode an empty tenant leaf"))?,
        last,
        u32::try_from(locations.len()).map_err(|_| limit("tenant leaf entries exceed u32"))?,
    )
}

fn write_all(output: &mut dyn Write, bytes: &[u8]) -> Result<()> {
    output
        .write_all(bytes)
        .map_err(|value| super::corrupt(format!("artifact stream write failed: {value}")))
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
        let roots = parse_roots(&root, shape.leaf_offset, source.len(), config)?;
        if roots.len() != shape.root_count as usize || roots.len() != shape.leaf_count as usize {
            return Err(corrupt("directory root and leaf counts disagree"));
        }
        Ok(Self {
            source,
            roots,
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

    pub(crate) fn lookup_read_bytes(&self, tenant: &TenantId) -> Result<u64> {
        self.matching_roots(&tenant_digest(tenant.as_str()))?
            .try_fold(0_u64, |total, entry| {
                total
                    .checked_add(u64::from(entry.leaf_bytes))
                    .ok_or_else(|| limit("tenant directory read byte count overflow"))
            })
    }

    pub(crate) fn find_tenant_budgeted(
        &self,
        tenant: &TenantId,
        budget: &mut ResourceBudget,
        metrics: &PagedVectorMetrics,
    ) -> Result<Option<TenantLocation>> {
        budget.consume_io(self.lookup_read_bytes(tenant)?)?;
        let digest = tenant_digest(tenant.as_str());
        let mut found = None;
        for root in self.matching_roots(&digest)? {
            metrics.record_directory_read(u64::from(root.leaf_bytes));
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
            let value = parse_leaf(&bytes, root, tenant)?;
            if value.is_some() && found.replace(value.expect("checked some")).is_some() {
                return Err(corrupt("tenant is duplicated across directory leaves"));
            }
        }
        Ok(found)
    }

    fn matching_roots<'a>(
        &'a self,
        digest: &'a [u8; 32],
    ) -> Result<impl Iterator<Item = &'a RootEntry>> {
        let upper = self
            .roots
            .partition_point(|entry| entry.first_digest <= *digest);
        let mut start = upper.saturating_sub(1);
        while start > 0 && self.roots[start - 1].last_digest >= *digest {
            start -= 1;
        }
        let mut end = upper;
        while end < self.roots.len() && self.roots[end].first_digest <= *digest {
            end += 1;
        }
        while end < self.roots.len() && self.roots[end].first_digest == *digest {
            end += 1;
        }
        if end.saturating_sub(start) > MAX_COLLISION_LEAVES {
            return Err(corrupt("tenant digest spans too many directory leaves"));
        }
        Ok(self.roots[start..end]
            .iter()
            .filter(move |entry| entry.first_digest <= *digest && entry.last_digest >= *digest))
    }
}

#[derive(Debug, Clone, Copy)]
struct DirectoryShape {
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
    if major != MAJOR || minor > MINOR {
        return Err(incompatible(
            "paged vector directory version is unsupported",
        ));
    }
    let expected_root_bytes = u64::from(root_count)
        .checked_mul(ROOT_ENTRY_BYTES as u64)
        .ok_or_else(|| corrupt("directory root bytes overflow"))?;
    if header_bytes as usize != HEADER_BYTES
        || root_count != leaf_count
        || tenant_count > config.max_tenants
        || record_count > config.max_documents
        || u64::from(root_count) > config.max_tenants
        || root_offset != HEADER_BYTES as u64
        || root_bytes != expected_root_bytes
        || root_bytes > MAX_ROOT_BYTES as u64
        || leaf_offset != root_offset + root_bytes
        || file_bytes != source_len
        || maximum_leaf_bytes as usize != config.directory_leaf_bytes
        || checksum::hash(&header[..80]) != header_crc32
        || header[84..].iter().any(|byte| *byte != 0)
        || (tenant_count == 0) != (root_count == 0)
    {
        return Err(corrupt("paged vector directory header is invalid"));
    }
    Ok(DirectoryShape {
        root_count,
        leaf_count,
        tenant_count,
        record_count,
        root_bytes,
        leaf_offset,
        root_crc32,
    })
}

fn parse_roots(
    bytes: &[u8],
    mut expected_leaf_offset: u64,
    file_bytes: u64,
    config: &PagedVectorConfig,
) -> Result<Vec<RootEntry>> {
    if bytes.len() % ROOT_ENTRY_BYTES != 0 {
        return Err(corrupt("directory root bytes are misaligned"));
    }
    let mut roots = Vec::new();
    roots
        .try_reserve_exact(bytes.len() / ROOT_ENTRY_BYTES)
        .map_err(|_| limit("directory roots exceed address space"))?;
    let mut reader = SliceReader::new(bytes);
    let mut previous_last = None;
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
            || leaf_offset != expected_leaf_offset
            || leaf_bytes as usize > config.directory_leaf_bytes
            || leaf_bytes as usize <= LEAF_HEADER_BYTES
            || entry_count == 0
            || leaf_end > file_bytes
            || reserved != 0
        {
            return Err(corrupt("directory root entry is invalid"));
        }
        previous_last = Some(last_digest);
        expected_leaf_offset = leaf_end;
        roots.push(RootEntry {
            first_digest,
            last_digest,
            leaf_offset,
            leaf_bytes,
            entry_count,
            leaf_crc32,
        });
    }
    if expected_leaf_offset != file_bytes {
        return Err(corrupt("directory leaves do not cover the file"));
    }
    Ok(roots)
}

fn encode_leaf_entry(digest: [u8; 32], tenant: &str, location: TenantLocation) -> Result<Vec<u8>> {
    if tenant.is_empty()
        || tenant.len() > MAX_STRING_BYTES
        || location.data_start >= location.data_end
    {
        return Err(limit("tenant directory entry is outside format limits"));
    }
    let mut output = Vec::with_capacity(66 + tenant.len());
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
    Ok(output)
}

fn finish_leaf(
    payload: Vec<u8>,
    first_digest: [u8; 32],
    last_digest: [u8; 32],
    entry_count: u32,
) -> Result<LeafBuild> {
    let mut bytes = Vec::with_capacity(LEAF_HEADER_BYTES + payload.len());
    bytes.extend_from_slice(LEAF_MAGIC);
    put_u16(&mut bytes, MAJOR);
    put_u16(&mut bytes, MINOR);
    put_u32(&mut bytes, LEAF_HEADER_BYTES as u32);
    put_u32(&mut bytes, entry_count);
    put_u32(
        &mut bytes,
        u32::try_from(payload.len()).map_err(|_| limit("leaf payload exceeds u32"))?,
    );
    put_u64(&mut bytes, 0);
    bytes.extend_from_slice(&payload);
    Ok(LeafBuild {
        bytes,
        first_digest,
        last_digest,
        entry_count,
    })
}

fn parse_leaf(bytes: &[u8], root: &RootEntry, target: &TenantId) -> Result<Option<TenantLocation>> {
    if bytes.len() < LEAF_HEADER_BYTES || bytes[..8] != LEAF_MAGIC[..] {
        return Err(corrupt("tenant directory leaf is truncated"));
    }
    let mut header = SliceReader::new(&bytes[8..LEAF_HEADER_BYTES]);
    if header.u16()? != MAJOR
        || header.u16()? > MINOR
        || header.u32()? as usize != LEAF_HEADER_BYTES
        || header.u32()? != root.entry_count
        || header.u32()? as usize != bytes.len() - LEAF_HEADER_BYTES
        || header.u64()? != 0
    {
        return Err(corrupt("tenant directory leaf header is invalid"));
    }
    let target_digest = tenant_digest(target.as_str());
    let mut reader = SliceReader::new(&bytes[LEAF_HEADER_BYTES..]);
    let mut previous: Option<([u8; 32], String)> = None;
    let mut first = None;
    let mut last = None;
    let mut found = None;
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
        let location = TenantLocation {
            data_start: reader.u64()?,
            data_end: reader.u64()?,
            page_count: reader.u32()?,
            record_count: {
                if reader.u32()? != 0 {
                    return Err(corrupt("tenant directory reserved field is non-zero"));
                }
                reader.u64()?
            },
        };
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
        if digest == target_digest && tenant == target.as_str() && found.replace(location).is_some()
        {
            return Err(corrupt("tenant directory contains a duplicate ID"));
        }
    }
    reader.finish()?;
    if first != Some(root.first_digest) || last != Some(root.last_digest) {
        return Err(corrupt("tenant leaf bounds do not match the root"));
    }
    Ok(found)
}
