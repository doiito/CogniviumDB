use std::collections::BTreeMap;
use std::sync::Arc;

use cognivium_common::{ResourceBudget, Result, StableError, checksum};
use cognivium_index_api::ArtifactByteSource;
use cognivium_types::{ResourceId, TenantId};

use crate::metrics::PagedVectorMetrics;
use crate::model::RouteLocation;

use super::bytes::{
    SliceReader, overwrite_u32, put_u16, put_u32, put_u64, read_source, tenant_digest,
};
use super::data::PageFence;
use super::page_route::{
    DecodedRouteNode, EncodedRouteNode, RouteChild, RouteNodeEntry, decode_route_node,
    encode_internal_node, encode_leaf_node,
};
use super::{corrupt, incompatible, limit};

const MAGIC: &[u8; 8] = b"CGVPRTF1";
const MAJOR: u16 = 1;
const MINOR: u16 = 0;
const HEADER_BYTES: usize = 128;
const HEADER_CRC_OFFSET: usize = 64;
pub(crate) const MAX_ROUTE_HEIGHT: u16 = 8;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct PageRouteSummary {
    pub(crate) tenant_count: u64,
    pub(crate) entry_count: u64,
    pub(crate) node_count: u64,
    pub(crate) leaf_count: u64,
    pub(crate) maximum_height: u16,
    pub(crate) file_bytes: u64,
}

#[derive(Debug)]
pub(crate) struct PageRouteBuild {
    pub(crate) bytes: Vec<u8>,
    pub(crate) locations: Vec<(String, RouteLocation)>,
    pub(crate) summary: PageRouteSummary,
}

#[derive(Debug)]
pub(crate) struct PageRouteIndex {
    source: Arc<dyn ArtifactByteSource>,
    summary: PageRouteSummary,
    maximum_node_bytes: usize,
}

impl PageRouteIndex {
    pub(crate) fn open(
        source: Arc<dyn ArtifactByteSource>,
        maximum_node_bytes: usize,
    ) -> Result<Self> {
        let header = read_source::<HEADER_BYTES>(source.as_ref(), 0)?;
        let summary = inspect_page_route_header(&header, maximum_node_bytes)?;
        if summary.file_bytes != source.len() {
            return Err(corrupt("page route length disagrees with its header"));
        }
        Ok(Self {
            source,
            summary,
            maximum_node_bytes,
        })
    }

    pub(crate) fn summary(&self) -> PageRouteSummary {
        self.summary
    }

    pub(crate) fn locate(
        &self,
        tenant: &TenantId,
        location: RouteLocation,
        candidates: &[ResourceId],
        budget: &mut ResourceBudget,
        metrics: &PagedVectorMetrics,
    ) -> Result<Vec<(ResourceId, PageFence)>> {
        validate_route_location(location, self.source.len())?;
        if candidates
            .windows(2)
            .any(|pair| pair[0].as_str() >= pair[1].as_str())
        {
            return Err(corrupt("route candidates are not strictly ordered"));
        }
        if candidates.is_empty() {
            return Ok(Vec::new());
        }
        let tenant_digest = tenant_digest(tenant.as_str());
        let root = NodeLocator {
            offset: location.root_offset,
            bytes: location.root_bytes,
            level: location.height - 1,
            crc32: None,
        };
        let mut pending = vec![(root, candidates.to_vec())];
        let mut visited = std::collections::BTreeSet::new();
        let mut found = Vec::new();
        while let Some((locator, keys)) = pending.pop() {
            if !visited.insert(locator) {
                return Err(corrupt("route tree aliases or cycles through one node"));
            }
            let node = self.load_node(tenant_digest, location, locator, budget, metrics)?;
            let mut children = BTreeMap::<NodeLocator, Vec<ResourceId>>::new();
            for key in keys {
                match node.route(&key) {
                    Some(RouteNodeEntry::Leaf(fence)) => found.push((key, fence.clone())),
                    Some(RouteNodeEntry::Internal(child)) => {
                        let child_locator = NodeLocator {
                            offset: child.child_offset,
                            bytes: child.child_bytes,
                            level: child.child_level,
                            crc32: Some(child.child_crc32),
                        };
                        children.entry(child_locator).or_default().push(key);
                    }
                    None => {}
                }
            }
            pending.extend(children.into_iter());
        }
        found.sort_by(|left, right| left.0.cmp(&right.0));
        Ok(found)
    }

    fn load_node(
        &self,
        tenant_digest: [u8; 32],
        route: RouteLocation,
        locator: NodeLocator,
        budget: &mut ResourceBudget,
        metrics: &PagedVectorMetrics,
    ) -> Result<DecodedRouteNode> {
        validate_node_locator(route, locator, self.maximum_node_bytes)?;
        let bytes_len = locator.bytes as usize;
        budget.consume_io(u64::from(locator.bytes))?;
        let mut bytes = vec![0; bytes_len];
        self.source
            .read_exact_at(locator.offset, &mut bytes)
            .map_err(|value| StableError::new("ARTIFACT_RANGE_IO", value.to_string()))?;
        metrics.record_route_read(bytes_len);
        metrics.record_checksum(bytes_len);
        if locator
            .crc32
            .is_some_and(|expected| checksum::hash(&bytes) != expected)
        {
            metrics.record_checksum_failure();
            return Err(corrupt("route child checksum is invalid"));
        }
        let node = decode_route_node(&bytes, tenant_digest, self.maximum_node_bytes)?;
        if node.level != locator.level {
            return Err(corrupt("route node level disagrees with its locator"));
        }
        metrics.record_route_node_verified();
        Ok(node)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct NodeLocator {
    offset: u64,
    bytes: u32,
    level: u16,
    crc32: Option<u32>,
}

pub(crate) fn build_page_routes(
    fences: &[(String, PageFence)],
    maximum_node_bytes: usize,
) -> Result<PageRouteBuild> {
    validate_node_limit(maximum_node_bytes)?;
    let mut bytes = vec![0; HEADER_BYTES];
    let mut locations = Vec::new();
    let mut summary = PageRouteSummary {
        file_bytes: HEADER_BYTES as u64,
        ..PageRouteSummary::default()
    };
    let mut start = 0;
    while start < fences.len() {
        let tenant = &fences[start].0;
        let mut end = start + 1;
        while end < fences.len() && fences[end].0 == *tenant {
            end += 1;
        }
        if start != 0
            && fences[start - 1]
                .1
                .tenant_digest
                .cmp(&fences[start].1.tenant_digest)
                .then_with(|| fences[start - 1].0.cmp(tenant))
                != std::cmp::Ordering::Less
        {
            return Err(corrupt("page route tenants are not strictly ordered"));
        }
        let location = build_tenant_routes(
            tenant,
            &fences[start..end],
            maximum_node_bytes,
            &mut bytes,
            &mut summary,
        )?;
        locations.push((tenant.clone(), location));
        start = end;
    }
    summary.tenant_count = locations.len() as u64;
    summary.file_bytes = bytes.len() as u64;
    let header = encode_header(summary, maximum_node_bytes)?;
    bytes[..HEADER_BYTES].copy_from_slice(&header);
    Ok(PageRouteBuild {
        bytes,
        locations,
        summary,
    })
}

pub(crate) fn inspect_page_route_header(
    bytes: &[u8],
    maximum_node_bytes: usize,
) -> Result<PageRouteSummary> {
    if bytes.len() != HEADER_BYTES || bytes[..8] != MAGIC[..] {
        return Err(incompatible("page route file header is unsupported"));
    }
    let mut reader = SliceReader::new(&bytes[8..]);
    let major = reader.u16()?;
    let minor = reader.u16()?;
    let header_bytes = reader.u32()? as usize;
    let tenant_count = reader.u64()?;
    let entry_count = reader.u64()?;
    let node_count = reader.u64()?;
    let leaf_count = reader.u64()?;
    let file_bytes = reader.u64()?;
    let encoded_node_bytes = reader.u32()? as usize;
    let maximum_height = reader.u16()?;
    let reserved = reader.u16()?;
    let header_crc32 = reader.u32()?;
    if reader
        .take(reader.remaining())?
        .iter()
        .any(|byte| *byte != 0)
    {
        return Err(corrupt("page route header reserved bytes are non-zero"));
    }
    if major != MAJOR || minor != MINOR {
        return Err(incompatible("page route file version is unsupported"));
    }
    if header_bytes != HEADER_BYTES
        || encoded_node_bytes != maximum_node_bytes
        || reserved != 0
        || maximum_height > MAX_ROUTE_HEIGHT
        || (tenant_count == 0)
            != (entry_count == 0
                && node_count == 0
                && leaf_count == 0
                && maximum_height == 0
                && file_bytes == HEADER_BYTES as u64)
        || (tenant_count != 0
            && (entry_count == 0
                || node_count < tenant_count
                || leaf_count < tenant_count
                || maximum_height == 0
                || file_bytes <= HEADER_BYTES as u64))
        || checksum::hash(&bytes[..HEADER_CRC_OFFSET]) != header_crc32
    {
        return Err(corrupt("page route file header shape is invalid"));
    }
    Ok(PageRouteSummary {
        tenant_count,
        entry_count,
        node_count,
        leaf_count,
        maximum_height,
        file_bytes,
    })
}

fn build_tenant_routes(
    tenant: &str,
    fences: &[(String, PageFence)],
    maximum_node_bytes: usize,
    output: &mut Vec<u8>,
    summary: &mut PageRouteSummary,
) -> Result<RouteLocation> {
    let digest = tenant_digest(tenant);
    let entries: Vec<_> = fences
        .iter()
        .map(|(owner, fence)| {
            if owner != tenant || fence.tenant_digest != digest {
                return Err(corrupt("page route fence tenant binding is invalid"));
            }
            Ok(fence.clone())
        })
        .collect::<Result<_>>()?;
    validate_global_fences(&entries)?;
    let route_start = output.len() as u64;
    let leaf_chunks = pack_leaf_chunks(digest, &entries, maximum_node_bytes)?;
    let leaf_count = u32::try_from(leaf_chunks.len())
        .map_err(|_| limit("tenant route leaf count exceeds u32"))?;
    let mut offsets = Vec::with_capacity(leaf_chunks.len());
    let mut next_offset = route_start;
    for node in &leaf_chunks {
        offsets.push(next_offset);
        next_offset = next_offset
            .checked_add(node.bytes.len() as u64)
            .ok_or_else(|| limit("route leaf offset overflows"))?;
    }
    let mut children = Vec::with_capacity(leaf_chunks.len());
    for (index, chunk) in leaf_chunks.iter().enumerate() {
        let next_leaf = offsets.get(index + 1).copied().unwrap_or(0);
        let encoded = encode_leaf_node(digest, &chunk.entries, next_leaf, maximum_node_bytes)?;
        if encoded.bytes.len() != chunk.bytes.len() {
            return Err(corrupt("route leaf changed between planning and emission"));
        }
        verify_emitted_node(&encoded, digest, maximum_node_bytes)?;
        let offset = output.len() as u64;
        output.extend_from_slice(&encoded.bytes);
        children.push(child_from_node(offset, &encoded)?);
    }
    summary.leaf_count = summary
        .leaf_count
        .checked_add(u64::from(leaf_count))
        .ok_or_else(|| limit("route leaf total overflows"))?;
    summary.node_count = summary
        .node_count
        .checked_add(u64::from(leaf_count))
        .ok_or_else(|| limit("route node total overflows"))?;

    let mut level = 1_u16;
    while children.len() > 1 {
        if level >= MAX_ROUTE_HEIGHT {
            return Err(limit("tenant route tree exceeds maximum height"));
        }
        let groups = pack_internal_chunks(digest, level, &children, maximum_node_bytes)?;
        let mut parents = Vec::with_capacity(groups.len());
        for group in groups {
            let encoded = encode_internal_node(digest, level, &group, maximum_node_bytes)?;
            verify_emitted_node(&encoded, digest, maximum_node_bytes)?;
            let offset = output.len() as u64;
            output.extend_from_slice(&encoded.bytes);
            parents.push(child_from_node(offset, &encoded)?);
            summary.node_count = summary
                .node_count
                .checked_add(1)
                .ok_or_else(|| limit("route node total overflows"))?;
        }
        children = parents;
        level = level
            .checked_add(1)
            .ok_or_else(|| limit("route tree level overflows"))?;
    }
    let root = children
        .pop()
        .ok_or_else(|| corrupt("tenant route tree has no root"))?;
    let height = root
        .child_level
        .checked_add(1)
        .ok_or_else(|| limit("route height overflows"))?;
    let route_end = output.len() as u64;
    let entry_count =
        u32::try_from(entries.len()).map_err(|_| limit("tenant route entry count exceeds u32"))?;
    summary.entry_count = summary
        .entry_count
        .checked_add(entries.len() as u64)
        .ok_or_else(|| limit("route entry total overflows"))?;
    summary.maximum_height = summary.maximum_height.max(height);
    Ok(RouteLocation {
        route_start,
        route_end,
        root_offset: root.child_offset,
        root_bytes: root.child_bytes,
        height,
        leaf_count,
        entry_count,
    })
}

#[derive(Debug)]
struct PlannedLeaf {
    bytes: Vec<u8>,
    entries: Vec<PageFence>,
}

fn pack_leaf_chunks(
    tenant: [u8; 32],
    entries: &[PageFence],
    maximum_node_bytes: usize,
) -> Result<Vec<PlannedLeaf>> {
    let mut result = Vec::new();
    let mut pending = Vec::new();
    for entry in entries {
        pending.push(entry.clone());
        match encode_leaf_node(tenant, &pending, 0, maximum_node_bytes) {
            Ok(_) => {}
            Err(error) if error.code == "PAGED_VECTOR_LIMIT" && pending.len() > 1 => {
                let overflow = pending.pop().expect("pending has at least two entries");
                let encoded = encode_leaf_node(tenant, &pending, 0, maximum_node_bytes)?;
                result.push(PlannedLeaf {
                    bytes: encoded.bytes,
                    entries: std::mem::take(&mut pending),
                });
                pending.push(overflow);
                encode_leaf_node(tenant, &pending, 0, maximum_node_bytes)?;
            }
            Err(error) => return Err(error),
        }
    }
    if !pending.is_empty() {
        let encoded = encode_leaf_node(tenant, &pending, 0, maximum_node_bytes)?;
        result.push(PlannedLeaf {
            bytes: encoded.bytes,
            entries: pending,
        });
    }
    Ok(result)
}

fn pack_internal_chunks(
    tenant: [u8; 32],
    level: u16,
    entries: &[RouteChild],
    maximum_node_bytes: usize,
) -> Result<Vec<Vec<RouteChild>>> {
    let mut result = Vec::new();
    let mut pending = Vec::new();
    for entry in entries {
        pending.push(entry.clone());
        match encode_internal_node(tenant, level, &pending, maximum_node_bytes) {
            Ok(_) => {}
            Err(error) if error.code == "PAGED_VECTOR_LIMIT" && pending.len() > 1 => {
                let overflow = pending.pop().expect("pending has at least two entries");
                encode_internal_node(tenant, level, &pending, maximum_node_bytes)?;
                result.push(std::mem::take(&mut pending));
                pending.push(overflow);
                encode_internal_node(tenant, level, &pending, maximum_node_bytes)?;
            }
            Err(error) => return Err(error),
        }
    }
    if !pending.is_empty() {
        result.push(pending);
    }
    if result.len() >= entries.len() && entries.len() > 1 {
        return Err(limit("route internal node fanout cannot reduce the tree"));
    }
    Ok(result)
}

fn child_from_node(offset: u64, node: &EncodedRouteNode) -> Result<RouteChild> {
    Ok(RouteChild {
        first_resource: node.first_resource.clone(),
        last_resource: node.last_resource.clone(),
        child_offset: offset,
        child_bytes: u32::try_from(node.bytes.len())
            .map_err(|_| limit("route child bytes exceed u32"))?,
        child_level: node.level,
        entry_count: node.entry_count,
        child_crc32: node.crc32,
    })
}

fn verify_emitted_node(
    node: &EncodedRouteNode,
    tenant: [u8; 32],
    maximum_node_bytes: usize,
) -> Result<()> {
    let decoded = decode_route_node(&node.bytes, tenant, maximum_node_bytes)?;
    if decoded.level != node.level
        || decoded.first_resource != node.first_resource
        || decoded.last_resource != node.last_resource
        || decoded.entries.len() != node.entry_count as usize
        || checksum::hash(&node.bytes) != node.crc32
    {
        return Err(corrupt(
            "emitted route node failed canonical self-verification",
        ));
    }
    Ok(())
}

fn validate_global_fences(entries: &[PageFence]) -> Result<()> {
    if entries.is_empty() {
        return Err(corrupt("tenant route has no page fences"));
    }
    for pair in entries.windows(2) {
        let left_end = pair[0]
            .data_offset
            .checked_add(u64::from(pair[0].data_bytes))
            .ok_or_else(|| corrupt("route data page range overflows"))?;
        if pair[0].last_resource >= pair[1].first_resource || left_end != pair[1].data_offset {
            return Err(corrupt(
                "tenant route page fences are unordered or noncontiguous",
            ));
        }
    }
    Ok(())
}

fn validate_route_location(location: RouteLocation, file_bytes: u64) -> Result<()> {
    let root_end = location
        .root_offset
        .checked_add(u64::from(location.root_bytes))
        .ok_or_else(|| corrupt("route root range overflows"))?;
    if location.route_start < HEADER_BYTES as u64
        || location.route_start >= location.route_end
        || location.route_end > file_bytes
        || location.root_offset < location.route_start
        || root_end > location.route_end
        || location.root_bytes == 0
        || !(1..=MAX_ROUTE_HEIGHT).contains(&location.height)
        || location.leaf_count == 0
        || location.entry_count == 0
    {
        return Err(corrupt("route location is outside its file"));
    }
    Ok(())
}

fn validate_node_locator(
    route: RouteLocation,
    locator: NodeLocator,
    maximum_node_bytes: usize,
) -> Result<()> {
    let end = locator
        .offset
        .checked_add(u64::from(locator.bytes))
        .ok_or_else(|| corrupt("route node locator overflows"))?;
    if locator.offset < route.route_start
        || end > route.route_end
        || locator.bytes == 0
        || locator.bytes as usize > maximum_node_bytes
        || locator.level >= route.height
    {
        return Err(corrupt("route node locator is outside its tenant range"));
    }
    Ok(())
}

fn validate_node_limit(maximum_node_bytes: usize) -> Result<()> {
    if !(16 * 1024..=4 * 1024 * 1024).contains(&maximum_node_bytes) {
        return Err(limit(
            "route node byte limit is outside the supported range",
        ));
    }
    Ok(())
}

fn encode_header(summary: PageRouteSummary, maximum_node_bytes: usize) -> Result<Vec<u8>> {
    let mut bytes = Vec::with_capacity(HEADER_BYTES);
    bytes.extend_from_slice(MAGIC);
    put_u16(&mut bytes, MAJOR);
    put_u16(&mut bytes, MINOR);
    put_u32(&mut bytes, HEADER_BYTES as u32);
    put_u64(&mut bytes, summary.tenant_count);
    put_u64(&mut bytes, summary.entry_count);
    put_u64(&mut bytes, summary.node_count);
    put_u64(&mut bytes, summary.leaf_count);
    put_u64(&mut bytes, summary.file_bytes);
    put_u32(
        &mut bytes,
        u32::try_from(maximum_node_bytes).map_err(|_| limit("route node limit exceeds u32"))?,
    );
    put_u16(&mut bytes, summary.maximum_height);
    put_u16(&mut bytes, 0);
    put_u32(&mut bytes, 0);
    bytes.resize(HEADER_BYTES, 0);
    let crc = checksum::hash(&bytes[..HEADER_CRC_OFFSET]);
    overwrite_u32(&mut bytes, HEADER_CRC_OFFSET, crc)?;
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;

    use super::super::page_route::{RouteNodeEntry, decode_route_node};
    use super::*;
    use cognivium_common::Deadline;

    #[derive(Debug)]
    struct CountingSource {
        bytes: Vec<u8>,
        calls: AtomicU64,
    }

    impl ArtifactByteSource for CountingSource {
        fn len(&self) -> u64 {
            self.bytes.len() as u64
        }

        fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            let start = offset as usize;
            let end = start.saturating_add(output.len());
            output.copy_from_slice(
                self.bytes
                    .get(start..end)
                    .ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof))?,
            );
            Ok(())
        }
    }

    fn fence(tenant: &str, page: u64, first: u64, last: u64) -> (String, PageFence) {
        (
            tenant.to_owned(),
            PageFence {
                tenant_digest: tenant_digest(tenant),
                first_resource: format!("resource-{first:06}"),
                last_resource: format!("resource-{last:06}"),
                data_offset: 96 + page * 1_000,
                data_bytes: 1_000,
                record_count: u32::try_from(last - first + 1).unwrap(),
                data_header_crc32: page as u32 + 17,
            },
        )
    }

    #[test]
    fn empty_file_has_canonical_checked_header() {
        let build = build_page_routes(&[], 16 * 1024).unwrap();
        assert_eq!(build.bytes.len(), HEADER_BYTES);
        assert_eq!(
            inspect_page_route_header(&build.bytes, 16 * 1024).unwrap(),
            build.summary
        );
    }

    #[test]
    fn multiple_tenants_build_bounded_trees_and_bind_roots() {
        let mut fences = Vec::new();
        let mut page = 0;
        for tenant in ["tenant-a", "tenant-b"] {
            for index in 0..2_000_u64 {
                fences.push(fence(tenant, page, index * 4, index * 4 + 3));
                page += 1;
            }
        }
        let build = build_page_routes(&fences, 16 * 1024).unwrap();
        assert_eq!(build.locations.len(), 2);
        assert_eq!(build.summary.entry_count, 4_000);
        assert!(build.summary.leaf_count > 2);
        assert!(build.summary.maximum_height >= 2);
        let header = inspect_page_route_header(&build.bytes[..HEADER_BYTES], 16 * 1024).unwrap();
        assert_eq!(header, build.summary);
        for (tenant, location) in &build.locations {
            let start = location.root_offset as usize;
            let end = start + location.root_bytes as usize;
            let root =
                decode_route_node(&build.bytes[start..end], tenant_digest(tenant), 16 * 1024)
                    .unwrap();
            assert_eq!(root.level + 1, location.height);
            assert!(matches!(root.entries[0], RouteNodeEntry::Internal(_)));
            assert_eq!(location.entry_count, 2_000);
        }
    }

    #[test]
    fn long_prefixes_are_canonical_and_corruption_is_detected() {
        let tenant = "tenant-a";
        let mut fences = Vec::new();
        for index in 0..40_u64 {
            let mut value = fence(tenant, index, index * 4, index * 4 + 3);
            value.1.first_resource = format!("{}-{index:04}-a", "r".repeat(240));
            value.1.last_resource = format!("{}-{index:04}-z", "r".repeat(240));
            fences.push(value);
        }
        let one = build_page_routes(&fences, 16 * 1024).unwrap();
        let two = build_page_routes(&fences, 16 * 1024).unwrap();
        assert_eq!(one.bytes, two.bytes);
        let mut header = one.bytes[..HEADER_BYTES].to_vec();
        header[24] ^= 0x20;
        assert!(inspect_page_route_header(&header, 16 * 1024).is_err());
    }

    #[test]
    fn tenant_order_fence_contiguity_and_minimum_fanout_fail_closed() {
        let mut reversed = vec![fence("tenant-b", 0, 0, 3), fence("tenant-a", 1, 0, 3)];
        assert!(build_page_routes(&reversed, 16 * 1024).is_err());
        reversed = vec![fence("tenant-a", 0, 0, 3), fence("tenant-a", 2, 4, 7)];
        assert!(build_page_routes(&reversed, 16 * 1024).is_err());
        assert!(build_page_routes(&[], 4 * 1024).is_err());
    }

    #[test]
    fn batched_lookup_reads_each_shared_route_node_once() {
        let tenant = "tenant-a";
        let fences = (0..2_000_u64)
            .map(|index| fence(tenant, index, index * 4, index * 4 + 3))
            .collect::<Vec<_>>();
        let build = build_page_routes(&fences, 16 * 1024).unwrap();
        let location = build.locations[0].1;
        let source = Arc::new(CountingSource {
            bytes: build.bytes,
            calls: AtomicU64::new(0),
        });
        let index = PageRouteIndex::open(source.clone(), 16 * 1024).unwrap();
        let tenant = TenantId::parse(tenant).unwrap();
        let candidates = [1_u64, 2, 3, 4, 5, 3_999, 7_999]
            .into_iter()
            .map(|value| ResourceId::parse(format!("resource-{value:06}")).unwrap())
            .collect::<Vec<_>>();
        let metrics = PagedVectorMetrics::default();
        let mut budget = ResourceBudget::new(
            candidates.len(),
            u64::MAX,
            Deadline::after(Duration::from_secs(10)),
        );
        let found = index
            .locate(&tenant, location, &candidates, &mut budget, &metrics)
            .unwrap();
        assert_eq!(found.len(), candidates.len());
        assert!(source.calls.load(Ordering::Relaxed) < candidates.len() as u64);
        let metrics = metrics.snapshot();
        assert_eq!(metrics.route_read_calls, metrics.route_nodes_verified);
        assert_eq!(
            metrics.route_read_calls + 1,
            source.calls.load(Ordering::Relaxed)
        );
        assert!(metrics.route_read_bytes > 0);
    }
}
