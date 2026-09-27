use std::ops::Range;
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
use super::page_route::{DecodedRouteNode, RouteNodeEntry, RouteNodeKind, decode_route_node};
use super::page_route_scrub::{PageRouteScrubSummary, scrub_tenant_route};
use super::page_route_stream::RouteStreamWriter;
use super::{corrupt, incompatible, limit};

const MAGIC: &[u8; 8] = b"CGVPRTF1";
const MAJOR: u16 = 1;
const MINOR: u16 = 0;
pub(crate) const PAGE_ROUTE_HEADER_BYTES: usize = 128;
const HEADER_BYTES: usize = PAGE_ROUTE_HEADER_BYTES;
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

    pub(crate) fn locate<'a>(
        &self,
        tenant: &TenantId,
        location: RouteLocation,
        candidates: &'a [ResourceId],
        budget: &mut ResourceBudget,
        metrics: &PagedVectorMetrics,
        mut visitor: impl FnMut(&'a ResourceId, &PageFence) -> Result<()>,
    ) -> Result<()> {
        validate_route_location(location, self.source.len())?;
        if candidates
            .windows(2)
            .any(|pair| pair[0].as_str() >= pair[1].as_str())
        {
            return Err(corrupt("route candidates are not strictly ordered"));
        }
        if candidates.is_empty() {
            return Ok(());
        }
        let tenant_digest = tenant_digest(tenant.as_str());
        let root = NodeLocator {
            offset: location.root_offset,
            bytes: location.root_bytes,
            level: location.height - 1,
            crc32: None,
        };
        let mut pending = vec![(root, 0..candidates.len())];
        let mut visited = std::collections::BTreeSet::new();
        while let Some((locator, candidate_range)) = pending.pop() {
            if !visited.insert(locator) {
                return Err(corrupt("route tree aliases or cycles through one node"));
            }
            let node = self.load_node(tenant_digest, location, locator, budget, metrics)?;
            match node.kind {
                RouteNodeKind::Leaf => {
                    for index in candidate_range {
                        match node.route(&candidates[index]) {
                            Some(RouteNodeEntry::Leaf(fence)) => {
                                visitor(&candidates[index], fence)?;
                            }
                            Some(RouteNodeEntry::Internal(_)) => {
                                return Err(corrupt("route leaf contains an internal child"));
                            }
                            None => {}
                        }
                    }
                }
                RouteNodeKind::Internal => {
                    let children = internal_child_ranges(&node, candidates, candidate_range)?;
                    // The task stack is LIFO. Reverse insertion makes the next
                    // pop the lowest child offset and preserves forward HDD I/O.
                    pending.extend(children.into_iter().rev());
                }
            }
        }
        Ok(())
    }

    pub(crate) fn scrub_tenant(
        &self,
        tenant: &str,
        location: RouteLocation,
        budget: &mut ResourceBudget,
        metrics: &PagedVectorMetrics,
        visitor: impl FnMut(&PageFence, &mut ResourceBudget) -> Result<()>,
    ) -> Result<PageRouteScrubSummary> {
        validate_route_location(location, self.source.len())?;
        scrub_tenant_route(
            self.source.as_ref(),
            self.maximum_node_bytes,
            tenant,
            location,
            budget,
            metrics,
            visitor,
        )
    }

    /// Visits every leaf fence in physical resource order while retaining at
    /// most one decoded route node. The route height is format-bounded.
    pub(crate) fn visit_tenant_fences(
        &self,
        tenant: &TenantId,
        location: RouteLocation,
        budget: &mut ResourceBudget,
        metrics: &PagedVectorMetrics,
        mut visitor: impl FnMut(&PageFence, &mut ResourceBudget) -> Result<()>,
    ) -> Result<()> {
        validate_route_location(location, self.source.len())?;
        let root = NodeLocator {
            offset: location.root_offset,
            bytes: location.root_bytes,
            level: location.height - 1,
            crc32: None,
        };
        let mut state = RouteVisitState::default();
        let entries = self.visit_node(
            tenant_digest(tenant.as_str()),
            location,
            root,
            budget,
            metrics,
            &mut state,
            &mut visitor,
        )?;
        if entries != u64::from(location.entry_count)
            || state.leaves != u64::from(location.leaf_count)
        {
            return Err(corrupt(
                "route traversal counts disagree with the tenant locator",
            ));
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn visit_node(
        &self,
        tenant_digest: [u8; 32],
        route: RouteLocation,
        locator: NodeLocator,
        budget: &mut ResourceBudget,
        metrics: &PagedVectorMetrics,
        state: &mut RouteVisitState,
        visitor: &mut dyn FnMut(&PageFence, &mut ResourceBudget) -> Result<()>,
    ) -> Result<u64> {
        let node = self.load_node(tenant_digest, route, locator, budget, metrics)?;
        match node.kind {
            RouteNodeKind::Leaf => {
                state.leaves = state
                    .leaves
                    .checked_add(1)
                    .ok_or_else(|| corrupt("route leaf count overflows"))?;
                let mut count = 0_u64;
                for entry in &node.entries {
                    let RouteNodeEntry::Leaf(fence) = entry else {
                        return Err(corrupt("route leaf contains an internal child"));
                    };
                    if state
                        .previous_resource
                        .as_deref()
                        .is_some_and(|previous| previous >= fence.first_resource.as_str())
                        || state
                            .previous_data_end
                            .is_some_and(|end| end != fence.data_offset)
                    {
                        return Err(corrupt("route leaf traversal is not globally contiguous"));
                    }
                    visitor(fence, budget)?;
                    state.previous_resource = Some(fence.last_resource.clone());
                    state.previous_data_end =
                        fence.data_offset.checked_add(u64::from(fence.data_bytes));
                    if state.previous_data_end.is_none() {
                        return Err(corrupt("route leaf data range overflows"));
                    }
                    count = count
                        .checked_add(1)
                        .ok_or_else(|| corrupt("route entry count overflows"))?;
                }
                Ok(count)
            }
            RouteNodeKind::Internal => {
                let mut count = 0_u64;
                for entry in &node.entries {
                    let RouteNodeEntry::Internal(child) = entry else {
                        return Err(corrupt("route internal node contains a leaf fence"));
                    };
                    let child_count = self.visit_node(
                        tenant_digest,
                        route,
                        NodeLocator {
                            offset: child.child_offset,
                            bytes: child.child_bytes,
                            level: child.child_level,
                            crc32: Some(child.child_crc32),
                        },
                        budget,
                        metrics,
                        state,
                        visitor,
                    )?;
                    if child_count != u64::from(child.entry_count) {
                        return Err(corrupt(
                            "route child traversal count disagrees with its parent",
                        ));
                    }
                    count = count
                        .checked_add(child_count)
                        .ok_or_else(|| corrupt("route entry count overflows"))?;
                }
                Ok(count)
            }
        }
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

#[derive(Default)]
struct RouteVisitState {
    leaves: u64,
    previous_resource: Option<String>,
    previous_data_end: Option<u64>,
}

fn internal_child_ranges(
    node: &DecodedRouteNode,
    candidates: &[ResourceId],
    candidate_range: Range<usize>,
) -> Result<Vec<(NodeLocator, Range<usize>)>> {
    let mut children = Vec::new();
    let mut active = None::<(NodeLocator, Range<usize>)>;
    for index in candidate_range {
        let locator = match node.route(&candidates[index]) {
            Some(RouteNodeEntry::Internal(child)) => Some(NodeLocator {
                offset: child.child_offset,
                bytes: child.child_bytes,
                level: child.child_level,
                crc32: Some(child.child_crc32),
            }),
            Some(RouteNodeEntry::Leaf(_)) => {
                return Err(corrupt("route internal node contains a leaf fence"));
            }
            None => None,
        };
        match (active.take(), locator) {
            (Some((current, mut range)), Some(next)) if current == next => {
                range.end = index + 1;
                active = Some((current, range));
            }
            (Some(current), Some(next)) => {
                if current.0 >= next {
                    return Err(corrupt("route child tasks are not physically ordered"));
                }
                children.push(current);
                active = Some((next, index..index + 1));
            }
            (None, Some(next)) => active = Some((next, index..index + 1)),
            (Some(current), None) => children.push(current),
            (None, None) => {}
        }
    }
    if let Some(active) = active {
        children.push(active);
    }
    Ok(children)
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
    let summary = {
        let mut writer = RouteStreamWriter::new(&mut bytes, maximum_node_bytes)?;
        let mut start = 0;
        while start < fences.len() {
            let tenant = &fences[start].0;
            let mut end = start + 1;
            while end < fences.len() && fences[end].0 == *tenant {
                end += 1;
            }
            for (owner, fence) in &fences[start..end] {
                writer.push(owner, fence.clone())?;
            }
            locations.push((tenant.clone(), writer.finish_tenant(tenant)?));
            start = end;
        }
        writer.finish()?
    };
    let header = encode_page_route_header(summary, maximum_node_bytes)?;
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

pub(crate) fn encode_page_route_header(
    summary: PageRouteSummary,
    maximum_node_bytes: usize,
) -> Result<Vec<u8>> {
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
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;

    use super::super::page_route::{RouteNodeEntry, decode_route_node};
    use super::*;
    use cognivium_common::Deadline;

    #[derive(Debug)]
    struct CountingSource {
        bytes: Vec<u8>,
        calls: AtomicU64,
        offsets: Mutex<Vec<u64>>,
    }

    impl ArtifactByteSource for CountingSource {
        fn len(&self) -> u64 {
            self.bytes.len() as u64
        }

        fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            self.offsets.lock().unwrap().push(offset);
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
        let expected_nodes = build.summary.node_count;
        let source = Arc::new(CountingSource {
            bytes: build.bytes,
            calls: AtomicU64::new(0),
            offsets: Mutex::new(Vec::new()),
        });
        let index = PageRouteIndex::open(source.clone(), 16 * 1024).unwrap();
        let tenant = TenantId::parse(tenant).unwrap();
        let mut candidates = vec![ResourceId::parse("aaa").unwrap()];
        candidates.extend(
            (0..8_000_u64).map(|value| ResourceId::parse(format!("resource-{value:06}")).unwrap()),
        );
        candidates.push(ResourceId::parse("zzz").unwrap());
        let root_start = location.root_offset as usize;
        let root_end = root_start + location.root_bytes as usize;
        let root = decode_route_node(
            &source.bytes[root_start..root_end],
            tenant_digest(tenant.as_str()),
            16 * 1024,
        )
        .unwrap();
        let expected_first_child = match root.route(&candidates[1]).unwrap() {
            RouteNodeEntry::Internal(child) => child.child_offset,
            RouteNodeEntry::Leaf(_) => panic!("multi-layer fixture root must be internal"),
        };
        let metrics = PagedVectorMetrics::default();
        let mut budget = ResourceBudget::new(
            candidates.len(),
            u64::MAX,
            Deadline::after(Duration::from_secs(10)),
        );
        let mut found = Vec::new();
        index
            .locate(
                &tenant,
                location,
                &candidates,
                &mut budget,
                &metrics,
                |resource, fence| {
                    found.push((resource.as_str().to_owned(), fence.data_offset));
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(found.len(), candidates.len() - 2);
        assert!(found.windows(2).all(|pair| pair[0].0 < pair[1].0));
        assert!(source.calls.load(Ordering::Relaxed) < candidates.len() as u64);
        let metrics = metrics.snapshot();
        assert_eq!(metrics.route_read_calls, metrics.route_nodes_verified);
        assert_eq!(metrics.route_nodes_verified, expected_nodes);
        assert_eq!(
            metrics.route_read_calls + 1,
            source.calls.load(Ordering::Relaxed)
        );
        assert!(metrics.route_read_bytes > 0);
        let offsets = source.offsets.lock().unwrap();
        assert_eq!(offsets[0], 0, "open must read the file header first");
        assert_eq!(offsets[1], location.root_offset);
        assert_eq!(offsets[2], expected_first_child);
    }
}
