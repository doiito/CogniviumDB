use cognivium_common::{ResourceBudget, Result, StableError, checksum};
use cognivium_index_api::ArtifactByteSource;

use crate::metrics::PagedVectorMetrics;
use crate::model::RouteLocation;

use super::bytes::tenant_digest;
use super::data::PageFence;
use super::page_route::{
    ROUTE_NODE_PREFIX_BYTES, RouteChild, RouteNodeEntry, RouteNodeKind, decode_route_node,
    inspect_route_node_bytes,
};
use super::{corrupt, limit};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct PageRouteScrubSummary {
    pub(crate) node_count: u64,
    pub(crate) leaf_count: u64,
    pub(crate) page_count: u64,
    pub(crate) checked_bytes: u64,
    pub(crate) data_start: u64,
    pub(crate) data_end: u64,
}

#[derive(Debug)]
struct SubtreeProof {
    offset: u64,
    bytes: u32,
    crc32: u32,
    level: u16,
    node_entry_count: u32,
    first_resource: String,
    last_resource: String,
    leaf_count: u64,
    page_count: u64,
    data_start: u64,
    data_end: u64,
}

#[derive(Debug, Default)]
struct FenceSequence {
    first_data: Option<u64>,
    previous_data_end: Option<u64>,
    previous_resource: Option<String>,
    pages: u64,
}

#[allow(clippy::too_many_lines)]
pub(crate) fn scrub_tenant_route(
    source: &dyn ArtifactByteSource,
    maximum_node_bytes: usize,
    tenant: &str,
    location: RouteLocation,
    budget: &mut ResourceBudget,
    metrics: &PagedVectorMetrics,
    mut visitor: impl FnMut(&PageFence, &mut ResourceBudget) -> Result<()>,
) -> Result<PageRouteScrubSummary> {
    let expected_tenant = tenant_digest(tenant);
    let mut offset = location.route_start;
    let mut stack = Vec::<SubtreeProof>::new();
    let mut fences = FenceSequence::default();
    let mut summary = PageRouteScrubSummary::default();

    while offset < location.route_end {
        budget.consume_io(ROUTE_NODE_PREFIX_BYTES as u64)?;
        let mut bytes = vec![0_u8; ROUTE_NODE_PREFIX_BYTES];
        source
            .read_exact_at(offset, &mut bytes)
            .map_err(|error| StableError::new("ARTIFACT_RANGE_IO", error.to_string()))?;
        metrics.record_route_read(ROUTE_NODE_PREFIX_BYTES);
        let node_bytes = inspect_route_node_bytes(&bytes, maximum_node_bytes)?;
        let remaining = node_bytes
            .checked_sub(ROUTE_NODE_PREFIX_BYTES)
            .ok_or_else(|| corrupt("route node is shorter than its sizing prefix"))?;
        let node_end = offset
            .checked_add(node_bytes as u64)
            .ok_or_else(|| corrupt("route scrub node range overflows"))?;
        if node_end > location.route_end {
            return Err(corrupt("route scrub node exceeds its tenant range"));
        }
        budget.consume_io(remaining as u64)?;
        bytes.resize(node_bytes, 0);
        source
            .read_exact_at(
                offset + ROUTE_NODE_PREFIX_BYTES as u64,
                &mut bytes[ROUTE_NODE_PREFIX_BYTES..],
            )
            .map_err(|error| StableError::new("ARTIFACT_RANGE_IO", error.to_string()))?;
        metrics.record_route_read(remaining);
        metrics.record_checksum(node_bytes);

        let crc32 = checksum::hash(&bytes);
        let node = decode_route_node(&bytes, expected_tenant, maximum_node_bytes)?;
        let node_entry_count = u32::try_from(node.entries.len())
            .map_err(|_| limit("route scrub node entry count exceeds u32"))?;
        let proof = match node.kind {
            RouteNodeKind::Leaf => {
                let mut data_start = None;
                let mut data_end = None;
                for entry in &node.entries {
                    let RouteNodeEntry::Leaf(fence) = entry else {
                        return Err(corrupt("route leaf contains an internal child"));
                    };
                    let page_end = fence
                        .data_offset
                        .checked_add(u64::from(fence.data_bytes))
                        .ok_or_else(|| corrupt("route fence data range overflows"))?;
                    if fences
                        .previous_resource
                        .as_deref()
                        .is_some_and(|previous| previous >= fence.first_resource.as_str())
                        || fences
                            .previous_data_end
                            .is_some_and(|previous| previous != fence.data_offset)
                    {
                        return Err(corrupt(
                            "route leaf sequence is unordered or physically discontinuous",
                        ));
                    }
                    fences.first_data.get_or_insert(fence.data_offset);
                    fences.previous_data_end = Some(page_end);
                    fences.previous_resource = Some(fence.last_resource.clone());
                    fences.pages = fences
                        .pages
                        .checked_add(1)
                        .ok_or_else(|| limit("route scrub page count overflows"))?;
                    data_start.get_or_insert(fence.data_offset);
                    data_end = Some(page_end);
                    visitor(fence, budget)?;
                }
                SubtreeProof {
                    offset,
                    bytes: u32::try_from(node_bytes)
                        .map_err(|_| limit("route scrub node bytes exceed u32"))?,
                    crc32,
                    level: node.level,
                    node_entry_count,
                    first_resource: node.first_resource,
                    last_resource: node.last_resource,
                    leaf_count: 1,
                    page_count: u64::from(node_entry_count),
                    data_start: data_start
                        .ok_or_else(|| corrupt("route leaf has no data start"))?,
                    data_end: data_end.ok_or_else(|| corrupt("route leaf has no data end"))?,
                }
            }
            RouteNodeKind::Internal => {
                let child_count = node.entries.len();
                let split = stack
                    .len()
                    .checked_sub(child_count)
                    .ok_or_else(|| corrupt("route parent precedes one of its children"))?;
                let children = stack.split_off(split);
                let mut leaf_count = 0_u64;
                let mut page_count = 0_u64;
                for (entry, proof) in node.entries.iter().zip(&children) {
                    let RouteNodeEntry::Internal(child) = entry else {
                        return Err(corrupt("route internal node contains a leaf fence"));
                    };
                    validate_child_proof(child, proof)?;
                    leaf_count = leaf_count
                        .checked_add(proof.leaf_count)
                        .ok_or_else(|| limit("route scrub leaf count overflows"))?;
                    page_count = page_count
                        .checked_add(proof.page_count)
                        .ok_or_else(|| limit("route scrub page count overflows"))?;
                }
                let first = children
                    .first()
                    .ok_or_else(|| corrupt("route internal node has no children"))?;
                let last = children
                    .last()
                    .ok_or_else(|| corrupt("route internal node has no children"))?;
                SubtreeProof {
                    offset,
                    bytes: u32::try_from(node_bytes)
                        .map_err(|_| limit("route scrub node bytes exceed u32"))?,
                    crc32,
                    level: node.level,
                    node_entry_count,
                    first_resource: node.first_resource,
                    last_resource: node.last_resource,
                    leaf_count,
                    page_count,
                    data_start: first.data_start,
                    data_end: last.data_end,
                }
            }
        };
        stack.push(proof);
        summary.node_count = summary
            .node_count
            .checked_add(1)
            .ok_or_else(|| limit("route scrub node count overflows"))?;
        if node.kind == RouteNodeKind::Leaf {
            summary.leaf_count = summary
                .leaf_count
                .checked_add(1)
                .ok_or_else(|| limit("route scrub leaf count overflows"))?;
        }
        summary.checked_bytes = summary
            .checked_bytes
            .checked_add(node_bytes as u64)
            .ok_or_else(|| limit("route scrub byte count overflows"))?;
        metrics.record_route_node_verified();
        offset = node_end;
    }

    let root = stack
        .pop()
        .filter(|_| stack.is_empty())
        .ok_or_else(|| corrupt("route tenant range does not reduce to one root"))?;
    if offset != location.route_end
        || root.offset != location.root_offset
        || root.bytes != location.root_bytes
        || root.level.checked_add(1) != Some(location.height)
        || root.leaf_count != u64::from(location.leaf_count)
        || root.page_count != u64::from(location.entry_count)
        || summary.leaf_count != root.leaf_count
        || fences.pages != root.page_count
    {
        return Err(corrupt(
            "route scrub proof does not match its directory location",
        ));
    }
    summary.page_count = root.page_count;
    summary.data_start = root.data_start;
    summary.data_end = root.data_end;
    Ok(summary)
}

fn validate_child_proof(child: &RouteChild, proof: &SubtreeProof) -> Result<()> {
    if child.child_offset != proof.offset
        || child.child_bytes != proof.bytes
        || child.child_crc32 != proof.crc32
        || child.child_level != proof.level
        || child.entry_count != proof.node_entry_count
        || child.first_resource != proof.first_resource
        || child.last_resource != proof.last_resource
    {
        return Err(corrupt(
            "route parent locator does not bind its proven child",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::sync::Arc;
    use std::time::Duration;

    use cognivium_common::Deadline;

    use super::super::bytes::tenant_digest;
    use super::super::page_route_file::{PageRouteIndex, build_page_routes};
    use super::*;

    #[derive(Debug)]
    struct MemorySource(Vec<u8>);

    impl ArtifactByteSource for MemorySource {
        fn len(&self) -> u64 {
            self.0.len() as u64
        }

        fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
            let start = offset as usize;
            let end = start.saturating_add(output.len());
            output.copy_from_slice(
                self.0
                    .get(start..end)
                    .ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof))?,
            );
            Ok(())
        }
    }

    fn fence(page: u64) -> (String, PageFence) {
        let first = page * 4;
        (
            "tenant-a".to_owned(),
            PageFence {
                tenant_digest: tenant_digest("tenant-a"),
                first_resource: format!("resource-{first:06}"),
                last_resource: format!("resource-{:06}", first + 3),
                data_offset: 96 + page * 1_000,
                data_bytes: 1_000,
                record_count: 4,
                data_header_crc32: page as u32 + 29,
            },
        )
    }

    fn budget() -> ResourceBudget {
        ResourceBudget::new(
            100_000,
            128 * 1024 * 1024,
            Deadline::after(Duration::from_secs(10)),
        )
    }

    #[test]
    fn postorder_proof_visits_every_fence_and_reduces_to_root() {
        let fences = (0..2_000).map(fence).collect::<Vec<_>>();
        let build = build_page_routes(&fences, 16 * 1024).unwrap();
        let location = build.locations[0].1;
        let source = Arc::new(MemorySource(build.bytes));
        let index = PageRouteIndex::open(source, 16 * 1024).unwrap();
        let mut visited = 0_u64;
        let report = index
            .scrub_tenant(
                "tenant-a",
                location,
                &mut budget(),
                &PagedVectorMetrics::default(),
                |_fence, _budget| {
                    visited += 1;
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(visited, 2_000);
        assert_eq!(report.page_count, 2_000);
        assert!(report.node_count > report.leaf_count);
        assert_eq!(report.data_start, 96);
        assert_eq!(report.data_end, 2_000_096);
    }

    #[test]
    fn postorder_proof_rejects_a_valid_but_orphaned_node() {
        let build = build_page_routes(&[fence(0)], 16 * 1024).unwrap();
        let mut location = build.locations[0].1;
        let root = build.bytes[location.root_offset as usize
            ..(location.root_offset + u64::from(location.root_bytes)) as usize]
            .to_vec();
        let mut bytes = build.bytes;
        bytes.extend_from_slice(&root);
        location.route_end += root.len() as u64;
        let error = scrub_tenant_route(
            &MemorySource(bytes),
            16 * 1024,
            "tenant-a",
            location,
            &mut budget(),
            &PagedVectorMetrics::default(),
            |_fence, _budget| Ok(()),
        )
        .unwrap_err();
        assert_eq!(error.code, "PAGED_VECTOR_CORRUPT");
    }
}
