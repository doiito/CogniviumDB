use std::sync::Arc;

use cognivium_common::{Result, StableError};
use cognivium_index_api::ArtifactByteSource;
use cognivium_integer_codec::IntegerCodecRegistry;
use cognivium_page_codec::PageCodecRuntime;

use crate::format_v2::envelope::{FileKind, FileSpec};
use crate::format_v2::file::{DecodedPageVisitor, PageReadRoute, V2FileReader, V2ReadReceipt};
use crate::format_v2::page::PageHeader;
use crate::format_v2::topology::{
    Direction, TopologyEdge, TopologyRoot, TopologyRoute, decode_data_page, decode_root,
    topology_fence,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TopologyReadBudget {
    pub(crate) maximum_pages: u64,
    pub(crate) maximum_decoded_bytes: u64,
    pub(crate) maximum_edges: u64,
}

impl TopologyReadBudget {
    fn validate(self) -> Result<Self> {
        if self.maximum_pages == 0 || self.maximum_decoded_bytes == 0 || self.maximum_edges == 0 {
            return Err(limit("topology read budget must be non-zero"));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct TopologyReadReceipt {
    pub(crate) file: V2ReadReceipt,
    pub(crate) matched_edges: u64,
}

#[derive(Debug)]
pub(crate) struct TopologyRangeReader {
    file: V2FileReader,
    root: TopologyRoot,
    codecs: PageCodecRuntime,
    integers: Arc<IntegerCodecRegistry>,
    extent_bytes: u32,
}

impl TopologyRangeReader {
    pub(crate) fn open(
        source: Arc<dyn ArtifactByteSource>,
        spec: FileSpec,
        codecs: PageCodecRuntime,
        integers: Arc<IntegerCodecRegistry>,
        extent_bytes: u32,
        maximum_root_bytes: u32,
    ) -> Result<(Self, V2ReadReceipt)> {
        if spec.kind != FileKind::Topology {
            return Err(corrupt("topology range reader requires a topology file"));
        }
        let file = V2FileReader::open(source, spec)?;
        let (root_bytes, receipt) =
            file.read_root(codecs.clone(), extent_bytes, maximum_root_bytes)?;
        let root = decode_root(
            &root_bytes,
            maximum_root_bytes,
            file.header.layout.root_offset,
        )?;
        let expected_records = root
            .edges
            .checked_mul(2)
            .ok_or_else(|| corrupt("topology root record count overflow"))?;
        if file.header.layout.record_count != expected_records {
            return Err(corrupt(
                "topology file record count differs from root direction totals",
            ));
        }
        Ok((
            Self {
                file,
                root,
                codecs,
                integers,
                extent_bytes,
            },
            receipt,
        ))
    }

    pub(crate) fn root(&self) -> &TopologyRoot {
        &self.root
    }

    pub(crate) fn read_vertex(
        &self,
        direction: Direction,
        primary: u32,
        budget: TopologyReadBudget,
    ) -> Result<(Vec<TopologyEdge>, TopologyReadReceipt)> {
        let budget = budget.validate()?;
        if u64::from(primary) >= self.root.vertices {
            return Err(corrupt("topology query ordinal exceeds vertex fence"));
        }
        let range = self.root.route_range(direction, primary);
        let routes = &self.root.routes[range];
        let physical = routes
            .iter()
            .map(|route| PageReadRoute {
                page_id: route.page_id,
                offset: route.offset,
                span_bytes: route.span_bytes,
            })
            .collect::<Vec<_>>();
        let mut visitor = VertexVisitor {
            direction,
            primary,
            vertices: self.root.vertices,
            page_bytes: self.file.header.spec.page_payload_bytes,
            integers: &self.integers,
            routes,
            next_route: 0,
            maximum_edges: budget.maximum_edges,
            matched: Vec::new(),
        };
        let file = self.file.read_data_routes(
            self.codecs.clone(),
            self.extent_bytes,
            &physical,
            budget.maximum_pages,
            budget.maximum_decoded_bytes,
            &mut visitor,
        )?;
        if visitor.next_route != routes.len() {
            return Err(corrupt(
                "topology visitor did not consume every selected route",
            ));
        }
        let matched_edges = visitor.matched.len() as u64;
        Ok((
            visitor.matched,
            TopologyReadReceipt {
                file,
                matched_edges,
            },
        ))
    }
}

#[derive(Debug)]
struct VertexVisitor<'a> {
    direction: Direction,
    primary: u32,
    vertices: u64,
    page_bytes: u32,
    integers: &'a IntegerCodecRegistry,
    routes: &'a [TopologyRoute],
    next_route: usize,
    maximum_edges: u64,
    matched: Vec<TopologyEdge>,
}

impl DecodedPageVisitor for VertexVisitor<'_> {
    fn visit(&mut self, header: PageHeader, decoded: &[u8]) -> Result<()> {
        let route = self
            .routes
            .get(self.next_route)
            .ok_or_else(|| corrupt("topology visitor received an unexpected page"))?;
        let (shape, edges) =
            decode_data_page(decoded, self.vertices, self.integers, self.page_bytes)?;
        let first = edges
            .first()
            .ok_or_else(|| corrupt("decoded topology page has no first edge"))?;
        let last = edges
            .last()
            .ok_or_else(|| corrupt("decoded topology page has no last edge"))?;
        if header.page_id != route.page_id
            || header.record_count != route.edge_count
            || header.first_fence != topology_fence(shape.direction, first.primary, first.neighbor)
            || header.last_fence != topology_fence(shape.direction, last.primary, last.neighbor)
            || shape.direction != route.direction
            || shape.direction != self.direction
            || shape.continues_from_previous != route.continues_from_previous
            || shape.continues_to_next != route.continues_to_next
            || shape.edge_count != route.edge_count
            || shape.group_count != route.group_count
            || shape.first_primary != route.first_primary
            || shape.last_primary != route.last_primary
            || shape.first_source_record != route.first_source_record
        {
            return Err(corrupt("topology data page differs from its root route"));
        }
        let additional = edges
            .iter()
            .filter(|edge| edge.primary == self.primary)
            .count() as u64;
        let projected = (self.matched.len() as u64)
            .checked_add(additional)
            .ok_or_else(|| limit("topology matched edge count overflow"))?;
        if projected > self.maximum_edges {
            return Err(limit("topology vertex result exceeds edge budget"));
        }
        self.matched
            .try_reserve(additional as usize)
            .map_err(|_| limit("topology matched edge allocation failed"))?;
        self.matched.extend(
            edges
                .into_iter()
                .filter(|edge| edge.primary == self.primary),
        );
        self.next_route += 1;
        Ok(())
    }
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_TOPOLOGY_RANGE", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_LIMIT", message)
}
