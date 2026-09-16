use std::sync::Arc;

use cognivium_common::{Result, StableError};
use cognivium_index_api::ArtifactByteSource;
use cognivium_integer_codec::IntegerCodecRegistry;
use cognivium_page_codec::PageCodecRuntime;

use crate::format_v2::envelope::{FileKind, FileSpec};
use crate::format_v2::extent::ExtentReadPlanner;
use crate::format_v2::file::{DecodedPageVisitor, PageReadRoute, V2FileReader, V2ReadReceipt};
use crate::format_v2::page::{PAGE_HEADER_BYTES, PageHeader};
use crate::format_v2::topology::{
    Direction, TopologyAdjacencyPage, TopologyEdge, TopologyPageShape, TopologyRoot, TopologyRoute,
    decode_adjacency_page, decode_data_page, decode_root, topology_fence,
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

pub(crate) trait TopologyAdjacencyVisitor: std::fmt::Debug {
    fn visit(
        &mut self,
        primary: u32,
        neighbors: &[u32],
        continues_from_previous: bool,
        continues_to_next: bool,
    ) -> Result<()>;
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

    pub(crate) fn verify_data_pages(&self) -> Result<V2ReadReceipt> {
        let budget = TopologyReadBudget {
            maximum_pages: (self.root.routes.len() as u64).max(1),
            maximum_decoded_bytes: self.file.header.layout.total_decoded_page_bytes.max(1),
            maximum_edges: self.root.edges.max(1),
        };
        let mut visitor = VerifyTopologyVisitor;
        let forward = self.scan_direction(Direction::Forward, budget, &mut visitor)?;
        let reverse = self.scan_direction(Direction::Reverse, budget, &mut visitor)?;
        let receipt = forward.file.checked_add(reverse.file)?;
        let expected_records = self
            .root
            .edges
            .checked_mul(2)
            .ok_or_else(|| corrupt("topology semantic record total overflows"))?;
        if receipt.checked_pages != self.root.routes.len() as u64
            || receipt.records != expected_records
        {
            return Err(corrupt(
                "topology semantic scrub differs from root route totals",
            ));
        }
        Ok(receipt)
    }

    pub(crate) fn planned_data_backend_bytes(&self) -> Result<u64> {
        let mut total = 0_u64;
        for direction in [Direction::Forward, Direction::Reverse] {
            let start = self
                .root
                .routes
                .partition_point(|route| route.direction < direction);
            let end = self
                .root
                .routes
                .partition_point(|route| route.direction <= direction);
            let mut planner = ExtentReadPlanner::new(
                self.file.header.layout.root_offset,
                self.file.header.spec.page_payload_bytes,
                self.extent_bytes,
            )?;
            for route in &self.root.routes[start..end] {
                planner.read(route.offset, PAGE_HEADER_BYTES)?;
                let payload_bytes = usize::try_from(route.span_bytes)
                    .ok()
                    .and_then(|bytes| bytes.checked_sub(PAGE_HEADER_BYTES))
                    .ok_or_else(|| corrupt("topology route span is shorter than its header"))?;
                let payload_offset = route
                    .offset
                    .checked_add(PAGE_HEADER_BYTES as u64)
                    .ok_or_else(|| corrupt("topology route payload offset overflows"))?;
                planner.read(payload_offset, payload_bytes)?;
            }
            total = total
                .checked_add(planner.receipt().backend_bytes)
                .ok_or_else(|| limit("topology planned backend bytes overflow"))?;
        }
        Ok(total)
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
        let physical = physical_routes(routes);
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

    pub(crate) fn read_neighbors(
        &self,
        direction: Direction,
        primary: u32,
        budget: TopologyReadBudget,
    ) -> Result<(Vec<u32>, TopologyReadReceipt)> {
        let budget = budget.validate()?;
        if u64::from(primary) >= self.root.vertices {
            return Err(corrupt("topology query ordinal exceeds vertex fence"));
        }
        let range = self.root.route_range(direction, primary);
        let routes = &self.root.routes[range];
        let physical = physical_routes(routes);
        let mut visitor = NeighborVisitor {
            direction,
            primary,
            vertices: self.root.vertices,
            page_bytes: self.file.header.spec.page_payload_bytes,
            integers: &self.integers,
            routes,
            next_route: 0,
            maximum_edges: budget.maximum_edges,
            neighbors: Vec::new(),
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
        let matched_edges = visitor.neighbors.len() as u64;
        Ok((
            visitor.neighbors,
            TopologyReadReceipt {
                file,
                matched_edges,
            },
        ))
    }

    pub(crate) fn scan_direction(
        &self,
        direction: Direction,
        budget: TopologyReadBudget,
        visitor: &mut dyn TopologyAdjacencyVisitor,
    ) -> Result<TopologyReadReceipt> {
        let budget = budget.validate()?;
        let start = self
            .root
            .routes
            .partition_point(|route| route.direction < direction);
        let end = self
            .root
            .routes
            .partition_point(|route| route.direction <= direction);
        let routes = &self.root.routes[start..end];
        let receipt = self.scan_routes(direction, 0, u32::MAX, routes, budget, visitor)?;
        if receipt.matched_edges != self.root.edges {
            return Err(corrupt(
                "topology direction scan differs from root edge total",
            ));
        }
        Ok(receipt)
    }

    pub(crate) fn scan_primary_range(
        &self,
        direction: Direction,
        first_primary: u32,
        last_primary: u32,
        budget: TopologyReadBudget,
        visitor: &mut dyn TopologyAdjacencyVisitor,
    ) -> Result<TopologyReadReceipt> {
        let budget = budget.validate()?;
        if first_primary > last_primary || u64::from(last_primary) >= self.root.vertices {
            return Err(corrupt("topology primary range exceeds vertex fence"));
        }
        let start = self.root.routes.partition_point(|route| {
            route.direction < direction
                || (route.direction == direction && route.last_primary < first_primary)
        });
        let end = start
            + self.root.routes[start..].partition_point(|route| {
                route.direction == direction && route.first_primary <= last_primary
            });
        self.scan_routes(
            direction,
            first_primary,
            last_primary,
            &self.root.routes[start..end],
            budget,
            visitor,
        )
    }

    pub(crate) fn scan_sparse(
        &self,
        direction: Direction,
        ordinals: &[u32],
        budget: TopologyReadBudget,
        visitor: &mut dyn TopologyAdjacencyVisitor,
    ) -> Result<TopologyReadReceipt> {
        let budget = budget.validate()?;
        if ordinals
            .iter()
            .any(|ordinal| u64::from(*ordinal) >= self.root.vertices)
            || ordinals.windows(2).any(|pair| pair[0] >= pair[1])
        {
            return Err(corrupt(
                "topology sparse ordinals must be unique, increasing and in range",
            ));
        }
        let mut route_indexes = Vec::new();
        for ordinal in ordinals {
            for index in self.root.route_range(direction, *ordinal) {
                if route_indexes.last().copied() != Some(index) {
                    route_indexes
                        .try_reserve_exact(1)
                        .map_err(|_| limit("topology sparse route allocation failed"))?;
                    route_indexes.push(index);
                    if route_indexes.len() as u64 > budget.maximum_pages {
                        return Err(limit("topology sparse scan exceeds page budget"));
                    }
                }
            }
        }
        let mut total = TopologyReadReceipt::default();
        for run in contiguous_runs(&route_indexes) {
            let routes = &self.root.routes[run];
            let remaining = TopologyReadBudget {
                maximum_pages: budget
                    .maximum_pages
                    .checked_sub(total.file.checked_pages)
                    .ok_or_else(|| limit("topology sparse page budget exhausted"))?,
                maximum_decoded_bytes: budget
                    .maximum_decoded_bytes
                    .checked_sub(total.file.decoded_page_bytes)
                    .ok_or_else(|| limit("topology sparse byte budget exhausted"))?,
                maximum_edges: budget
                    .maximum_edges
                    .checked_sub(total.file.records)
                    .ok_or_else(|| limit("topology sparse edge budget exhausted"))?,
            };
            let receipt =
                self.scan_sparse_routes(direction, ordinals, routes, remaining, visitor)?;
            total.file = total.file.checked_add(receipt.file)?;
            total.matched_edges = total
                .matched_edges
                .checked_add(receipt.matched_edges)
                .ok_or_else(|| limit("topology sparse matched edge count overflow"))?;
        }
        Ok(total)
    }

    #[allow(clippy::too_many_arguments)]
    fn scan_routes(
        &self,
        direction: Direction,
        first_primary: u32,
        last_primary: u32,
        routes: &[TopologyRoute],
        budget: TopologyReadBudget,
        visitor: &mut dyn TopologyAdjacencyVisitor,
    ) -> Result<TopologyReadReceipt> {
        let physical = physical_routes(routes);
        let mut pages = DirectionVisitor {
            direction,
            first_primary,
            last_primary,
            vertices: self.root.vertices,
            page_bytes: self.file.header.spec.page_payload_bytes,
            integers: &self.integers,
            routes,
            next_route: 0,
            maximum_edges: budget.maximum_edges,
            decoded_edges: 0,
            visited_edges: 0,
            visitor,
        };
        let file = self.file.read_data_routes(
            self.codecs.clone(),
            self.extent_bytes,
            &physical,
            budget.maximum_pages,
            budget.maximum_decoded_bytes,
            &mut pages,
        )?;
        if pages.next_route != routes.len() || pages.decoded_edges != file.records {
            return Err(corrupt(
                "topology range scan differs from routed page totals",
            ));
        }
        Ok(TopologyReadReceipt {
            file,
            matched_edges: pages.visited_edges,
        })
    }

    fn scan_sparse_routes(
        &self,
        direction: Direction,
        ordinals: &[u32],
        routes: &[TopologyRoute],
        budget: TopologyReadBudget,
        visitor: &mut dyn TopologyAdjacencyVisitor,
    ) -> Result<TopologyReadReceipt> {
        let physical = physical_routes(routes);
        let mut pages = SparseDirectionVisitor {
            direction,
            ordinals,
            vertices: self.root.vertices,
            page_bytes: self.file.header.spec.page_payload_bytes,
            integers: &self.integers,
            routes,
            next_route: 0,
            maximum_edges: budget.maximum_edges,
            decoded_edges: 0,
            visited_edges: 0,
            visitor,
        };
        let file = self.file.read_data_routes(
            self.codecs.clone(),
            self.extent_bytes,
            &physical,
            budget.maximum_pages,
            budget.maximum_decoded_bytes,
            &mut pages,
        )?;
        if pages.next_route != routes.len() || pages.decoded_edges != file.records {
            return Err(corrupt(
                "topology sparse scan differs from routed page totals",
            ));
        }
        Ok(TopologyReadReceipt {
            file,
            matched_edges: pages.visited_edges,
        })
    }
}

fn contiguous_runs(indexes: &[usize]) -> impl Iterator<Item = std::ops::Range<usize>> + '_ {
    let mut cursor = 0_usize;
    std::iter::from_fn(move || {
        let first = *indexes.get(cursor)?;
        let mut last = first;
        cursor += 1;
        while indexes.get(cursor).copied() == last.checked_add(1) {
            last += 1;
            cursor += 1;
        }
        Some(first..last + 1)
    })
}

fn physical_routes(routes: &[TopologyRoute]) -> Vec<PageReadRoute> {
    routes
        .iter()
        .map(|route| PageReadRoute {
            page_id: route.page_id,
            offset: route.offset,
            span_bytes: route.span_bytes,
        })
        .collect()
}

#[derive(Debug)]
struct VerifyTopologyVisitor;

impl TopologyAdjacencyVisitor for VerifyTopologyVisitor {
    fn visit(
        &mut self,
        _primary: u32,
        _neighbors: &[u32],
        _continues_from_previous: bool,
        _continues_to_next: bool,
    ) -> Result<()> {
        Ok(())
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
        validate_route_page(
            header,
            route,
            shape,
            self.direction,
            first.neighbor,
            last.neighbor,
        )?;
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

#[derive(Debug)]
struct NeighborVisitor<'a> {
    direction: Direction,
    primary: u32,
    vertices: u64,
    page_bytes: u32,
    integers: &'a IntegerCodecRegistry,
    routes: &'a [TopologyRoute],
    next_route: usize,
    maximum_edges: u64,
    neighbors: Vec<u32>,
}

impl DecodedPageVisitor for NeighborVisitor<'_> {
    fn visit(&mut self, header: PageHeader, decoded: &[u8]) -> Result<()> {
        let route = self
            .routes
            .get(self.next_route)
            .ok_or_else(|| corrupt("topology visitor received an unexpected page"))?;
        let page = decode_adjacency_page(decoded, self.vertices, self.integers, self.page_bytes)?;
        let first_neighbor = *page
            .neighbors
            .first()
            .ok_or_else(|| corrupt("decoded adjacency page has no first neighbor"))?;
        let last_neighbor = *page
            .neighbors
            .last()
            .ok_or_else(|| corrupt("decoded adjacency page has no last neighbor"))?;
        validate_route_page(
            header,
            route,
            page.shape,
            self.direction,
            first_neighbor,
            last_neighbor,
        )?;
        self.append_primary(&page)?;
        self.next_route += 1;
        Ok(())
    }
}

impl NeighborVisitor<'_> {
    fn append_primary(&mut self, page: &TopologyAdjacencyPage) -> Result<()> {
        let mut cursor = 0_usize;
        for (primary, degree) in page.primaries.iter().zip(&page.degrees) {
            let end = cursor
                .checked_add(*degree as usize)
                .ok_or_else(|| corrupt("topology adjacency group range overflow"))?;
            if *primary == self.primary {
                let additional = end - cursor;
                let projected = (self.neighbors.len() as u64)
                    .checked_add(additional as u64)
                    .ok_or_else(|| limit("topology neighbor count overflow"))?;
                if projected > self.maximum_edges {
                    return Err(limit("topology vertex result exceeds edge budget"));
                }
                self.neighbors
                    .try_reserve(additional)
                    .map_err(|_| limit("topology neighbor allocation failed"))?;
                self.neighbors
                    .extend_from_slice(&page.neighbors[cursor..end]);
            }
            cursor = end;
        }
        Ok(())
    }
}

#[derive(Debug)]
struct DirectionVisitor<'a> {
    direction: Direction,
    first_primary: u32,
    last_primary: u32,
    vertices: u64,
    page_bytes: u32,
    integers: &'a IntegerCodecRegistry,
    routes: &'a [TopologyRoute],
    next_route: usize,
    maximum_edges: u64,
    decoded_edges: u64,
    visited_edges: u64,
    visitor: &'a mut dyn TopologyAdjacencyVisitor,
}

impl DecodedPageVisitor for DirectionVisitor<'_> {
    fn visit(&mut self, header: PageHeader, decoded: &[u8]) -> Result<()> {
        let route = self
            .routes
            .get(self.next_route)
            .ok_or_else(|| corrupt("topology direction scan received an unexpected page"))?;
        let page = decode_adjacency_page(decoded, self.vertices, self.integers, self.page_bytes)?;
        let first_neighbor = *page
            .neighbors
            .first()
            .ok_or_else(|| corrupt("decoded adjacency page has no first neighbor"))?;
        let last_neighbor = *page
            .neighbors
            .last()
            .ok_or_else(|| corrupt("decoded adjacency page has no last neighbor"))?;
        validate_route_page(
            header,
            route,
            page.shape,
            self.direction,
            first_neighbor,
            last_neighbor,
        )?;
        self.decoded_edges = self
            .decoded_edges
            .checked_add(u64::from(page.shape.edge_count))
            .ok_or_else(|| limit("topology direction scan edge count overflow"))?;
        if self.decoded_edges > self.maximum_edges {
            return Err(limit("topology direction scan exceeds edge budget"));
        }
        let mut cursor = 0_usize;
        for (group, (primary, degree)) in page.primaries.iter().zip(&page.degrees).enumerate() {
            let end = cursor
                .checked_add(*degree as usize)
                .ok_or_else(|| corrupt("topology adjacency group range overflow"))?;
            if (self.first_primary..=self.last_primary).contains(primary) {
                self.visited_edges = self
                    .visited_edges
                    .checked_add(u64::from(*degree))
                    .ok_or_else(|| limit("topology matched range edge count overflow"))?;
                self.visitor.visit(
                    *primary,
                    &page.neighbors[cursor..end],
                    group == 0 && page.shape.continues_from_previous,
                    group + 1 == page.primaries.len() && page.shape.continues_to_next,
                )?;
            }
            cursor = end;
        }
        self.next_route += 1;
        Ok(())
    }
}

#[derive(Debug)]
struct SparseDirectionVisitor<'a> {
    direction: Direction,
    ordinals: &'a [u32],
    vertices: u64,
    page_bytes: u32,
    integers: &'a IntegerCodecRegistry,
    routes: &'a [TopologyRoute],
    next_route: usize,
    maximum_edges: u64,
    decoded_edges: u64,
    visited_edges: u64,
    visitor: &'a mut dyn TopologyAdjacencyVisitor,
}

impl DecodedPageVisitor for SparseDirectionVisitor<'_> {
    fn visit(&mut self, header: PageHeader, decoded: &[u8]) -> Result<()> {
        let route = self
            .routes
            .get(self.next_route)
            .ok_or_else(|| corrupt("topology sparse scan received an unexpected page"))?;
        let page = decode_adjacency_page(decoded, self.vertices, self.integers, self.page_bytes)?;
        let first_neighbor = *page
            .neighbors
            .first()
            .ok_or_else(|| corrupt("decoded adjacency page has no first neighbor"))?;
        let last_neighbor = *page
            .neighbors
            .last()
            .ok_or_else(|| corrupt("decoded adjacency page has no last neighbor"))?;
        validate_route_page(
            header,
            route,
            page.shape,
            self.direction,
            first_neighbor,
            last_neighbor,
        )?;
        self.decoded_edges = self
            .decoded_edges
            .checked_add(u64::from(page.shape.edge_count))
            .ok_or_else(|| limit("topology sparse decoded edge count overflow"))?;
        if self.decoded_edges > self.maximum_edges {
            return Err(limit("topology sparse scan exceeds edge budget"));
        }
        let mut cursor = 0_usize;
        for (group, (primary, degree)) in page.primaries.iter().zip(&page.degrees).enumerate() {
            let end = cursor
                .checked_add(*degree as usize)
                .ok_or_else(|| corrupt("topology sparse adjacency range overflow"))?;
            if self.ordinals.binary_search(primary).is_ok() {
                self.visited_edges = self
                    .visited_edges
                    .checked_add(u64::from(*degree))
                    .ok_or_else(|| limit("topology sparse matched edge count overflow"))?;
                self.visitor.visit(
                    *primary,
                    &page.neighbors[cursor..end],
                    group == 0 && page.shape.continues_from_previous,
                    group + 1 == page.primaries.len() && page.shape.continues_to_next,
                )?;
            }
            cursor = end;
        }
        self.next_route += 1;
        Ok(())
    }
}

fn validate_route_page(
    header: PageHeader,
    route: &TopologyRoute,
    shape: TopologyPageShape,
    direction: Direction,
    first_neighbor: u32,
    last_neighbor: u32,
) -> Result<()> {
    if header.page_id != route.page_id
        || header.record_count != route.edge_count
        || header.first_fence
            != topology_fence(shape.direction, shape.first_primary, first_neighbor)
        || header.last_fence != topology_fence(shape.direction, shape.last_primary, last_neighbor)
        || shape.direction != route.direction
        || shape.direction != direction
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
    Ok(())
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_TOPOLOGY_RANGE", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_LIMIT", message)
}
