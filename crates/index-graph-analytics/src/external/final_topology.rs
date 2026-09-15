use std::cmp::Ordering;
use std::sync::Arc;

use cognivium_common::{Result, StableError};
use cognivium_index_api::{
    ArtifactBuildWorkspace, ArtifactByteSource, TrackedArtifactBuildWorkspace,
};
use cognivium_integer_codec::{IntegerCodecKey, IntegerCodecRegistry};
use cognivium_page_codec::PageCodecRuntime;

use super::chunk::SpillRun;
use super::join::OrdinalEdgeRuns;
use super::record::RecordKind;
use super::run::{RunReader, RunSpec, RunSummary};
use crate::format_v2::envelope::{FileKind, FileSpec};
use crate::format_v2::file::{
    DecodedPage, DecodedPageSource, DecodedPageSourceFactory, PagePlacement, V2FileEmitter,
};
use crate::format_v2::page::PageKind;
use crate::format_v2::topology::{
    Direction, TopologyEdge, TopologyPageShape, TopologyPageSizer, TopologyRoot, TopologyRoute,
    encode_data_page, encode_root, topology_fence,
};
use crate::paged::PagedAnalyticsConfig;

#[allow(dead_code)]
pub(crate) fn create_topology_emitter(
    edges: &OrdinalEdgeRuns,
    workspace: &TrackedArtifactBuildWorkspace<'_>,
    vertices: u64,
    config: &PagedAnalyticsConfig,
    run_spec: RunSpec,
    codecs: PageCodecRuntime,
    integers: Arc<IntegerCodecRegistry>,
) -> Result<V2FileEmitter> {
    if edges.forward.is_some() != edges.reverse.is_some()
        || (edges.edges == 0) != edges.forward.is_none()
        || (edges.edges > 0 && vertices == 0)
        || vertices > u64::from(u32::MAX)
    {
        return Err(corrupt(
            "topology run presence, edge count, or vertex fence differs",
        ));
    }
    let forward = open_input(edges.forward.as_ref(), workspace, edges.edges)?;
    let reverse = open_input(edges.reverse.as_ref(), workspace, edges.edges)?;
    create_from_sources(
        forward,
        reverse,
        edges.edges,
        vertices,
        config,
        run_spec,
        codecs,
        integers,
    )
}

#[allow(dead_code)]
fn open_input(
    run: Option<&SpillRun>,
    workspace: &TrackedArtifactBuildWorkspace<'_>,
    expected_edges: u64,
) -> Result<Option<RunInput>> {
    let Some(run) = run else {
        return Ok(None);
    };
    if run.summary.records != expected_edges {
        return Err(corrupt("topology run count differs before final planning"));
    }
    let artifact = workspace.open_scratch(run.artifact.id)?;
    if artifact.digest != run.artifact.digest || artifact.bytes != run.artifact.bytes {
        return Err(corrupt(
            "topology ordinal run identity changed before final planning",
        ));
    }
    Ok(Some(RunInput {
        source: artifact.source,
        summary: run.summary.clone(),
    }))
}

#[allow(clippy::too_many_arguments)]
fn create_from_sources(
    forward: Option<RunInput>,
    reverse: Option<RunInput>,
    expected_edges: u64,
    vertices: u64,
    config: &PagedAnalyticsConfig,
    run_spec: RunSpec,
    codecs: PageCodecRuntime,
    integers: Arc<IntegerCodecRegistry>,
) -> Result<V2FileEmitter> {
    if forward.is_some() != reverse.is_some()
        || (expected_edges == 0) != forward.is_none()
        || forward
            .as_ref()
            .is_some_and(|input| input.summary.records != expected_edges)
        || reverse
            .as_ref()
            .is_some_and(|input| input.summary.records != expected_edges)
    {
        return Err(corrupt("topology final sources disagree with edge count"));
    }
    integers.require(IntegerCodecKey::for_bitpack())?;
    let expected_records = expected_edges
        .checked_mul(2)
        .ok_or_else(|| limit("topology final record count overflow"))?;
    let file_spec = FileSpec {
        kind: FileKind::Topology,
        page_payload_bytes: config.analytics.page_bytes,
        default_codec: config.analytics.codec.key(),
        snapshot: run_spec.snapshot.0,
        config_digest: run_spec.config_digest,
    };
    let factory = TopologyPageFactory {
        forward,
        reverse,
        run_spec,
        expected_edges,
        vertices,
        maximum_root_bytes: config.layout.maximum_root_bytes,
        integers,
    };
    let emitter = V2FileEmitter::new(file_spec, Box::new(factory), codecs)?;
    if emitter.plan().header.layout.record_count != expected_records {
        return Err(corrupt(
            "final topology plan differs from the two ordinal runs",
        ));
    }
    Ok(emitter)
}

#[derive(Debug, Clone)]
struct RunInput {
    source: Arc<dyn ArtifactByteSource>,
    summary: RunSummary,
}

#[derive(Debug)]
struct TopologyPageFactory {
    forward: Option<RunInput>,
    reverse: Option<RunInput>,
    run_spec: RunSpec,
    expected_edges: u64,
    vertices: u64,
    maximum_root_bytes: u32,
    integers: Arc<IntegerCodecRegistry>,
}

impl DecodedPageSourceFactory for TopologyPageFactory {
    fn open(&self) -> Result<Box<dyn DecodedPageSource>> {
        let mut readers = Vec::with_capacity(2);
        if let Some(input) = &self.forward {
            readers.push(DirectionReader {
                direction: Direction::Forward,
                reader: RunReader::open(input.source.clone(), self.run_spec, &input.summary)?,
            });
        }
        if let Some(input) = &self.reverse {
            readers.push(DirectionReader {
                direction: Direction::Reverse,
                reader: RunReader::open(input.source.clone(), self.run_spec, &input.summary)?,
            });
        }
        Ok(Box::new(TopologyPageSource {
            readers,
            current: 0,
            page_bytes: self.run_spec.page_payload_bytes,
            maximum_root_bytes: self.maximum_root_bytes,
            expected_edges: self.expected_edges,
            vertices: self.vertices,
            integers: self.integers.clone(),
            seen: [0; 2],
            previous: None,
            pending: None,
            continues_from_previous: false,
            data_exhausted: false,
            pending_page: None,
            routes: Vec::new(),
            root: None,
            root_cursor: 0,
        }))
    }
}

#[derive(Debug)]
struct DirectionReader {
    direction: Direction,
    reader: RunReader,
}

#[derive(Debug, Clone, Copy)]
struct PendingTopologyPage {
    shape: TopologyPageShape,
    first_fence: [u8; 32],
    last_fence: [u8; 32],
}

#[derive(Debug)]
struct TopologyPageSource {
    readers: Vec<DirectionReader>,
    current: usize,
    page_bytes: u32,
    maximum_root_bytes: u32,
    expected_edges: u64,
    vertices: u64,
    integers: Arc<IntegerCodecRegistry>,
    seen: [u64; 2],
    previous: Option<TopologyEdge>,
    pending: Option<TopologyEdge>,
    continues_from_previous: bool,
    data_exhausted: bool,
    pending_page: Option<PendingTopologyPage>,
    routes: Vec<TopologyRoute>,
    root: Option<Vec<u8>>,
    root_cursor: usize,
}

impl DecodedPageSource for TopologyPageSource {
    fn next_page(&mut self) -> Result<Option<DecodedPage>> {
        if self.pending_page.is_some() {
            return Err(contract("topology page placement callback was skipped"));
        }
        if self.data_exhausted {
            return self.next_root_page();
        }
        loop {
            let Some(direction) = self.readers.get(self.current).map(|input| input.direction)
            else {
                self.data_exhausted = true;
                return self.next_root_page();
            };
            let continues_from_previous = self.continues_from_previous;
            let mut records = Vec::new();
            let integers = self.integers.clone();
            let mut sizer =
                TopologyPageSizer::new(self.page_bytes, IntegerCodecKey::for_bitpack(), &integers)?;
            loop {
                let candidate = match self.pending.take() {
                    Some(edge) => Some(edge),
                    None => self.next_edge()?,
                };
                let Some(candidate) = candidate else {
                    if records.is_empty() {
                        break;
                    }
                    return self.build_page(direction, continues_from_previous, false, records);
                };
                if !sizer.try_push(&candidate, self.vertices)? {
                    let continues_to_next = records
                        .last()
                        .is_some_and(|edge: &TopologyEdge| edge.primary == candidate.primary);
                    self.pending = Some(candidate);
                    self.continues_from_previous = continues_to_next;
                    return self.build_page(
                        direction,
                        continues_from_previous,
                        continues_to_next,
                        records,
                    );
                }
                records.push(candidate);
            }
        }
    }

    fn record_placement(&mut self, page: &DecodedPage, placement: PagePlacement) -> Result<()> {
        if page.kind != PageKind::Data {
            return Ok(());
        }
        let pending = self
            .pending_page
            .take()
            .ok_or_else(|| contract("topology data placement has no page shape"))?;
        let shape = pending.shape;
        if page.record_count != shape.edge_count
            || placement.page_id != self.routes.len() as u64
            || page.first_fence != pending.first_fence
            || page.last_fence != pending.last_fence
        {
            return Err(contract(
                "topology page placement differs from planned shape",
            ));
        }
        let projected_root = 48_usize
            .checked_add(
                self.routes
                    .len()
                    .checked_add(1)
                    .and_then(|entries| entries.checked_mul(48))
                    .ok_or_else(|| limit("topology route projection overflow"))?,
            )
            .ok_or_else(|| limit("topology root projection overflow"))?;
        if projected_root > self.maximum_root_bytes as usize {
            return Err(limit("topology routes exceed maximum root bytes"));
        }
        self.routes
            .try_reserve(1)
            .map_err(|_| limit("topology route allocation failed"))?;
        self.routes.push(TopologyRoute {
            direction: shape.direction,
            continues_from_previous: shape.continues_from_previous,
            continues_to_next: shape.continues_to_next,
            first_primary: shape.first_primary,
            last_primary: shape.last_primary,
            page_id: placement.page_id,
            offset: placement.offset,
            span_bytes: u32::try_from(placement.span_bytes)
                .map_err(|_| limit("topology physical page span exceeds u32"))?,
            edge_count: shape.edge_count,
            group_count: shape.group_count,
            first_source_record: shape.first_source_record,
        });
        Ok(())
    }
}

impl TopologyPageSource {
    fn next_edge(&mut self) -> Result<Option<TopologyEdge>> {
        let input = self
            .readers
            .get_mut(self.current)
            .ok_or_else(|| contract("topology direction reader is unavailable"))?;
        let direction = input.direction;
        let Some(record) = input.reader.next_record()? else {
            let index = direction_index(direction);
            if self.seen[index] != self.expected_edges {
                return Err(corrupt("topology ordinal run ended before expected count"));
            }
            self.current += 1;
            self.previous = None;
            self.continues_from_previous = false;
            return Ok(None);
        };
        let expected_kind = match direction {
            Direction::Forward => RecordKind::ForwardOrdinal,
            Direction::Reverse => RecordKind::ReverseOrdinal,
        };
        if record.kind() != expected_kind {
            return Err(corrupt(
                "final topology source contains another record kind",
            ));
        }
        let key = record.key_fields()?;
        let value = record.value_fields()?;
        let ([tenant, first, second, claim], [source, destination]) =
            (key.as_slice(), value.as_slice())
        else {
            return Err(corrupt("final topology record field count differs"));
        };
        if text(tenant)?.is_empty() || text(claim)?.is_empty() {
            return Err(corrupt("final topology tenant or Claim identity is empty"));
        }
        let source = ordinal(source)?;
        let destination = ordinal(destination)?;
        let ordered = match direction {
            Direction::Forward => (source, destination),
            Direction::Reverse => (destination, source),
        };
        if (ordinal(first)?, ordinal(second)?) != ordered
            || u64::from(source) >= self.vertices
            || u64::from(destination) >= self.vertices
        {
            return Err(corrupt(
                "topology key order or ordinal exceeds the vertex fence",
            ));
        }
        let index = direction_index(direction);
        let source_record_ordinal = self.seen[index];
        if source_record_ordinal >= self.expected_edges {
            return Err(corrupt("topology ordinal run exceeds expected count"));
        }
        let edge = TopologyEdge {
            primary: ordered.0,
            neighbor: ordered.1,
            claim: text(claim)?.to_owned(),
            source_record_ordinal,
        };
        if self.previous.as_ref().is_some_and(|previous| {
            previous
                .primary
                .cmp(&edge.primary)
                .then_with(|| previous.neighbor.cmp(&edge.neighbor))
                .then_with(|| compare_field(previous.claim.as_bytes(), edge.claim.as_bytes()))
                != Ordering::Less
        }) {
            return Err(corrupt(
                "topology ordinal run is not in strict canonical order",
            ));
        }
        self.seen[index] = source_record_ordinal
            .checked_add(1)
            .ok_or_else(|| limit("topology source record ordinal overflow"))?;
        self.previous = Some(edge.clone());
        Ok(Some(edge))
    }

    fn build_page(
        &mut self,
        direction: Direction,
        continues_from_previous: bool,
        continues_to_next: bool,
        records: Vec<TopologyEdge>,
    ) -> Result<Option<DecodedPage>> {
        let first = records
            .first()
            .ok_or_else(|| contract("topology data page has no first record"))?;
        let last = records
            .last()
            .ok_or_else(|| contract("topology data page has no last record"))?;
        let group_count = 1_usize
            .checked_add(
                records
                    .windows(2)
                    .filter(|pair| pair[0].primary != pair[1].primary)
                    .count(),
            )
            .ok_or_else(|| limit("topology page group count overflow"))?;
        let shape = TopologyPageShape {
            direction,
            continues_from_previous,
            continues_to_next,
            edge_count: u32::try_from(records.len())
                .map_err(|_| limit("topology page edge count exceeds u32"))?,
            group_count: u32::try_from(group_count)
                .map_err(|_| limit("topology page group count exceeds u32"))?,
            first_primary: first.primary,
            last_primary: last.primary,
            first_source_record: first.source_record_ordinal,
            last_source_record: last.source_record_ordinal,
        };
        let first_fence = topology_fence(direction, first.primary, first.neighbor);
        let last_fence = topology_fence(direction, last.primary, last.neighbor);
        let payload = encode_data_page(
            direction,
            continues_from_previous,
            continues_to_next,
            &records,
            self.vertices,
            IntegerCodecKey::for_bitpack(),
            &self.integers,
            self.page_bytes,
        )?;
        self.pending_page = Some(PendingTopologyPage {
            shape,
            first_fence,
            last_fence,
        });
        Ok(Some(DecodedPage {
            kind: PageKind::Data,
            record_count: shape.edge_count,
            first_fence,
            last_fence,
            payload,
        }))
    }

    fn next_root_page(&mut self) -> Result<Option<DecodedPage>> {
        if self.root.is_none() {
            if self.pending.is_some()
                || self.current != self.readers.len()
                || self.seen != [self.expected_edges; 2]
            {
                return Err(corrupt(
                    "topology root started before both directions completed",
                ));
            }
            self.root = Some(encode_root(
                &TopologyRoot {
                    vertices: self.vertices,
                    edges: self.expected_edges,
                    routes: self.routes.clone(),
                },
                self.maximum_root_bytes,
            )?);
        }
        let root = self.root.as_ref().expect("root initialized");
        if self.root_cursor == root.len() {
            return Ok(None);
        }
        let end = self
            .root_cursor
            .checked_add(self.page_bytes as usize)
            .ok_or_else(|| limit("topology root page cursor overflow"))?
            .min(root.len());
        let payload = root[self.root_cursor..end].to_vec();
        self.root_cursor = end;
        Ok(Some(DecodedPage {
            kind: PageKind::Root,
            record_count: 0,
            first_fence: [0; 32],
            last_fence: [0; 32],
            payload,
        }))
    }
}

fn direction_index(direction: Direction) -> usize {
    usize::from(direction as u8 - 1)
}

fn ordinal(bytes: &[u8]) -> Result<u32> {
    Ok(u32::from_be_bytes(bytes.try_into().map_err(|_| {
        corrupt("final topology ordinal width differs")
    })?))
}

fn text(bytes: &[u8]) -> Result<&str> {
    std::str::from_utf8(bytes).map_err(|_| corrupt("final topology identity is not valid UTF-8"))
}

fn compare_field(left: &[u8], right: &[u8]) -> Ordering {
    left.len().cmp(&right.len()).then_with(|| left.cmp(right))
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_EXTERNAL_CONTRACT", message)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_FINAL_TOPOLOGY", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use std::io;

    use cognivium_graph_analytics_api::{
        AdjacencySlice, AdjacencyVisitor, CentralityKind, CentralityMode, GraphAccess,
        GraphDirection, GraphOrdinalRange, GraphReadBudget, PageRankConfig, ResultSink,
        SimilarityMetric, SimilarityPair,
    };
    use cognivium_index_api::ArtifactFileEmitter;
    use cognivium_page_codec::PageCodecKey;
    use cognivium_types::CommitSeq;

    use super::super::record::RunRecord;
    use super::super::result_sink::{StagingResultKind, StagingResultSink};
    use super::super::run::RunEmitter;
    use super::*;
    use crate::format_v2::file::V2FileReader;
    use crate::format_v2::topology::decode_root;
    use crate::range::topology::{
        TopologyAdjacencyVisitor, TopologyRangeReader, TopologyReadBudget,
    };

    #[derive(Debug)]
    struct Bytes(Vec<u8>);

    impl ArtifactByteSource for Bytes {
        fn len(&self) -> u64 {
            self.0.len() as u64
        }

        fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
            let start = usize::try_from(offset)
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "offset"))?;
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

    fn run_spec() -> RunSpec {
        RunSpec::new(
            32 * 1024,
            32 * 1024,
            CommitSeq(23),
            b"topology-final-config",
        )
        .unwrap()
    }

    fn source(kind: RecordKind, count: u32) -> RunInput {
        let records = (0..count)
            .map(|ordinal| {
                RunRecord::ordinal_edge(
                    kind,
                    "tenant",
                    0,
                    1,
                    &format!("claim-{ordinal:05}-{}", "x".repeat(120)),
                )
                .unwrap()
            })
            .collect::<Vec<_>>();
        let mut emitter = RunEmitter::from_records(run_spec(), records).unwrap();
        let mut bytes = Vec::new();
        emitter.emit(&mut bytes).unwrap();
        RunInput {
            source: Arc::new(Bytes(bytes)),
            summary: emitter.summary().unwrap().clone(),
        }
    }

    fn config(codec: PageCodecKey) -> PagedAnalyticsConfig {
        let mut config = PagedAnalyticsConfig::default();
        config.analytics.page_bytes = 32 * 1024;
        config.analytics.codec = if codec == PageCodecKey::raw() {
            crate::config::CodecChoice::Raw
        } else {
            crate::config::CodecChoice::Lz4
        };
        config.layout.maximum_root_bytes = 256 * 1024;
        config
    }

    #[derive(Debug, Default)]
    struct ScanCounter {
        calls: usize,
        edges: u64,
        continued_from: usize,
        continued_to: usize,
    }

    impl TopologyAdjacencyVisitor for ScanCounter {
        fn visit(
            &mut self,
            _primary: u32,
            neighbors: &[u32],
            continues_from_previous: bool,
            continues_to_next: bool,
        ) -> Result<()> {
            self.calls += 1;
            self.edges += neighbors.len() as u64;
            self.continued_from += usize::from(continues_from_previous);
            self.continued_to += usize::from(continues_to_next);
            Ok(())
        }
    }

    #[derive(Debug, Default)]
    struct AccessCollect {
        edges: u64,
        slices: u64,
    }

    impl AdjacencyVisitor for AccessCollect {
        fn visit(&mut self, slice: AdjacencySlice<'_>) -> Result<()> {
            self.edges += slice.neighbors.len() as u64;
            self.slices += 1;
            Ok(())
        }
    }

    #[test]
    fn both_ordinal_directions_stream_to_continuation_routes_and_verified_root() {
        let count = 2_000_u32;
        let runtime = PageCodecRuntime::isolated_with_builtins();
        let integers = Arc::new(IntegerCodecRegistry::with_builtins());
        let config = config(PageCodecKey::lz4_fast());
        let mut emitter = create_from_sources(
            Some(source(RecordKind::ForwardOrdinal, count)),
            Some(source(RecordKind::ReverseOrdinal, count)),
            u64::from(count),
            3,
            &config,
            run_spec(),
            runtime.clone(),
            integers.clone(),
        )
        .unwrap();
        assert_eq!(
            emitter.plan().header.layout.record_count,
            u64::from(count) * 2
        );
        let mut bytes = Vec::new();
        emitter.emit(&mut bytes).unwrap();
        let source: Arc<dyn ArtifactByteSource> = Arc::new(Bytes(bytes));
        let file_spec = FileSpec {
            kind: FileKind::Topology,
            page_payload_bytes: 32 * 1024,
            default_codec: PageCodecKey::lz4_fast(),
            snapshot: 23,
            config_digest: run_spec().config_digest,
        };
        let reader = V2FileReader::open(source.clone(), file_spec).unwrap();
        reader.verify_all(runtime.clone(), 256 * 1024).unwrap();
        let (root, receipt) = reader
            .read_root(runtime.clone(), 256 * 1024, 256 * 1024)
            .unwrap();
        let root = decode_root(&root, 256 * 1024, reader.header.layout.root_offset).unwrap();
        assert_eq!(root.vertices, 3);
        assert_eq!(root.edges, u64::from(count));
        assert!(root.routes.len() > 2);
        for direction in [Direction::Forward, Direction::Reverse] {
            let routes = root
                .routes
                .iter()
                .filter(|route| route.direction == direction)
                .collect::<Vec<_>>();
            assert!(routes.len() > 1);
            assert_eq!(
                routes
                    .iter()
                    .map(|route| u64::from(route.edge_count))
                    .sum::<u64>(),
                u64::from(count)
            );
            assert!(!routes[0].continues_from_previous);
            assert!(!routes[routes.len() - 1].continues_to_next);
            assert!(
                routes
                    .windows(2)
                    .all(|pair| { pair[0].continues_to_next && pair[1].continues_from_previous })
            );
        }
        assert!(receipt.range.backend_reads <= receipt.range.logical_reads);

        let (range, root_receipt) =
            TopologyRangeReader::open(source, file_spec, runtime, integers, 256 * 1024, 256 * 1024)
                .unwrap();
        assert_eq!(range.root(), &root);
        assert!(root_receipt.checked_pages > 0);
        let budget = TopologyReadBudget {
            maximum_pages: 64,
            maximum_decoded_bytes: 2 * 1024 * 1024,
            maximum_edges: u64::from(count),
        };
        let graph_range = GraphOrdinalRange::new(0, 1).unwrap();
        let graph_budget = GraphReadBudget {
            maximum_io_units: 64,
            maximum_decoded_bytes: 2 * 1024 * 1024,
            maximum_edges: u64::from(count),
        };
        let mut graph_scan = AccessCollect::default();
        let graph_receipt = range
            .scan(
                GraphDirection::Outgoing,
                graph_range,
                graph_budget,
                &mut graph_scan,
            )
            .unwrap();
        assert_eq!(graph_scan.edges, u64::from(count));
        assert_eq!(graph_scan.slices, graph_receipt.adjacency_slices);
        assert_eq!(graph_receipt.matched_edges, u64::from(count));
        let mut sparse_scan = AccessCollect::default();
        let sparse_receipt = range
            .scan_neighbors(
                GraphDirection::Outgoing,
                GraphOrdinalRange::new(0, 2).unwrap(),
                &[0, 2],
                graph_budget,
                &mut sparse_scan,
            )
            .unwrap();
        assert_eq!(sparse_scan.edges, u64::from(count));
        assert_eq!(sparse_receipt.matched_edges, u64::from(count));
        assert!(sparse_receipt.backend_reads < sparse_receipt.checked_io_units);
        assert!(
            range
                .scan_neighbors(
                    GraphDirection::Outgoing,
                    GraphOrdinalRange::new(0, 2).unwrap(),
                    &[0, 0],
                    graph_budget,
                    &mut AccessCollect::default(),
                )
                .is_err()
        );
        let mut result_records = Vec::new();
        let mut append = |record| {
            result_records.push(record);
            Ok(())
        };
        let mut result_sink =
            StagingResultSink::new(StagingResultKind::Scores, 2, &mut append).unwrap();
        let algorithm_receipt = super::super::algorithm::degree_centrality(
            &range,
            &cognivium_types::TenantId::parse("tenant").unwrap(),
            graph_range,
            "degree",
            CentralityKind::TotalDegree,
            &mut result_sink,
            super::super::algorithm::DiskAlgorithmBudget {
                graph: GraphReadBudget {
                    maximum_io_units: 128,
                    maximum_decoded_bytes: 4 * 1024 * 1024,
                    maximum_edges: u64::from(count) * 2,
                },
                maximum_scratch_bytes: 16,
            },
        )
        .unwrap();
        assert_eq!(algorithm_receipt.output_rows, 2);
        assert_eq!(result_sink.finish().unwrap().scores, 2);
        drop(result_sink);
        assert_eq!(result_records.len(), 2);
        assert!(result_records.iter().all(|record| {
            let fields = record.value_fields().unwrap();
            let bits = u64::from_le_bytes(fields[2].try_into().unwrap());
            f64::from_bits(bits) == f64::from(count)
        }));
        let mut membership_records = Vec::new();
        let mut append_membership = |record| {
            membership_records.push(record);
            Ok(())
        };
        let mut membership_sink =
            StagingResultSink::new(StagingResultKind::Memberships, 2, &mut append_membership)
                .unwrap();
        let wcc_receipt = super::super::algorithm::weakly_connected_components(
            &range,
            &cognivium_types::TenantId::parse("tenant").unwrap(),
            graph_range,
            "wcc",
            &mut membership_sink,
            super::super::algorithm::DiskAlgorithmBudget {
                graph: graph_budget,
                maximum_scratch_bytes: 8,
            },
        )
        .unwrap();
        assert_eq!(wcc_receipt.graph.decoded_edges, u64::from(count));
        assert_eq!(membership_sink.finish().unwrap().memberships, 2);
        drop(membership_sink);
        assert_eq!(membership_records.len(), 2);
        assert!(membership_records.iter().all(|record| {
            let fields = record.value_fields().unwrap();
            u32::from_be_bytes(fields[2].try_into().unwrap()) == 0
        }));
        let mut rank_records = Vec::new();
        let mut append_rank = |record| {
            rank_records.push(record);
            Ok(())
        };
        let mut rank_sink =
            StagingResultSink::new(StagingResultKind::Scores, 2, &mut append_rank).unwrap();
        let rank_receipt = super::super::algorithm::pagerank::page_rank(
            &range,
            super::super::algorithm::pagerank::PageRankTask {
                tenant: &cognivium_types::TenantId::parse("tenant").unwrap(),
                range: graph_range,
                job_id: "pagerank",
                config: PageRankConfig {
                    damping: 0.85,
                    tolerance: 1.0e-10,
                    max_iterations: 256,
                },
                seeds: None,
            },
            &mut rank_sink,
            super::super::algorithm::DiskAlgorithmBudget {
                graph: GraphReadBudget {
                    maximum_io_units: 4_096,
                    maximum_decoded_bytes: 512 * 1024 * 1024,
                    maximum_edges: u64::from(count) * 257,
                },
                maximum_scratch_bytes: 64,
            },
        )
        .unwrap();
        assert!(rank_receipt.iterations > 1);
        assert_eq!(rank_sink.finish().unwrap().scores, 2);
        drop(rank_sink);
        let rank_sum = rank_records
            .iter()
            .map(|record| {
                let fields = record.value_fields().unwrap();
                f64::from_bits(u64::from_le_bytes(fields[2].try_into().unwrap()))
            })
            .sum::<f64>();
        assert!((rank_sum - 1.0).abs() <= 1.0e-12);
        let pairs = [
            SimilarityPair { left: 0, right: 0 },
            SimilarityPair { left: 0, right: 1 },
            SimilarityPair { left: 2, right: 2 },
        ];
        let mut similarity_records = Vec::new();
        let mut append_similarity = |record| {
            similarity_records.push(record);
            Ok(())
        };
        let mut similarity_sink =
            StagingResultSink::new(StagingResultKind::Scores, 3, &mut append_similarity).unwrap();
        let similarity_receipt = super::super::algorithm::similarity::similarity(
            &range,
            super::super::algorithm::similarity::SimilarityTask {
                tenant: &cognivium_types::TenantId::parse("tenant").unwrap(),
                range: GraphOrdinalRange::new(0, 2).unwrap(),
                job_id: "similarity",
                metric: SimilarityMetric::Jaccard,
                pairs: &pairs,
                maximum_batch_pairs: 16,
            },
            &mut similarity_sink,
            super::super::algorithm::DiskAlgorithmBudget {
                graph: GraphReadBudget {
                    maximum_io_units: 128,
                    maximum_decoded_bytes: 4 * 1024 * 1024,
                    maximum_edges: u64::from(count) * 2,
                },
                maximum_scratch_bytes: 32 * 1024,
            },
        )
        .unwrap();
        assert_eq!(similarity_receipt.output_rows, 3);
        assert_eq!(similarity_sink.finish().unwrap().similarities, 3);
        drop(similarity_sink);
        assert_eq!(similarity_records.len(), 3);
        assert_eq!(
            similarity_records
                .iter()
                .map(|record| {
                    let fields = record.value_fields().unwrap();
                    f64::from_bits(u64::from_le_bytes(fields[4].try_into().unwrap()))
                })
                .collect::<Vec<_>>(),
            vec![1.0, 0.0, 0.0]
        );
        let mut harmonic_records = Vec::new();
        let mut append_harmonic = |record| {
            harmonic_records.push(record);
            Ok(())
        };
        let mut harmonic_sink =
            StagingResultSink::new(StagingResultKind::Scores, 3, &mut append_harmonic).unwrap();
        let harmonic_receipt = super::super::algorithm::centrality::centrality(
            &range,
            super::super::algorithm::centrality::CentralityTask {
                tenant: &cognivium_types::TenantId::parse("tenant").unwrap(),
                range: GraphOrdinalRange::new(0, 2).unwrap(),
                job_id: "harmonic",
                kind: CentralityKind::HarmonicCloseness,
                mode: CentralityMode::Exact,
            },
            &mut harmonic_sink,
            super::super::algorithm::DiskAlgorithmBudget {
                graph: GraphReadBudget {
                    maximum_io_units: 128,
                    maximum_decoded_bytes: 4 * 1024 * 1024,
                    maximum_edges: u64::from(count) + 1,
                },
                maximum_scratch_bytes: 32 * 1024,
            },
        )
        .unwrap();
        assert_eq!(harmonic_receipt.sources, 3);
        assert_eq!(harmonic_sink.finish().unwrap().scores, 3);
        drop(harmonic_sink);
        assert_eq!(
            harmonic_records
                .iter()
                .map(|record| {
                    let fields = record.value_fields().unwrap();
                    f64::from_bits(u64::from_le_bytes(fields[2].try_into().unwrap()))
                })
                .collect::<Vec<_>>(),
            vec![0.5, 0.0, 0.0]
        );
        assert_eq!(
            range
                .neighbors(GraphDirection::Outgoing, graph_range, 0, graph_budget,)
                .unwrap()
                .neighbors,
            vec![1; count as usize]
        );
        assert!(
            range
                .scan(
                    GraphDirection::Outgoing,
                    GraphOrdinalRange::new(0, 0).unwrap(),
                    graph_budget,
                    &mut AccessCollect::default(),
                )
                .is_err()
        );
        for (direction, primary, neighbor) in
            [(Direction::Forward, 0, 1), (Direction::Reverse, 1, 0)]
        {
            let (edges, receipt) = range.read_vertex(direction, primary, budget).unwrap();
            assert_eq!(edges.len(), count as usize);
            assert!(edges.iter().all(|edge| {
                edge.primary == primary && edge.neighbor == neighbor && !edge.claim.is_empty()
            }));
            assert_eq!(receipt.matched_edges, u64::from(count));
            assert!(receipt.file.range.backend_reads < receipt.file.range.logical_reads);

            let (neighbors, adjacency_receipt) =
                range.read_neighbors(direction, primary, budget).unwrap();
            assert_eq!(neighbors, vec![neighbor; count as usize]);
            assert_eq!(adjacency_receipt.matched_edges, u64::from(count));
            assert_eq!(adjacency_receipt.file.records, u64::from(count));

            let mut scan = ScanCounter::default();
            let scan_receipt = range.scan_direction(direction, budget, &mut scan).unwrap();
            assert_eq!(scan.edges, u64::from(count));
            assert!(scan.calls > 1);
            assert_eq!(scan.continued_from, scan.calls - 1);
            assert_eq!(scan.continued_to, scan.calls - 1);
            assert_eq!(scan_receipt.file.records, u64::from(count));
            assert!(scan_receipt.file.range.backend_reads < scan_receipt.file.range.logical_reads);

            let mut ranged = ScanCounter::default();
            let ranged_receipt = range
                .scan_primary_range(direction, primary, primary, budget, &mut ranged)
                .unwrap();
            assert_eq!(ranged.edges, u64::from(count));
            assert_eq!(ranged_receipt.matched_edges, u64::from(count));
        }
        let (isolated, receipt) = range.read_vertex(Direction::Forward, 2, budget).unwrap();
        assert!(isolated.is_empty());
        assert_eq!(receipt.file.range.backend_reads, 0);
        let mut isolated_scan = ScanCounter::default();
        let isolated_receipt = range
            .scan_primary_range(Direction::Forward, 2, 2, budget, &mut isolated_scan)
            .unwrap();
        assert_eq!(isolated_scan.calls, 0);
        assert_eq!(isolated_receipt.file.range.backend_reads, 0);
        assert!(
            range
                .read_vertex(
                    Direction::Forward,
                    0,
                    TopologyReadBudget {
                        maximum_edges: u64::from(count) - 1,
                        ..budget
                    },
                )
                .is_err()
        );
    }

    #[test]
    fn empty_topology_emits_a_root_but_one_sided_input_fails() {
        let runtime = PageCodecRuntime::isolated_with_builtins();
        let integers = Arc::new(IntegerCodecRegistry::with_builtins());
        let config = config(PageCodecKey::raw());
        let mut emitter = create_from_sources(
            None,
            None,
            0,
            7,
            &config,
            run_spec(),
            runtime.clone(),
            integers.clone(),
        )
        .unwrap();
        let mut bytes = Vec::new();
        emitter.emit(&mut bytes).unwrap();
        let reader = V2FileReader::open(
            Arc::new(Bytes(bytes)),
            FileSpec {
                kind: FileKind::Topology,
                page_payload_bytes: 32 * 1024,
                default_codec: PageCodecKey::raw(),
                snapshot: 23,
                config_digest: run_spec().config_digest,
            },
        )
        .unwrap();
        let (root, _) = reader
            .read_root(runtime.clone(), 256 * 1024, 256 * 1024)
            .unwrap();
        let root = decode_root(&root, 256 * 1024, reader.header.layout.root_offset).unwrap();
        assert_eq!(root.edges, 0);
        assert!(root.routes.is_empty());

        assert!(
            create_from_sources(
                Some(source(RecordKind::ForwardOrdinal, 1)),
                None,
                1,
                2,
                &config,
                run_spec(),
                runtime,
                integers,
            )
            .is_err()
        );
    }
}
