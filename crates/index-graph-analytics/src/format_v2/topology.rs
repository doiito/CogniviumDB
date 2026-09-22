use std::cmp::Ordering;

use cognivium_common::Result;
use cognivium_integer_codec::{IntegerCodecKey, IntegerCodecLimits, IntegerCodecRegistry};

use super::{corrupt, limit};

const DATA_MAGIC: &[u8; 8] = b"CGATOPD2";
const ROOT_MAGIC: &[u8; 8] = b"CGATOPR2";
const LOGICAL_VERSION: u16 = 1;
const HEADER_BYTES: usize = 96;
const ROOT_HEADER_BYTES: usize = 48;
const ROUTE_ENTRY_BYTES: usize = 48;
pub(crate) const TOPOLOGY_PROOF_VERSION: u32 = 1;
const CLAIM_RESTART_INTERVAL: usize = 16;
const MAXIMUM_CLAIM_BYTES: usize = 4_096;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u8)]
pub(crate) enum Direction {
    Forward = 1,
    Reverse = 2,
}

impl Direction {
    fn parse(value: u8) -> Result<Self> {
        match value {
            1 => Ok(Self::Forward),
            2 => Ok(Self::Reverse),
            _ => Err(corrupt("topology direction is unknown")),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TopologyEdge {
    pub(crate) primary: u32,
    pub(crate) neighbor: u32,
    pub(crate) claim: String,
    pub(crate) source_record_ordinal: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TopologyPageShape {
    pub(crate) direction: Direction,
    pub(crate) continues_from_previous: bool,
    pub(crate) continues_to_next: bool,
    pub(crate) edge_count: u32,
    pub(crate) group_count: u32,
    pub(crate) first_primary: u32,
    pub(crate) last_primary: u32,
    pub(crate) first_source_record: u64,
    pub(crate) last_source_record: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TopologyAdjacencyPage {
    pub(crate) shape: TopologyPageShape,
    pub(crate) primaries: Vec<u32>,
    pub(crate) degrees: Vec<u32>,
    pub(crate) neighbors: Vec<u32>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TopologyRoute {
    pub(crate) direction: Direction,
    pub(crate) continues_from_previous: bool,
    pub(crate) continues_to_next: bool,
    pub(crate) first_primary: u32,
    pub(crate) last_primary: u32,
    pub(crate) page_id: u64,
    pub(crate) offset: u64,
    pub(crate) span_bytes: u32,
    pub(crate) edge_count: u32,
    pub(crate) group_count: u32,
    pub(crate) first_source_record: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TopologyRoot {
    pub(crate) vertices: u64,
    pub(crate) edges: u64,
    pub(crate) routes: Vec<TopologyRoute>,
}

#[derive(Debug)]
pub(crate) struct TopologyPageSizer<'a> {
    maximum_page_bytes: usize,
    integer_codec: IntegerCodecKey,
    integers: &'a IntegerCodecRegistry,
    edges: usize,
    groups: usize,
    claim_area_bytes: usize,
    claim_restarts: usize,
    previous: Option<TopologyEdge>,
}

impl<'a> TopologyPageSizer<'a> {
    pub(crate) fn new(
        maximum_page_bytes: u32,
        integer_codec: IntegerCodecKey,
        integers: &'a IntegerCodecRegistry,
    ) -> Result<Self> {
        if !(32 * 1024..=64 * 1024).contains(&maximum_page_bytes) {
            return Err(limit("topology page sizer bound is invalid"));
        }
        integers.require(integer_codec)?;
        Ok(Self {
            maximum_page_bytes: maximum_page_bytes as usize,
            integer_codec,
            integers,
            edges: 0,
            groups: 0,
            claim_area_bytes: 0,
            claim_restarts: 0,
            previous: None,
        })
    }

    /// Uses codec maximum bounds, so a false result never requires encoding
    /// the candidate page and retrying it.
    pub(crate) fn try_push(&mut self, edge: &TopologyEdge, vertices: u64) -> Result<bool> {
        validate_edge_after(self.previous.as_ref(), edge, vertices)?;
        let changed_group = self
            .previous
            .as_ref()
            .is_none_or(|previous| previous.primary != edge.primary);
        let forced_restart = self.edges.is_multiple_of(CLAIM_RESTART_INTERVAL)
            || self.previous.as_ref().is_none_or(|previous| {
                previous.primary != edge.primary || previous.neighbor != edge.neighbor
            });
        let shared = if forced_restart {
            0
        } else {
            common_prefix(
                self.previous
                    .as_ref()
                    .expect("non-restart has predecessor")
                    .claim
                    .as_bytes(),
                edge.claim.as_bytes(),
            )
        };
        let edges = self
            .edges
            .checked_add(1)
            .ok_or_else(|| limit("topology page edge count overflow"))?;
        let groups = self
            .groups
            .checked_add(usize::from(changed_group))
            .ok_or_else(|| limit("topology page group count overflow"))?;
        let claim_area = self
            .claim_area_bytes
            .checked_add(4 + edge.claim.len() - shared)
            .ok_or_else(|| limit("topology Claim area projection overflow"))?;
        let restarts = self
            .claim_restarts
            .checked_add(usize::from(forced_restart))
            .ok_or_else(|| limit("topology Claim restart projection overflow"))?;
        let codec = self.integers.require(self.integer_codec)?;
        let group_bytes = codec.maximum_encoded_bytes(groups)?;
        let edge_bytes = codec.maximum_encoded_bytes(edges)?;
        let integer_bytes = group_bytes
            .checked_mul(2)
            .and_then(|bytes| bytes.checked_add(edge_bytes))
            .ok_or_else(|| limit("topology integer projection overflow"))?;
        let total = HEADER_BYTES
            .checked_add(integer_bytes)
            .and_then(|bytes| bytes.checked_add(claim_area))
            .and_then(|bytes| bytes.checked_add(restarts.checked_mul(4)?))
            .ok_or_else(|| limit("topology page projection overflow"))?;
        if total > self.maximum_page_bytes {
            if self.edges == 0 {
                return Err(limit("one topology edge cannot fit a decoded page"));
            }
            return Ok(false);
        }
        self.edges = edges;
        self.groups = groups;
        self.claim_area_bytes = claim_area;
        self.claim_restarts = restarts;
        self.previous = Some(edge.clone());
        Ok(true)
    }
}

impl TopologyRoot {
    pub(crate) fn route_range(&self, direction: Direction, primary: u32) -> std::ops::Range<usize> {
        let start = self.routes.partition_point(|route| {
            route.direction < direction
                || (route.direction == direction && route.last_primary < primary)
        });
        let mut end = start;
        while self.routes.get(end).is_some_and(|route| {
            route.direction == direction
                && route.first_primary <= primary
                && primary <= route.last_primary
        }) {
            end += 1;
        }
        start..end
    }
}

pub(crate) fn topology_fence(direction: Direction, primary: u32, neighbor: u32) -> [u8; 32] {
    let mut output = [0_u8; 32];
    output[0] = 1;
    output[1] = direction as u8;
    output[2..6].copy_from_slice(&primary.to_be_bytes());
    output[6..10].copy_from_slice(&neighbor.to_be_bytes());
    output
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn encode_data_page(
    direction: Direction,
    continues_from_previous: bool,
    continues_to_next: bool,
    edges: &[TopologyEdge],
    vertices: u64,
    integer_codec: IntegerCodecKey,
    integers: &IntegerCodecRegistry,
    maximum_page_bytes: u32,
) -> Result<Vec<u8>> {
    validate_edges(direction, edges, vertices)?;
    let (primaries, degrees, neighbors) = columns(edges)?;
    let limits = integer_limits(edges.len().max(primaries.len()), maximum_page_bytes)?;
    let codec = integers.require(integer_codec)?;
    let primary = codec.encode(&primaries, &limits)?.bytes;
    let degree = codec.encode(&degrees, &limits)?.bytes;
    let neighbor = codec.encode(&neighbors, &limits)?.bytes;
    let (claim_area, restarts) = encode_claims(edges)?;
    let restart_bytes = restarts
        .len()
        .checked_mul(4)
        .ok_or_else(|| limit("topology Claim restart bytes overflow"))?;
    let total = [
        HEADER_BYTES,
        primary.len(),
        degree.len(),
        neighbor.len(),
        claim_area.len(),
        restart_bytes,
    ]
    .into_iter()
    .try_fold(0_usize, |sum, value| sum.checked_add(value))
    .filter(|bytes| *bytes <= maximum_page_bytes as usize)
    .ok_or_else(|| limit("topology decoded data page exceeds page bound"))?;
    let primary_offset = HEADER_BYTES;
    let degree_offset = primary_offset + primary.len();
    let neighbor_offset = degree_offset + degree.len();
    let claim_offset = neighbor_offset + neighbor.len();
    let restart_offset = claim_offset + claim_area.len();
    let mut output = vec![0_u8; HEADER_BYTES];
    output
        .try_reserve_exact(total - HEADER_BYTES)
        .map_err(|_| limit("topology data page allocation failed"))?;
    output[..8].copy_from_slice(DATA_MAGIC);
    put_u16(&mut output, 8, LOGICAL_VERSION)?;
    output[10] = direction as u8;
    output[11] = u8::from(continues_from_previous) | (u8::from(continues_to_next) << 1);
    put_u32(&mut output, 12, to_u32(edges.len())?)?;
    put_u32(&mut output, 16, to_u32(primaries.len())?)?;
    put_u32(&mut output, 20, edges[0].primary)?;
    put_u32(&mut output, 24, edges[edges.len() - 1].primary)?;
    put_section(&mut output, 28, primary_offset, primary.len())?;
    put_section(&mut output, 36, degree_offset, degree.len())?;
    put_section(&mut output, 44, neighbor_offset, neighbor.len())?;
    put_section(&mut output, 52, claim_offset, claim_area.len())?;
    put_u32(&mut output, 60, to_u32(restart_offset)?)?;
    put_u32(&mut output, 64, to_u32(restarts.len())?)?;
    put_u64(&mut output, 68, edges[0].source_record_ordinal)?;
    put_u64(
        &mut output,
        76,
        edges[edges.len() - 1].source_record_ordinal,
    )?;
    put_u16(&mut output, 84, integer_codec.id)?;
    put_u16(&mut output, 86, integer_codec.version)?;
    output.extend_from_slice(&primary);
    output.extend_from_slice(&degree);
    output.extend_from_slice(&neighbor);
    output.extend_from_slice(&claim_area);
    for restart in restarts {
        output.extend_from_slice(&restart.to_le_bytes());
    }
    Ok(output)
}

pub(crate) fn decode_data_page(
    bytes: &[u8],
    vertices: u64,
    integers: &IntegerCodecRegistry,
    maximum_page_bytes: u32,
) -> Result<(TopologyPageShape, Vec<TopologyEdge>)> {
    let columns = decode_columns(bytes, vertices, integers, maximum_page_bytes)?;
    let claims = decode_claims(
        &bytes[columns.claim_start..columns.claim_end],
        &bytes[columns.restart_offset..],
        columns.shape.edge_count as usize,
        &columns.degrees,
        &columns.neighbors,
    )?;
    let mut edges = Vec::new();
    edges
        .try_reserve_exact(columns.shape.edge_count as usize)
        .map_err(|_| limit("topology edge allocation failed"))?;
    let mut edge = 0_usize;
    for (group, primary) in columns.primaries.iter().copied().enumerate() {
        for _ in 0..columns.degrees[group] {
            edges.push(TopologyEdge {
                primary,
                neighbor: columns.neighbors[edge],
                claim: claims[edge].clone(),
                source_record_ordinal: columns
                    .shape
                    .first_source_record
                    .checked_add(edge as u64)
                    .ok_or_else(|| {
                    corrupt("topology source record ordinal overflow")
                })?,
            });
            edge += 1;
        }
    }
    validate_edges(columns.shape.direction, &edges, vertices)?;
    Ok((columns.shape, edges))
}

pub(crate) fn decode_adjacency_page(
    bytes: &[u8],
    vertices: u64,
    integers: &IntegerCodecRegistry,
    maximum_page_bytes: u32,
) -> Result<TopologyAdjacencyPage> {
    let columns = decode_columns(bytes, vertices, integers, maximum_page_bytes)?;
    Ok(TopologyAdjacencyPage {
        shape: columns.shape,
        primaries: columns.primaries,
        degrees: columns.degrees,
        neighbors: columns.neighbors,
    })
}

#[derive(Debug)]
struct DecodedTopologyColumns {
    shape: TopologyPageShape,
    primaries: Vec<u32>,
    degrees: Vec<u32>,
    neighbors: Vec<u32>,
    claim_start: usize,
    claim_end: usize,
    restart_offset: usize,
}

fn decode_columns(
    bytes: &[u8],
    vertices: u64,
    integers: &IntegerCodecRegistry,
    maximum_page_bytes: u32,
) -> Result<DecodedTopologyColumns> {
    if bytes.len() < HEADER_BYTES || bytes.len() > maximum_page_bytes as usize {
        return Err(corrupt("topology data page length is invalid"));
    }
    if bytes.get(..8) != Some(DATA_MAGIC)
        || read_u16(bytes, 8)? != LOGICAL_VERSION
        || bytes[11] & !3 != 0
        || bytes[88..96].iter().any(|byte| *byte != 0)
    {
        return Err(corrupt("topology data page header is incompatible"));
    }
    let direction = Direction::parse(bytes[10])?;
    let edge_count = read_u32(bytes, 12)?;
    let group_count = read_u32(bytes, 16)?;
    if edge_count == 0 || group_count == 0 || group_count > edge_count {
        return Err(corrupt("topology data page counts are invalid"));
    }
    let sections = [
        section(bytes, 28)?,
        section(bytes, 36)?,
        section(bytes, 44)?,
        section(bytes, 52)?,
    ];
    if sections[0].0 != HEADER_BYTES || sections.windows(2).any(|pair| pair[0].1 != pair[1].0) {
        return Err(corrupt("topology data page sections are not contiguous"));
    }
    let restart_offset = read_u32(bytes, 60)? as usize;
    let restart_count = read_u32(bytes, 64)? as usize;
    let restart_end = restart_offset
        .checked_add(
            restart_count
                .checked_mul(4)
                .ok_or_else(|| corrupt("topology restart bytes overflow"))?,
        )
        .ok_or_else(|| corrupt("topology restart range overflow"))?;
    if sections[3].1 != restart_offset || restart_end != bytes.len() || restart_count == 0 {
        return Err(corrupt("topology Claim restart directory is invalid"));
    }
    let restart_directory = &bytes[restart_offset..];
    let claim_bytes = sections[3].1 - sections[3].0;
    let mut previous_restart = None;
    for entry in restart_directory.as_chunks::<4>().0 {
        let offset = read_u32(entry, 0)? as usize;
        if offset >= claim_bytes
            || previous_restart.is_none() && offset != 0
            || previous_restart.is_some_and(|previous| previous >= offset)
        {
            return Err(corrupt("topology Claim restart offsets are invalid"));
        }
        previous_restart = Some(offset);
    }
    if claim_bytes == 0 || previous_restart.is_none() {
        return Err(corrupt("topology Claim restart offsets are invalid"));
    }
    let key = IntegerCodecKey {
        id: read_u16(bytes, 84)?,
        version: read_u16(bytes, 86)?,
    };
    let limits = integer_limits(edge_count as usize, maximum_page_bytes)?;
    let codec = integers.require(key)?;
    let encoded_primaries = codec
        .decode(&bytes[sections[0].0..sections[0].1], &limits)?
        .0;
    let encoded_degrees = codec
        .decode(&bytes[sections[1].0..sections[1].1], &limits)?
        .0;
    let encoded_neighbors = codec
        .decode(&bytes[sections[2].0..sections[2].1], &limits)?
        .0;
    if encoded_primaries.len() != group_count as usize
        || encoded_degrees.len() != group_count as usize
        || encoded_neighbors.len() != edge_count as usize
        || encoded_degrees
            .iter()
            .try_fold(0_u64, |sum, value| sum.checked_add(*value))
            != Some(u64::from(edge_count))
    {
        return Err(corrupt("topology integer columns disagree"));
    }
    let first_source = read_u64(bytes, 68)?;
    let last_source = read_u64(bytes, 76)?;
    if first_source.checked_add(u64::from(edge_count) - 1) != Some(last_source) {
        return Err(corrupt("topology source record ordinal range is invalid"));
    }
    let primaries = encoded_primaries
        .into_iter()
        .map(|value| to_ordinal(value, vertices))
        .collect::<Result<Vec<_>>>()?;
    let degrees = encoded_degrees
        .into_iter()
        .map(|value| {
            u32::try_from(value)
                .ok()
                .filter(|value| *value > 0 && *value <= edge_count)
                .ok_or_else(|| corrupt("topology group degree exceeds page edge count"))
        })
        .collect::<Result<Vec<_>>>()?;
    let neighbors = encoded_neighbors
        .into_iter()
        .map(|value| to_ordinal(value, vertices))
        .collect::<Result<Vec<_>>>()?;
    let shape = TopologyPageShape {
        direction,
        continues_from_previous: bytes[11] & 1 != 0,
        continues_to_next: bytes[11] & 2 != 0,
        edge_count,
        group_count,
        first_primary: read_u32(bytes, 20)?,
        last_primary: read_u32(bytes, 24)?,
        first_source_record: first_source,
        last_source_record: last_source,
    };
    if shape.first_primary != primaries[0]
        || shape.last_primary != primaries[primaries.len() - 1]
        || primaries.windows(2).any(|pair| pair[0] >= pair[1])
    {
        return Err(corrupt("topology primary fence differs from columns"));
    }
    let mut cursor = 0_usize;
    for degree in &degrees {
        let end = cursor
            .checked_add(*degree as usize)
            .ok_or_else(|| corrupt("topology neighbor group range overflow"))?;
        if neighbors[cursor..end]
            .windows(2)
            .any(|pair| pair[0] > pair[1])
        {
            return Err(corrupt("topology neighbor column is not ordered"));
        }
        cursor = end;
    }
    Ok(DecodedTopologyColumns {
        shape,
        primaries,
        degrees,
        neighbors,
        claim_start: sections[3].0,
        claim_end: sections[3].1,
        restart_offset,
    })
}

pub(crate) fn encode_root(root: &TopologyRoot, maximum_root_bytes: u32) -> Result<Vec<u8>> {
    validate_root(root, None)?;
    let total = ROOT_HEADER_BYTES
        .checked_add(
            root.routes
                .len()
                .checked_mul(ROUTE_ENTRY_BYTES)
                .ok_or_else(|| limit("topology root route bytes overflow"))?,
        )
        .filter(|bytes| *bytes <= maximum_root_bytes as usize)
        .ok_or_else(|| limit("topology root exceeds resident bound"))?;
    let forward_pages = root
        .routes
        .iter()
        .filter(|route| route.direction == Direction::Forward)
        .count();
    let reverse_pages = root.routes.len() - forward_pages;
    let mut output = vec![0_u8; ROOT_HEADER_BYTES];
    output
        .try_reserve_exact(total - ROOT_HEADER_BYTES)
        .map_err(|_| limit("topology root allocation failed"))?;
    output[..8].copy_from_slice(ROOT_MAGIC);
    put_u16(&mut output, 8, LOGICAL_VERSION)?;
    put_u16(&mut output, 10, ROUTE_ENTRY_BYTES as u16)?;
    put_u32(&mut output, 12, to_u32(root.routes.len())?)?;
    put_u64(&mut output, 16, root.vertices)?;
    put_u64(&mut output, 24, root.edges)?;
    put_u32(&mut output, 32, to_u32(forward_pages)?)?;
    put_u32(&mut output, 36, to_u32(reverse_pages)?)?;
    put_u32(&mut output, 40, TOPOLOGY_PROOF_VERSION)?;
    for route in &root.routes {
        let start = output.len();
        output.resize(start + ROUTE_ENTRY_BYTES, 0);
        output[start] = route.direction as u8;
        output[start + 1] =
            u8::from(route.continues_from_previous) | (u8::from(route.continues_to_next) << 1);
        put_u32(&mut output, start + 4, route.first_primary)?;
        put_u32(&mut output, start + 8, route.last_primary)?;
        put_u64(&mut output, start + 12, route.page_id)?;
        put_u64(&mut output, start + 20, route.offset)?;
        put_u32(&mut output, start + 28, route.span_bytes)?;
        put_u32(&mut output, start + 32, route.edge_count)?;
        put_u32(&mut output, start + 36, route.group_count)?;
        put_u64(&mut output, start + 40, route.first_source_record)?;
    }
    Ok(output)
}

pub(crate) fn decode_root(
    bytes: &[u8],
    maximum_root_bytes: u32,
    root_offset: u64,
) -> Result<TopologyRoot> {
    if bytes.len() < ROOT_HEADER_BYTES || bytes.len() > maximum_root_bytes as usize {
        return Err(corrupt("topology root length is invalid"));
    }
    if bytes.get(..8) != Some(ROOT_MAGIC)
        || read_u16(bytes, 8)? != LOGICAL_VERSION
        || read_u16(bytes, 10)? != ROUTE_ENTRY_BYTES as u16
        || read_u32(bytes, 40)? != TOPOLOGY_PROOF_VERSION
        || read_u32(bytes, 44)? != 0
    {
        return Err(corrupt("topology root header is incompatible"));
    }
    let routes = read_u32(bytes, 12)? as usize;
    let expected = ROOT_HEADER_BYTES
        .checked_add(
            routes
                .checked_mul(ROUTE_ENTRY_BYTES)
                .ok_or_else(|| corrupt("topology root route bytes overflow"))?,
        )
        .ok_or_else(|| corrupt("topology root length overflow"))?;
    if expected != bytes.len() {
        return Err(corrupt("topology root has trailing or truncated bytes"));
    }
    let forward_pages = read_u32(bytes, 32)? as usize;
    let reverse_pages = read_u32(bytes, 36)? as usize;
    if forward_pages.checked_add(reverse_pages) != Some(routes) {
        return Err(corrupt("topology root direction page counts differ"));
    }
    let mut entries = Vec::new();
    entries
        .try_reserve_exact(routes)
        .map_err(|_| limit("topology root route allocation failed"))?;
    for entry in bytes[ROOT_HEADER_BYTES..]
        .as_chunks::<ROUTE_ENTRY_BYTES>()
        .0
    {
        if read_u16(entry, 2)? != 0 || entry[1] & !3 != 0 {
            return Err(corrupt("topology route flags or reserved field is invalid"));
        }
        entries.push(TopologyRoute {
            direction: Direction::parse(entry[0])?,
            continues_from_previous: entry[1] & 1 != 0,
            continues_to_next: entry[1] & 2 != 0,
            first_primary: read_u32(entry, 4)?,
            last_primary: read_u32(entry, 8)?,
            page_id: read_u64(entry, 12)?,
            offset: read_u64(entry, 20)?,
            span_bytes: read_u32(entry, 28)?,
            edge_count: read_u32(entry, 32)?,
            group_count: read_u32(entry, 36)?,
            first_source_record: read_u64(entry, 40)?,
        });
    }
    if entries[..forward_pages]
        .iter()
        .any(|route| route.direction != Direction::Forward)
        || entries[forward_pages..]
            .iter()
            .any(|route| route.direction != Direction::Reverse)
    {
        return Err(corrupt("topology root direction partition differs"));
    }
    let root = TopologyRoot {
        vertices: read_u64(bytes, 16)?,
        edges: read_u64(bytes, 24)?,
        routes: entries,
    };
    validate_root(&root, Some(root_offset))?;
    Ok(root)
}

fn validate_root(root: &TopologyRoot, root_offset: Option<u64>) -> Result<()> {
    if root.vertices > u64::from(u32::MAX) {
        return Err(corrupt(
            "topology root vertex count exceeds configured ordinal space",
        ));
    }
    if root.routes.is_empty() {
        return if root.edges == 0 {
            Ok(())
        } else {
            Err(corrupt("empty topology root has edges"))
        };
    }
    if root.vertices == 0 || root.edges == 0 {
        return Err(corrupt("topology root vertex or edge totals are invalid"));
    }
    let mut prior: Option<&TopologyRoute> = None;
    let mut direction_edges = [0_u64; 2];
    for (page, route) in root.routes.iter().enumerate() {
        if route.page_id != page as u64
            || route.offset < 128
            || (page == 0 && route.offset != 128)
            || route.span_bytes <= 128
            || route.edge_count == 0
            || route.group_count == 0
            || route.group_count > route.edge_count
            || route.first_primary > route.last_primary
            || u64::from(route.last_primary) >= root.vertices
        {
            return Err(corrupt("topology root route shape is invalid"));
        }
        let end = route
            .offset
            .checked_add(u64::from(route.span_bytes))
            .ok_or_else(|| corrupt("topology route physical range overflow"))?;
        if root_offset.is_some_and(|root| end > root) {
            return Err(corrupt("topology route crosses root offset"));
        }
        let index = usize::from(route.direction as u8 - 1);
        if route.first_source_record != direction_edges[index] {
            return Err(corrupt("topology source record route has a gap"));
        }
        direction_edges[index] = direction_edges[index]
            .checked_add(u64::from(route.edge_count))
            .ok_or_else(|| corrupt("topology direction edge count overflow"))?;
        if let Some(previous) = prior {
            let previous_end = previous.offset + u64::from(previous.span_bytes);
            if route.offset != previous_end || route.direction < previous.direction {
                return Err(corrupt("topology routes are not physically ordered"));
            }
            if route.direction == previous.direction {
                if previous.continues_to_next != route.continues_from_previous
                    || (previous.continues_to_next && previous.last_primary != route.first_primary)
                    || (!previous.continues_to_next && previous.last_primary >= route.first_primary)
                {
                    return Err(corrupt("topology continuation chain is invalid"));
                }
            } else if previous.direction != Direction::Forward
                || route.direction != Direction::Reverse
                || previous.continues_to_next
                || route.continues_from_previous
            {
                return Err(corrupt("topology direction boundary is invalid"));
            }
        } else if route.continues_from_previous {
            return Err(corrupt("first topology route continues from no page"));
        }
        prior = Some(route);
    }
    if prior.is_some_and(|route| route.continues_to_next)
        || direction_edges != [root.edges, root.edges]
        || root_offset.is_some_and(|root| {
            prior.map(|route| route.offset + u64::from(route.span_bytes)) != Some(root)
        })
    {
        return Err(corrupt(
            "topology root direction totals or final route differ",
        ));
    }
    Ok(())
}

fn columns(edges: &[TopologyEdge]) -> Result<(Vec<u64>, Vec<u64>, Vec<u64>)> {
    let mut primaries = Vec::<u64>::new();
    let mut degrees = Vec::<u64>::new();
    let mut neighbors = Vec::<u64>::new();
    for edge in edges {
        neighbors.push(u64::from(edge.neighbor));
        if primaries.last() == Some(&u64::from(edge.primary)) {
            let degree = degrees.last_mut().expect("primary owns degree");
            *degree = degree
                .checked_add(1)
                .ok_or_else(|| limit("topology page degree overflow"))?;
        } else {
            primaries.push(u64::from(edge.primary));
            degrees.push(1_u64);
        }
    }
    Ok((primaries, degrees, neighbors))
}

fn encode_claims(edges: &[TopologyEdge]) -> Result<(Vec<u8>, Vec<u32>)> {
    let mut area = Vec::new();
    let mut restarts = Vec::new();
    let mut previous = "";
    for (index, edge) in edges.iter().enumerate() {
        let forced = index % CLAIM_RESTART_INTERVAL == 0
            || edges.get(index.wrapping_sub(1)).is_some_and(|prior| {
                prior.primary != edge.primary || prior.neighbor != edge.neighbor
            });
        let shared = if forced {
            restarts.push(to_u32(area.len())?);
            0
        } else {
            common_prefix(previous.as_bytes(), edge.claim.as_bytes())
        };
        let suffix = &edge.claim.as_bytes()[shared..];
        area.extend_from_slice(&(shared as u16).to_le_bytes());
        area.extend_from_slice(&(suffix.len() as u16).to_le_bytes());
        area.extend_from_slice(suffix);
        previous = &edge.claim;
    }
    Ok((area, restarts))
}

fn decode_claims(
    area: &[u8],
    directory: &[u8],
    count: usize,
    degrees: &[u32],
    neighbors: &[u32],
) -> Result<Vec<String>> {
    let restarts = directory
        .as_chunks::<4>()
        .0
        .iter()
        .map(|bytes| read_u32(bytes, 0))
        .collect::<Result<Vec<_>>>()?;
    if restarts.first() != Some(&0)
        || restarts.windows(2).any(|pair| pair[0] >= pair[1])
        || restarts
            .last()
            .is_none_or(|offset| *offset as usize >= area.len())
    {
        return Err(corrupt("topology Claim restart offsets are invalid"));
    }
    let mut group_for_edge = Vec::with_capacity(count);
    for (group, degree) in degrees.iter().enumerate() {
        group_for_edge.extend(std::iter::repeat_n(group, *degree as usize));
    }
    let mut claims = Vec::with_capacity(count);
    let mut cursor = 0_usize;
    let mut restart = 0_usize;
    let mut previous = Vec::new();
    for index in 0..count {
        let group = group_for_edge[index];
        let changed = index == 0
            || group_for_edge[index - 1] != group
            || neighbors[index - 1] != neighbors[index];
        let forced = index % CLAIM_RESTART_INTERVAL == 0 || changed;
        if forced {
            if restarts.get(restart).copied() != Some(cursor as u32) {
                return Err(corrupt("topology Claim restart does not match record"));
            }
            restart += 1;
        }
        let shared = read_u16(area, cursor)? as usize;
        let suffix = read_u16(area, cursor + 2)? as usize;
        let end = cursor
            .checked_add(4)
            .and_then(|value| value.checked_add(suffix))
            .ok_or_else(|| corrupt("topology Claim record range overflow"))?;
        if (forced && shared != 0)
            || shared > previous.len()
            || shared
                .checked_add(suffix)
                .is_none_or(|bytes| bytes > MAXIMUM_CLAIM_BYTES)
        {
            return Err(corrupt("topology Claim prefix is invalid"));
        }
        let suffix = area
            .get(cursor + 4..end)
            .ok_or_else(|| corrupt("topology Claim suffix is truncated"))?;
        let mut claim = previous[..shared].to_vec();
        claim.extend_from_slice(suffix);
        let claim =
            String::from_utf8(claim).map_err(|_| corrupt("topology ClaimID is not valid UTF-8"))?;
        if claim.is_empty()
            || (index > 0
                && group_for_edge[index - 1] == group
                && neighbors[index - 1] == neighbors[index]
                && claims.last().is_some_and(|prior: &String| {
                    compare_field(prior.as_bytes(), claim.as_bytes()) != Ordering::Less
                }))
        {
            return Err(corrupt("topology ClaimID order is invalid"));
        }
        previous = claim.as_bytes().to_vec();
        claims.push(claim);
        cursor = end;
    }
    if cursor != area.len() || restart != restarts.len() {
        return Err(corrupt(
            "topology Claim area or restart directory has trailing data",
        ));
    }
    Ok(claims)
}

fn validate_edges(_direction: Direction, edges: &[TopologyEdge], vertices: u64) -> Result<()> {
    if edges.is_empty() || vertices == 0 || vertices > u64::from(u32::MAX) {
        return Err(limit("topology edge page or vertex fence is invalid"));
    }
    for (index, edge) in edges.iter().enumerate() {
        let previous = index.checked_sub(1).map(|prior| &edges[prior]);
        validate_edge_after(previous, edge, vertices)?;
    }
    Ok(())
}

fn validate_edge_after(
    previous: Option<&TopologyEdge>,
    edge: &TopologyEdge,
    vertices: u64,
) -> Result<()> {
    if vertices == 0
        || vertices > u64::from(u32::MAX)
        || edge.claim.is_empty()
        || edge.claim.len() > MAXIMUM_CLAIM_BYTES
        || u64::from(edge.primary) >= vertices
        || u64::from(edge.neighbor) >= vertices
        || previous.is_some_and(|prior| {
            prior.source_record_ordinal.checked_add(1) != Some(edge.source_record_ordinal)
        })
    {
        return Err(corrupt("topology edge violates identity or ordinal bounds"));
    }
    if let Some(prior) = previous {
        let order = prior
            .primary
            .cmp(&edge.primary)
            .then_with(|| prior.neighbor.cmp(&edge.neighbor))
            .then_with(|| compare_field(prior.claim.as_bytes(), edge.claim.as_bytes()));
        if order != Ordering::Less {
            return Err(corrupt("topology edges are not in strict canonical order"));
        }
    }
    Ok(())
}

fn integer_limits(values: usize, maximum_page_bytes: u32) -> Result<IntegerCodecLimits> {
    Ok(IntegerCodecLimits {
        max_values: values.max(1),
        max_blocks: values.max(1).div_ceil(128),
        max_encoded_bytes: maximum_page_bytes as usize,
    })
}

fn section(bytes: &[u8], offset: usize) -> Result<(usize, usize)> {
    let start = read_u32(bytes, offset)? as usize;
    let length = read_u32(bytes, offset + 4)? as usize;
    let end = start
        .checked_add(length)
        .filter(|end| *end <= bytes.len())
        .ok_or_else(|| corrupt("topology section range is invalid"))?;
    Ok((start, end))
}

fn put_section(output: &mut [u8], offset: usize, start: usize, bytes: usize) -> Result<()> {
    put_u32(output, offset, to_u32(start)?)?;
    put_u32(output, offset + 4, to_u32(bytes)?)
}

fn common_prefix(left: &[u8], right: &[u8]) -> usize {
    left.iter().zip(right).take_while(|(a, b)| a == b).count()
}

fn compare_field(left: &[u8], right: &[u8]) -> Ordering {
    left.len().cmp(&right.len()).then_with(|| left.cmp(right))
}

fn to_ordinal(value: u64, vertices: u64) -> Result<u32> {
    u32::try_from(value)
        .ok()
        .filter(|value| u64::from(*value) < vertices)
        .ok_or_else(|| corrupt("topology integer ordinal exceeds vertex fence"))
}

fn to_u32(value: usize) -> Result<u32> {
    u32::try_from(value).map_err(|_| limit("topology value exceeds u32"))
}

fn put_u16(output: &mut [u8], offset: usize, value: u16) -> Result<()> {
    put(output, offset, &value.to_le_bytes())
}
fn put_u32(output: &mut [u8], offset: usize, value: u32) -> Result<()> {
    put(output, offset, &value.to_le_bytes())
}
fn put_u64(output: &mut [u8], offset: usize, value: u64) -> Result<()> {
    put(output, offset, &value.to_le_bytes())
}
fn put(output: &mut [u8], offset: usize, value: &[u8]) -> Result<()> {
    output
        .get_mut(offset..offset.saturating_add(value.len()))
        .ok_or_else(|| corrupt("topology fixed field is outside header"))?
        .copy_from_slice(value);
    Ok(())
}
fn read_u16(input: &[u8], offset: usize) -> Result<u16> {
    Ok(u16::from_le_bytes(read(input, offset)?))
}
fn read_u32(input: &[u8], offset: usize) -> Result<u32> {
    Ok(u32::from_le_bytes(read(input, offset)?))
}
fn read_u64(input: &[u8], offset: usize) -> Result<u64> {
    Ok(u64::from_le_bytes(read(input, offset)?))
}
fn read<const N: usize>(input: &[u8], offset: usize) -> Result<[u8; N]> {
    input
        .get(offset..offset.saturating_add(N))
        .ok_or_else(|| corrupt("topology fixed field is truncated"))?
        .try_into()
        .map_err(|_| corrupt("topology fixed field width differs"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn registry() -> IntegerCodecRegistry {
        IntegerCodecRegistry::with_builtins()
    }

    fn edges() -> Vec<TopologyEdge> {
        vec![
            TopologyEdge {
                primary: 0,
                neighbor: 1,
                claim: "claim-a".into(),
                source_record_ordinal: 20,
            },
            TopologyEdge {
                primary: 0,
                neighbor: 1,
                claim: "claim-b".into(),
                source_record_ordinal: 21,
            },
            TopologyEdge {
                primary: 0,
                neighbor: 2,
                claim: "claim-c".into(),
                source_record_ordinal: 22,
            },
            TopologyEdge {
                primary: 2,
                neighbor: 2,
                claim: "self".into(),
                source_record_ordinal: 23,
            },
        ]
    }

    #[test]
    fn integer_columns_and_claim_restarts_round_trip_multiedges() {
        for direction in [Direction::Forward, Direction::Reverse] {
            let bytes = encode_data_page(
                direction,
                true,
                false,
                &edges(),
                3,
                IntegerCodecKey::for_bitpack(),
                &registry(),
                32 * 1024,
            )
            .unwrap();
            let (shape, decoded) = decode_data_page(&bytes, 3, &registry(), 32 * 1024).unwrap();
            assert_eq!(decoded, edges());
            assert_eq!(shape.direction, direction);
            assert_eq!(shape.edge_count, 4);
            assert_eq!(shape.group_count, 2);
            assert!(shape.continues_from_previous);
            assert!(topology_fence(direction, 0, 0) < topology_fence(direction, 2, 0));
        }
    }

    #[test]
    fn integer_or_claim_damage_and_bad_order_fail_closed() {
        let mut bytes = encode_data_page(
            Direction::Forward,
            false,
            false,
            &edges(),
            3,
            IntegerCodecKey::for_bitpack(),
            &registry(),
            32 * 1024,
        )
        .unwrap();
        let primary = read_u32(&bytes, 28).unwrap() as usize;
        bytes[primary] ^= 1;
        assert!(decode_data_page(&bytes, 3, &registry(), 32 * 1024).is_err());

        let mut invalid = edges();
        invalid.swap(0, 1);
        assert!(
            encode_data_page(
                Direction::Forward,
                false,
                false,
                &invalid,
                3,
                IntegerCodecKey::for_bitpack(),
                &registry(),
                32 * 1024,
            )
            .is_err()
        );

        let length_first = vec![
            TopologyEdge {
                primary: 0,
                neighbor: 1,
                claim: "z".into(),
                source_record_ordinal: 1,
            },
            TopologyEdge {
                primary: 0,
                neighbor: 1,
                claim: "aa".into(),
                source_record_ordinal: 2,
            },
        ];
        let bytes = encode_data_page(
            Direction::Forward,
            false,
            false,
            &length_first,
            2,
            IntegerCodecKey::for_bitpack(),
            &registry(),
            32 * 1024,
        )
        .unwrap();
        assert_eq!(
            decode_data_page(&bytes, 2, &registry(), 32 * 1024)
                .unwrap()
                .1,
            length_first
        );
    }

    #[test]
    fn page_sizer_accepts_a_safe_prefix_without_reencoding() {
        let integers = registry();
        let mut sizer =
            TopologyPageSizer::new(32 * 1024, IntegerCodecKey::for_bitpack(), &integers).unwrap();
        let candidates = (0..2_000_u32)
            .map(|neighbor| TopologyEdge {
                primary: 0,
                neighbor,
                claim: "x".repeat(24),
                source_record_ordinal: u64::from(neighbor),
            })
            .collect::<Vec<_>>();
        let mut accepted = 0_usize;
        for edge in &candidates {
            if !sizer.try_push(edge, 2_001).unwrap() {
                break;
            }
            accepted += 1;
        }
        assert!(accepted > 0 && accepted < candidates.len());
        let encoded = encode_data_page(
            Direction::Forward,
            false,
            true,
            &candidates[..accepted],
            2_001,
            IntegerCodecKey::for_bitpack(),
            &integers,
            32 * 1024,
        )
        .unwrap();
        assert!(encoded.len() <= 32 * 1024);

        let invalid = TopologyEdge {
            primary: 1,
            neighbor: 1,
            claim: "x".repeat(MAXIMUM_CLAIM_BYTES + 1),
            source_record_ordinal: 0,
        };
        assert!(
            TopologyPageSizer::new(32 * 1024, IntegerCodecKey::for_bitpack(), &integers,)
                .unwrap()
                .try_push(&invalid, 2)
                .is_err()
        );
    }

    #[test]
    fn topology_root_proves_both_directions_and_continuation_routes() {
        let root = TopologyRoot {
            vertices: 3,
            edges: 4,
            routes: vec![
                TopologyRoute {
                    direction: Direction::Forward,
                    continues_from_previous: false,
                    continues_to_next: true,
                    first_primary: 0,
                    last_primary: 0,
                    page_id: 0,
                    offset: 128,
                    span_bytes: 300,
                    edge_count: 2,
                    group_count: 1,
                    first_source_record: 0,
                },
                TopologyRoute {
                    direction: Direction::Forward,
                    continues_from_previous: true,
                    continues_to_next: false,
                    first_primary: 0,
                    last_primary: 2,
                    page_id: 1,
                    offset: 428,
                    span_bytes: 280,
                    edge_count: 2,
                    group_count: 2,
                    first_source_record: 2,
                },
                TopologyRoute {
                    direction: Direction::Reverse,
                    continues_from_previous: false,
                    continues_to_next: true,
                    first_primary: 1,
                    last_primary: 1,
                    page_id: 2,
                    offset: 708,
                    span_bytes: 260,
                    edge_count: 3,
                    group_count: 1,
                    first_source_record: 0,
                },
                TopologyRoute {
                    direction: Direction::Reverse,
                    continues_from_previous: true,
                    continues_to_next: false,
                    first_primary: 1,
                    last_primary: 2,
                    page_id: 3,
                    offset: 968,
                    span_bytes: 240,
                    edge_count: 1,
                    group_count: 1,
                    first_source_record: 3,
                },
            ],
        };
        let bytes = encode_root(&root, 64 * 1024).unwrap();
        let decoded = decode_root(&bytes, 64 * 1024, 1_208).unwrap();
        assert_eq!(decoded, root);
        assert_eq!(decoded.route_range(Direction::Forward, 0), 0..2);
        assert_eq!(decoded.route_range(Direction::Reverse, 1), 2..4);
        // A min/max route can conservatively include an isolated ordinal;
        // the decoded group directory performs the final membership check.
        assert_eq!(decoded.route_range(Direction::Forward, 1), 1..2);
    }

    #[test]
    fn empty_topology_root_allows_isolated_vertices_but_damage_fails() {
        let root = TopologyRoot {
            vertices: 9,
            edges: 0,
            routes: Vec::new(),
        };
        let bytes = encode_root(&root, 64 * 1024).unwrap();
        assert_eq!(decode_root(&bytes, 64 * 1024, 128).unwrap(), root);

        let mut invalid = TopologyRoot {
            vertices: 3,
            edges: 4,
            routes: Vec::new(),
        };
        assert!(encode_root(&invalid, 64 * 1024).is_err());
        invalid.edges = 0;
        assert!(encode_root(&invalid, 64 * 1024).is_ok());
    }
}
