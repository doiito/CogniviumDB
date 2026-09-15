use std::mem::size_of;

use cognivium_common::Result;
use cognivium_graph_analytics_api::CommunityConfig;

use super::scratch::{add_bytes, ensure_scratch, vector_bytes};
use super::weighted::{
    WeightedEdge, WeightedEdgeVisitor, WeightedLevelAccess, WeightedReadReceipt,
};
use super::{DiskAlgorithmBudget, invalid, limit, remaining_graph_budget};

const MAXIMUM_BATCH_VERTICES: u32 = 65_536;
const MAXIMUM_EXACT_F64_INTEGER: u64 = 1_u64 << 53;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct LocalMoveReceipt {
    pub(super) read: WeightedReadReceipt,
    pub(super) passes: u32,
    pub(super) scratch_admission_bytes: u64,
    pub(super) scratch_peak_bytes: u64,
}

pub(super) fn local_move(
    level: &dyn WeightedLevelAccess,
    config: CommunityConfig,
    level_ordinal: u64,
    maximum_batch_vertices: u32,
    budget: DiskAlgorithmBudget,
) -> Result<(Vec<u32>, LocalMoveReceipt)> {
    validate_config(config)?;
    let budget = budget.validate()?;
    let vertices = usize::try_from(level.vertex_count())
        .map_err(|_| limit("community vertex count exceeds address space"))?;
    if vertices == 0
        || maximum_batch_vertices == 0
        || maximum_batch_vertices > MAXIMUM_BATCH_VERTICES
    {
        return Err(invalid("community batch or vertex count is invalid"));
    }
    let batch_vertices = usize::try_from(maximum_batch_vertices)
        .unwrap_or(usize::MAX)
        .min(vertices);
    let admission = planned_scratch(vertices, batch_vertices, level.maximum_records())?;
    ensure_scratch(admission, budget.maximum_scratch_bytes)?;

    let mut degrees = filled_u64(vertices, 0, "community degree allocation failed")?;
    let mut degree_visitor = DegreeVisitor {
        vertices: level.vertex_count(),
        degrees: &mut degrees,
        records: 0,
        total_weight: 0,
    };
    let degree_read = level.scan(budget.graph, &mut degree_visitor)?;
    if degree_read.records != degree_visitor.records
        || degree_read.total_weight != degree_visitor.total_weight
    {
        return Err(invalid("community degree scan receipt is inconsistent"));
    }
    let total_weight = degrees.iter().try_fold(0_u64, |total, degree| {
        total
            .checked_add(*degree)
            .ok_or_else(|| limit("community total weight overflow"))
    })?;
    if total_weight != degree_read.total_weight {
        return Err(invalid("community degree sum differs from weighted level"));
    }
    if total_weight > MAXIMUM_EXACT_F64_INTEGER
        || degrees
            .iter()
            .any(|degree| *degree > MAXIMUM_EXACT_F64_INTEGER)
    {
        return Err(limit(
            "community integer weights exceed exact f64 conversion range",
        ));
    }

    let mut communities = ordinal_vector(vertices, "community label allocation failed")?;
    let mut community_totals = clone_u64(&degrees, "community total allocation failed")?;
    let mut order = ordinal_vector(vertices, "community order allocation failed")?;
    let mut sorted = reserved_u32(batch_vertices, "community batch allocation failed")?;
    let mut candidates = Vec::<CommunityWeight>::new();
    let transport_bytes = capacity_bytes(batch_vertices, size_of::<u32>())?;
    let mut read = degree_read;
    let mut scratch_peak = fixed_bytes(
        &degrees,
        &communities,
        &community_totals,
        &order,
        &sorted,
        &candidates,
        transport_bytes,
    )?;
    ensure_scratch(scratch_peak, budget.maximum_scratch_bytes)?;

    if total_weight == 0 {
        return Ok((
            communities,
            LocalMoveReceipt {
                read,
                passes: 0,
                scratch_admission_bytes: admission,
                scratch_peak_bytes: scratch_peak,
            },
        ));
    }
    let total_weight_f64 = total_weight as f64;
    let mut completed_passes = 0_u32;
    for pass in 0..config.max_local_passes {
        order.clear();
        for ordinal in 0..vertices {
            order.push(
                u32::try_from(ordinal).map_err(|_| limit("community order ordinal exceeds u32"))?,
            );
        }
        let salt = level_ordinal.rotate_left(17) ^ u64::from(pass).rotate_left(33);
        order.sort_unstable_by_key(|ordinal| {
            (
                splitmix64(u64::from(*ordinal) ^ config.seed ^ salt),
                *ordinal,
            )
        });
        let mut moved = false;
        for batch in order.chunks(batch_vertices) {
            sorted.clear();
            sorted.extend_from_slice(batch);
            sorted.sort_unstable();
            let fixed = fixed_bytes(
                &degrees,
                &communities,
                &community_totals,
                &order,
                &sorted,
                &candidates,
                transport_bytes,
            )?;
            let mut rows = WeightedRows::new(&sorted)?;
            let mut materializer = WeightedMaterializer {
                vertices: level.vertex_count(),
                rows: &mut rows,
                records: 0,
                total_weight: 0,
            };
            let batch_read = level.scan_vertices(
                &sorted,
                remaining_graph_budget(budget.graph, read.graph)?,
                &mut materializer,
            )?;
            if materializer.records != batch_read.records
                || materializer.total_weight != batch_read.total_weight
            {
                return Err(invalid("community batch receipt is inconsistent"));
            }
            rows.canonicalize()?;
            read = read.checked_add(batch_read)?;
            let resident = add_bytes(fixed, rows.resident_bytes()?)?;
            ensure_scratch(resident, budget.maximum_scratch_bytes)?;
            scratch_peak = scratch_peak.max(resident);
            for vertex in batch {
                let vertex_index = *vertex as usize;
                let degree = degrees[vertex_index];
                if degree == 0 {
                    continue;
                }
                build_candidates(rows.require(*vertex)?, &communities, &mut candidates)?;
                let active = add_bytes(
                    fixed_bytes(
                        &degrees,
                        &communities,
                        &community_totals,
                        &order,
                        &sorted,
                        &candidates,
                        transport_bytes,
                    )?,
                    rows.resident_bytes()?,
                )?;
                ensure_scratch(active, budget.maximum_scratch_bytes)?;
                scratch_peak = scratch_peak.max(active);
                let current = communities[vertex_index];
                community_totals[current as usize] = community_totals[current as usize]
                    .checked_sub(degree)
                    .ok_or_else(|| invalid("community total underflows during move"))?;
                let current_weight = candidates
                    .binary_search_by_key(&current, |candidate| candidate.community)
                    .ok()
                    .map_or(0, |index| candidates[index].weight);
                let mut best = current;
                let mut best_score = candidate_score(
                    current_weight,
                    degree,
                    community_totals[current as usize],
                    total_weight_f64,
                    config.resolution,
                )?;
                for candidate in &candidates {
                    let score = candidate_score(
                        candidate.weight,
                        degree,
                        community_totals[candidate.community as usize],
                        total_weight_f64,
                        config.resolution,
                    )?;
                    if score > best_score + config.tolerance
                        || ((score - best_score).abs() <= config.tolerance
                            && candidate.community < best)
                    {
                        best = candidate.community;
                        best_score = score;
                    }
                }
                communities[vertex_index] = best;
                community_totals[best as usize] = community_totals[best as usize]
                    .checked_add(degree)
                    .ok_or_else(|| limit("community total overflows during move"))?;
                moved |= best != current;
            }
        }
        completed_passes = completed_passes.saturating_add(1);
        if !moved {
            break;
        }
    }
    canonicalize(&mut communities, &mut order)?;
    Ok((
        communities,
        LocalMoveReceipt {
            read,
            passes: completed_passes,
            scratch_admission_bytes: admission,
            scratch_peak_bytes: scratch_peak,
        },
    ))
}

fn validate_config(config: CommunityConfig) -> Result<()> {
    if !config.resolution.is_finite()
        || config.resolution <= 0.0
        || !config.tolerance.is_finite()
        || config.tolerance < 0.0
        || config.max_local_passes == 0
        || config.max_local_passes > 10_000
        || config.max_levels == 0
        || config.max_levels > 1_024
    {
        return Err(invalid("community configuration is outside allowed bounds"));
    }
    Ok(())
}

#[derive(Debug)]
struct DegreeVisitor<'a> {
    vertices: u32,
    degrees: &'a mut [u64],
    records: u64,
    total_weight: u64,
}

impl WeightedEdgeVisitor for DegreeVisitor<'_> {
    fn visit(&mut self, edge: WeightedEdge) -> Result<()> {
        validate_edge(edge, self.vertices)?;
        self.degrees[edge.source as usize] = self.degrees[edge.source as usize]
            .checked_add(edge.weight)
            .ok_or_else(|| limit("community degree overflow"))?;
        self.records = self
            .records
            .checked_add(1)
            .ok_or_else(|| limit("community record count overflow"))?;
        self.total_weight = self
            .total_weight
            .checked_add(edge.weight)
            .ok_or_else(|| limit("community weight total overflow"))?;
        Ok(())
    }
}

#[derive(Debug, Clone, Copy)]
struct WeightedNeighbor {
    destination: u32,
    weight: u64,
}

#[derive(Debug)]
struct WeightedRow {
    source: u32,
    neighbors: Vec<WeightedNeighbor>,
}

#[derive(Debug)]
struct WeightedRows {
    rows: Vec<WeightedRow>,
}

impl WeightedRows {
    fn new(sorted_sources: &[u32]) -> Result<Self> {
        let mut rows = Vec::new();
        rows.try_reserve_exact(sorted_sources.len())
            .map_err(|_| limit("weighted row allocation failed"))?;
        rows.extend(sorted_sources.iter().map(|source| WeightedRow {
            source: *source,
            neighbors: Vec::new(),
        }));
        Ok(Self { rows })
    }

    fn require(&self, source: u32) -> Result<&[WeightedNeighbor]> {
        let index = self
            .rows
            .binary_search_by_key(&source, |row| row.source)
            .map_err(|_| invalid("weighted batch source is absent"))?;
        Ok(&self.rows[index].neighbors)
    }

    fn canonicalize(&mut self) -> Result<()> {
        for row in &mut self.rows {
            row.neighbors
                .sort_unstable_by_key(|neighbor| neighbor.destination);
            let mut output = 0_usize;
            for input in 0..row.neighbors.len() {
                if output > 0
                    && row.neighbors[output - 1].destination == row.neighbors[input].destination
                {
                    row.neighbors[output - 1].weight = row.neighbors[output - 1]
                        .weight
                        .checked_add(row.neighbors[input].weight)
                        .ok_or_else(|| limit("weighted neighbor aggregation overflow"))?;
                } else {
                    row.neighbors[output] = row.neighbors[input];
                    output += 1;
                }
            }
            row.neighbors.truncate(output);
        }
        Ok(())
    }

    fn resident_bytes(&self) -> Result<u64> {
        self.rows.iter().try_fold(
            capacity_bytes(self.rows.capacity(), size_of::<WeightedRow>())?,
            |total, row| {
                add_bytes(
                    total,
                    capacity_bytes(row.neighbors.capacity(), size_of::<WeightedNeighbor>())?,
                )
            },
        )
    }
}

#[derive(Debug)]
struct WeightedMaterializer<'a> {
    vertices: u32,
    rows: &'a mut WeightedRows,
    records: u64,
    total_weight: u64,
}

impl WeightedEdgeVisitor for WeightedMaterializer<'_> {
    fn visit(&mut self, edge: WeightedEdge) -> Result<()> {
        validate_edge(edge, self.vertices)?;
        let index = self
            .rows
            .rows
            .binary_search_by_key(&edge.source, |row| row.source)
            .map_err(|_| invalid("weighted access returned an unrequested source"))?;
        self.rows.rows[index]
            .neighbors
            .try_reserve(1)
            .map_err(|_| limit("weighted neighbor allocation failed"))?;
        self.rows.rows[index].neighbors.push(WeightedNeighbor {
            destination: edge.destination,
            weight: edge.weight,
        });
        self.records = self
            .records
            .checked_add(1)
            .ok_or_else(|| limit("weighted materialized record count overflow"))?;
        self.total_weight = self
            .total_weight
            .checked_add(edge.weight)
            .ok_or_else(|| limit("weighted materialized total overflow"))?;
        Ok(())
    }
}

#[derive(Debug, Clone, Copy)]
struct CommunityWeight {
    community: u32,
    weight: u64,
}

fn build_candidates(
    neighbors: &[WeightedNeighbor],
    communities: &[u32],
    candidates: &mut Vec<CommunityWeight>,
) -> Result<()> {
    candidates.clear();
    candidates
        .try_reserve(neighbors.len())
        .map_err(|_| limit("community candidate allocation failed"))?;
    for neighbor in neighbors {
        candidates.push(CommunityWeight {
            community: communities[neighbor.destination as usize],
            weight: neighbor.weight,
        });
    }
    candidates.sort_unstable_by_key(|candidate| candidate.community);
    let mut output = 0_usize;
    for input in 0..candidates.len() {
        if output > 0 && candidates[output - 1].community == candidates[input].community {
            candidates[output - 1].weight = candidates[output - 1]
                .weight
                .checked_add(candidates[input].weight)
                .ok_or_else(|| limit("community candidate weight overflow"))?;
        } else {
            candidates[output] = candidates[input];
            output += 1;
        }
    }
    candidates.truncate(output);
    Ok(())
}

fn candidate_score(
    incident_weight: u64,
    vertex_degree: u64,
    community_total: u64,
    total_weight: f64,
    resolution: f64,
) -> Result<f64> {
    let score = incident_weight as f64
        - resolution * vertex_degree as f64 * community_total as f64 / total_weight;
    if score.is_finite() {
        Ok(score)
    } else {
        Err(cognivium_common::StableError::new(
            "GRAPH_ANALYTICS_NUMERIC",
            "community score is non-finite",
        ))
    }
}

fn canonicalize(communities: &mut [u32], labels: &mut Vec<u32>) -> Result<()> {
    labels.clear();
    labels.extend_from_slice(communities);
    labels.sort_unstable();
    labels.dedup();
    for community in communities {
        *community = u32::try_from(
            labels
                .binary_search(community)
                .map_err(|_| invalid("community label disappeared during canonicalization"))?,
        )
        .map_err(|_| limit("canonical community count exceeds u32"))?;
    }
    Ok(())
}

fn validate_edge(edge: WeightedEdge, vertices: u32) -> Result<()> {
    if edge.source >= vertices || edge.destination >= vertices || edge.weight == 0 {
        return Err(invalid("weighted community edge is invalid"));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn fixed_bytes(
    degrees: &Vec<u64>,
    communities: &Vec<u32>,
    community_totals: &Vec<u64>,
    order: &Vec<u32>,
    sorted: &Vec<u32>,
    candidates: &Vec<CommunityWeight>,
    transport_bytes: u64,
) -> Result<u64> {
    [
        vector_bytes(degrees)?,
        vector_bytes(communities)?,
        vector_bytes(community_totals)?,
        vector_bytes(order)?,
        vector_bytes(sorted)?,
        vector_bytes(candidates)?,
        transport_bytes,
    ]
    .into_iter()
    .try_fold(0_u64, add_bytes)
}

fn planned_scratch(vertices: usize, batch: usize, maximum_records: u64) -> Result<u64> {
    let vertex_bytes = u64::try_from(vertices)
        .ok()
        .and_then(|value| value.checked_mul(32))
        .ok_or_else(|| limit("community vertex scratch plan overflow"))?;
    let row_bytes = u64::try_from(batch)
        .ok()
        .and_then(|value| value.checked_mul(size_of::<WeightedRow>() as u64))
        .ok_or_else(|| limit("community row scratch plan overflow"))?;
    let edge_bytes = maximum_records
        .checked_mul(64)
        .ok_or_else(|| limit("community edge scratch plan overflow"))?;
    add_bytes(add_bytes(vertex_bytes, row_bytes)?, edge_bytes)
}

fn filled_u64(length: usize, value: u64, message: &str) -> Result<Vec<u64>> {
    let mut output = Vec::new();
    output
        .try_reserve_exact(length)
        .map_err(|_| limit(message))?;
    output.resize(length, value);
    Ok(output)
}

fn clone_u64(source: &[u64], message: &str) -> Result<Vec<u64>> {
    let mut output = Vec::new();
    output
        .try_reserve_exact(source.len())
        .map_err(|_| limit(message))?;
    output.extend_from_slice(source);
    Ok(output)
}

fn ordinal_vector(length: usize, message: &str) -> Result<Vec<u32>> {
    let mut output = reserved_u32(length, message)?;
    for ordinal in 0..length {
        output.push(u32::try_from(ordinal).map_err(|_| limit(message))?);
    }
    Ok(output)
}

fn reserved_u32(length: usize, message: &str) -> Result<Vec<u32>> {
    let mut output = Vec::new();
    output
        .try_reserve_exact(length)
        .map_err(|_| limit(message))?;
    Ok(output)
}

fn capacity_bytes(count: usize, width: usize) -> Result<u64> {
    u64::try_from(
        count
            .checked_mul(width)
            .ok_or_else(|| limit("community capacity byte count overflow"))?,
    )
    .map_err(|_| limit("community capacity exceeds u64"))
}

const fn splitmix64(mut value: u64) -> u64 {
    value = value.wrapping_add(0x9e37_79b9_7f4a_7c15);
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use cognivium_common::{Deadline, ResourceBudget};
    use cognivium_graph_analytics_api::{
        AnalyticsOutput, AnalyticsRequest, GraphAnalyticsKernel, GraphOrdinalRange,
        GraphProjection, GraphReadBudget, GraphVertex,
    };
    use cognivium_graph_analytics_native::NativeGraphAnalytics;
    use cognivium_types::{ResourceId, TenantId};

    use super::super::weighted::OriginalWeightedLevel;
    use super::*;

    fn graph() -> GraphProjection {
        let tenant = TenantId::parse("tenant").unwrap();
        let edges = [
            (0_u32, 0_u32),
            (0, 1),
            (0, 1),
            (1, 2),
            (3, 4),
            (3, 4),
            (4, 5),
        ];
        let mut outgoing = vec![Vec::new(); 7];
        let mut incoming = vec![Vec::new(); 7];
        for (source, destination) in edges {
            outgoing[source as usize].push(destination);
            incoming[destination as usize].push(source);
        }
        GraphProjection {
            vertices: (0..7)
                .map(|ordinal| GraphVertex {
                    tenant: tenant.clone(),
                    id: ResourceId::parse(format!("v{ordinal}")).unwrap(),
                })
                .collect(),
            outgoing_offsets: offsets(&outgoing),
            outgoing_neighbors: outgoing.into_iter().flatten().collect(),
            incoming_offsets: offsets(&incoming),
            incoming_neighbors: incoming.into_iter().flatten().collect(),
        }
    }

    fn offsets(rows: &[Vec<u32>]) -> Vec<u64> {
        let mut offsets = vec![0_u64];
        for row in rows {
            offsets.push(offsets.last().copied().unwrap() + row.len() as u64);
        }
        offsets
    }

    fn config() -> CommunityConfig {
        CommunityConfig {
            resolution: 1.0,
            tolerance: 1.0e-10,
            max_local_passes: 64,
            max_levels: 1,
            seed: 7,
        }
    }

    fn budget(scratch: u64) -> DiskAlgorithmBudget {
        DiskAlgorithmBudget {
            graph: GraphReadBudget {
                maximum_io_units: 10_000,
                maximum_decoded_bytes: 10_000 * 4,
                maximum_edges: 10_000,
            },
            maximum_scratch_bytes: scratch,
        }
    }

    #[test]
    fn batched_local_move_matches_single_level_oracle_and_preflights_scratch() {
        let graph = graph();
        graph.verify().unwrap();
        let level =
            OriginalWeightedLevel::new(&graph, GraphOrdinalRange::new(0, 6).unwrap()).unwrap();
        let (partition, receipt) = local_move(&level, config(), 0, 2, budget(1 << 20)).unwrap();
        let mut minima = vec![u32::MAX; partition.len()];
        for (vertex, community) in partition.iter().enumerate() {
            minima[*community as usize] = minima[*community as usize].min(vertex as u32);
        }
        let canonical = partition
            .iter()
            .map(|community| minima[*community as usize])
            .collect::<Vec<_>>();

        let execution = NativeGraphAnalytics::new()
            .execute(
                &graph,
                &AnalyticsRequest::Louvain(config()),
                &mut ResourceBudget::new(100_000, 0, Deadline::after(Duration::from_secs(10))),
            )
            .unwrap();
        let AnalyticsOutput::Memberships(expected) = execution.output else {
            panic!("oracle returned another output kind");
        };
        assert_eq!(
            canonical,
            expected
                .iter()
                .map(|membership| membership.community)
                .collect::<Vec<_>>()
        );
        assert!(receipt.passes > 0);
        assert!(receipt.scratch_peak_bytes <= receipt.scratch_admission_bytes);
        assert!(
            local_move(
                &level,
                config(),
                0,
                2,
                budget(receipt.scratch_admission_bytes - 1),
            )
            .is_err()
        );
    }
}
