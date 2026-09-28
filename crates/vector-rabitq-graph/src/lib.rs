#![forbid(unsafe_code)]

//! Deterministic layered candidate graph backed by a pluggable quantizer.
//!
//! The graph artifact stores identities, topology and vector digests, while
//! approximate vector codes remain owned by the `VectorQuantizer` SPI. Raw
//! FP32 vectors are deliberately absent and remain in the caller's exact
//! rerank table.

mod codec;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use cognivium_common::{Digest, ResourceBudget, Result, StableError};
use cognivium_index_api::memory::{self, IndexMemoryEstimate};
use cognivium_index_api::quantization::{
    QuantizedVectorSet, VectorQuantizationInput, VectorQuantizationSpec, VectorQuantizer,
};
use cognivium_index_api::{
    FormatVersion, VectorAlgorithm, VectorBuildSpec, VectorCandidateIndex, VectorMemoryInput,
    VectorPoint, vector_distance,
};
use cognivium_types::{ProviderId, ResourceId, TenantId};

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Node {
    tenant: TenantId,
    resource_id: ResourceId,
    vector_digest: [u8; 32],
    level: u8,
    neighbors: Vec<Vec<u32>>,
}

#[derive(Debug)]
struct Graph {
    spec: VectorBuildSpec,
    nodes: Vec<Node>,
    entries: BTreeMap<TenantId, u32>,
    lookup: BTreeMap<(TenantId, ResourceId), u32>,
    quantized: Box<dyn QuantizedVectorSet>,
    resident_bytes: u64,
}

impl Graph {
    fn estimate(
        &self,
        query: &cognivium_index_api::quantization::PreparedQuantizedQuery,
        node: usize,
        budget: &mut ResourceBudget,
    ) -> Result<f32> {
        self.quantized
            .estimate(
                query,
                u64::try_from(node).map_err(|_| corrupt("node index overflows"))?,
                budget,
            )
            .map(|value| value.estimate)
    }
}

impl VectorCandidateIndex for Graph {
    fn search(
        &self,
        tenant: &TenantId,
        query: &[f32],
        max_visits: u32,
        limit: u32,
        budget: &mut ResourceBudget,
    ) -> Result<Vec<ResourceId>> {
        validate_query(self.spec, query)?;
        if max_visits == 0 || limit == 0 {
            return Err(invalid("positive max_visits and limit are required"));
        }
        let Some(entry) = self.entries.get(tenant) else {
            return Ok(Vec::new());
        };
        let prepared = self.quantized.prepare_query(query, budget)?;
        let mut current = usize::try_from(*entry).map_err(|_| corrupt("entry overflows"))?;
        let mut visits = 1_u32;
        let mut current_distance = self.estimate(&prepared, current, budget)?;
        let top_layer = self.nodes[current].level;
        for layer in (1..=top_layer).rev() {
            loop {
                let mut best = (current, current_distance);
                for neighbor in &self.nodes[current].neighbors[usize::from(layer)] {
                    if visits >= max_visits {
                        break;
                    }
                    visits += 1;
                    let neighbor = usize::try_from(*neighbor)
                        .map_err(|_| corrupt("neighbor index overflows"))?;
                    let distance = self.estimate(&prepared, neighbor, budget)?;
                    if distance < best.1
                        || (distance == best.1
                            && self.nodes[neighbor].resource_id < self.nodes[best.0].resource_id)
                    {
                        best = (neighbor, distance);
                    }
                }
                if best.0 == current || visits >= max_visits {
                    break;
                }
                current = best.0;
                current_distance = best.1;
            }
            if visits >= max_visits {
                break;
            }
        }
        let mut seen = BTreeSet::from([current]);
        let mut expanded = BTreeSet::new();
        let mut frontier = vec![(current, current_distance)];
        let mut ranked = vec![(current, current_distance)];
        while visits < max_visits {
            frontier.sort_by(|left, right| {
                right.1.total_cmp(&left.1).then_with(|| {
                    self.nodes[right.0]
                        .resource_id
                        .cmp(&self.nodes[left.0].resource_id)
                })
            });
            let Some((candidate, _)) = frontier.pop() else {
                break;
            };
            if !expanded.insert(candidate) {
                continue;
            }
            for neighbor in &self.nodes[candidate].neighbors[0] {
                if visits >= max_visits {
                    break;
                }
                let neighbor =
                    usize::try_from(*neighbor).map_err(|_| corrupt("neighbor overflows"))?;
                if seen.insert(neighbor) {
                    visits += 1;
                    let distance = self.estimate(&prepared, neighbor, budget)?;
                    frontier.push((neighbor, distance));
                    ranked.push((neighbor, distance));
                }
            }
        }
        ranked.sort_by(|left, right| {
            left.1.total_cmp(&right.1).then_with(|| {
                self.nodes[left.0]
                    .resource_id
                    .cmp(&self.nodes[right.0].resource_id)
            })
        });
        ranked.dedup_by_key(|value| value.0);
        ranked.truncate(limit as usize);
        Ok(ranked
            .into_iter()
            .map(|(index, _)| self.nodes[index].resource_id.clone())
            .collect())
    }

    fn point_count(&self) -> u64 {
        self.nodes.len() as u64
    }

    fn vector_digest(&self, tenant: &TenantId, resource_id: &ResourceId) -> Result<Option<Digest>> {
        let Some(index) = self.lookup.get(&(tenant.clone(), resource_id.clone())) else {
            return Ok(None);
        };
        self.nodes
            .get(*index as usize)
            .map(|node| Some(codec::public_digest(node.vector_digest)))
            .ok_or_else(|| corrupt("lookup points outside node table"))
    }

    fn verify(&self) -> Result<()> {
        validate_spec(self.spec)?;
        self.quantized.verify()?;
        if self.quantized.shape().vector_count != self.nodes.len() as u64
            || self.quantized.spec() != quantization_spec(self.spec)
        {
            return Err(corrupt("quantized corpus and topology shape disagree"));
        }
        let mut keys = BTreeSet::new();
        for (index, node) in self.nodes.iter().enumerate() {
            if node.level >= self.spec.max_layers
                || node.neighbors.len() != usize::from(node.level) + 1
                || !keys.insert((node.tenant.clone(), node.resource_id.clone()))
            {
                return Err(corrupt("node identity, level or key is invalid"));
            }
            for (layer, neighbors) in node.neighbors.iter().enumerate() {
                if neighbors.len() > usize::from(self.spec.max_neighbors) {
                    return Err(corrupt("node exceeds its neighbor bound"));
                }
                let mut unique = BTreeSet::new();
                for neighbor in neighbors {
                    let target = self
                        .nodes
                        .get(*neighbor as usize)
                        .ok_or_else(|| corrupt("neighbor is out of bounds"))?;
                    if *neighbor as usize == index
                        || target.tenant != node.tenant
                        || usize::from(target.level) < layer
                        || !unique.insert(*neighbor)
                    {
                        return Err(corrupt("neighbor topology is invalid"));
                    }
                }
            }
        }
        if self.entries != entries(&self.nodes)? || self.lookup != lookup(&self.nodes)? {
            return Err(corrupt("derived graph directories are invalid"));
        }
        Ok(())
    }

    fn resident_memory_bytes(&self) -> Result<u64> {
        Ok(self.resident_bytes)
    }
}

#[derive(Debug)]
pub struct QuantizedLayeredGraph {
    id: ProviderId,
    quantizer: Arc<dyn VectorQuantizer>,
}

impl QuantizedLayeredGraph {
    pub fn new(id: ProviderId, quantizer: Arc<dyn VectorQuantizer>) -> Self {
        Self { id, quantizer }
    }
}

impl VectorAlgorithm for QuantizedLayeredGraph {
    fn algorithm_id(&self) -> ProviderId {
        self.id.clone()
    }

    fn version(&self) -> FormatVersion {
        FormatVersion { major: 1, minor: 0 }
    }

    fn validate(&self, spec: &VectorBuildSpec) -> Result<()> {
        validate_spec(*spec)?;
        self.quantizer.validate(quantization_spec(*spec))
    }

    fn build_memory(
        &self,
        spec: &VectorBuildSpec,
        input: VectorMemoryInput,
    ) -> Result<IndexMemoryEstimate> {
        self.validate(spec)?;
        let quantized = self.quantizer.build_memory(
            quantization_spec(*spec),
            VectorQuantizationInput {
                vector_count: input.point_count,
                vector_elements: input.vector_elements,
            },
        )?;
        let edges = input
            .point_count
            .checked_mul(u64::from(spec.max_layers))
            .and_then(|value| value.checked_mul(u64::from(spec.max_neighbors)))
            .and_then(|value| value.checked_mul(4))
            .ok_or_else(memory_limit)?;
        let identity_bytes = input
            .tenant_bytes
            .checked_add(input.resource_id_bytes)
            .ok_or_else(memory_limit)?;
        let topology = identity_bytes
            .checked_add(
                input
                    .point_count
                    .checked_mul(128)
                    .ok_or_else(memory_limit)?,
            )
            .and_then(|value| value.checked_add(edges))
            .ok_or_else(memory_limit)?;
        let retained = quantized
            .retained_bytes
            .checked_add(topology)
            .and_then(|value| value.checked_add(152))
            .ok_or_else(memory_limit)?;
        let raw_vector_copy = input
            .vector_elements
            .checked_mul(4)
            .ok_or_else(memory_limit)?;
        let peak = quantized
            .peak_bytes
            .checked_add(retained)
            .and_then(|value| value.checked_add(topology))
            .and_then(|value| value.checked_add(identity_bytes.checked_mul(2)?))
            .and_then(|value| value.checked_add(raw_vector_copy.checked_mul(2)?))
            .ok_or_else(memory_limit)?;
        IndexMemoryEstimate::new(peak, retained)
    }

    fn build(&self, spec: &VectorBuildSpec, points: &[VectorPoint]) -> Result<Vec<u8>> {
        self.validate(spec)?;
        if points.len() > u32::MAX as usize {
            return Err(memory_limit());
        }
        let mut points = points.to_vec();
        points.sort_by(|left, right| {
            (&left.tenant, &left.resource_id).cmp(&(&right.tenant, &right.resource_id))
        });
        if points.windows(2).any(|pair| {
            pair[0].tenant == pair[1].tenant && pair[0].resource_id == pair[1].resource_id
        }) {
            return Err(invalid("tenant/resource vector point is duplicated"));
        }
        for point in &points {
            validate_query(*spec, &point.vector)?;
        }
        let vectors = points
            .iter()
            .map(|point| point.vector.clone())
            .collect::<Vec<_>>();
        let quantized = self.quantizer.build(quantization_spec(*spec), &vectors)?;
        let mut nodes = points
            .iter()
            .map(|point| {
                let level = assigned_level(*spec, point);
                Node {
                    tenant: point.tenant.clone(),
                    resource_id: point.resource_id.clone(),
                    vector_digest: codec::digest(&point.vector),
                    level,
                    neighbors: vec![Vec::new(); usize::from(level) + 1],
                }
            })
            .collect::<Vec<_>>();
        for index in 0..nodes.len() {
            for layer in 0..=nodes[index].level {
                nodes[index].neighbors[usize::from(layer)] =
                    select_neighbors(*spec, &points, &nodes, index, layer)?;
            }
        }
        codec::encode(*spec, self.quantizer.identity(), &nodes, &quantized)
    }

    fn open_memory(&self, spec: &VectorBuildSpec, artifact: &[u8]) -> Result<IndexMemoryEstimate> {
        self.validate(spec)?;
        let shape = codec::inspect(*spec, self.quantizer.identity(), artifact)?;
        let quantized = codec::quantized_section(*spec, self.quantizer.identity(), artifact)?;
        let quantized_shape = self
            .quantizer
            .inspect(quantization_spec(*spec), quantized)?;
        if quantized_shape.vector_count != shape.nodes {
            return Err(corrupt(
                "quantized corpus count does not match graph topology",
            ));
        }
        let quantized_memory = self
            .quantizer
            .open_memory(quantization_spec(*spec), quantized)?;
        let identities = shape
            .tenant_bytes
            .checked_add(shape.resource_bytes)
            .ok_or_else(memory_limit)?;
        let topology = shape
            .topology_bytes
            .checked_add(shape.neighbor_ids.checked_mul(4).ok_or_else(memory_limit)?)
            .and_then(|value| value.checked_add(shape.nodes.checked_mul(768)?))
            .and_then(|value| value.checked_add(identities.checked_mul(2)?))
            .ok_or_else(memory_limit)?;
        let retained = quantized_memory
            .retained_bytes
            .checked_add(topology)
            .ok_or_else(memory_limit)?;
        IndexMemoryEstimate::new(
            retained
                .checked_add(shape.quantized_bytes)
                .ok_or_else(memory_limit)?,
            retained,
        )
    }

    fn open(
        &self,
        spec: &VectorBuildSpec,
        artifact: &[u8],
    ) -> Result<Box<dyn VectorCandidateIndex>> {
        self.validate(spec)?;
        let memory = self.open_memory(spec, artifact)?.retained_bytes;
        let decoded = codec::decode(*spec, self.quantizer.identity(), artifact)?;
        let quantized = self
            .quantizer
            .open(quantization_spec(*spec), &decoded.quantized)?;
        let graph = Graph {
            spec: decoded.spec,
            entries: entries(&decoded.nodes)?,
            lookup: lookup(&decoded.nodes)?,
            nodes: decoded.nodes,
            quantized,
            resident_bytes: memory,
        };
        graph.verify()?;
        Ok(Box::new(graph))
    }
}

fn select_neighbors(
    spec: VectorBuildSpec,
    points: &[VectorPoint],
    nodes: &[Node],
    index: usize,
    layer: u8,
) -> Result<Vec<u32>> {
    let mut eligible = points
        .iter()
        .enumerate()
        .filter(|(candidate, point)| {
            *candidate != index
                && point.tenant == points[index].tenant
                && nodes[*candidate].level >= layer
        })
        .map(|(candidate, point)| {
            Ok((
                candidate,
                vector_distance(spec.metric, &points[index].vector, &point.vector)?,
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    eligible.sort_by(|left, right| {
        left.1
            .total_cmp(&right.1)
            .then_with(|| points[left.0].resource_id.cmp(&points[right.0].resource_id))
    });
    let layer_nodes = nodes
        .iter()
        .enumerate()
        .filter(|(_, node)| node.tenant == nodes[index].tenant && node.level >= layer)
        .map(|(index, _)| index)
        .collect::<Vec<_>>();
    let current = layer_nodes
        .iter()
        .position(|candidate| *candidate == index)
        .ok_or_else(|| corrupt("node is absent from its layer"))?;
    let mut selected = BTreeSet::new();
    if layer_nodes.len() > 1 {
        selected.insert(layer_nodes[(current + layer_nodes.len() - 1) % layer_nodes.len()]);
        selected.insert(layer_nodes[(current + 1) % layer_nodes.len()]);
    }
    for (candidate, _) in eligible {
        if selected.len() >= usize::from(spec.max_neighbors) {
            break;
        }
        selected.insert(candidate);
    }
    selected
        .into_iter()
        .map(|value| u32::try_from(value).map_err(|_| memory_limit()))
        .collect()
}

fn assigned_level(spec: VectorBuildSpec, point: &VectorPoint) -> u8 {
    let mut hash = 0xcbf2_9ce4_8422_2325_u64 ^ spec.build_seed;
    for byte in point
        .tenant
        .as_str()
        .bytes()
        .chain([0xff])
        .chain(point.resource_id.as_str().bytes())
    {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    let mut level = 0_u8;
    while level + 1 < spec.max_layers && hash & 0b11 == 0 {
        level += 1;
        hash >>= 2;
    }
    level
}

fn entries(nodes: &[Node]) -> Result<BTreeMap<TenantId, u32>> {
    let mut entries = BTreeMap::<TenantId, usize>::new();
    for (index, node) in nodes.iter().enumerate() {
        entries
            .entry(node.tenant.clone())
            .and_modify(|current| {
                let candidate = &nodes[index];
                let selected = &nodes[*current];
                if candidate.level > selected.level
                    || (candidate.level == selected.level
                        && candidate.resource_id < selected.resource_id)
                {
                    *current = index;
                }
            })
            .or_insert(index);
    }
    entries
        .into_iter()
        .map(|(tenant, index)| Ok((tenant, u32::try_from(index).map_err(|_| memory_limit())?)))
        .collect()
}

fn lookup(nodes: &[Node]) -> Result<BTreeMap<(TenantId, ResourceId), u32>> {
    nodes
        .iter()
        .enumerate()
        .map(|(index, node)| {
            Ok((
                (node.tenant.clone(), node.resource_id.clone()),
                u32::try_from(index).map_err(|_| memory_limit())?,
            ))
        })
        .collect()
}

fn quantization_spec(spec: VectorBuildSpec) -> VectorQuantizationSpec {
    VectorQuantizationSpec {
        dimension: spec.dimension,
        metric: spec.metric,
        curvature_bits: spec.curvature.to_bits(),
        build_seed: spec.build_seed,
    }
}

fn validate_spec(spec: VectorBuildSpec) -> Result<()> {
    if !(64..=65_536).contains(&spec.dimension)
        || spec.metric_spec().is_err()
        || spec
            .metric_spec()
            .is_ok_and(|metric| metric.is_hyperbolic())
        || spec.normalization != cognivium_index_api::VectorNormalization::None
        || !(2..=256).contains(&spec.max_neighbors)
        || spec.max_layers == 0
        || spec.max_layers > 32
    {
        Err(invalid("quantized graph build spec is invalid"))
    } else {
        Ok(())
    }
}

fn validate_query(spec: VectorBuildSpec, query: &[f32]) -> Result<()> {
    if query.len() != spec.dimension as usize {
        return Err(invalid("query dimension does not match the graph"));
    }
    vector_distance(spec.metric, query, query).map(|_| ())
}

fn invalid(message: impl Into<String>) -> StableError {
    StableError::new("INVALID_RABITQ_GRAPH_SPEC", message)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("RABITQ_GRAPH_CORRUPT", message)
}

fn memory_limit() -> StableError {
    memory::contract("quantized graph size exceeds supported limits")
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use cognivium_common::Deadline;
    use cognivium_index_api::VectorMetric;
    use cognivium_index_api::quantization::VectorQuantizerRegistry;
    use cognivium_vector_rabitq::PortableRaBitQ1;

    use super::*;

    fn algorithm() -> QuantizedLayeredGraph {
        QuantizedLayeredGraph::new(
            ProviderId::parse("fixture.graph-rabitq1").unwrap(),
            Arc::new(PortableRaBitQ1::new()),
        )
    }

    fn spec() -> VectorBuildSpec {
        VectorBuildSpec {
            dimension: 64,
            metric: VectorMetric::Cosine,
            curvature: 1.0,
            normalization: cognivium_index_api::VectorNormalization::None,
            max_neighbors: 8,
            max_layers: 6,
            build_seed: 19,
        }
    }

    fn points() -> Vec<VectorPoint> {
        (0..24)
            .map(|index| VectorPoint {
                tenant: TenantId::parse(if index < 20 { "tenant-a" } else { "tenant-b" }).unwrap(),
                resource_id: ResourceId::parse(format!("r-{index:02}")).unwrap(),
                vector: (0..64)
                    .map(|dimension| (((index + 1) * (dimension + 3)) as f32 * 0.017).sin())
                    .collect(),
            })
            .collect()
    }

    #[test]
    fn graph_round_trip_searches_and_preserves_vector_digests() {
        let algorithm = algorithm();
        let points = points();
        let build_memory = algorithm
            .build_memory(&spec(), VectorMemoryInput::from_points(&points).unwrap())
            .unwrap();
        let artifact = algorithm.build(&spec(), &points).unwrap();
        assert!(artifact.capacity() as u64 <= build_memory.retained_bytes);
        let open_memory = algorithm.open_memory(&spec(), &artifact).unwrap();
        let graph = algorithm.open(&spec(), &artifact).unwrap();
        assert!(graph.resident_memory_bytes().unwrap() <= open_memory.retained_bytes);
        graph.verify().unwrap();
        let mut budget = ResourceBudget::new(100, 0, Deadline::after(Duration::from_secs(5)));
        let results = graph
            .search(&points[0].tenant, &points[0].vector, 100, 8, &mut budget)
            .unwrap();
        assert!(results.contains(&points[0].resource_id));
        assert_eq!(graph.point_count(), points.len() as u64);
        assert_eq!(
            graph
                .vector_digest(&points[0].tenant, &points[0].resource_id)
                .unwrap(),
            Some(codec::public_digest(codec::digest(&points[0].vector)))
        );
    }

    #[test]
    fn artifact_corruption_and_wrong_spec_fail_closed() {
        let algorithm = algorithm();
        let artifact = algorithm.build(&spec(), &points()).unwrap();
        let mut corrupt = artifact.clone();
        let last = corrupt.len() - 1;
        corrupt[last] ^= 0x80;
        assert_eq!(
            algorithm.open(&spec(), &corrupt).unwrap_err().code,
            "RABITQ_GRAPH_CORRUPT"
        );
        let wrong = VectorBuildSpec {
            build_seed: 20,
            ..spec()
        };
        assert!(algorithm.open(&wrong, &artifact).is_err());
        let normalized = VectorBuildSpec {
            normalization: cognivium_index_api::VectorNormalization::OnWrite,
            ..spec()
        };
        assert_eq!(
            algorithm.validate(&normalized).unwrap_err().code,
            "INVALID_RABITQ_GRAPH_SPEC"
        );
    }

    #[test]
    fn algorithm_and_quantizer_registries_are_non_replacing() {
        let algorithms = cognivium_index_api::VectorAlgorithmRegistry::default();
        algorithms.register(Arc::new(algorithm())).unwrap();
        assert!(algorithms.register(Arc::new(algorithm())).is_err());
        let quantizers = VectorQuantizerRegistry::default();
        quantizers
            .register(Arc::new(PortableRaBitQ1::new()))
            .unwrap();
        assert!(
            quantizers
                .register(Arc::new(PortableRaBitQ1::new()))
                .is_err()
        );
    }
}
