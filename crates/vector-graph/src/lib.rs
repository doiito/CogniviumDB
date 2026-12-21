#![forbid(unsafe_code)]

mod codec;
mod construction;
mod frontier;
mod memory;

use std::collections::{BTreeMap, BTreeSet, BinaryHeap};

use cognivium_common::{Digest, Result, StableError};
use cognivium_index_api::memory::IndexMemoryEstimate;
use cognivium_index_api::{
    FormatVersion, VectorAlgorithm, VectorBuildSpec, VectorCandidateIndex, VectorMemoryInput,
    VectorPoint, vector_distance_with_spec,
};
use cognivium_types::{ProviderId, ResourceId, TenantId};

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Node {
    pub tenant: TenantId,
    pub resource_id: ResourceId,
    pub vector: Vec<f32>,
    pub level: u8,
    pub neighbors: Vec<Vec<u32>>,
}

#[derive(Debug)]
pub(crate) struct Graph {
    // Chosen by the registered algorithm, not by untrusted graph bytes.
    stratified: bool,
    pub spec: VectorBuildSpec,
    pub nodes: Vec<Node>,
    pub entries: BTreeMap<TenantId, u32>,
    pub lookup: BTreeMap<(TenantId, ResourceId), u32>,
}

impl Graph {
    fn tenant_seeds(&self, tenant: &TenantId, max_visits: u32) -> impl Iterator<Item = usize> {
        // verify() guarantees a contiguous tenant interval. The artifact stores
        // at most u32::MAX nodes, so midpoint arithmetic also fits on 32-bit hosts.
        let start = self.nodes.partition_point(|n| &n.tenant < tenant);
        let len = self.nodes[start..].partition_point(|n| &n.tenant == tenant) as u64;
        let count = u64::from(max_visits / 16).min(256).min(len);
        (0..count).map(move |i| start + ((2 * i + 1) * len / (2 * count)) as usize)
    }

    fn distance(&self, query: &[f32], node: usize) -> Result<f32> {
        vector_distance_with_spec(self.spec.metric_spec()?, query, &self.nodes[node].vector)
    }
}

impl Graph {
    fn search_eligible(
        &self,
        tenant: &TenantId,
        query: &[f32],
        max_visits: u32,
        limit: u32,
        eligibility: Option<&mut dyn cognivium_index_api::CandidateEligibility>,
        budget: &mut cognivium_common::ResourceBudget,
    ) -> Result<Vec<ResourceId>> {
        let query = prepare_query(&self.spec, query)?;
        if max_visits == 0 || limit == 0 {
            return Err(StableError::new(
                "INVALID_VECTOR_QUERY",
                "positive max_visits and limit are required",
            ));
        }
        let Some(entry) = self.entries.get(tenant) else {
            return Ok(Vec::new());
        };
        let mut current = usize::try_from(*entry).map_err(|_| corrupt())?;
        let mut visits = 1_u32;
        budget.consume_candidates(1)?;
        let mut current_distance = self.distance(&query, current)?;
        let top_layer = if self.stratified {
            0
        } else {
            self.nodes[current].level
        };
        for layer in (1..=top_layer).rev() {
            loop {
                let mut best = (current, current_distance);
                for neighbor in &self.nodes[current].neighbors[usize::from(layer)] {
                    if visits >= max_visits {
                        break;
                    }
                    visits += 1;
                    budget.consume_candidates(1)?;
                    let neighbor = usize::try_from(*neighbor).map_err(|_| corrupt())?;
                    let distance = self.distance(&query, neighbor)?;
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
        let pending = |node: usize, distance| frontier::Pending {
            node,
            distance,
            id: &self.nodes[node].resource_id,
        };
        let mut frontier = BinaryHeap::from([pending(current, current_distance)]);
        let mut ranked = vec![(current, current_distance)];
        if self.stratified {
            for seed in self.tenant_seeds(tenant, max_visits) {
                if seen.insert(seed) {
                    visits += 1;
                    budget.consume_candidates(1)?;
                    let distance = self.distance(&query, seed)?;
                    frontier.push(pending(seed, distance));
                    ranked.push((seed, distance));
                }
            }
        }
        while visits < max_visits {
            let Some(next) = frontier.pop() else {
                break;
            };
            // Only the first visit can enqueue a node. Each node is expanded
            // at most once, including the initial node.
            for neighbor in &self.nodes[next.node].neighbors[0] {
                if visits >= max_visits {
                    break;
                }
                let neighbor = usize::try_from(*neighbor).map_err(|_| corrupt())?;
                if seen.insert(neighbor) {
                    visits += 1;
                    budget.consume_candidates(1)?;
                    let distance = self.distance(&query, neighbor)?;
                    frontier.push(pending(neighbor, distance));
                    ranked.push((neighbor, distance));
                }
            }
        }
        let order = |left: &(usize, f32), right: &(usize, f32)| {
            left.1.total_cmp(&right.1).then_with(|| {
                self.nodes[left.0]
                    .resource_id
                    .cmp(&self.nodes[right.0].resource_id)
            })
        };
        let k = usize::try_from(limit).unwrap_or(usize::MAX);
        // A filtered query may need any row, even the very last one.
        if eligibility.is_none() && k < ranked.len() {
            ranked.select_nth_unstable_by(k, order);
            ranked.truncate(k);
        }
        ranked.sort_unstable_by(order);
        if let Some(filter) = eligibility {
            let mut kept = Vec::with_capacity(ranked.len().min(limit as usize));
            let ordered = ranked.into_iter().map(|row| {
                Ok((
                    std::borrow::Cow::Borrowed(&self.nodes[row.0].resource_id),
                    row,
                ))
            });
            cognivium_index_api::visit_filtered(
                tenant,
                ordered,
                limit as usize,
                filter,
                budget,
                |_, row, accepted, _| {
                    if accepted {
                        kept.push(row);
                    }
                    Ok(())
                },
            )?;
            ranked = kept;
        }
        Ok(ranked
            .into_iter()
            .map(|(index, _)| self.nodes[index].resource_id.clone())
            .collect())
    }
}

impl VectorCandidateIndex for Graph {
    fn search(
        &self,
        tenant: &TenantId,
        query: &[f32],
        max_visits: u32,
        limit: u32,
        budget: &mut cognivium_common::ResourceBudget,
    ) -> Result<Vec<ResourceId>> {
        self.search_eligible(tenant, query, max_visits, limit, None, budget)
    }
    fn search_filtered(
        &self,
        tenant: &TenantId,
        query: &[f32],
        max_visits: u32,
        limit: u32,
        eligibility: &mut dyn cognivium_index_api::CandidateEligibility,
        budget: &mut cognivium_common::ResourceBudget,
    ) -> Result<Vec<ResourceId>> {
        self.search_eligible(tenant, query, max_visits, limit, Some(eligibility), budget)
    }

    fn point_count(&self) -> u64 {
        u64::try_from(self.nodes.len()).unwrap_or(u64::MAX)
    }

    fn vector_digest(&self, tenant: &TenantId, resource_id: &ResourceId) -> Result<Option<Digest>> {
        let Some(index) = self.lookup.get(&(tenant.clone(), resource_id.clone())) else {
            return Ok(None);
        };
        let node = self
            .nodes
            .get(usize::try_from(*index).map_err(|_| corrupt())?)
            .ok_or_else(corrupt)?;
        Ok(Some(vector_digest(&node.vector)))
    }

    fn verify(&self) -> Result<()> {
        validate_spec(&self.spec)?;
        if self.stratified && !self.nodes.is_sorted_by(|a, b| a.tenant <= b.tenant) {
            return Err(corrupt());
        }
        let dimension = usize::try_from(self.spec.dimension).map_err(|_| corrupt())?;
        let mut keys = BTreeSet::new();
        for (index, node) in self.nodes.iter().enumerate() {
            if node.vector.len() != dimension
                || node.level >= self.spec.max_layers
                || node.neighbors.len() != usize::from(node.level) + 1
                || !keys.insert((node.tenant.clone(), node.resource_id.clone()))
            {
                return Err(corrupt());
            }
            self.spec
                .validate_stored_vector(&node.vector)
                .map_err(|_| corrupt())?;
            for (layer, neighbors) in node.neighbors.iter().enumerate() {
                if neighbors.len() > usize::from(self.spec.max_neighbors) {
                    return Err(corrupt());
                }
                let mut unique = BTreeSet::new();
                for neighbor in neighbors {
                    let neighbor_index = usize::try_from(*neighbor).map_err(|_| corrupt())?;
                    let target = self.nodes.get(neighbor_index).ok_or_else(corrupt)?;
                    if neighbor_index == index
                        || target.tenant != node.tenant
                        || usize::from(target.level) < layer
                        || !unique.insert(*neighbor)
                    {
                        return Err(corrupt());
                    }
                }
            }
        }
        if self.entries != entries(&self.nodes)? || self.lookup != lookup(&self.nodes)? {
            return Err(corrupt());
        }
        Ok(())
    }

    fn resident_memory_bytes(&self) -> Result<u64> {
        memory::resident(self)
    }
}

#[derive(Debug)]
pub struct DeterministicLayeredGraph {
    id: ProviderId,
    stratified: bool,
}

impl DeterministicLayeredGraph {
    pub fn new(id: ProviderId) -> Self {
        Self {
            id,
            stratified: false,
        }
    }

    /// Select multiple starting points across a verified tenant interval.
    /// This strategy shares the graph codec and uses a distinct provider ID.
    pub fn stratified() -> Result<Self> {
        Ok(Self {
            id: ProviderId::parse("builtin.vector.graph.stratified")?,
            stratified: true,
        })
    }
}

impl VectorAlgorithm for DeterministicLayeredGraph {
    fn algorithm_id(&self) -> ProviderId {
        self.id.clone()
    }

    fn version(&self) -> FormatVersion {
        FormatVersion { major: 1, minor: 0 }
    }

    fn validate(&self, spec: &VectorBuildSpec) -> Result<()> {
        validate_spec(spec)
    }

    fn build_memory(
        &self,
        spec: &VectorBuildSpec,
        input: VectorMemoryInput,
    ) -> Result<IndexMemoryEstimate> {
        memory::build(spec, input)
    }

    fn build_memory_with_keys<'a>(
        &self,
        spec: &VectorBuildSpec,
        input: VectorMemoryInput,
        keys: &mut dyn Iterator<Item = (&'a TenantId, &'a ResourceId)>,
    ) -> Result<IndexMemoryEstimate> {
        memory::build_with_keys(spec, input, keys)
    }

    fn build(&self, spec: &VectorBuildSpec, points: &[VectorPoint]) -> Result<Vec<u8>> {
        validate_spec(spec)?;
        let dimension = usize::try_from(spec.dimension).map_err(|_| invalid_spec())?;
        if points.len() > u32::MAX as usize {
            return Err(StableError::new(
                "VECTOR_BUILD_LIMIT",
                "vector point count exceeds format limit",
            ));
        }
        let mut points = points.to_vec();
        points.sort_by(|left, right| {
            (&left.tenant, &left.resource_id).cmp(&(&right.tenant, &right.resource_id))
        });
        if points.windows(2).any(|values| {
            values[0].tenant == values[1].tenant && values[0].resource_id == values[1].resource_id
        }) {
            return Err(StableError::new(
                "DUPLICATE_VECTOR_POINT",
                "tenant/resource vector point is duplicated",
            ));
        }
        for point in &points {
            if point.vector.len() != dimension {
                return Err(StableError::new(
                    "VECTOR_DIMENSION_MISMATCH",
                    "vector point dimension does not match build spec",
                ));
            }
            vector_distance_with_spec(spec.metric_spec()?, &point.vector, &point.vector)?;
        }
        let mut nodes = points
            .iter()
            .map(|point| -> Result<Node> {
                let level = assigned_level(spec, &point.tenant, &point.resource_id);
                Ok(Node {
                    tenant: point.tenant.clone(),
                    resource_id: point.resource_id.clone(),
                    vector: spec.prepare_stored_vector(&point.vector)?.into_owned(),
                    level,
                    neighbors: vec![Vec::new(); usize::from(level) + 1],
                })
            })
            .collect::<Result<Vec<_>>>()?;
        construction::connect(spec, &mut nodes)?;
        let graph = Graph {
            stratified: self.stratified,
            spec: *spec,
            entries: entries(&nodes)?,
            lookup: lookup(&nodes)?,
            nodes,
        };
        graph.verify()?;
        codec::encode(&graph)
    }

    fn open(
        &self,
        spec: &VectorBuildSpec,
        artifact: &[u8],
    ) -> Result<Box<dyn VectorCandidateIndex>> {
        validate_spec(spec)?;
        let mut graph = codec::decode(artifact)?;
        graph.stratified = self.stratified;
        if &graph.spec != spec {
            return Err(StableError::new(
                "VECTOR_ARTIFACT_MISMATCH",
                "vector graph spec does not match artifact",
            ));
        }
        graph.verify()?;
        Ok(Box::new(graph))
    }

    fn open_memory(&self, spec: &VectorBuildSpec, artifact: &[u8]) -> Result<IndexMemoryEstimate> {
        validate_spec(spec)?;
        let (encoded_spec, shape) = codec::inspect(artifact)?;
        if &encoded_spec != spec {
            return Err(StableError::new(
                "VECTOR_ARTIFACT_MISMATCH",
                "vector graph spec does not match artifact",
            ));
        }
        memory::open(shape, artifact.len())
    }
}

// Exhaustive per-origin reference from the initial deterministic graph.
#[cfg(test)]
fn select_neighbors(
    spec: &VectorBuildSpec,
    nodes: &[Node],
    index: usize,
    layer: u8,
) -> Result<Vec<u32>> {
    let metric = spec.metric_spec()?;
    let mut eligible = nodes
        .iter()
        .enumerate()
        .filter(|(candidate, node)| {
            *candidate != index && node.tenant == nodes[index].tenant && node.level >= layer
        })
        .map(|(candidate, node)| {
            Ok((
                candidate,
                vector_distance_with_spec(metric, &nodes[index].vector, &node.vector)?,
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    eligible.sort_by(|left, right| {
        left.1
            .total_cmp(&right.1)
            .then_with(|| nodes[left.0].resource_id.cmp(&nodes[right.0].resource_id))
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
        .ok_or_else(corrupt)?;
    let limit = usize::from(spec.max_neighbors);
    let mut selected = BTreeSet::new();
    if layer_nodes.len() > 1 {
        selected.insert(layer_nodes[(current + layer_nodes.len() - 1) % layer_nodes.len()]);
        selected.insert(layer_nodes[(current + 1) % layer_nodes.len()]);
    }
    for (candidate, _) in eligible {
        if selected.len() >= limit {
            break;
        }
        selected.insert(candidate);
    }
    let mut values = selected
        .into_iter()
        .map(|value| u32::try_from(value).map_err(|_| invalid_spec()))
        .collect::<Result<Vec<_>>>()?;
    values.sort_by(|left, right| {
        let left_index = usize::try_from(*left).unwrap_or(usize::MAX);
        let right_index = usize::try_from(*right).unwrap_or(usize::MAX);
        vector_distance_with_spec(metric, &nodes[index].vector, &nodes[left_index].vector)
            .unwrap_or(f32::INFINITY)
            .total_cmp(
                &vector_distance_with_spec(
                    metric,
                    &nodes[index].vector,
                    &nodes[right_index].vector,
                )
                .unwrap_or(f32::INFINITY),
            )
            .then_with(|| {
                nodes[left_index]
                    .resource_id
                    .cmp(&nodes[right_index].resource_id)
            })
    });
    values.truncate(limit);
    Ok(values)
}

pub(crate) fn entries(nodes: &[Node]) -> Result<BTreeMap<TenantId, u32>> {
    let mut entries = BTreeMap::<TenantId, usize>::new();
    for (index, node) in nodes.iter().enumerate() {
        let replace = entries.get(&node.tenant).is_none_or(|current| {
            node.level > nodes[*current].level
                || (node.level == nodes[*current].level
                    && node.resource_id < nodes[*current].resource_id)
        });
        if replace {
            entries.insert(node.tenant.clone(), index);
        }
    }
    entries
        .into_iter()
        .map(|(tenant, index)| Ok((tenant, u32::try_from(index).map_err(|_| invalid_spec())?)))
        .collect()
}

pub(crate) fn lookup(nodes: &[Node]) -> Result<BTreeMap<(TenantId, ResourceId), u32>> {
    nodes
        .iter()
        .enumerate()
        .map(|(index, node)| {
            Ok((
                (node.tenant.clone(), node.resource_id.clone()),
                u32::try_from(index).map_err(|_| invalid_spec())?,
            ))
        })
        .collect()
}

fn vector_digest(vector: &[f32]) -> Digest {
    let bytes = vector
        .iter()
        .flat_map(|value| value.to_bits().to_le_bytes())
        .collect::<Vec<_>>();
    Digest::blake3(&bytes)
}

fn assigned_level(spec: &VectorBuildSpec, tenant: &TenantId, resource: &ResourceId) -> u8 {
    let mut hash = 0xcbf2_9ce4_8422_2325_u64 ^ spec.build_seed;
    for byte in tenant
        .as_str()
        .bytes()
        .chain([0xff])
        .chain(resource.as_str().bytes())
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

pub(crate) fn validate_spec(spec: &VectorBuildSpec) -> Result<()> {
    if spec.dimension == 0
        || spec.dimension > 65_536
        || (spec.metric == cognivium_index_api::VectorMetric::Lorentz && spec.dimension < 2)
        || !(2..=256).contains(&spec.max_neighbors)
        || spec.max_layers == 0
        || spec.max_layers > 32
    {
        Err(invalid_spec())
    } else {
        spec.metric_spec().map_err(|_| invalid_spec())?;
        spec.validate_normalization().map_err(|_| invalid_spec())
    }
}

fn prepare_query<'a>(
    spec: &VectorBuildSpec,
    query: &'a [f32],
) -> Result<std::borrow::Cow<'a, [f32]>> {
    if query.len() != usize::try_from(spec.dimension).unwrap_or(usize::MAX) {
        return Err(StableError::new(
            "VECTOR_DIMENSION_MISMATCH",
            "query dimension does not match graph",
        ));
    }
    spec.prepare_query_vector(query)
}

pub(crate) fn invalid_spec() -> StableError {
    StableError::new("INVALID_VECTOR_SPEC", "vector graph build spec is invalid")
}

pub(crate) fn corrupt() -> StableError {
    StableError::new("VECTOR_INDEX_CORRUPT", "vector graph artifact is invalid")
}

#[cfg(test)]
mod tests {
    mod construction;
    mod frontier;
    mod stratified;

    use std::time::Duration;

    use super::*;
    use cognivium_common::{Deadline, ResourceBudget};
    use cognivium_index_api::{
        VectorAlgorithm, VectorAlgorithmRegistry, VectorBuildSpec, VectorMetric,
        vector_distance_with_spec,
    };

    fn algorithm() -> DeterministicLayeredGraph {
        DeterministicLayeredGraph::new(ProviderId::parse("graph.deterministic").unwrap())
    }

    fn spec(metric: VectorMetric) -> VectorBuildSpec {
        VectorBuildSpec {
            dimension: 2,
            metric,
            curvature: 1.0,
            normalization: cognivium_index_api::VectorNormalization::None,
            max_neighbors: 4,
            max_layers: 6,
            build_seed: 42,
        }
    }

    fn points() -> Vec<VectorPoint> {
        (0..20)
            .flat_map(|value| {
                ["tenant-a", "tenant-b"].map(|tenant| VectorPoint {
                    tenant: TenantId::parse(tenant).unwrap(),
                    resource_id: ResourceId::parse(format!("point-{value:02}")).unwrap(),
                    vector: vec![value as f32, 1.0],
                })
            })
            .collect()
    }

    fn budget() -> ResourceBudget {
        ResourceBudget::new(10_000, 0, Deadline::after(Duration::from_secs(5)))
    }

    #[test]
    fn build_is_deterministic_and_open_preserves_exact_top_candidates() {
        let algorithm = algorithm();
        let spec = spec(VectorMetric::L2);
        let points = points();
        let build_plan = algorithm
            .build_memory(&spec, VectorMemoryInput::from_points(&points).unwrap())
            .unwrap();
        let first = algorithm.build(&spec, &points).unwrap();
        assert!(u64::try_from(first.capacity()).unwrap() <= build_plan.retained_bytes);
        let mut reversed = points.clone();
        reversed.reverse();
        assert_eq!(first, algorithm.build(&spec, &reversed).unwrap());

        let open_plan = algorithm.open_memory(&spec, &first).unwrap();
        let graph = algorithm.open(&spec, &first).unwrap();
        assert!(graph.resident_memory_bytes().unwrap() <= open_plan.retained_bytes);
        graph.verify().unwrap();
        let tenant = TenantId::parse("tenant-a").unwrap();
        let query = [7.2, 1.0];
        let actual = graph
            .search(&tenant, &query, 1_000, 5, &mut budget())
            .unwrap();
        let mut exact = points
            .iter()
            .filter(|point| point.tenant == tenant)
            .map(|point| {
                (
                    point.resource_id.clone(),
                    vector_distance_with_spec(spec.metric_spec().unwrap(), &query, &point.vector)
                        .unwrap(),
                )
            })
            .collect::<Vec<_>>();
        exact.sort_by(|left, right| {
            left.1
                .total_cmp(&right.1)
                .then_with(|| left.0.cmp(&right.0))
        });
        assert_eq!(
            actual,
            exact
                .into_iter()
                .take(5)
                .map(|(id, _)| id)
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn p0_metrics_and_normalization_round_trip_through_graph_artifact() {
        let tenant = TenantId::parse("tenant-a").unwrap();
        let points = [
            ("a", vec![10.0, 0.0]),
            ("b", vec![1.0, 1.0]),
            ("c", vec![-4.0, 0.0]),
        ]
        .into_iter()
        .map(|(id, vector)| VectorPoint {
            tenant: tenant.clone(),
            resource_id: ResourceId::parse(id).unwrap(),
            vector,
        })
        .collect::<Vec<_>>();
        for metric in [VectorMetric::L2Squared, VectorMetric::InnerProduct] {
            let mut spec = spec(metric);
            spec.normalization = cognivium_index_api::VectorNormalization::OnWriteAndQuery;
            let artifact = algorithm().build(&spec, &points).unwrap();
            assert!(artifact.starts_with(b"CGVGRPH3"));
            let graph = algorithm().open(&spec, &artifact).unwrap();
            graph.verify().unwrap();
            let result = graph
                .search(&tenant, &[50.0, 0.0], 100, 3, &mut budget())
                .unwrap();
            assert_eq!(result[0].as_str(), "a");
            assert_eq!(
                graph
                    .vector_digest(&tenant, &points[0].resource_id)
                    .unwrap(),
                Some(vector_digest(&[1.0, 0.0]))
            );
        }
    }

    #[test]
    fn tenant_and_query_limits_fail_closed() {
        let algorithm = algorithm();
        let spec = spec(VectorMetric::Cosine);
        let artifact = algorithm.build(&spec, &points()).unwrap();
        let graph = algorithm.open(&spec, &artifact).unwrap();
        assert!(
            graph
                .search(
                    &TenantId::parse("missing").unwrap(),
                    &[1.0, 1.0],
                    10,
                    2,
                    &mut budget(),
                )
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            graph
                .search(
                    &TenantId::parse("tenant-a").unwrap(),
                    &[1.0],
                    10,
                    2,
                    &mut budget(),
                )
                .unwrap_err()
                .code,
            "VECTOR_DIMENSION_MISMATCH"
        );
        assert_eq!(
            graph
                .search(
                    &TenantId::parse("tenant-a").unwrap(),
                    &[f32::NAN, 1.0],
                    10,
                    2,
                    &mut budget(),
                )
                .unwrap_err()
                .code,
            "INVALID_VECTOR"
        );
    }

    #[test]
    fn rejects_duplicate_invalid_and_corrupt_points() {
        let algorithm = algorithm();
        let spec = spec(VectorMetric::Cosine);
        let point = VectorPoint {
            tenant: TenantId::parse("tenant-a").unwrap(),
            resource_id: ResourceId::parse("same").unwrap(),
            vector: vec![1.0, 0.0],
        };
        assert_eq!(
            algorithm
                .build(&spec, &[point.clone(), point])
                .unwrap_err()
                .code,
            "DUPLICATE_VECTOR_POINT"
        );
        let zero = VectorPoint {
            tenant: TenantId::parse("tenant-a").unwrap(),
            resource_id: ResourceId::parse("zero").unwrap(),
            vector: vec![0.0, 0.0],
        };
        assert_eq!(
            algorithm.build(&spec, &[zero]).unwrap_err().code,
            "INVALID_VECTOR"
        );
        let mut artifact = algorithm.build(&spec, &points()).unwrap();
        artifact[0] ^= 0xff;
        assert_eq!(
            algorithm.open(&spec, &artifact).unwrap_err().code,
            "VECTOR_INDEX_CORRUPT"
        );
    }

    #[test]
    fn algorithm_registry_is_extensible_and_rejects_duplicates() {
        let registry = VectorAlgorithmRegistry::default();
        let id = ProviderId::parse("graph.deterministic").unwrap();
        registry
            .register(std::sync::Arc::new(DeterministicLayeredGraph::new(
                id.clone(),
            )))
            .unwrap();
        assert_eq!(registry.algorithm(&id).unwrap().algorithm_id(), id);
        assert_eq!(
            registry
                .register(std::sync::Arc::new(DeterministicLayeredGraph::new(id)))
                .unwrap_err()
                .code,
            "DUPLICATE_VECTOR_ALGORITHM"
        );
    }

    #[test]
    fn hyperbolic_graph_build_open_search_and_verify_use_exact_metric() {
        let cases = [
            (
                VectorMetric::Poincare,
                4.0,
                vec![
                    vec![0.0, 0.0],
                    vec![0.1, 0.0],
                    vec![0.2, 0.0],
                    vec![0.0, 0.3],
                ],
            ),
            (
                VectorMetric::Lorentz,
                4.0,
                [0.0_f32, 0.25, 0.5, 0.75]
                    .into_iter()
                    .map(|value| vec![0.5 * value.cosh(), 0.5 * value.sinh()])
                    .collect(),
            ),
        ];
        for (metric, curvature, vectors) in cases {
            let spec = VectorBuildSpec {
                dimension: 2,
                metric,
                curvature,
                normalization: cognivium_index_api::VectorNormalization::None,
                max_neighbors: 4,
                max_layers: 6,
                build_seed: 42,
            };
            let points = vectors
                .iter()
                .enumerate()
                .map(|(index, vector)| VectorPoint {
                    tenant: TenantId::parse("tenant-hyperbolic").unwrap(),
                    resource_id: ResourceId::parse(format!("point-{index}")).unwrap(),
                    vector: vector.clone(),
                })
                .collect::<Vec<_>>();
            let artifact = algorithm().build(&spec, &points).unwrap();
            let graph = algorithm().open(&spec, &artifact).unwrap();
            graph.verify().unwrap();
            let mut budget = ResourceBudget::new(128, 0, Deadline::after(Duration::from_secs(1)));
            let nearest = graph
                .search(
                    &TenantId::parse("tenant-hyperbolic").unwrap(),
                    &vectors[2],
                    128,
                    4,
                    &mut budget,
                )
                .unwrap();
            assert_eq!(nearest[0], ResourceId::parse("point-2").unwrap());
        }
    }
}
