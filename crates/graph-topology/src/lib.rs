#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet};

use cognivium_common::{Result, StableError};

mod adjacency_builder;
#[cfg(test)]
mod compact_offsets;
#[cfg(test)]
mod incidence_checks;
mod layout;
use adjacency_builder::AdjacencyBuilder;
use layout::Offset;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopologyEdge<V, E> {
    pub id: E,
    pub source: V,
    pub destination: Option<V>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopologyEntry<E> {
    pub id: E,
    pub source_ordinal: u32,
    pub destination_ordinal: Option<u32>,
}

/// The original public representation keeps 64-bit offsets.
pub type TopologyParts<V, E> = layout::TopologyParts<V, E, u64>;
pub type CsrCscTopology<V, E> = layout::CsrCscTopology<V, E, u64>;

/// Each direction contains at most one incidence per u32-indexed edge.
pub mod compact {
    pub type TopologyParts<V, E> = super::layout::TopologyParts<V, E, u32>;
    pub type CsrCscTopology<V, E> = super::layout::CsrCscTopology<V, E, u32>;
}

impl<V, E, O> layout::CsrCscTopology<V, E, O>
where
    V: Ord + Clone,
    E: Ord + Clone,
    O: Offset,
{
    pub fn build(mut input: Vec<TopologyEdge<V, E>>) -> Result<Self> {
        input.sort_by(|left, right| left.id.cmp(&right.id));
        if input.windows(2).any(|values| values[0].id == values[1].id) {
            return Err(corrupt("duplicate edge ID"));
        }
        if input.len() > u32::MAX as usize {
            return Err(limit("edge count exceeds ordinal range"));
        }

        let vertices = input
            .iter()
            .flat_map(|edge| std::iter::once(&edge.source).chain(edge.destination.as_ref()))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .cloned()
            .collect::<Vec<_>>();
        if vertices.len() > u32::MAX as usize {
            return Err(limit("vertex count exceeds ordinal range"));
        }
        let vertex_lookup = strict_lookup(&vertices, |vertex| vertex, "vertex dictionary")?;
        let mut csr = AdjacencyBuilder::<O>::new(vertices.len())?;
        let mut csc = AdjacencyBuilder::<O>::new(vertices.len())?;
        let mut edges = Vec::with_capacity(input.len());
        for edge in input {
            let source_ordinal = *vertex_lookup
                .get(&edge.source)
                .ok_or_else(|| corrupt("source vertex is missing"))?;
            let destination_ordinal = edge
                .destination
                .as_ref()
                .map(|vertex| {
                    vertex_lookup
                        .get(vertex)
                        .copied()
                        .ok_or_else(|| corrupt("destination vertex is missing"))
                })
                .transpose()?;
            csr.count(source_ordinal)?;
            if let Some(destination) = destination_ordinal {
                csc.count(destination)?;
            }
            edges.push(TopologyEntry {
                id: edge.id,
                source_ordinal,
                destination_ordinal,
            });
        }
        csr.prepare(edges.len())?;
        csc.prepare(edges.len())?;
        for (ordinal, edge) in edges.iter().enumerate().rev() {
            let ordinal = u32::try_from(ordinal).map_err(|_| limit("edge ordinal overflow"))?;
            csr.place(edge.source_ordinal, ordinal)?;
            if let Some(destination) = edge.destination_ordinal {
                csc.place(destination, ordinal)?;
            }
        }
        let (csr_offsets, csr_edge_ordinals) = csr.finish();
        let (csc_offsets, csc_edge_ordinals) = csc.finish();
        Self::from_indexed_vertices(
            layout::TopologyParts {
                vertices,
                edges,
                csr_offsets,
                csr_edge_ordinals,
                csc_offsets,
                csc_edge_ordinals,
            },
            vertex_lookup,
        )
    }

    pub fn from_parts(parts: layout::TopologyParts<V, E, O>) -> Result<Self> {
        if parts.vertices.len() > u32::MAX as usize || parts.edges.len() > u32::MAX as usize {
            return Err(limit("topology count exceeds ordinal range"));
        }
        let vertex_lookup = strict_lookup(&parts.vertices, |vertex| vertex, "vertex dictionary")?;
        Self::from_indexed_vertices(parts, vertex_lookup)
    }

    fn from_indexed_vertices(
        parts: layout::TopologyParts<V, E, O>,
        vertex_lookup: BTreeMap<V, u32>,
    ) -> Result<Self> {
        let edge_lookup = strict_lookup(&parts.edges, |edge| &edge.id, "edge dictionary")?;
        let topology = Self {
            parts,
            vertex_lookup,
            edge_lookup,
        };
        topology.verify()?;
        Ok(topology)
    }

    pub fn parts(&self) -> &layout::TopologyParts<V, E, O> {
        &self.parts
    }

    pub fn into_parts(self) -> layout::TopologyParts<V, E, O> {
        self.parts
    }

    pub fn vertex_count(&self) -> usize {
        self.parts.vertices.len()
    }

    pub fn edge_count(&self) -> usize {
        self.parts.edges.len()
    }

    pub fn adjacency_count(&self) -> usize {
        self.parts
            .csr_edge_ordinals
            .len()
            .saturating_add(self.parts.csc_edge_ordinals.len())
    }

    pub fn vertex(&self, ordinal: u32) -> Option<&V> {
        self.parts.vertices.get(ordinal as usize)
    }

    pub fn edge(&self, ordinal: u32) -> Option<&TopologyEntry<E>> {
        self.parts.edges.get(ordinal as usize)
    }

    pub fn edge_ordinal(&self, id: &E) -> Option<u32> {
        self.edge_lookup.get(id).copied()
    }

    pub fn edge_by_id(&self, id: &E) -> Option<&TopologyEntry<E>> {
        self.edge_ordinal(id).and_then(|ordinal| self.edge(ordinal))
    }

    pub fn outgoing(&self, vertex: &V) -> &[u32] {
        self.vertex_lookup
            .get(vertex)
            .and_then(|ordinal| {
                adjacency(
                    &self.parts.csr_offsets,
                    &self.parts.csr_edge_ordinals,
                    *ordinal,
                )
            })
            .unwrap_or_default()
    }

    pub fn incoming(&self, vertex: &V) -> &[u32] {
        self.vertex_lookup
            .get(vertex)
            .and_then(|ordinal| {
                adjacency(
                    &self.parts.csc_offsets,
                    &self.parts.csc_edge_ordinals,
                    *ordinal,
                )
            })
            .unwrap_or_default()
    }

    pub fn verify(&self) -> Result<()> {
        if self.vertex_lookup.len() != self.parts.vertices.len()
            || self.edge_lookup.len() != self.parts.edges.len()
        {
            return Err(corrupt("lookup and dictionary counts differ"));
        }
        validate_offsets(
            &self.parts.csr_offsets,
            self.parts.vertices.len(),
            self.parts.csr_edge_ordinals.len(),
            "CSR",
        )?;
        validate_offsets(
            &self.parts.csc_offsets,
            self.parts.vertices.len(),
            self.parts.csc_edge_ordinals.len(),
            "CSC",
        )?;

        for vertex in 0..self.parts.vertices.len() {
            validate_slice(
                &self.parts.csr_offsets,
                &self.parts.csr_edge_ordinals,
                vertex,
                &self.parts.edges,
                true,
            )?;
            validate_slice(
                &self.parts.csc_offsets,
                &self.parts.csc_edge_ordinals,
                vertex,
                &self.parts.edges,
                false,
            )?;
        }
        // The offsets partition each direction. Strict row order forbids repeats
        // within a row, and endpoint alignment forbids repeats across rows.
        // Each direction is therefore complete iff its cardinality matches.
        let mut expected_incoming = 0_usize;
        for edge in &self.parts.edges {
            if edge.source_ordinal as usize >= self.parts.vertices.len()
                || edge
                    .destination_ordinal
                    .is_some_and(|destination| destination as usize >= self.parts.vertices.len())
            {
                return Err(corrupt("edge incidence counts are invalid"));
            }
            // At most one per edge, bounded by edges.len() even on 32-bit hosts.
            expected_incoming += usize::from(edge.destination_ordinal.is_some());
        }
        if self.parts.csr_edge_ordinals.len() != self.parts.edges.len()
            || self.parts.csc_edge_ordinals.len() != expected_incoming
        {
            return Err(corrupt("edge incidence counts are invalid"));
        }
        Ok(())
    }
}

fn strict_lookup<T, K: Ord + Clone>(
    values: &[T],
    key: impl Fn(&T) -> &K,
    label: &str,
) -> Result<BTreeMap<K, u32>> {
    if values
        .windows(2)
        .any(|window| key(&window[0]) >= key(&window[1]))
    {
        return Err(corrupt(format!("{label} is not strictly ordered")));
    }
    values
        .iter()
        .enumerate()
        .map(|(ordinal, value)| {
            Ok((
                key(value).clone(),
                u32::try_from(ordinal).map_err(|_| limit("dictionary ordinal overflow"))?,
            ))
        })
        .collect()
}

fn adjacency<'a>(offsets: &[impl Offset], values: &'a [u32], ordinal: u32) -> Option<&'a [u32]> {
    let ordinal = ordinal as usize;
    let start = usize::try_from((*offsets.get(ordinal)?).into()).ok()?;
    let end = usize::try_from((*offsets.get(ordinal.checked_add(1)?)?).into()).ok()?;
    values.get(start..end)
}

fn validate_offsets(
    offsets: &[impl Offset],
    vertices: usize,
    values: usize,
    label: &str,
) -> Result<()> {
    if Some(offsets.len()) != vertices.checked_add(1)
        || offsets.first().copied().map(Into::into) != Some(0_u64)
        || offsets.windows(2).any(|window| window[0] > window[1])
        || offsets.last().copied().map(Into::into) != Some(values as u64)
    {
        return Err(corrupt(format!("{label} offsets are invalid")));
    }
    Ok(())
}

fn validate_slice<E>(
    offsets: &[impl Offset],
    ordinals: &[u32],
    vertex: usize,
    edges: &[TopologyEntry<E>],
    outgoing: bool,
) -> Result<()> {
    let start = usize::try_from(offsets[vertex].into()).map_err(|_| corrupt("offset overflow"))?;
    let end =
        usize::try_from(offsets[vertex + 1].into()).map_err(|_| corrupt("offset overflow"))?;
    let slice = ordinals
        .get(start..end)
        .ok_or_else(|| corrupt("adjacency slice is out of bounds"))?;
    if slice.windows(2).any(|window| window[0] >= window[1]) {
        return Err(corrupt("adjacency slice is not strictly ordered"));
    }
    for ordinal in slice {
        let ordinal = *ordinal as usize;
        let edge = edges
            .get(ordinal)
            .ok_or_else(|| corrupt("adjacency references an invalid edge"))?;
        let aligned = if outgoing {
            edge.source_ordinal as usize == vertex
        } else {
            edge.destination_ordinal.map(|value| value as usize) == Some(vertex)
        };
        if !aligned {
            return Err(corrupt("adjacency edge is aligned to the wrong vertex"));
        }
    }
    Ok(())
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_TOPOLOGY_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_TOPOLOGY_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use super::*;

    type Topology = CsrCscTopology<String, String>;

    fn edge(id: &str, source: &str, destination: Option<&str>) -> TopologyEdge<String, String> {
        TopologyEdge {
            id: id.into(),
            source: source.into(),
            destination: destination.map(str::to_owned),
        }
    }

    #[test]
    fn deterministic_csr_csc_preserves_source_only_self_loop_and_parallel_edges() {
        let values = vec![
            edge("edge-4", "c", None),
            edge("edge-2", "a", Some("b")),
            edge("edge-1", "a", Some("a")),
            edge("edge-3", "a", Some("b")),
        ];
        let first = Topology::build(values.clone()).unwrap();
        let mut reversed = values;
        reversed.reverse();
        let second = Topology::build(reversed).unwrap();
        assert_eq!(first, second);
        assert_eq!(first.edge_count(), 4);
        assert_eq!(first.vertex_count(), 3);
        assert_eq!(first.outgoing(&"a".into()), &[0, 1, 2]);
        assert_eq!(first.incoming(&"a".into()), &[0]);
        assert_eq!(first.incoming(&"b".into()), &[1, 2]);
        assert!(first.incoming(&"c".into()).is_empty());
        first.verify().unwrap();
        assert_eq!(
            Topology::from_parts(first.clone().into_parts()).unwrap(),
            first
        );
    }

    #[test]
    fn rejects_duplicate_and_corrupt_parts() {
        assert_eq!(
            Topology::build(vec![edge("same", "a", None), edge("same", "b", None)])
                .unwrap_err()
                .code,
            "GRAPH_TOPOLOGY_CORRUPT"
        );
        let valid = Topology::build(vec![edge("edge", "a", Some("b"))]).unwrap();
        let mut parts = valid.into_parts();
        parts.csr_edge_ordinals.push(0);
        assert!(Topology::from_parts(parts).is_err());
    }

    #[test]
    fn randomized_adjacency_matches_ordered_oracle() {
        let mut seed = 17_u64;
        for _ in 0..64 {
            let mut edges = Vec::new();
            let mut outgoing = BTreeMap::<String, BTreeSet<String>>::new();
            let mut incoming = BTreeMap::<String, BTreeSet<String>>::new();
            for ordinal in 0..128 {
                seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                let source = format!("v-{}", seed % 23);
                seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                let destination = (!seed.is_multiple_of(5)).then(|| format!("v-{}", seed % 23));
                let id = format!("edge-{ordinal:03}");
                outgoing
                    .entry(source.clone())
                    .or_default()
                    .insert(id.clone());
                if let Some(destination) = &destination {
                    incoming
                        .entry(destination.clone())
                        .or_default()
                        .insert(id.clone());
                }
                edges.push(TopologyEdge {
                    id,
                    source,
                    destination,
                });
            }
            seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            if seed & 1 == 0 {
                edges.reverse();
            }
            let topology = Topology::build(edges).unwrap();
            topology.verify().unwrap();
            for vertex in 0..23 {
                let vertex = format!("v-{vertex}");
                let edge_ids = |ordinals: &[u32]| {
                    ordinals
                        .iter()
                        .map(|ordinal| topology.edge(*ordinal).unwrap().id.clone())
                        .collect::<BTreeSet<_>>()
                };
                assert_eq!(
                    edge_ids(topology.outgoing(&vertex)),
                    outgoing.remove(&vertex).unwrap_or_default()
                );
                assert_eq!(
                    edge_ids(topology.incoming(&vertex)),
                    incoming.remove(&vertex).unwrap_or_default()
                );
            }
        }
    }
}
