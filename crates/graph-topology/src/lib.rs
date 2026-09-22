#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet};

use cognivium_common::{Result, StableError};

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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopologyParts<V, E> {
    pub vertices: Vec<V>,
    pub edges: Vec<TopologyEntry<E>>,
    pub csr_offsets: Vec<u64>,
    pub csr_edge_ordinals: Vec<u32>,
    pub csc_offsets: Vec<u64>,
    pub csc_edge_ordinals: Vec<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CsrCscTopology<V, E> {
    parts: TopologyParts<V, E>,
    vertex_lookup: BTreeMap<V, u32>,
    edge_lookup: BTreeMap<E, u32>,
}

impl<V, E> CsrCscTopology<V, E>
where
    V: Ord + Clone,
    E: Ord + Clone,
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
            .cloned()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        if vertices.len() > u32::MAX as usize {
            return Err(limit("vertex count exceeds ordinal range"));
        }
        let vertex_lookup = vertices
            .iter()
            .enumerate()
            .map(|(ordinal, vertex)| {
                Ok((
                    vertex.clone(),
                    u32::try_from(ordinal).map_err(|_| limit("vertex ordinal overflow"))?,
                ))
            })
            .collect::<Result<BTreeMap<_, _>>>()?;

        let mut csr = vec![Vec::<u32>::new(); vertices.len()];
        let mut csc = vec![Vec::<u32>::new(); vertices.len()];
        let mut edges = Vec::with_capacity(input.len());
        for (edge_ordinal, edge) in input.into_iter().enumerate() {
            let edge_ordinal =
                u32::try_from(edge_ordinal).map_err(|_| limit("edge ordinal overflow"))?;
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
            csr[source_ordinal as usize].push(edge_ordinal);
            if let Some(destination) = destination_ordinal {
                csc[destination as usize].push(edge_ordinal);
            }
            edges.push(TopologyEntry {
                id: edge.id,
                source_ordinal,
                destination_ordinal,
            });
        }
        let (csr_offsets, csr_edge_ordinals) = flatten(csr)?;
        let (csc_offsets, csc_edge_ordinals) = flatten(csc)?;
        Self::from_parts(TopologyParts {
            vertices,
            edges,
            csr_offsets,
            csr_edge_ordinals,
            csc_offsets,
            csc_edge_ordinals,
        })
    }

    pub fn from_parts(parts: TopologyParts<V, E>) -> Result<Self> {
        if parts.vertices.len() > u32::MAX as usize || parts.edges.len() > u32::MAX as usize {
            return Err(limit("topology count exceeds ordinal range"));
        }
        let vertex_lookup = strict_lookup(&parts.vertices, "vertex dictionary")?;
        let edge_ids = parts
            .edges
            .iter()
            .map(|entry| entry.id.clone())
            .collect::<Vec<_>>();
        let edge_lookup = strict_lookup(&edge_ids, "edge dictionary")?;
        let topology = Self {
            parts,
            vertex_lookup,
            edge_lookup,
        };
        topology.verify()?;
        Ok(topology)
    }

    pub fn parts(&self) -> &TopologyParts<V, E> {
        &self.parts
    }

    pub fn into_parts(self) -> TopologyParts<V, E> {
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

        let mut csr_counts = vec![0_u8; self.parts.edges.len()];
        let mut csc_counts = vec![0_u8; self.parts.edges.len()];
        for vertex in 0..self.parts.vertices.len() {
            validate_slice(
                &self.parts.csr_offsets,
                &self.parts.csr_edge_ordinals,
                vertex,
                &self.parts.edges,
                true,
                &mut csr_counts,
            )?;
            validate_slice(
                &self.parts.csc_offsets,
                &self.parts.csc_edge_ordinals,
                vertex,
                &self.parts.edges,
                false,
                &mut csc_counts,
            )?;
        }
        for (ordinal, edge) in self.parts.edges.iter().enumerate() {
            if edge.source_ordinal as usize >= self.parts.vertices.len()
                || edge
                    .destination_ordinal
                    .is_some_and(|destination| destination as usize >= self.parts.vertices.len())
                || csr_counts[ordinal] != 1
                || csc_counts[ordinal] != u8::from(edge.destination_ordinal.is_some())
            {
                return Err(corrupt("edge incidence counts are invalid"));
            }
        }
        Ok(())
    }
}

fn strict_lookup<T: Ord + Clone>(values: &[T], label: &str) -> Result<BTreeMap<T, u32>> {
    if values.windows(2).any(|window| window[0] >= window[1]) {
        return Err(corrupt(format!("{label} is not strictly ordered")));
    }
    values
        .iter()
        .enumerate()
        .map(|(ordinal, value)| {
            Ok((
                value.clone(),
                u32::try_from(ordinal).map_err(|_| limit("dictionary ordinal overflow"))?,
            ))
        })
        .collect()
}

fn flatten(rows: Vec<Vec<u32>>) -> Result<(Vec<u64>, Vec<u32>)> {
    let mut offsets = Vec::with_capacity(rows.len().saturating_add(1));
    let mut values = Vec::new();
    offsets.push(0);
    for row in rows {
        values.extend(row);
        offsets.push(u64::try_from(values.len()).map_err(|_| limit("adjacency offset overflow"))?);
    }
    Ok((offsets, values))
}

fn adjacency<'a>(offsets: &[u64], values: &'a [u32], ordinal: u32) -> Option<&'a [u32]> {
    let ordinal = ordinal as usize;
    let start = usize::try_from(*offsets.get(ordinal)?).ok()?;
    let end = usize::try_from(*offsets.get(ordinal.checked_add(1)?)?).ok()?;
    values.get(start..end)
}

fn validate_offsets(offsets: &[u64], vertices: usize, values: usize, label: &str) -> Result<()> {
    if offsets.len() != vertices.saturating_add(1)
        || offsets.first() != Some(&0)
        || offsets.windows(2).any(|window| window[0] > window[1])
        || offsets.last().copied() != Some(values as u64)
    {
        return Err(corrupt(format!("{label} offsets are invalid")));
    }
    Ok(())
}

fn validate_slice<E>(
    offsets: &[u64],
    ordinals: &[u32],
    vertex: usize,
    edges: &[TopologyEntry<E>],
    outgoing: bool,
    counts: &mut [u8],
) -> Result<()> {
    let start = usize::try_from(offsets[vertex]).map_err(|_| corrupt("offset overflow"))?;
    let end = usize::try_from(offsets[vertex + 1]).map_err(|_| corrupt("offset overflow"))?;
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
        counts[ordinal] = counts[ordinal]
            .checked_add(1)
            .ok_or_else(|| corrupt("duplicate edge incidence"))?;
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
