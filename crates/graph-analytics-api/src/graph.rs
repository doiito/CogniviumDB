use cognivium_common::{Result, StableError};
use cognivium_types::{ResourceId, TenantId};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct GraphVertex {
    pub tenant: TenantId,
    pub id: ResourceId,
}

/// Immutable dense graph passed across the analytics SPI. Outgoing and incoming
/// adjacency contain vertex ordinals. Parallel edges are represented by
/// repeated ordinals and are therefore weighted by multiplicity.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct GraphProjection {
    pub vertices: Vec<GraphVertex>,
    pub outgoing_offsets: Vec<u64>,
    pub outgoing_neighbors: Vec<u32>,
    pub incoming_offsets: Vec<u64>,
    pub incoming_neighbors: Vec<u32>,
}

impl GraphProjection {
    pub fn verify(&self) -> Result<()> {
        let vertex_count = self.vertices.len();
        if vertex_count > u32::MAX as usize
            || self.vertices.windows(2).any(|pair| pair[0] >= pair[1])
        {
            return Err(invalid("vertex dictionary is not strictly ordered"));
        }
        verify_adjacency(
            vertex_count,
            &self.outgoing_offsets,
            &self.outgoing_neighbors,
            "outgoing",
        )?;
        verify_adjacency(
            vertex_count,
            &self.incoming_offsets,
            &self.incoming_neighbors,
            "incoming",
        )?;
        if self.outgoing_neighbors.len() != self.incoming_neighbors.len() {
            return Err(invalid("incoming and outgoing edge counts differ"));
        }
        for source in 0..vertex_count {
            let source =
                u32::try_from(source).map_err(|_| invalid("vertex ordinal exceeds u32"))?;
            let outgoing = self.outgoing(source)?;
            let mut cursor = 0;
            while cursor < outgoing.len() {
                let destination = outgoing[cursor];
                let end = outgoing[cursor..]
                    .partition_point(|value| *value == destination)
                    .saturating_add(cursor);
                let incoming = self.incoming(destination)?;
                let first = incoming.partition_point(|value| *value < source);
                let last = incoming.partition_point(|value| *value <= source);
                if end.saturating_sub(cursor) != last.saturating_sub(first) {
                    return Err(invalid("incoming and outgoing adjacency disagree"));
                }
                cursor = end;
            }
        }
        Ok(())
    }

    pub fn vertex_count(&self) -> usize {
        self.vertices.len()
    }

    pub fn edge_count(&self) -> usize {
        self.outgoing_neighbors.len()
    }

    pub fn outgoing(&self, ordinal: u32) -> Result<&[u32]> {
        adjacency(&self.outgoing_offsets, &self.outgoing_neighbors, ordinal)
    }

    pub fn incoming(&self, ordinal: u32) -> Result<&[u32]> {
        adjacency(&self.incoming_offsets, &self.incoming_neighbors, ordinal)
    }
}

fn verify_adjacency(
    vertex_count: usize,
    offsets: &[u64],
    neighbors: &[u32],
    name: &str,
) -> Result<()> {
    if offsets.len() != vertex_count.saturating_add(1)
        || offsets.first() != Some(&0)
        || offsets.last().copied() != u64::try_from(neighbors.len()).ok()
        || offsets.windows(2).any(|pair| pair[0] > pair[1])
        || neighbors
            .iter()
            .any(|value| (*value as usize) >= vertex_count)
    {
        return Err(invalid(&format!("{name} adjacency is malformed")));
    }
    for ordinal in 0..vertex_count {
        let start = offsets[ordinal] as usize;
        let end = offsets[ordinal + 1] as usize;
        if neighbors[start..end]
            .windows(2)
            .any(|pair| pair[0] > pair[1])
        {
            return Err(invalid(&format!("{name} adjacency is not ordered")));
        }
    }
    Ok(())
}

fn adjacency<'a>(offsets: &[u64], neighbors: &'a [u32], ordinal: u32) -> Result<&'a [u32]> {
    let ordinal = ordinal as usize;
    let start = offsets
        .get(ordinal)
        .copied()
        .ok_or_else(|| invalid("vertex ordinal is outside the graph"))?;
    let end = offsets
        .get(ordinal.saturating_add(1))
        .copied()
        .ok_or_else(|| invalid("vertex ordinal is outside the graph"))?;
    let start = usize::try_from(start).map_err(|_| invalid("adjacency offset overflow"))?;
    let end = usize::try_from(end).map_err(|_| invalid("adjacency offset overflow"))?;
    neighbors
        .get(start..end)
        .ok_or_else(|| invalid("adjacency range is outside the graph"))
}

fn invalid(message: &str) -> StableError {
    StableError::new("INVALID_ANALYTICS_GRAPH", message)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn vertex(id: &str) -> GraphVertex {
        GraphVertex {
            tenant: TenantId::parse("tenant-a").unwrap(),
            id: ResourceId::parse(id).unwrap(),
        }
    }

    #[test]
    fn verifies_bidirectional_projection() {
        let graph = GraphProjection {
            vertices: vec![vertex("a"), vertex("b")],
            outgoing_offsets: vec![0, 1, 1],
            outgoing_neighbors: vec![1],
            incoming_offsets: vec![0, 0, 1],
            incoming_neighbors: vec![0],
        };
        graph.verify().unwrap();
        assert_eq!(graph.outgoing(0).unwrap(), &[1]);
        assert_eq!(graph.incoming(1).unwrap(), &[0]);
    }

    #[test]
    fn rejects_one_sided_edges() {
        let graph = GraphProjection {
            vertices: vec![vertex("a"), vertex("b")],
            outgoing_offsets: vec![0, 1, 1],
            outgoing_neighbors: vec![1],
            incoming_offsets: vec![0, 1, 1],
            incoming_neighbors: vec![1],
        };
        assert_eq!(graph.verify().unwrap_err().code, "INVALID_ANALYTICS_GRAPH");
    }
}
