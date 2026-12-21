//! Exact layered graph construction. The input is sorted by (tenant, ID).
//! The ID order inside each tenant therefore equals the node index order.
use super::{Node, invalid_spec};
use cognivium_common::Result;
use cognivium_index_api::{
    VectorBuildSpec, VectorMetric, VectorMetricSpec, vector_distance_with_spec,
};
use std::{cmp::Ordering, collections::BinaryHeap};

#[derive(Clone, Copy)]
struct Edge {
    distance: f32,
    index: u32,
}

impl Ord for Edge {
    fn cmp(&self, other: &Self) -> Ordering {
        self.distance
            .total_cmp(&other.distance)
            .then(self.index.cmp(&other.index))
    }
}
impl PartialOrd for Edge {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl PartialEq for Edge {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}
impl Eq for Edge {}

fn offer(heap: &mut BinaryHeap<Edge>, capacity: usize, candidate: Edge) {
    if heap.len() < capacity {
        heap.push(candidate);
    } else if let Some(mut worst) = heap.peek_mut()
        && candidate < *worst
    {
        *worst = candidate;
    }
}

pub(super) fn connect(spec: &VectorBuildSpec, nodes: &mut [Node]) -> Result<()> {
    let metric = spec.metric_spec()?;
    let limit = usize::from(spec.max_neighbors);
    let mut first = 0;
    while first < nodes.len() {
        let end = first + nodes[first..].partition_point(|node| node.tenant == nodes[first].tenant);
        let mut indices = (first..end)
            .map(|i| u32::try_from(i).map_err(|_| invalid_spec()))
            .collect::<Result<Vec<_>>>()?;
        for layer in 0..spec.max_layers {
            if indices.len() < 2 {
                break;
            }
            connect_layer(nodes, metric, &indices, limit, usize::from(layer))?;
            indices.retain(|&i| nodes[i as usize].level > layer);
        }
        first = end;
    }
    Ok(())
}

fn connect_layer(
    nodes: &mut [Node],
    metric: VectorMetricSpec,
    indices: &[u32],
    limit: usize,
    layer: usize,
) -> Result<()> {
    let n = indices.len();
    let degree = limit.min(n - 1);
    let slots = degree.saturating_sub(2);
    // At most K entries per point plus a heap header. No distance matrix.
    let mut heaps: Vec<BinaryHeap<Edge>> =
        (0..n).map(|_| BinaryHeap::with_capacity(degree)).collect();
    let symmetric = matches!(
        metric.metric,
        VectorMetric::Cosine
            | VectorMetric::L2
            | VectorMetric::L2Squared
            | VectorMetric::InnerProduct
    );
    for (i, &source) in indices.iter().enumerate() {
        // Exclude ordinary and wrap-around ring pairs. Mandatory neighbors are
        // appended below. Even a degree-two graph must reject invalid distances.
        let last = if i == 0 { n - 1 } else { n };
        for j in i + 2..last {
            let target = indices[j];
            let left = &nodes[source as usize].vector;
            let right = &nodes[target as usize].vector;
            let forward = vector_distance_with_spec(metric, left, right)?;
            let reverse = if symmetric {
                forward
            } else {
                vector_distance_with_spec(metric, right, left)?
            };
            offer(
                &mut heaps[i],
                slots,
                Edge {
                    distance: forward,
                    index: target,
                },
            );
            offer(
                &mut heaps[j],
                slots,
                Edge {
                    distance: reverse,
                    index: source,
                },
            );
        }
        // No subsequent pair can touch i. Drop its heap immediately after
        // installing the selected neighbors in exact distance / ID order.
        let mut selected = std::mem::take(&mut heaps[i]).into_vec();
        let previous = if i == 0 { n - 1 } else { i - 1 };
        let next = if i + 1 == n { 0 } else { i + 1 };
        for j in [previous, next].into_iter().take(degree.min(2)) {
            let target = indices[j];
            let distance = vector_distance_with_spec(
                metric,
                &nodes[source as usize].vector,
                &nodes[target as usize].vector,
            )?;
            selected.push(Edge {
                distance,
                index: target,
            });
        }
        selected.sort_unstable();
        nodes[source as usize].neighbors[layer] = selected.iter().map(|e| e.index).collect();
    }
    Ok(())
}
