use cognivium_common::{ResourceBudget, Result, StableError};
use cognivium_graph_analytics_api::{GraphProjection, SimilarityMetric, SimilarityRequest};

use crate::util::undirected_neighbors;

pub(crate) fn similarity(
    graph: &GraphProjection,
    request: &SimilarityRequest,
    budget: &mut ResourceBudget,
) -> Result<Vec<f64>> {
    budget.consume_candidates(request.pairs.len())?;
    let mut output = Vec::with_capacity(request.pairs.len());
    for pair in &request.pairs {
        budget.check_deadline()?;
        if pair.left as usize >= graph.vertex_count() || pair.right as usize >= graph.vertex_count()
        {
            return Err(StableError::new(
                "INVALID_GRAPH_ANALYTICS_REQUEST",
                "similarity vertex ordinal is outside the graph",
            ));
        }
        let left = undirected_neighbors(graph, pair.left)?;
        let right = undirected_neighbors(graph, pair.right)?;
        let common = intersection(&left, &right);
        let value = match request.metric {
            SimilarityMetric::Jaccard => {
                let union = left
                    .len()
                    .saturating_add(right.len())
                    .saturating_sub(common.len());
                if union == 0 {
                    0.0
                } else {
                    common.len() as f64 / union as f64
                }
            }
            SimilarityMetric::Cosine => {
                let divisor = (left.len() as f64 * right.len() as f64).sqrt();
                if divisor == 0.0 {
                    0.0
                } else {
                    common.len() as f64 / divisor
                }
            }
            SimilarityMetric::AdamicAdar => common
                .iter()
                .map(|neighbor| undirected_neighbors(graph, *neighbor))
                .collect::<Result<Vec<_>>>()?
                .into_iter()
                .filter(|neighbors| neighbors.len() > 1)
                .map(|neighbors| 1.0 / (neighbors.len() as f64).ln())
                .sum(),
        };
        if !value.is_finite() {
            return Err(StableError::new(
                "GRAPH_ANALYTICS_NUMERIC",
                "similarity produced a non-finite score",
            ));
        }
        output.push(value);
    }
    Ok(output)
}

fn intersection(left: &[u32], right: &[u32]) -> Vec<u32> {
    let (mut left_index, mut right_index) = (0, 0);
    let mut output = Vec::new();
    while left_index < left.len() && right_index < right.len() {
        match left[left_index].cmp(&right[right_index]) {
            std::cmp::Ordering::Less => left_index += 1,
            std::cmp::Ordering::Greater => right_index += 1,
            std::cmp::Ordering::Equal => {
                output.push(left[left_index]);
                left_index += 1;
                right_index += 1;
            }
        }
    }
    output
}
