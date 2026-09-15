use std::collections::VecDeque;

use cognivium_common::{ResourceBudget, Result, StableError};
use cognivium_graph_analytics_api::{CentralityKind, CentralityMode, GraphProjection, Score};

use crate::util::{ordinal, stable_order};

pub(crate) fn centrality(
    graph: &GraphProjection,
    kind: CentralityKind,
    mode: CentralityMode,
    budget: &mut ResourceBudget,
) -> Result<Vec<Score>> {
    let count = graph.vertex_count();
    budget.consume_candidates(count)?;
    let values = match kind {
        CentralityKind::InDegree => degrees(graph, true, false)?,
        CentralityKind::OutDegree => degrees(graph, false, true)?,
        CentralityKind::TotalDegree => degrees(graph, true, true)?,
        CentralityKind::HarmonicCloseness => harmonic(graph, mode, budget)?,
        CentralityKind::Betweenness => betweenness(graph, mode, budget)?,
    };
    values
        .into_iter()
        .enumerate()
        .map(|(index, value)| {
            if !value.is_finite() {
                return Err(StableError::new(
                    "GRAPH_ANALYTICS_NUMERIC",
                    "centrality produced a non-finite score",
                ));
            }
            Ok(Score {
                ordinal: ordinal(index)?,
                value,
            })
        })
        .collect()
}

fn degrees(graph: &GraphProjection, incoming: bool, outgoing: bool) -> Result<Vec<f64>> {
    (0..graph.vertex_count())
        .map(|index| {
            let vertex = ordinal(index)?;
            let mut degree = 0_usize;
            if incoming {
                degree = degree.saturating_add(graph.incoming(vertex)?.len());
            }
            if outgoing {
                degree = degree.saturating_add(graph.outgoing(vertex)?.len());
            }
            Ok(degree as f64)
        })
        .collect()
}

fn harmonic(
    graph: &GraphProjection,
    mode: CentralityMode,
    budget: &mut ResourceBudget,
) -> Result<Vec<f64>> {
    let count = graph.vertex_count();
    let sources = sources(count, mode);
    let scale = if sources.is_empty() {
        1.0
    } else {
        count as f64 / sources.len() as f64
    };
    let denominator = count.saturating_sub(1) as f64;
    let mut scores = vec![0.0; count];
    let mut distances = vec![usize::MAX; count];
    let mut queue = VecDeque::new();
    for source in sources {
        budget.check_deadline()?;
        distances.fill(usize::MAX);
        distances[source] = 0;
        queue.push_back(source);
        while let Some(vertex) = queue.pop_front() {
            let distance = distances[vertex].saturating_add(1);
            for neighbor in graph.outgoing(ordinal(vertex)?)? {
                let neighbor = *neighbor as usize;
                if distances[neighbor] == usize::MAX {
                    distances[neighbor] = distance;
                    queue.push_back(neighbor);
                }
            }
        }
        let value = distances
            .iter()
            .filter(|distance| **distance != 0 && **distance != usize::MAX)
            .map(|distance| 1.0 / *distance as f64)
            .sum::<f64>();
        scores[source] = if denominator == 0.0 {
            0.0
        } else {
            value / denominator * scale
        };
    }
    Ok(scores)
}

fn betweenness(
    graph: &GraphProjection,
    mode: CentralityMode,
    budget: &mut ResourceBudget,
) -> Result<Vec<f64>> {
    let count = graph.vertex_count();
    let sources = sources(count, mode);
    let scale = if sources.is_empty() {
        1.0
    } else {
        count as f64 / sources.len() as f64
    };
    let mut centrality = vec![0.0_f64; count];
    let mut predecessors = vec![Vec::<usize>::new(); count];
    let mut paths = vec![0.0_f64; count];
    let mut distance = vec![-1_i64; count];
    let mut dependency = vec![0.0_f64; count];
    let mut queue = VecDeque::new();
    let mut stack = Vec::with_capacity(count);
    for source in sources {
        budget.check_deadline()?;
        for values in &mut predecessors {
            values.clear();
        }
        paths.fill(0.0);
        distance.fill(-1);
        dependency.fill(0.0);
        stack.clear();
        paths[source] = 1.0;
        distance[source] = 0;
        queue.push_back(source);
        while let Some(vertex) = queue.pop_front() {
            stack.push(vertex);
            let next_distance = distance[vertex].saturating_add(1);
            for neighbor in graph.outgoing(ordinal(vertex)?)? {
                let neighbor = *neighbor as usize;
                if distance[neighbor] < 0 {
                    distance[neighbor] = next_distance;
                    queue.push_back(neighbor);
                }
                if distance[neighbor] == next_distance {
                    paths[neighbor] += paths[vertex];
                    predecessors[neighbor].push(vertex);
                }
            }
        }
        while let Some(vertex) = stack.pop() {
            if paths[vertex] > 0.0 {
                for predecessor in &predecessors[vertex] {
                    dependency[*predecessor] +=
                        paths[*predecessor] / paths[vertex] * (1.0 + dependency[vertex]);
                }
            }
            if vertex != source {
                centrality[vertex] += dependency[vertex] * scale;
            }
        }
    }
    Ok(centrality)
}

fn sources(count: usize, mode: CentralityMode) -> Vec<usize> {
    match mode {
        CentralityMode::Exact => (0..count).collect(),
        CentralityMode::Sampled { sample_count, seed } => {
            let limit = usize::try_from(sample_count)
                .unwrap_or(usize::MAX)
                .min(count);
            let mut order = stable_order(count, seed, 0x4345_4e54_5241_4c49);
            order.truncate(limit);
            order
        }
    }
}
