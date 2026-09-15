use std::collections::{BTreeMap, VecDeque};

use cognivium_common::{ResourceBudget, Result, StableError};
use cognivium_graph_analytics_api::{CommunityConfig, GraphProjection, Membership};

use crate::util::{ordinal, stable_order, undirected_neighbors};

pub(crate) fn validate_config(config: &CommunityConfig) -> Result<()> {
    if !config.resolution.is_finite()
        || config.resolution <= 0.0
        || !config.tolerance.is_finite()
        || config.tolerance < 0.0
        || config.max_local_passes == 0
        || config.max_local_passes > 10_000
        || config.max_levels == 0
        || config.max_levels > 1_024
    {
        return Err(StableError::new(
            "INVALID_GRAPH_ANALYTICS_REQUEST",
            "community configuration is outside allowed bounds",
        ));
    }
    Ok(())
}

pub(crate) fn louvain(
    graph: &GraphProjection,
    config: &CommunityConfig,
    budget: &mut ResourceBudget,
) -> Result<(Vec<Membership>, u32)> {
    budget.consume_candidates(graph.vertex_count())?;
    let adjacency = weighted_adjacency(graph)?;
    let (partition, levels) = hierarchical_partition(adjacency, config, budget)?;
    Ok((memberships(partition)?, levels))
}

pub(crate) fn leiden(
    graph: &GraphProjection,
    config: &CommunityConfig,
    budget: &mut ResourceBudget,
) -> Result<(Vec<Membership>, u32)> {
    budget.consume_candidates(graph.vertex_count())?;
    let adjacency = weighted_adjacency(graph)?;
    let (louvain, levels) = hierarchical_partition(adjacency, config, budget)?;
    let refined = refine_connected(graph, &louvain, budget)?;
    Ok((memberships(refined)?, levels.saturating_add(1)))
}

fn weighted_adjacency(graph: &GraphProjection) -> Result<Vec<BTreeMap<usize, f64>>> {
    let mut adjacency = vec![BTreeMap::new(); graph.vertex_count()];
    for source in 0..graph.vertex_count() {
        for destination in graph.outgoing(ordinal(source)?)? {
            let destination = *destination as usize;
            if source == destination {
                *adjacency[source].entry(destination).or_default() += 2.0;
            } else {
                *adjacency[source].entry(destination).or_default() += 1.0;
                *adjacency[destination].entry(source).or_default() += 1.0;
            }
        }
    }
    Ok(adjacency)
}

fn hierarchical_partition(
    mut adjacency: Vec<BTreeMap<usize, f64>>,
    config: &CommunityConfig,
    budget: &mut ResourceBudget,
) -> Result<(Vec<usize>, u32)> {
    let original_count = adjacency.len();
    let mut original_to_level = (0..original_count).collect::<Vec<_>>();
    let mut completed_levels = 0_u32;
    for level in 0..config.max_levels {
        budget.check_deadline()?;
        let partition = local_move(&adjacency, config, u64::from(level), budget)?;
        completed_levels = completed_levels.saturating_add(1);
        for current in &mut original_to_level {
            *current = partition[*current];
        }
        let community_count = partition
            .iter()
            .copied()
            .max()
            .map_or(0, |maximum| maximum.saturating_add(1));
        if community_count == adjacency.len() || community_count <= 1 {
            break;
        }
        adjacency = aggregate(&adjacency, &partition, community_count);
    }
    Ok((canonicalize_original(original_to_level)?, completed_levels))
}

fn local_move(
    adjacency: &[BTreeMap<usize, f64>],
    config: &CommunityConfig,
    level: u64,
    budget: &mut ResourceBudget,
) -> Result<Vec<usize>> {
    let count = adjacency.len();
    let degrees = adjacency
        .iter()
        .map(|neighbors| neighbors.values().sum::<f64>())
        .collect::<Vec<_>>();
    let total_weight = degrees.iter().sum::<f64>();
    if total_weight <= f64::EPSILON {
        return Ok((0..count).collect());
    }
    let mut communities = (0..count).collect::<Vec<_>>();
    let mut community_totals = degrees.clone();
    for pass in 0..config.max_local_passes {
        budget.check_deadline()?;
        let salt = level.rotate_left(17) ^ u64::from(pass).rotate_left(33);
        let mut moved = false;
        for vertex in stable_order(count, config.seed, salt) {
            let degree = degrees[vertex];
            if degree <= f64::EPSILON {
                continue;
            }
            let current = communities[vertex];
            let mut weights = BTreeMap::<usize, f64>::new();
            for (neighbor, weight) in &adjacency[vertex] {
                *weights.entry(communities[*neighbor]).or_default() += *weight;
            }
            community_totals[current] -= degree;
            let current_score = candidate_score(
                weights.get(&current).copied().unwrap_or(0.0),
                degree,
                community_totals[current],
                total_weight,
                config.resolution,
            );
            let mut best = current;
            let mut best_score = current_score;
            for (candidate, weight) in weights {
                let score = candidate_score(
                    weight,
                    degree,
                    community_totals[candidate],
                    total_weight,
                    config.resolution,
                );
                if score > best_score + config.tolerance
                    || ((score - best_score).abs() <= config.tolerance && candidate < best)
                {
                    best = candidate;
                    best_score = score;
                }
            }
            communities[vertex] = best;
            community_totals[best] += degree;
            moved |= best != current;
        }
        if !moved {
            break;
        }
    }
    Ok(canonicalize_level(&communities))
}

fn candidate_score(
    incident_weight: f64,
    vertex_degree: f64,
    community_total: f64,
    total_weight: f64,
    resolution: f64,
) -> f64 {
    incident_weight - resolution * vertex_degree * community_total / total_weight
}

fn aggregate(
    adjacency: &[BTreeMap<usize, f64>],
    partition: &[usize],
    count: usize,
) -> Vec<BTreeMap<usize, f64>> {
    let mut output = vec![BTreeMap::new(); count];
    for (source, neighbors) in adjacency.iter().enumerate() {
        let source_community = partition[source];
        for (destination, weight) in neighbors {
            *output[source_community]
                .entry(partition[*destination])
                .or_default() += *weight;
        }
    }
    output
}

fn refine_connected(
    graph: &GraphProjection,
    partition: &[usize],
    budget: &mut ResourceBudget,
) -> Result<Vec<usize>> {
    let mut refined = vec![usize::MAX; partition.len()];
    let mut queue = VecDeque::new();
    for start in 0..partition.len() {
        if refined[start] != usize::MAX {
            continue;
        }
        budget.check_deadline()?;
        let label = start;
        let community = partition[start];
        refined[start] = label;
        queue.push_back(start);
        while let Some(vertex) = queue.pop_front() {
            for neighbor in undirected_neighbors(graph, ordinal(vertex)?)? {
                let neighbor = neighbor as usize;
                if partition[neighbor] == community && refined[neighbor] == usize::MAX {
                    refined[neighbor] = label;
                    queue.push_back(neighbor);
                }
            }
        }
    }
    canonicalize_original(refined)
}

fn canonicalize_level(partition: &[usize]) -> Vec<usize> {
    let mut labels = partition.to_vec();
    labels.sort_unstable();
    labels.dedup();
    let mapping = labels
        .into_iter()
        .enumerate()
        .map(|(next, old)| (old, next))
        .collect::<BTreeMap<_, _>>();
    partition.iter().map(|value| mapping[value]).collect()
}

fn canonicalize_original(partition: Vec<usize>) -> Result<Vec<usize>> {
    let mut minima = BTreeMap::<usize, usize>::new();
    for (vertex, community) in partition.iter().copied().enumerate() {
        minima
            .entry(community)
            .and_modify(|minimum| *minimum = (*minimum).min(vertex))
            .or_insert(vertex);
    }
    Ok(partition
        .into_iter()
        .map(|community| minima[&community])
        .collect())
}

fn memberships(partition: Vec<usize>) -> Result<Vec<Membership>> {
    partition
        .into_iter()
        .enumerate()
        .map(|(vertex, community)| {
            Ok(Membership {
                ordinal: ordinal(vertex)?,
                community: ordinal(community)?,
            })
        })
        .collect()
}
