use std::collections::{BTreeMap, BTreeSet};

use cognivium_common::{ResourceBudget, Result, StableError};
use cognivium_types::ResourceId;

use crate::config::GraphConfig;
use crate::model::{BaseData, EdgeDocument, EdgeKey, OverlayData, VertexKey};

#[cfg(test)]
mod tests;

type Frontier<'a> = BTreeMap<&'a EdgeKey, &'a EdgeDocument>;

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct TraversalReport {
    pub ranked: Vec<(ResourceId, f32)>,
    pub adjacency_visits: u64,
    pub reached_hops: u8,
}

pub(crate) struct TraversalRequest<'a> {
    pub tenant: &'a str,
    pub seeds: &'a [ResourceId],
    pub relationship_types: &'a BTreeSet<String>,
    pub max_hops: u8,
    pub limit: usize,
    pub valid_at: i64,
}

pub(crate) fn traverse(
    base: &BaseData,
    overlay: &OverlayData,
    config: &GraphConfig,
    request: TraversalRequest<'_>,
    budget: &mut ResourceBudget,
) -> Result<TraversalReport> {
    budget.check_deadline()?;
    if request.seeds.len() > usize::try_from(config.max_query_seeds).unwrap_or(usize::MAX)
        || request.max_hops > config.max_query_hops
    {
        return Err(StableError::new(
            "GRAPH_QUERY_LIMIT",
            "graph seed or hop limit exceeds provider configuration",
        ));
    }
    if request.limit == 0 || request.max_hops == 0 || request.seeds.is_empty() {
        return Ok(TraversalReport {
            ranked: Vec::new(),
            adjacency_visits: 0,
            reached_hops: 0,
        });
    }

    let mut frontier = seed_frontier(base, overlay, &request);
    let mut visited: BTreeSet<_> = frontier.keys().copied().collect();
    let mut ranked = Vec::new();
    let candidate_allowance = budget.remaining_candidates();
    let fail_on_candidate_overflow = request.limit > candidate_allowance;
    let mut meter = AccessMeter::default();
    let mut reached_hops = 0;

    for hop in 1..=request.max_hops {
        if frontier.is_empty() || ranked.len() >= request.limit {
            break;
        }
        let remaining = request.limit - ranked.len();
        let mut selected = Frontier::new();
        let mut endpoints = BTreeSet::<&VertexKey>::new();
        for document in frontier.values() {
            meter.record(32, budget)?;
            endpoints.extend(document.endpoints());
        }
        for endpoint in endpoints {
            for ordinal in base
                .topology
                .outgoing(endpoint)
                .iter()
                .chain(base.topology.incoming(endpoint))
            {
                meter.record(4, budget)?;
                let edge = base
                    .topology
                    .edge(*ordinal)
                    .ok_or_else(|| corrupt("base adjacency edge is missing"))?;
                if overlay.changes.contains_key(&edge.id) {
                    continue;
                }
                offer(
                    &edge.id,
                    base.documents.get(&edge.id),
                    &visited,
                    &mut selected,
                    &ranked,
                    remaining,
                    candidate_allowance,
                    fail_on_candidate_overflow,
                    request.relationship_types,
                    request.valid_at,
                )?;
            }
            for edge in overlay
                .outgoing
                .get(endpoint)
                .into_iter()
                .flatten()
                .chain(overlay.incoming.get(endpoint).into_iter().flatten())
            {
                meter.record(4, budget)?;
                offer(
                    edge,
                    overlay.changes.get(edge).and_then(Option::as_ref),
                    &visited,
                    &mut selected,
                    &ranked,
                    remaining,
                    candidate_allowance,
                    fail_on_candidate_overflow,
                    request.relationship_types,
                    request.valid_at,
                )?;
            }
        }
        if selected.is_empty() {
            break;
        }
        reached_hops = hop;
        let score = 1.0 / f32::from(hop);
        for edge in selected.keys() {
            ranked.push((
                ResourceId::parse(edge.id.clone())
                    .map_err(|_| corrupt("stored edge ID is invalid"))?,
                score,
            ));
        }
        if ranked.len() >= request.limit {
            break;
        }
        visited.extend(selected.keys().copied());
        frontier = selected;
    }
    meter.finish(budget)?;
    Ok(TraversalReport {
        ranked,
        adjacency_visits: meter.visits,
        reached_hops,
    })
}

fn seed_frontier<'a>(
    base: &'a BaseData,
    overlay: &'a OverlayData,
    request: &TraversalRequest<'_>,
) -> Frontier<'a> {
    let mut frontier = Frontier::new();
    let mut lookup = EdgeKey {
        tenant: request.tenant.to_owned(),
        id: String::new(),
    };
    for seed in request.seeds {
        lookup.id.clear();
        lookup.id.push_str(seed.as_str());
        // Borrow only from the pinned index or overlay, never from lookup.
        if let Some((key, document)) = overlay.current_entry(base, &lookup)
            && document.visible_at(request.valid_at)
        {
            frontier.insert(key, document);
        }
    }
    frontier
}

#[allow(clippy::too_many_arguments)]
fn offer<'a>(
    key: &'a EdgeKey,
    document: Option<&'a EdgeDocument>,
    visited: &BTreeSet<&EdgeKey>,
    selected: &mut Frontier<'a>,
    ranked: &[(ResourceId, f32)],
    remaining: usize,
    candidate_allowance: usize,
    fail_on_candidate_overflow: bool,
    relationship_types: &BTreeSet<String>,
    valid_at: i64,
) -> Result<()> {
    let Some(document) = document else {
        return Ok(());
    };
    if visited.contains(key)
        || !document.visible_at(valid_at)
        || !relationship_types.is_empty()
            && !relationship_types.contains(&document.relationship_type)
    {
        return Ok(());
    }
    if selected.insert(key, document).is_some() {
        return Ok(());
    }
    if fail_on_candidate_overflow
        && ranked.len().saturating_add(selected.len()) > candidate_allowance
    {
        return Err(StableError::new(
            "BUDGET_EXCEEDED",
            "candidate budget exceeded",
        ));
    }
    if !fail_on_candidate_overflow && selected.len() > remaining {
        selected.pop_last();
    }
    Ok(())
}

#[derive(Debug, Default)]
struct AccessMeter {
    visits: u64,
    pending_bytes: u64,
}

impl AccessMeter {
    fn record(&mut self, bytes: u64, budget: &mut ResourceBudget) -> Result<()> {
        self.visits = self.visits.saturating_add(1);
        self.pending_bytes = self.pending_bytes.saturating_add(bytes);
        if self.visits.is_multiple_of(256) {
            self.flush(budget)?;
        }
        Ok(())
    }

    fn finish(&mut self, budget: &mut ResourceBudget) -> Result<()> {
        self.flush(budget)?;
        budget.check_deadline()
    }

    fn flush(&mut self, budget: &mut ResourceBudget) -> Result<()> {
        if self.pending_bytes > 0 {
            budget.consume_io(self.pending_bytes)?;
            self.pending_bytes = 0;
        } else {
            budget.check_deadline()?;
        }
        Ok(())
    }
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_INDEX_CORRUPT", message)
}
