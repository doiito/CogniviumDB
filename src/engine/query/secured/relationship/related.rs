//! Authority-only RELATED paths. Shared business identities are inspected
//! only after their Claim fields have been authorized in the original context.
use super::*;
use crate::engine::query_context::{
    DerivedRelationshipCandidate, MAXIMUM_DERIVED_RELATIONSHIP_BATCH,
};
use std::collections::{HashMap, VecDeque};

const LINK_FIELDS: &[&str] = &["object", "subject"];
const NODE_MEMORY_BYTES: usize = 2_048;
const FRONTIER_MEMORY_BYTES: usize = 256;
const SET_ENTRY_MEMORY_BYTES: usize = 128;

struct Node {
    ordinal: usize,
    target: ObjectLabelTarget,
    system_from: u64,
    identities: Vec<String>,
}

#[allow(clippy::too_many_arguments)]
pub(super) fn execute_related(
    database: &Database,
    context: &mut SecurityQueryContext,
    tenant: &str,
    query: &BoundQuery,
    authorization: &QueryAuthorizationPlan,
    started: Instant,
    deadline: Duration,
    limits: QueryExecutionLimits,
) -> Result<QueryExecution> {
    let relation = query
        .relationship
        .as_ref()
        .ok_or_else(|| Error::InvalidInput("governed related plan is missing".into()))?;
    if query.entity != EntityKind::Claim
        || relation.entity != EntityKind::Claim
        || relation.kind != RelationshipKind::Related
        || relation.min_hops != 1
        || !(1..=8).contains(&relation.max_hops)
    {
        return Err(Error::InvalidInput(
            "governed related shape is not enabled".into(),
        ));
    }
    let (source_requirement, target_requirement) = requirements(query, authorization)?;
    let source_fields = source_requirement
        .fields()
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>();
    let target_fields = target_requirement
        .fields()
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>();
    let claim_count = {
        let state = database.state.read().map_err(lock_error)?;
        if state.commit_seq < query.snapshot {
            return Err(candidate_changed());
        }
        state.knowledge.claim_versions.len()
    };
    let _batch_owner = context.reserve_governed_query_scratch(
        CANDIDATE_BATCH
            * (std::mem::size_of::<(usize, CandidateIdentity)>() + MAX_CANDIDATE_ID_BYTES)
            + MAXIMUM_DERIVED_RELATIONSHIP_BATCH
                * (std::mem::size_of::<usize>()
                    + std::mem::size_of::<DerivedRelationshipCandidate<'_>>()
                    + std::mem::size_of::<ObjectLabelTarget>()
                    + MAX_CANDIDATE_ID_BYTES
                    + std::mem::size_of::<bool>()),
    )?;
    let mut nodes = Vec::new();
    let mut nodes_owner = context.reserve_governed_query_scratch(0)?;
    let mut scanned_rows = 0_usize;
    for start in (0..claim_count).step_by(CANDIDATE_BATCH) {
        query_deadline(started, deadline)?;
        let candidates = candidate_batch(
            database,
            tenant,
            query,
            start,
            claim_count.min(start.saturating_add(CANDIDATE_BATCH)),
        )?;
        let targets = candidate_targets(&candidates)?;
        let decisions =
            database.decide_query_object_fields_batch(context, &targets, LINK_FIELDS)?;
        for ((ordinal, identity), allowed) in candidates.into_iter().zip(decisions) {
            query_deadline(started, deadline)?;
            if !allowed {
                continue;
            }
            consume_query_scan(&mut scanned_rows, limits.max_scan_rows)?;
            let eligible = {
                let state = database.state.read().map_err(lock_error)?;
                let claim = state
                    .knowledge
                    .claim_versions
                    .get(ordinal)
                    .ok_or_else(candidate_changed)?;
                if !claim_identity_matches(claim, tenant, &identity, query) {
                    return Err(candidate_changed());
                }
                if claim.subject.len() > MAX_CANDIDATE_ID_BYTES
                    || claim
                        .object
                        .resource_id()
                        .is_some_and(|object| object.len() > MAX_CANDIDATE_ID_BYTES)
                {
                    return Err(Error::Forbidden);
                }
                claim.visible_at(query.snapshot, query.valid_time)
            };
            if !eligible {
                continue;
            }
            if nodes.len() >= limits.max_join_build_rows {
                return Err(query_budget_exceeded());
            }
            context.grow_governed_query_scratch(&mut nodes_owner, NODE_MEMORY_BYTES)?;
            let identities = {
                let state = database.state.read().map_err(lock_error)?;
                let claim = state
                    .knowledge
                    .claim_versions
                    .get(ordinal)
                    .ok_or_else(candidate_changed)?;
                if !claim_identity_matches(claim, tenant, &identity, query)
                    || !claim.visible_at(query.snapshot, query.valid_time)
                {
                    return Err(candidate_changed());
                }
                let mut identities = claim_relationship_identities(claim);
                identities.retain(|identity| !identity.is_empty());
                identities
            };
            nodes.push(Node {
                ordinal,
                target: identity.target,
                system_from: identity.system_from,
                identities,
            });
        }
    }
    let mut by_identity = HashMap::<&str, Vec<usize>>::new();
    for (index, node) in nodes.iter().enumerate() {
        for identity in &node.identities {
            by_identity
                .entry(identity.as_str())
                .or_default()
                .push(index);
        }
    }
    let mut collector = result_memory::QueryRowCollector::new(
        query,
        limits.max_sort_rows,
        &database.query_result_memory,
    )?;
    let mut expanded_edges = 0_usize;
    let mut path_frontier_rows = 0_usize;
    let mut authorized_edges = 0_usize;
    let mut source_decisions = Vec::new();
    source_decisions
        .try_reserve_exact(nodes.len())
        .map_err(|_| Error::Backpressure {
            code: "SECURITY_QUERY_BUDGET".into(),
            message: "related source decision allocation failed".into(),
        })?;
    for source_batch in nodes.chunks(CANDIDATE_BATCH) {
        let mut targets = Vec::new();
        targets
            .try_reserve_exact(source_batch.len())
            .map_err(|_| Error::Backpressure {
                code: "SECURITY_QUERY_BUDGET".into(),
                message: "related source target allocation failed".into(),
            })?;
        targets.extend(source_batch.iter().map(|node| node.target.clone()));
        source_decisions.extend(decide_targets(
            database,
            context,
            source_requirement,
            &source_fields,
            &targets,
        )?);
    }
    for (start_index, source_allowed) in source_decisions.into_iter().enumerate() {
        query_deadline(started, deadline)?;
        let start_node = &nodes[start_index];
        if !source_allowed {
            continue;
        }
        {
            let state = database.state.read().map_err(lock_error)?;
            let start_claim = checked_claim(&state, tenant, query, start_node)?;
            if !query
                .predicates
                .iter()
                .filter(|predicate| predicate.alias == query.primary_alias)
                .all(|predicate| claim_predicate_matches(start_claim, predicate))
            {
                continue;
            }
        }
        path_frontier_rows = path_frontier_rows
            .checked_add(1)
            .ok_or_else(query_budget_exceeded)?;
        if path_frontier_rows > limits.max_path_frontier {
            return Err(query_budget_exceeded());
        }
        let mut path_owner = context.reserve_governed_query_scratch(FRONTIER_MEMORY_BYTES)?;
        let mut queue = VecDeque::from([(start_index, 0_u8)]);
        let mut visits = related_visits::Visits::new(start_index, relation.max_hops)?;
        while let Some((current_index, depth)) = queue.pop_front() {
            query_deadline(started, deadline)?;
            if depth >= relation.max_hops {
                continue;
            }
            let next_depth = depth + 1;
            let current_node = &nodes[current_index];
            let postings = match current_node.identities.as_slice() {
                [] => [None, None],
                [one] => [Some(one), None],
                [one, two] => [Some(one), Some(two)],
                _ => return Err(candidate_changed()),
            }
            .map(|id| {
                id.and_then(|key| by_identity.get(key.as_str()))
                    .map(Vec::as_slice)
            });
            let mut neighbors_owner = context.reserve_governed_query_scratch(0)?;
            let mut batches = related_postings::Neighbors::new(current_index, postings).admit(
                &mut expanded_edges,
                limits.max_expanded_edges,
                || {
                    context
                        .grow_governed_query_scratch(&mut neighbors_owner, SET_ENTRY_MEMORY_BYTES)
                },
            )?;
            while let Some(neighbor_batch) = batches.next_batch() {
                let mut edge_candidates = Vec::new();
                edge_candidates
                    .try_reserve_exact(neighbor_batch.len())
                    .map_err(|_| Error::Backpressure {
                        code: "SECURITY_QUERY_BUDGET".into(),
                        message: "related edge batch allocation failed".into(),
                    })?;
                edge_candidates.extend(neighbor_batch.iter().map(|neighbor_index| {
                    let neighbor_node = &nodes[*neighbor_index];
                    DerivedRelationshipCandidate {
                        kind: relation.kind,
                        source: &current_node.target,
                        source_from: current_node.system_from,
                        target: &neighbor_node.target,
                        target_from: neighbor_node.system_from,
                    }
                }));
                let edge_decisions =
                    context.decide_derived_relationships(database, &edge_candidates)?;
                let mut emissions = Vec::new();
                emissions
                    .try_reserve_exact(neighbor_batch.len())
                    .map_err(|_| Error::Backpressure {
                        code: "SECURITY_QUERY_BUDGET".into(),
                        message: "related emission batch allocation failed".into(),
                    })?;
                for (neighbor_index, relationship_allowed) in
                    neighbor_batch.iter().copied().zip(edge_decisions)
                {
                    query_deadline(started, deadline)?;
                    if !relationship_allowed {
                        continue;
                    }
                    let neighbor_node = &nodes[neighbor_index];
                    {
                        let state = database.state.read().map_err(lock_error)?;
                        let current = checked_claim(&state, tenant, query, current_node)?;
                        let neighbor = checked_claim(&state, tenant, query, neighbor_node)?;
                        if !claims_share_identity(current, neighbor) {
                            return Err(candidate_changed());
                        }
                    }
                    authorized_edges = authorized_edges
                        .checked_add(1)
                        .ok_or_else(query_budget_exceeded)?;
                    let step = visits.record(neighbor_index, next_depth, |step| {
                        if step.emit {
                            context.grow_governed_query_scratch(
                                &mut path_owner,
                                SET_ENTRY_MEMORY_BYTES,
                            )?;
                        }
                        if step.enqueue {
                            consume_query_scan(&mut path_frontier_rows, limits.max_path_frontier)?;
                            context.grow_governed_query_scratch(
                                &mut path_owner,
                                FRONTIER_MEMORY_BYTES,
                            )?;
                        }
                        Ok(())
                    })?;
                    if step.emit {
                        emissions.push(neighbor_index);
                    }
                    if step.enqueue {
                        queue.push_back((neighbor_index, next_depth));
                    }
                }
                if emissions.is_empty() {
                    continue;
                }
                let mut targets = Vec::new();
                targets
                    .try_reserve_exact(emissions.len())
                    .map_err(|_| Error::Backpressure {
                        code: "SECURITY_QUERY_BUDGET".into(),
                        message: "related target batch allocation failed".into(),
                    })?;
                targets.extend(emissions.iter().map(|index| nodes[*index].target.clone()));
                let target_decisions = decide_targets(
                    database,
                    context,
                    target_requirement,
                    &target_fields,
                    &targets,
                )?;
                for (neighbor_index, target_allowed) in emissions.into_iter().zip(target_decisions)
                {
                    if !target_allowed {
                        continue;
                    }
                    let neighbor_node = &nodes[neighbor_index];
                    let state = database.state.read().map_err(lock_error)?;
                    let start_claim = checked_claim(&state, tenant, query, start_node)?;
                    let current_claim = checked_claim(&state, tenant, query, current_node)?;
                    let neighbor_claim = checked_claim(&state, tenant, query, neighbor_node)?;
                    if !claims_share_identity(current_claim, neighbor_claim) {
                        return Err(candidate_changed());
                    }
                    if !query
                        .predicates
                        .iter()
                        .filter(|predicate| predicate.alias == query.primary_alias)
                        .all(|predicate| claim_predicate_matches(start_claim, predicate))
                    {
                        return Err(candidate_changed());
                    }
                    if query
                        .predicates
                        .iter()
                        .filter(|predicate| predicate.alias == relation.alias)
                        .all(|predicate| claim_predicate_matches(neighbor_claim, predicate))
                    {
                        if query.aggregate_count {
                            collector.increment_count()?;
                        } else {
                            let logical_id = format!(
                                "{}\0{:03}\0{}",
                                start_claim.id, next_depth, neighbor_claim.id
                            );
                            collector.push_pair(
                                &logical_id,
                                start_claim,
                                neighbor_claim,
                                || project_claim_pair_row(start_claim, neighbor_claim, query),
                            )?;
                        }
                    }
                }
            }
        }
    }
    let (rows, result_memory) = collector.finish()?;
    let (rows, sort_rows) = finalize_query_rows(rows, query, limits.max_sort_rows)?;
    Ok(QueryExecution {
        rows,
        result_memory,
        scanned_rows: authorized_edges,
        join_build_rows: 0,
        join_probe_rows: 0,
        path_frontier_rows: 0,
        expanded_edges: 0,
        sort_rows,
        actual_access_operator: Some(PhysicalOperator::RelationshipEndpointLookup),
        candidate_rows: None,
        candidate_rows_by_path: Vec::new(),
        degraded: false,
        degradation_reason: None,
    })
}

fn checked_claim<'a>(
    state: &'a State,
    tenant: &str,
    query: &BoundQuery,
    node: &Node,
) -> Result<&'a Claim> {
    let claim = state
        .knowledge
        .claim_versions
        .get(node.ordinal)
        .ok_or_else(candidate_changed)?;
    if claim.tenant_id != tenant
        || claim.id != node.target.id
        || claim.system_from != node.system_from
        || !claim.visible_at(query.snapshot, query.valid_time)
        || !node_identities_match(claim, &node.identities)
    {
        return Err(candidate_changed());
    }
    Ok(claim)
}

fn node_identities_match(claim: &Claim, stored: &[String]) -> bool {
    let subject = (!claim.subject.is_empty()).then_some(claim.subject.as_str());
    let object = claim.object.resource_id().filter(|id| !id.is_empty());
    match (subject, object) {
        (None, None) => stored.is_empty(),
        (Some(subject), Some(object)) if subject != object => {
            stored.len() == 2
                && stored.iter().any(|id| id == subject)
                && stored.iter().any(|id| id == object)
        }
        (Some(identity), _) | (None, Some(identity)) => stored.len() == 1 && stored[0] == identity,
    }
}

fn claims_share_identity(left: &Claim, right: &Claim) -> bool {
    let left_object = left.object.resource_id();
    let right_object = right.object.resource_id();
    [Some(left.subject.as_str()), left_object]
        .into_iter()
        .flatten()
        .filter(|identity| !identity.is_empty())
        .any(|identity| {
            identity == right.subject
                || right_object.is_some_and(|other| !other.is_empty() && identity == other)
        })
}
