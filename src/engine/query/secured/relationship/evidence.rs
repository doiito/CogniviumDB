//! Authority-only Claim→Evidence traversal through Claim-owned WAL links.
use super::*;
use crate::engine::query_context::{
    DerivedRelationshipCandidate, MAXIMUM_DERIVED_RELATIONSHIP_BATCH,
};

struct EvidenceCandidate {
    target: ObjectLabelTarget,
    commit: u64,
}

#[allow(clippy::too_many_arguments)]
pub(super) fn execute_evidence(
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
        .ok_or_else(|| Error::InvalidInput("governed evidence plan is missing".into()))?;
    if query.entity != EntityKind::Claim
        || relation.entity != EntityKind::Evidence
        || relation.kind != RelationshipKind::EvidencedBy
        || relation.min_hops != 1
        || relation.max_hops != 1
    {
        return Err(Error::InvalidInput(
            "governed evidence shape is not enabled".into(),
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
                * (std::mem::size_of::<EvidenceCandidate>()
                    + std::mem::size_of::<ObjectLabelTarget>()
                    + 2 * MAX_CANDIDATE_ID_BYTES
                    + std::mem::size_of::<usize>()
                    + std::mem::size_of::<DerivedRelationshipCandidate<'_>>()
                    + 2 * std::mem::size_of::<bool>()),
    )?;
    let mut collector = result_memory::QueryRowCollector::new(
        query,
        limits.max_sort_rows,
        &database.query_result_memory,
    )?;
    let mut scanned_rows = 0_usize;
    let mut join_probe_rows = 0_usize;
    let mut authorized_edges = 0_usize;
    for start in (0..claim_count).step_by(CANDIDATE_BATCH) {
        query_deadline(started, deadline)?;
        let candidates = candidate_batch(
            database,
            tenant,
            query,
            start,
            claim_count.min(start.saturating_add(CANDIDATE_BATCH)),
        )?;
        let decisions = decide_candidate_targets(
            database,
            context,
            source_requirement,
            &source_fields,
            &candidates,
        )?;
        for ((ordinal, identity), allowed) in candidates.into_iter().zip(decisions) {
            query_deadline(started, deadline)?;
            if !allowed {
                continue;
            }
            consume_query_scan(&mut scanned_rows, limits.max_scan_rows)?;
            let links_len = {
                let state = database.state.read().map_err(lock_error)?;
                let claim = state
                    .knowledge
                    .claim_versions
                    .get(ordinal)
                    .ok_or_else(candidate_changed)?;
                if !claim_identity_matches(claim, tenant, &identity, query) {
                    return Err(candidate_changed());
                }
                if !claim.visible_at(query.snapshot, query.valid_time)
                    || !query
                        .predicates
                        .iter()
                        .filter(|predicate| predicate.alias == query.primary_alias)
                        .all(|predicate| claim_predicate_matches(claim, predicate))
                {
                    continue;
                }
                if claim
                    .evidence_ids
                    .iter()
                    .any(|id| id.len() > MAX_CANDIDATE_ID_BYTES)
                {
                    return Err(Error::Forbidden);
                }
                claim.evidence_ids.len()
            };
            if links_len > limits.max_expanded_edges {
                return Err(query_budget_exceeded());
            }
            let bytes = links_len
                .checked_mul(MAX_CANDIDATE_ID_BYTES + std::mem::size_of::<String>())
                .ok_or_else(query_budget_exceeded)?;
            let _links_owner = context.reserve_governed_query_scratch(bytes)?;
            let mut links = {
                let state = database.state.read().map_err(lock_error)?;
                let claim = state
                    .knowledge
                    .claim_versions
                    .get(ordinal)
                    .ok_or_else(candidate_changed)?;
                if !claim_identity_matches(claim, tenant, &identity, query)
                    || claim.evidence_ids.len() != links_len
                {
                    return Err(candidate_changed());
                }
                claim.evidence_ids.clone()
            };
            links.sort();
            links.dedup();
            for link_batch in links.chunks(MAXIMUM_DERIVED_RELATIONSHIP_BATCH) {
                let mut evidence_candidates = Vec::new();
                evidence_candidates
                    .try_reserve_exact(link_batch.len())
                    .map_err(|_| Error::Backpressure {
                        code: "SECURITY_QUERY_BUDGET".into(),
                        message: "evidence target batch allocation failed".into(),
                    })?;
                for link in link_batch {
                    query_deadline(started, deadline)?;
                    consume_query_scan(&mut join_probe_rows, limits.max_expanded_edges)?;
                    let evidence_commit = {
                        let state = database.state.read().map_err(lock_error)?;
                        match state.knowledge.evidence.get(link) {
                            Some(evidence)
                                if evidence.tenant_id == tenant
                                    && evidence.id == *link
                                    && evidence.commit_seq <= query.snapshot =>
                            {
                                evidence.commit_seq
                            }
                            _ => continue,
                        }
                    };
                    evidence_candidates.push(EvidenceCandidate {
                        target: ObjectLabelTarget {
                            kind: ObjectKind::Evidence,
                            id: link.clone(),
                        },
                        commit: evidence_commit,
                    });
                }
                if evidence_candidates.is_empty() {
                    continue;
                }
                let mut targets = Vec::new();
                targets
                    .try_reserve_exact(evidence_candidates.len())
                    .map_err(|_| Error::Backpressure {
                        code: "SECURITY_QUERY_BUDGET".into(),
                        message: "evidence authorization target allocation failed".into(),
                    })?;
                targets.extend(
                    evidence_candidates
                        .iter()
                        .map(|candidate| candidate.target.clone()),
                );
                let target_decisions = decide_targets(
                    database,
                    context,
                    target_requirement,
                    &target_fields,
                    &targets,
                )?;
                let mut eligible = Vec::new();
                eligible
                    .try_reserve_exact(evidence_candidates.len())
                    .map_err(|_| Error::Backpressure {
                        code: "SECURITY_QUERY_BUDGET".into(),
                        message: "evidence edge index allocation failed".into(),
                    })?;
                for (index, allowed) in target_decisions.into_iter().enumerate() {
                    if !allowed {
                        continue;
                    }
                    consume_query_scan(&mut scanned_rows, limits.max_scan_rows)?;
                    eligible.push(index);
                }
                if eligible.is_empty() {
                    continue;
                }
                let mut edge_candidates = Vec::new();
                edge_candidates
                    .try_reserve_exact(eligible.len())
                    .map_err(|_| Error::Backpressure {
                        code: "SECURITY_QUERY_BUDGET".into(),
                        message: "evidence edge batch allocation failed".into(),
                    })?;
                edge_candidates.extend(eligible.iter().map(|index| {
                    let candidate = &evidence_candidates[*index];
                    DerivedRelationshipCandidate {
                        kind: relation.kind,
                        source: &identity.target,
                        source_from: identity.system_from,
                        target: &candidate.target,
                        target_from: candidate.commit,
                    }
                }));
                let edge_decisions =
                    context.decide_derived_relationships(database, &edge_candidates)?;
                // This owner precedes all ID/backing allocation and remains
                // live through the complete bounded read and projection.
                let _read_ids_owner = context.reserve_governed_query_scratch(
                    eligible
                        .len()
                        .checked_mul(MAX_CANDIDATE_ID_BYTES + std::mem::size_of::<String>() + 64)
                        .ok_or_else(query_budget_exceeded)?,
                )?;
                let mut read_ids = Vec::new();
                read_ids
                    .try_reserve_exact(eligible.len())
                    .map_err(|_| query_budget_exceeded())?;
                // Reuse the paid eligible backing for the allowed index list.
                let mut edge_ordinal = 0;
                eligible.retain(|index| {
                    let allowed = edge_decisions[edge_ordinal];
                    edge_ordinal += 1;
                    if allowed {
                        read_ids.push(evidence_candidates[*index].target.id.clone());
                    }
                    allowed
                });
                if read_ids.is_empty() {
                    continue;
                }
                let operation_deadline = Deadline::at(
                    started
                        .checked_add(deadline)
                        .ok_or_else(query_budget_exceeded)?,
                );
                context.visit_governed_evidence(
                    database,
                    tenant,
                    &read_ids,
                    operation_deadline,
                    &mut |slot, evidence| {
                        query_deadline(started, deadline)?;
                        let candidate = &evidence_candidates[eligible[slot]];
                        let link = &candidate.target.id;
                        let evidence = evidence.ok_or_else(candidate_changed)?;
                        if !evidence_identity_matches(
                            evidence,
                            tenant,
                            link,
                            candidate.commit,
                            query,
                        ) {
                            return Err(candidate_changed());
                        }
                        if !query
                            .predicates
                            .iter()
                            .filter(|predicate| predicate.alias == relation.alias)
                            .all(|predicate| evidence_predicate_matches(evidence, predicate))
                        {
                            return Ok(true);
                        }
                        // The provider has returned: no physical I/O runs under
                        // this guard. Claim body is still authorized separately.
                        let state = database.state.read().map_err(lock_error)?;
                        let claim = state
                            .knowledge
                            .claim_versions
                            .get(ordinal)
                            .ok_or_else(candidate_changed)?;
                        if !claim_identity_matches(claim, tenant, &identity, query)
                            || !claim.visible_at(query.snapshot, query.valid_time)
                            || !claim.evidence_ids.contains(link)
                            || !query
                                .predicates
                                .iter()
                                .filter(|predicate| predicate.alias == query.primary_alias)
                                .all(|predicate| claim_predicate_matches(claim, predicate))
                        {
                            return Err(candidate_changed());
                        }
                        authorized_edges = authorized_edges
                            .checked_add(1)
                            .ok_or_else(query_budget_exceeded)?;
                        if query.aggregate_count {
                            collector.increment_count()?;
                        } else {
                            let logical_id = format!("{}\0{}", claim.id, evidence.id);
                            collector.push_pair(&logical_id, claim, evidence, || {
                                project_evidence_row(claim, evidence, query)
                            })?;
                        }
                        Ok(true)
                    },
                )?;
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

fn evidence_identity_matches(
    evidence: &Evidence,
    tenant: &str,
    id: &str,
    commit: u64,
    query: &BoundQuery,
) -> bool {
    evidence.tenant_id == tenant
        && evidence.id == id
        && evidence.commit_seq == commit
        && evidence.commit_seq <= query.snapshot
}
