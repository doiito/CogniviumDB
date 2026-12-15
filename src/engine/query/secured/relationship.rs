//! Authority-only SUBJECT/OBJECT execution. Both endpoints are authorized
//! before their linking or projected business fields are read.
use super::*;
use crate::engine::query_context::{
    DerivedRelationshipCandidate, MAXIMUM_DERIVED_RELATIONSHIP_BATCH,
};
use cognivium_common::MemoryReservation;
use cognivium_query::{
    QueryAuthorizationPlan, QueryAuthorizationTarget, QueryRelationshipDirection,
};
mod evidence;
mod related;

#[derive(Clone)]
struct TargetCandidate {
    ordinal: usize,
    target: ObjectLabelTarget,
    system_from: u64,
}

struct TargetTable {
    by_identity: HashMap<String, Vec<TargetCandidate>>,
    scanned_rows: usize,
    _owner: MemoryReservation,
}

struct JoinedCandidate {
    claim_ordinal: usize,
    source: CandidateIdentity,
    target: TargetCandidate,
    link: String,
}

#[allow(clippy::too_many_arguments)]
pub(super) fn execute_relationship(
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
        .ok_or_else(|| Error::InvalidInput("governed relationship plan is missing".into()))?;
    if relation.kind == RelationshipKind::EvidencedBy {
        return evidence::execute_evidence(
            database,
            context,
            tenant,
            query,
            authorization,
            started,
            deadline,
            limits,
        );
    }
    if relation.kind == RelationshipKind::Related {
        return related::execute_related(
            database,
            context,
            tenant,
            query,
            authorization,
            started,
            deadline,
            limits,
        );
    }
    if query.entity != EntityKind::Claim
        || relation.entity != EntityKind::Resource
        || !matches!(
            relation.kind,
            RelationshipKind::Subject | RelationshipKind::Object
        )
        || relation.min_hops != 1
        || relation.max_hops != 1
    {
        return Err(Error::InvalidInput(
            "governed relationship shape is not enabled".into(),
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
    let (claim_count, resource_count) = {
        let state = database.state.read().map_err(lock_error)?;
        if state.commit_seq < query.snapshot {
            return Err(candidate_changed());
        }
        (
            state.knowledge.claim_versions.len(),
            state.resource.resource_versions.len(),
        )
    };
    let _batch_owner = context.reserve_governed_query_scratch(
        CANDIDATE_BATCH
            * (std::mem::size_of::<(usize, CandidateIdentity)>() + MAX_CANDIDATE_ID_BYTES)
            + MAXIMUM_DERIVED_RELATIONSHIP_BATCH
                * (std::mem::size_of::<JoinedCandidate>()
                    + 3 * MAX_CANDIDATE_ID_BYTES
                    + std::mem::size_of::<DerivedRelationshipCandidate<'_>>()
                    + std::mem::size_of::<bool>()),
    )?;
    let targets = build_targets(
        database,
        context,
        tenant,
        query,
        target_requirement,
        &target_fields,
        resource_count,
        started,
        deadline,
        limits,
    )?;
    let mut collector = result_memory::QueryRowCollector::new(
        query,
        limits.max_sort_rows,
        &database.query_result_memory,
    )?;
    let mut admitted_scan_rows = targets.scanned_rows;
    let mut authorized_edges = 0_usize;
    let mut join_probe_rows = 0_usize;
    let mut edge_batch = Vec::new();
    edge_batch
        .try_reserve_exact(MAXIMUM_DERIVED_RELATIONSHIP_BATCH)
        .map_err(|_| Error::Backpressure {
            code: "SECURITY_QUERY_BUDGET".into(),
            message: "relationship edge batch allocation failed".into(),
        })?;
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
        for ((claim_ordinal, identity), allowed) in candidates.into_iter().zip(decisions) {
            query_deadline(started, deadline)?;
            if !allowed {
                continue;
            }
            consume_query_scan(&mut admitted_scan_rows, limits.max_scan_rows)?;
            let _link_owner = context.reserve_governed_query_scratch(MAX_CANDIDATE_ID_BYTES)?;
            let link = {
                let state = database.state.read().map_err(lock_error)?;
                let claim = state
                    .knowledge
                    .claim_versions
                    .get(claim_ordinal)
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
                match relation.kind {
                    RelationshipKind::Subject => Some(claim.subject.clone()),
                    RelationshipKind::Object => claim.object.resource_id().map(str::to_owned),
                    _ => unreachable!("shape checked"),
                }
            };
            let Some(link) = link else { continue };
            validate_candidate_id(&link)?;
            let Some(matches) = targets.by_identity.get(&link) else {
                continue;
            };
            for target in matches {
                query_deadline(started, deadline)?;
                join_probe_rows = join_probe_rows
                    .checked_add(1)
                    .ok_or_else(query_budget_exceeded)?;
                if join_probe_rows > limits.max_expanded_edges {
                    return Err(query_budget_exceeded());
                }
                edge_batch.push(JoinedCandidate {
                    claim_ordinal,
                    source: CandidateIdentity {
                        target: identity.target.clone(),
                        system_from: identity.system_from,
                    },
                    target: target.clone(),
                    link: link.clone(),
                });
                if edge_batch.len() == MAXIMUM_DERIVED_RELATIONSHIP_BATCH {
                    authorize_joined_candidates(
                        database,
                        context,
                        tenant,
                        query,
                        relation.kind,
                        started,
                        deadline,
                        &edge_batch,
                        &mut collector,
                        &mut authorized_edges,
                    )?;
                    edge_batch.clear();
                }
            }
        }
    }
    if !edge_batch.is_empty() {
        authorize_joined_candidates(
            database,
            context,
            tenant,
            query,
            relation.kind,
            started,
            deadline,
            &edge_batch,
            &mut collector,
            &mut authorized_edges,
        )?;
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

#[allow(clippy::too_many_arguments)]
fn authorize_joined_candidates(
    database: &Database,
    context: &mut SecurityQueryContext,
    tenant: &str,
    query: &BoundQuery,
    kind: RelationshipKind,
    started: Instant,
    deadline: Duration,
    candidates: &[JoinedCandidate],
    collector: &mut result_memory::QueryRowCollector,
    authorized_edges: &mut usize,
) -> Result<()> {
    let mut edge_candidates = Vec::new();
    edge_candidates
        .try_reserve_exact(candidates.len())
        .map_err(|_| Error::Backpressure {
            code: "SECURITY_QUERY_BUDGET".into(),
            message: "relationship policy edge batch allocation failed".into(),
        })?;
    edge_candidates.extend(
        candidates
            .iter()
            .map(|candidate| DerivedRelationshipCandidate {
                kind,
                source: &candidate.source.target,
                source_from: candidate.source.system_from,
                target: &candidate.target.target,
                target_from: candidate.target.system_from,
            }),
    );
    let decisions = context.decide_derived_relationships(database, &edge_candidates)?;
    for (candidate, allowed) in candidates.iter().zip(decisions) {
        query_deadline(started, deadline)?;
        if !allowed {
            continue;
        }
        let state = database.state.read().map_err(lock_error)?;
        let claim = state
            .knowledge
            .claim_versions
            .get(candidate.claim_ordinal)
            .ok_or_else(candidate_changed)?;
        let resource = state
            .resource
            .resource_versions
            .get(candidate.target.ordinal)
            .ok_or_else(candidate_changed)?;
        if !claim_identity_matches(claim, tenant, &candidate.source, query)
            || !claim.visible_at(query.snapshot, query.valid_time)
            || !resource_identity_matches(resource, tenant, &candidate.target, query)
            || !resource_matches_link(resource, &candidate.link)
            || !query.predicates.iter().all(|predicate| {
                if predicate.alias == query.primary_alias {
                    claim_predicate_matches(claim, predicate)
                } else {
                    resource_predicate_matches(resource, predicate)
                }
            })
        {
            return Err(candidate_changed());
        }
        *authorized_edges = authorized_edges
            .checked_add(1)
            .ok_or_else(query_budget_exceeded)?;
        if query.aggregate_count {
            collector.increment_count()?;
        } else {
            let logical_id = format!("{}\0{}", claim.id, resource.id);
            collector.push_pair(&logical_id, claim, resource, || {
                project_relationship_row(claim, resource, query)
            })?;
        }
    }
    Ok(())
}

pub(super) fn requirements<'a>(
    query: &BoundQuery,
    authorization: &'a QueryAuthorizationPlan,
) -> Result<(&'a QueryAuthorizationTarget, &'a QueryAuthorizationTarget)> {
    let relation = query
        .relationship
        .as_ref()
        .ok_or_else(|| Error::InvalidInput("governed relationship plan is missing".into()))?;
    let manifest_relation = authorization.relationship().ok_or_else(|| {
        Error::InvalidInput("governed relationship authorization is missing".into())
    })?;
    if manifest_relation.kind() != relation.kind
        || manifest_relation.direction() != QueryRelationshipDirection::Outgoing
        || manifest_relation.source_alias() != query.primary_alias
        || manifest_relation.target_alias() != relation.alias
        || authorization.targets().len() != 2
    {
        return Err(Error::InvalidInput(
            "governed relationship authorization plan is inconsistent".into(),
        ));
    }
    let source = authorization
        .targets()
        .iter()
        .find(|target| target.alias() == query.primary_alias && target.entity() == query.entity);
    let target = authorization
        .targets()
        .iter()
        .find(|target| target.alias() == relation.alias && target.entity() == relation.entity);
    source
        .zip(target)
        .ok_or_else(|| Error::InvalidInput("governed relationship targets are missing".into()))
}

#[allow(clippy::too_many_arguments)]
fn build_targets(
    database: &Database,
    context: &mut SecurityQueryContext,
    tenant: &str,
    query: &BoundQuery,
    requirement: &QueryAuthorizationTarget,
    fields: &[&str],
    resource_count: usize,
    started: Instant,
    deadline: Duration,
    limits: QueryExecutionLimits,
) -> Result<TargetTable> {
    let mut table = HashMap::<String, Vec<TargetCandidate>>::new();
    let mut owner = context.reserve_governed_query_scratch(0)?;
    let mut scanned_rows = 0_usize;
    let mut build_rows = 0_usize;
    for start in (0..resource_count).step_by(CANDIDATE_BATCH) {
        query_deadline(started, deadline)?;
        let batch = resource_candidates(
            database,
            tenant,
            query,
            start,
            resource_count.min(start.saturating_add(CANDIDATE_BATCH)),
        )?;
        let decisions = decide_candidate_targets(database, context, requirement, fields, &batch)?;
        for ((ordinal, identity), allowed) in batch.into_iter().zip(decisions) {
            query_deadline(started, deadline)?;
            if !allowed {
                continue;
            }
            consume_query_scan(&mut scanned_rows, limits.max_scan_rows)?;
            let state = database.state.read().map_err(lock_error)?;
            let resource = state
                .resource
                .resource_versions
                .get(ordinal)
                .ok_or_else(candidate_changed)?;
            let candidate = TargetCandidate {
                ordinal,
                target: identity.target,
                system_from: identity.system_from,
            };
            if !resource_identity_matches(resource, tenant, &candidate, query) {
                return Err(candidate_changed());
            }
            if !query
                .predicates
                .iter()
                .filter(|predicate| {
                    query
                        .relationship
                        .as_ref()
                        .is_some_and(|relationship| predicate.alias == relationship.alias)
                })
                .all(|predicate| resource_predicate_matches(resource, predicate))
            {
                continue;
            }
            build_rows = build_rows
                .checked_add(1)
                .ok_or_else(query_budget_exceeded)?;
            if build_rows > limits.max_join_build_rows {
                return Err(query_budget_exceeded());
            }
            let canonical = match &resource.payload {
                ResourcePayload::Entity { canonical_id, .. } if canonical_id != &resource.id => {
                    validate_candidate_id(canonical_id)?;
                    Some(canonical_id.as_str())
                }
                _ => None,
            };
            context.grow_governed_query_scratch(&mut owner, 2048)?;
            for key in std::iter::once(resource.id.as_str()).chain(canonical) {
                table
                    .entry(key.to_owned())
                    .or_default()
                    .push(TargetCandidate {
                        ordinal: candidate.ordinal,
                        target: candidate.target.clone(),
                        system_from: candidate.system_from,
                    });
            }
        }
    }
    Ok(TargetTable {
        by_identity: table,
        scanned_rows,
        _owner: owner,
    })
}

fn resource_candidates(
    database: &Database,
    tenant: &str,
    query: &BoundQuery,
    start: usize,
    end: usize,
) -> Result<Vec<(usize, CandidateIdentity)>> {
    let state = database.state.read().map_err(lock_error)?;
    if state.commit_seq < query.snapshot {
        return Err(candidate_changed());
    }
    let mut candidates = Vec::with_capacity(end - start);
    for ordinal in start..end {
        let resource = state
            .resource
            .resource_versions
            .get(ordinal)
            .ok_or_else(candidate_changed)?;
        if resource.tenant_id != tenant
            || resource.system_from > query.snapshot
            || resource.system_to.is_some_and(|end| query.snapshot >= end)
            || resource.deleted
        {
            continue;
        }
        validate_candidate_id(&resource.id)?;
        candidates.push((
            ordinal,
            CandidateIdentity {
                target: ObjectLabelTarget::for_resource(&resource.id, &resource.payload),
                system_from: resource.system_from,
            },
        ));
    }
    Ok(candidates)
}

fn claim_identity_matches(
    claim: &Claim,
    tenant: &str,
    identity: &CandidateIdentity,
    query: &BoundQuery,
) -> bool {
    claim.tenant_id == tenant
        && claim.id == identity.target.id
        && claim.system_from == identity.system_from
        && claim.system_from <= query.snapshot
        && claim.system_to.is_none_or(|end| query.snapshot < end)
}

fn resource_identity_matches(
    resource: &ResourceObject,
    tenant: &str,
    identity: &TargetCandidate,
    query: &BoundQuery,
) -> bool {
    resource.tenant_id == tenant
        && resource.id == identity.target.id
        && resource.system_from == identity.system_from
        && ObjectLabelTarget::for_resource(&resource.id, &resource.payload).kind
            == identity.target.kind
        && resource.system_from <= query.snapshot
        && resource.system_to.is_none_or(|end| query.snapshot < end)
        && !resource.deleted
        && resource_valid_at(resource, query.valid_time)
}

fn resource_matches_link(resource: &ResourceObject, link: &str) -> bool {
    resource.id == link
        || matches!(
            &resource.payload,
            ResourcePayload::Entity { canonical_id, .. } if canonical_id == link
        )
}
