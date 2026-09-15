use super::*;

pub(super) enum RelationshipAccessAttempt {
    Executed(QueryExecution),
    Fallback(&'static str),
}

pub(super) fn try_execute_relationship_index(
    state: &State,
    tenant: &str,
    query: &BoundQuery,
    physical_plan: &PhysicalPlan,
    context: QueryExecutionContext<'_>,
) -> Result<RelationshipAccessAttempt> {
    let Some(access) = physical_plan.relationship_access.as_ref() else {
        return Ok(RelationshipAccessAttempt::Fallback("INDEX_PLAN_INVALID"));
    };
    let Some(relationship) = query.relationship.as_ref() else {
        return Ok(RelationshipAccessAttempt::Fallback("INDEX_PLAN_INVALID"));
    };
    if query.snapshot != state.commit_seq
        || query.entity != EntityKind::Claim
        || relationship.entity != EntityKind::Resource
        || !matches!(
            relationship.kind,
            RelationshipKind::Subject | RelationshipKind::Object
        )
        || access.strategy != access.seek.strategy
        || access.seek.relationship != relationship.kind
        || access.seek.method != AccessMethod::ExactLookup
        || access.seek.watermark < query.snapshot
        || !physical_plan
            .operators
            .contains(&PhysicalOperator::RelationshipEndpointLookup)
    {
        return Ok(RelationshipAccessAttempt::Fallback("INDEX_PLAN_INVALID"));
    }

    let QueryExecutionContext {
        started,
        deadline,
        limits,
        claim_index,
        resource_index,
        result_memory,
    } = context;
    let (seek_index, seek_domain) = match access.strategy {
        RelationshipAccessStrategy::ClaimDriven => (resource_index, Domain::Resource),
        RelationshipAccessStrategy::ResourceDriven => (claim_index, Domain::Claim),
    };
    if seek_index.descriptor().domain != seek_domain
        || !seek_index
            .descriptor()
            .capabilities
            .queries
            .contains(&QueryCapability::Exact)
        || !seek_index
            .descriptor()
            .capabilities
            .queries
            .contains(&QueryCapability::RelationshipSeek)
        || seek_index.watermark().delta_seq.0 < query.snapshot
    {
        return Ok(RelationshipAccessAttempt::Fallback(
            "INDEX_ACCESS_UNAVAILABLE",
        ));
    }
    let tenant_id = TenantId::parse(tenant).map_err(index_error)?;
    let remaining = deadline.saturating_sub(started.elapsed());
    let mut budget = ResourceBudget::new(
        limits.max_scan_rows,
        8 * 1024 * 1024,
        Deadline::after(remaining),
    );
    let mut scanned_rows = 0_usize;
    let mut candidate_rows_by_path = Vec::new();
    let attempted = match access.strategy {
        RelationshipAccessStrategy::ClaimDriven => {
            if access.seek.source_entity != EntityKind::Claim
                || access.seek.source_alias != query.primary_alias
                || access.seek.target_entity != EntityKind::Resource
                || access.seek.target_alias != relationship.alias
            {
                return Ok(RelationshipAccessAttempt::Fallback("INDEX_PLAN_INVALID"));
            }
            let claims = match claim_drivers(
                state,
                tenant,
                query,
                &access.driver_paths,
                claim_index,
                &tenant_id,
                &mut budget,
                &mut scanned_rows,
                &mut candidate_rows_by_path,
                limits,
                started,
                deadline,
            )? {
                DriverAttempt::Rows(rows) => rows,
                DriverAttempt::Fallback(reason) => {
                    return Ok(RelationshipAccessAttempt::Fallback(reason));
                }
            };
            claim_driven_seek(
                state,
                tenant,
                query,
                claims,
                resource_index,
                &tenant_id,
                &mut budget,
                scanned_rows,
                candidate_rows_by_path,
                limits,
                started,
                deadline,
                result_memory,
            )?
        }
        RelationshipAccessStrategy::ResourceDriven => {
            if access.seek.source_entity != EntityKind::Resource
                || access.seek.source_alias != relationship.alias
                || access.seek.target_entity != EntityKind::Claim
                || access.seek.target_alias != query.primary_alias
            {
                return Ok(RelationshipAccessAttempt::Fallback("INDEX_PLAN_INVALID"));
            }
            let resources = match resource_drivers(
                state,
                tenant,
                query,
                &access.driver_paths,
                resource_index,
                &tenant_id,
                &mut budget,
                &mut scanned_rows,
                &mut candidate_rows_by_path,
                limits,
                started,
                deadline,
            )? {
                DriverAttempt::Rows(rows) => rows,
                DriverAttempt::Fallback(reason) => {
                    return Ok(RelationshipAccessAttempt::Fallback(reason));
                }
            };
            resource_driven_seek(
                state,
                tenant,
                query,
                resources,
                claim_index,
                &tenant_id,
                &mut budget,
                scanned_rows,
                candidate_rows_by_path,
                limits,
                started,
                deadline,
                result_memory,
            )?
        }
    };
    let execution = match attempted {
        Ok(execution) => execution,
        Err(AccessFailure::Deadline) => return Err(Error::DeadlineExceeded),
        Err(error) => {
            return Ok(RelationshipAccessAttempt::Fallback(
                error.degradation_code(),
            ));
        }
    };
    Ok(RelationshipAccessAttempt::Executed(execution))
}

enum DriverAttempt<T> {
    Rows(Vec<T>),
    Fallback(&'static str),
}

#[allow(clippy::too_many_arguments)]
fn claim_drivers<'a>(
    state: &'a State,
    tenant: &str,
    query: &BoundQuery,
    paths: &[cognivium_query::SelectedAccessPath],
    index: &dyn Index,
    tenant_id: &TenantId,
    budget: &mut ResourceBudget,
    scanned_rows: &mut usize,
    candidate_rows_by_path: &mut Vec<usize>,
    limits: QueryExecutionLimits,
    started: Instant,
    deadline: Duration,
) -> Result<DriverAttempt<&'a Claim>> {
    let ids = if paths.is_empty() {
        None
    } else {
        let fetched = match AccessSession::new(
            index,
            Domain::Claim,
            query,
            tenant_id,
            budget,
            limits.max_scan_rows,
        )
        .fetch_selected(EntityKind::Claim, &query.primary_alias, paths)
        {
            Ok(fetched) => fetched,
            Err(AccessFailure::Deadline) => return Err(Error::DeadlineExceeded),
            Err(error) => return Ok(DriverAttempt::Fallback(error.degradation_code())),
        };
        candidate_rows_by_path.extend(fetched.rows_by_path);
        Some(fetched.ids)
    };
    let left_predicates: Vec<_> = query
        .predicates
        .iter()
        .filter(|predicate| predicate.alias == query.primary_alias)
        .collect();
    let mut drivers = Vec::new();
    if let Some(ids) = ids {
        for id in ids.iter() {
            query_deadline(started, deadline)?;
            consume_query_scan(scanned_rows, limits.max_scan_rows)?;
            if let Some(claim) = state.knowledge.claims.get(id.as_str())
                && claim.tenant_id == tenant
                && claim.visible_at(query.snapshot, query.valid_time)
                && left_predicates
                    .iter()
                    .all(|predicate| claim_predicate_matches(claim, predicate))
            {
                drivers.push(claim);
            }
        }
    } else {
        for claim in state.knowledge.claims.values() {
            query_deadline(started, deadline)?;
            if claim.tenant_id != tenant {
                continue;
            }
            consume_query_scan(scanned_rows, limits.max_scan_rows)?;
            if claim.visible_at(query.snapshot, query.valid_time)
                && left_predicates
                    .iter()
                    .all(|predicate| claim_predicate_matches(claim, predicate))
            {
                drivers.push(claim);
            }
        }
    }
    drivers.sort_by(|left, right| left.id.cmp(&right.id));
    Ok(DriverAttempt::Rows(drivers))
}

#[allow(clippy::too_many_arguments)]
fn resource_drivers<'a>(
    state: &'a State,
    tenant: &str,
    query: &BoundQuery,
    paths: &[cognivium_query::SelectedAccessPath],
    index: &dyn Index,
    tenant_id: &TenantId,
    budget: &mut ResourceBudget,
    scanned_rows: &mut usize,
    candidate_rows_by_path: &mut Vec<usize>,
    limits: QueryExecutionLimits,
    started: Instant,
    deadline: Duration,
) -> Result<DriverAttempt<&'a ResourceObject>> {
    let relationship = query
        .relationship
        .as_ref()
        .ok_or_else(|| Error::InvalidInput("relationship plan is missing".into()))?;
    let ids = if paths.is_empty() {
        None
    } else {
        let fetched = match AccessSession::new(
            index,
            Domain::Resource,
            query,
            tenant_id,
            budget,
            limits.max_scan_rows,
        )
        .fetch_selected(EntityKind::Resource, &relationship.alias, paths)
        {
            Ok(fetched) => fetched,
            Err(AccessFailure::Deadline) => return Err(Error::DeadlineExceeded),
            Err(error) => return Ok(DriverAttempt::Fallback(error.degradation_code())),
        };
        candidate_rows_by_path.extend(fetched.rows_by_path);
        Some(fetched.ids)
    };
    let right_predicates: Vec<_> = query
        .predicates
        .iter()
        .filter(|predicate| predicate.alias == relationship.alias)
        .collect();
    let mut drivers = Vec::new();
    if let Some(ids) = ids {
        for id in ids.iter() {
            query_deadline(started, deadline)?;
            consume_query_scan(scanned_rows, limits.max_scan_rows)?;
            if let Some(resource) = state.resource.resources.get(id.as_str())
                && resource.tenant_id == tenant
                && current_resource_matches(resource, query, &right_predicates)
            {
                drivers.push(resource);
            }
        }
    } else {
        for resource in state.resource.resources.values() {
            query_deadline(started, deadline)?;
            if resource.tenant_id != tenant {
                continue;
            }
            consume_query_scan(scanned_rows, limits.max_scan_rows)?;
            if current_resource_matches(resource, query, &right_predicates) {
                drivers.push(resource);
            }
        }
    }
    drivers.sort_by(|left, right| left.id.cmp(&right.id));
    Ok(DriverAttempt::Rows(drivers))
}

fn current_resource_matches(
    resource: &ResourceObject,
    query: &BoundQuery,
    predicates: &[&BoundPredicate],
) -> bool {
    resource.system_from <= query.snapshot
        && resource.system_to.is_none_or(|end| query.snapshot < end)
        && !resource.deleted
        && resource_valid_at(resource, query.valid_time)
        && predicates
            .iter()
            .all(|predicate| resource_predicate_matches(resource, predicate))
}

#[allow(clippy::too_many_arguments)]
fn claim_driven_seek(
    state: &State,
    tenant: &str,
    query: &BoundQuery,
    claims: Vec<&Claim>,
    index: &dyn Index,
    tenant_id: &TenantId,
    budget: &mut ResourceBudget,
    mut scanned_rows: usize,
    mut candidate_rows_by_path: Vec<usize>,
    limits: QueryExecutionLimits,
    started: Instant,
    deadline: Duration,
    result_memory: &result_memory::QueryResultMemory,
) -> Result<std::result::Result<QueryExecution, AccessFailure>> {
    let relationship = query.relationship.as_ref().expect("validated relationship");
    let right_predicates: Vec<_> = query
        .predicates
        .iter()
        .filter(|predicate| predicate.alias == relationship.alias)
        .collect();
    let mut cache = BTreeMap::new();
    let mut access_session = AccessSession::new(
        index,
        Domain::Resource,
        query,
        tenant_id,
        budget,
        limits.max_scan_rows,
    );
    let join_build_rows = claims.len();
    if join_build_rows > limits.max_join_build_rows {
        return Err(query_budget_exceeded());
    }
    let mut seek_candidate_rows = 0_usize;
    let mut join_probe_rows = 0_usize;
    let mut emitted = BTreeSet::new();
    let mut collector =
        result_memory::QueryRowCollector::new(query, limits.max_sort_rows, result_memory)?;
    for claim in claims {
        query_deadline(started, deadline)?;
        let identity = match relationship.kind {
            RelationshipKind::Subject => Some(claim.subject.as_str()),
            RelationshipKind::Object => claim.object.resource_id(),
            RelationshipKind::EvidencedBy | RelationshipKind::Related => None,
        };
        let Some(identity) = identity else {
            continue;
        };
        let mut candidates = cognivium_types::IdSet::default();
        for field in ["id", "canonical_id"] {
            let found = match cached_exact(&mut cache, &mut access_session, field, identity) {
                Ok(found) => found,
                Err(error) => return Ok(Err(error)),
            };
            seek_candidate_rows = seek_candidate_rows
                .checked_add(found.len())
                .ok_or_else(query_budget_exceeded)?;
            for id in found.iter() {
                candidates.insert(id.clone());
            }
        }
        for id in candidates.iter() {
            query_deadline(started, deadline)?;
            consume_query_scan(&mut scanned_rows, limits.max_scan_rows)?;
            join_probe_rows = join_probe_rows
                .checked_add(1)
                .ok_or_else(query_budget_exceeded)?;
            let Some(resource) = state.resource.resources.get(id.as_str()) else {
                continue;
            };
            if resource.tenant_id != tenant
                || !current_resource_matches(resource, query, &right_predicates)
                || !resource_relationship_identities(resource)
                    .iter()
                    .any(|candidate| candidate == identity)
                || !emitted.insert((claim.id.clone(), resource.id.clone()))
            {
                continue;
            }
            if query.aggregate_count {
                collector.increment_count()?;
            } else {
                let logical_id = format!("{}\0{}", claim.id, resource.id);
                collector.push_pair(&logical_id, claim, resource, || {
                    project_relationship_row(claim, resource, query)
                })?;
            }
        }
    }
    candidate_rows_by_path.push(seek_candidate_rows);
    Ok(Ok(finish_relationship_access(
        query,
        collector,
        RelationshipExecutionMetrics {
            scanned_rows,
            join_build_rows,
            join_probe_rows,
            candidate_rows_by_path,
        },
        limits.max_sort_rows,
    )?))
}

#[allow(clippy::too_many_arguments)]
fn resource_driven_seek(
    state: &State,
    tenant: &str,
    query: &BoundQuery,
    resources: Vec<&ResourceObject>,
    index: &dyn Index,
    tenant_id: &TenantId,
    budget: &mut ResourceBudget,
    mut scanned_rows: usize,
    mut candidate_rows_by_path: Vec<usize>,
    limits: QueryExecutionLimits,
    started: Instant,
    deadline: Duration,
    result_memory: &result_memory::QueryResultMemory,
) -> Result<std::result::Result<QueryExecution, AccessFailure>> {
    let relationship = query.relationship.as_ref().expect("validated relationship");
    let left_predicates: Vec<_> = query
        .predicates
        .iter()
        .filter(|predicate| predicate.alias == query.primary_alias)
        .collect();
    let field = match relationship.kind {
        RelationshipKind::Subject => "subject",
        RelationshipKind::Object => "object_resource_id",
        RelationshipKind::EvidencedBy | RelationshipKind::Related => {
            return Err(Error::InvalidInput(
                "indexed relationship kind is incompatible".into(),
            ));
        }
    };
    let mut cache = BTreeMap::new();
    let mut access_session = AccessSession::new(
        index,
        Domain::Claim,
        query,
        tenant_id,
        budget,
        limits.max_scan_rows,
    );
    let join_build_rows = resources.len();
    if join_build_rows > limits.max_join_build_rows {
        return Err(query_budget_exceeded());
    }
    let mut seek_candidate_rows = 0_usize;
    let mut join_probe_rows = 0_usize;
    let mut emitted = BTreeSet::new();
    let mut collector =
        result_memory::QueryRowCollector::new(query, limits.max_sort_rows, result_memory)?;
    for resource in resources {
        for identity in resource_relationship_identities(resource) {
            query_deadline(started, deadline)?;
            let candidates = match cached_exact(&mut cache, &mut access_session, field, &identity) {
                Ok(found) => found,
                Err(error) => return Ok(Err(error)),
            };
            seek_candidate_rows = seek_candidate_rows
                .checked_add(candidates.len())
                .ok_or_else(query_budget_exceeded)?;
            for id in candidates.iter() {
                query_deadline(started, deadline)?;
                consume_query_scan(&mut scanned_rows, limits.max_scan_rows)?;
                join_probe_rows = join_probe_rows
                    .checked_add(1)
                    .ok_or_else(query_budget_exceeded)?;
                let Some(claim) = state.knowledge.claims.get(id.as_str()) else {
                    continue;
                };
                let claim_identity = match relationship.kind {
                    RelationshipKind::Subject => Some(claim.subject.as_str()),
                    RelationshipKind::Object => claim.object.resource_id(),
                    RelationshipKind::EvidencedBy | RelationshipKind::Related => None,
                };
                if claim.tenant_id != tenant
                    || !claim.visible_at(query.snapshot, query.valid_time)
                    || !left_predicates
                        .iter()
                        .all(|predicate| claim_predicate_matches(claim, predicate))
                    || claim_identity != Some(identity.as_str())
                    || !emitted.insert((claim.id.clone(), resource.id.clone()))
                {
                    continue;
                }
                if query.aggregate_count {
                    collector.increment_count()?;
                } else {
                    let logical_id = format!("{}\0{}", claim.id, resource.id);
                    collector.push_pair(&logical_id, claim, resource, || {
                        project_relationship_row(claim, resource, query)
                    })?;
                }
            }
        }
    }
    candidate_rows_by_path.push(seek_candidate_rows);
    Ok(Ok(finish_relationship_access(
        query,
        collector,
        RelationshipExecutionMetrics {
            scanned_rows,
            join_build_rows,
            join_probe_rows,
            candidate_rows_by_path,
        },
        limits.max_sort_rows,
    )?))
}

fn cached_exact(
    cache: &mut BTreeMap<(String, String), cognivium_types::IdSet>,
    access_session: &mut AccessSession<'_>,
    field: &str,
    value: &str,
) -> std::result::Result<cognivium_types::IdSet, AccessFailure> {
    let key = (field.to_owned(), value.to_owned());
    if let Some(cached) = cache.get(&key) {
        return Ok(cached.clone());
    }
    let candidates = access_session.fetch_exact(field, value)?;
    cache.insert(key, candidates.clone());
    Ok(candidates)
}

struct RelationshipExecutionMetrics {
    scanned_rows: usize,
    join_build_rows: usize,
    join_probe_rows: usize,
    candidate_rows_by_path: Vec<usize>,
}

fn finish_relationship_access(
    query: &BoundQuery,
    collector: result_memory::QueryRowCollector,
    metrics: RelationshipExecutionMetrics,
    max_sort_rows: usize,
) -> Result<QueryExecution> {
    let (rows, result_memory) = collector.finish()?;
    let candidate_rows = metrics
        .candidate_rows_by_path
        .last()
        .copied()
        .unwrap_or_default();
    let (rows, sort_rows) = finalize_query_rows(rows, query, max_sort_rows)?;
    Ok(QueryExecution {
        rows,
        result_memory,
        scanned_rows: metrics.scanned_rows,
        join_build_rows: metrics.join_build_rows,
        join_probe_rows: metrics.join_probe_rows,
        path_frontier_rows: 0,
        expanded_edges: 0,
        sort_rows,
        actual_access_operator: Some(PhysicalOperator::RelationshipEndpointLookup),
        candidate_rows: Some(candidate_rows),
        candidate_rows_by_path: metrics.candidate_rows_by_path,
        degraded: false,
        degradation_reason: None,
    })
}
