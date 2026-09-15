use super::*;

mod access;
mod relationship_access;
pub(super) mod result_memory;
mod scalar_access;
mod storage_typed;

use access::*;
use cognivium_scalar::{OrderedNumber, OrderedScalar};
use relationship_access::*;
use scalar_access::*;

impl Database {
    pub fn query(&self, tenant: &str, request: &QueryRequest) -> Result<QueryResponse> {
        if tenant.trim().is_empty() {
            return Err(Error::Unauthorized);
        }
        if request.consistency != "strict" {
            return Err(Error::InvalidInput(
                "query v1 supports only strict consistency".into(),
            ));
        }
        if request.deadline_ms == 0 || request.deadline_ms > 30_000 {
            return Err(Error::InvalidInput(
                "deadline_ms must be within 1..30000".into(),
            ));
        }
        if request.max_scan_rows == 0 || request.max_scan_rows > 10_000_000 {
            return Err(Error::InvalidInput(
                "max_scan_rows must be within 1..10000000".into(),
            ));
        }
        if request.max_join_build_rows == 0 || request.max_join_build_rows > 1_000_000 {
            return Err(Error::InvalidInput(
                "max_join_build_rows must be within 1..1000000".into(),
            ));
        }
        if request.max_path_frontier == 0 || request.max_path_frontier > 1_000_000 {
            return Err(Error::InvalidInput(
                "max_path_frontier must be within 1..1000000".into(),
            ));
        }
        if request.max_expanded_edges == 0 || request.max_expanded_edges > 10_000_000 {
            return Err(Error::InvalidInput(
                "max_expanded_edges must be within 1..10000000".into(),
            ));
        }
        if request.max_sort_rows == 0 || request.max_sort_rows > 1_000_000 {
            return Err(Error::InvalidInput(
                "max_sort_rows must be within 1..1000000".into(),
            ));
        }
        let state = self.state.read().map_err(lock_error)?;
        let (query, logical_plan) = cognivium_query::compile(
            &request.cypher,
            &request.parameters,
            state.commit_seq,
            request.valid_time.unwrap_or_else(now_millis),
            request.max_rows,
        )
        .map_err(query_error)?;
        let claim_index = self.claim_index.read().map_err(lock_error)?;
        let claim_index_handle = Arc::clone(&claim_index);
        let claim_vector_index = self.claim_vector_index.read().map_err(lock_error)?;
        let resource_index = self.resource_index.read().map_err(lock_error)?;
        let resource_index_handle = Arc::clone(&resource_index);
        let index_watermark = claim_index
            .watermark()
            .delta_seq
            .0
            .min(resource_index.watermark().delta_seq.0);
        let statistics = EngineQueryStatistics::new(
            &state,
            tenant,
            index_watermark,
            QueryAccessCapabilities::from_indexes(claim_index.as_ref(), resource_index.as_ref()),
        )
        .statistics(&query)
        .map_err(query_error)?;
        let physical_plan = BuiltinCostPlanner
            .plan(&query, &logical_plan, &statistics)
            .map_err(query_error)?;
        let estimated_rows = usize::try_from(physical_plan.estimated_rows).unwrap_or(usize::MAX);
        let mut trace = QueryPlanTrace {
            plan_digest: format!(
                "{}:{}",
                logical_plan.digest.algorithm, logical_plan.digest.value
            ),
            physical_plan_digest: format!(
                "{}:{}",
                physical_plan.digest.algorithm, physical_plan.digest.value
            ),
            planner_profile: physical_plan.planner_profile.clone(),
            operators: logical_plan.operators,
            physical_operators: physical_plan.operators.clone(),
            estimated_rows,
            estimated_cost: physical_plan.estimated_cost,
            statistics_snapshot: physical_plan.statistics_snapshot,
            statistics_stale: physical_plan.statistics_stale,
            statistics_source: physical_plan.statistics_source,
            actual_rows: None,
            filtered_rows: None,
            actual_access_operator: None,
            candidate_rows: None,
            candidate_rows_by_path: Vec::new(),
            scanned_rows: None,
            join_build_rows: None,
            join_probe_rows: None,
            path_frontier_rows: None,
            expanded_edges: None,
            sort_rows: None,
            result_admitted_bytes: None,
            result_retained_bytes: None,
            storage_typed_scan: None,
            elapsed_micros: None,
            claim_index_generation: claim_index.descriptor().generation.0,
            claim_vector_index_generation: claim_vector_index.descriptor().generation.0,
            resource_index_generation: resource_index.descriptor().generation.0,
            index_watermarks: BTreeMap::from([
                ("claim-current".into(), claim_index.watermark().delta_seq.0),
                (
                    "claim-vector".into(),
                    claim_vector_index.watermark().delta_seq.0,
                ),
                (
                    "resource-current".into(),
                    resource_index.watermark().delta_seq.0,
                ),
            ]),
            degraded: false,
            degradation_reason: None,
        };
        drop(resource_index);
        drop(claim_vector_index);
        drop(claim_index);
        if query.explain == ExplainMode::Explain {
            return self.govern_query_response(
                QueryResponse {
                    mode: query.explain,
                    snapshot_seq: query.snapshot,
                    valid_time: query.valid_time,
                    rows: Vec::new(),
                    plan: trace,
                    _result_memory: None,
                },
                None,
            );
        }
        let started = Instant::now();
        let deadline = Duration::from_millis(request.deadline_ms);
        let limits = QueryExecutionLimits {
            max_scan_rows: request.max_scan_rows,
            max_join_build_rows: request.max_join_build_rows,
            max_path_frontier: request.max_path_frontier,
            max_expanded_edges: request.max_expanded_edges,
            max_sort_rows: request.max_sort_rows,
        };
        let typed = storage_typed::prepare(
            &self.storage,
            &self.config.storage,
            state.commit_seq,
            tenant,
            &query,
            &physical_plan,
            started,
            deadline,
        )?;
        let context = QueryExecutionContext {
            started,
            deadline,
            limits,
            claim_index: claim_index_handle.as_ref(),
            resource_index: resource_index_handle.as_ref(),
        };
        let (execution, storage_trace) = match typed {
            storage_typed::Preparation::Ready(plan) => {
                drop(state);
                match storage_typed::execute(
                    plan,
                    tenant,
                    &query,
                    limits,
                    &self.query_result_memory,
                )? {
                    storage_typed::Attempt::Executed(execution, receipt) => {
                        (execution, Some(*receipt))
                    }
                    storage_typed::Attempt::AdmissionFallback(reason) => {
                        let state = self.state.read().map_err(lock_error)?;
                        if state.commit_seq < query.snapshot {
                            return Err(Error::Conflict(
                                "query authority state is behind its fixed snapshot".into(),
                            ));
                        }
                        let mut execution =
                            execute_bound_query(&state, tenant, &query, &physical_plan, context)?;
                        execution.degraded = true;
                        execution.degradation_reason = Some(reason.into());
                        (execution, None)
                    }
                }
            }
            storage_typed::Preparation::Fallback(reason) => {
                let mut execution =
                    execute_bound_query(&state, tenant, &query, &physical_plan, context)?;
                execution.degraded = true;
                execution.degradation_reason = Some(reason.into());
                (execution, None)
            }
            storage_typed::Preparation::NotApplicable => (
                execute_bound_query(&state, tenant, &query, &physical_plan, context)?,
                None,
            ),
        };
        let result_memory = execution.result_memory;
        let rows = execution.rows;
        trace.actual_rows = Some(rows.len());
        trace.filtered_rows = Some(execution.scanned_rows.saturating_sub(rows.len()));
        trace.actual_access_operator = execution.actual_access_operator;
        trace.candidate_rows = execution.candidate_rows;
        trace.candidate_rows_by_path = execution.candidate_rows_by_path;
        trace.scanned_rows = Some(execution.scanned_rows);
        trace.join_build_rows = Some(execution.join_build_rows);
        trace.join_probe_rows = Some(execution.join_probe_rows);
        trace.path_frontier_rows = Some(execution.path_frontier_rows);
        trace.expanded_edges = Some(execution.expanded_edges);
        trace.sort_rows = Some(execution.sort_rows);
        trace.storage_typed_scan = storage_trace;
        trace.elapsed_micros = Some(started.elapsed().as_micros().try_into().unwrap_or(u64::MAX));
        trace.degraded = execution.degraded;
        trace.degradation_reason = execution.degradation_reason;
        self.govern_query_response(
            QueryResponse {
                mode: query.explain,
                snapshot_seq: query.snapshot,
                valid_time: query.valid_time,
                rows,
                plan: trace,
                _result_memory: None,
            },
            result_memory,
        )
    }

    fn govern_query_response(
        &self,
        mut response: QueryResponse,
        result_memory: Option<result_memory::QueryResultSession>,
    ) -> Result<QueryResponse> {
        response.plan.result_admitted_bytes = Some(usize::MAX);
        response.plan.result_retained_bytes = Some(usize::MAX);
        let mut memory = match result_memory {
            Some(memory) => memory,
            None => self.query_result_memory.begin()?,
        };
        let retained = memory.admit_response(&response)?;
        response.plan.result_admitted_bytes = Some(memory.bytes());
        response.plan.result_retained_bytes = Some(retained);
        response._result_memory = Some(memory.finish());
        Ok(response)
    }
}

#[derive(Clone, Copy)]
pub(super) struct QueryAccessCapabilities {
    claim_exact: Option<u64>,
    resource_exact: Option<u64>,
    resource_range: Option<u64>,
    resource_numeric_range: Option<u64>,
    resource_prefix: Option<u64>,
    resource_temporal: Option<u64>,
    claim_relationship_seek: Option<u64>,
    resource_relationship_seek: Option<u64>,
}

impl QueryAccessCapabilities {
    pub(super) fn from_indexes(claim: &dyn Index, resource: &dyn Index) -> Self {
        Self {
            claim_exact: capability_watermark(claim, Domain::Claim, QueryCapability::Exact),
            resource_exact: capability_watermark(
                resource,
                Domain::Resource,
                QueryCapability::Exact,
            ),
            resource_range: capability_watermark(
                resource,
                Domain::Resource,
                QueryCapability::Range,
            ),
            resource_numeric_range: numeric_range_watermark(resource, Domain::Resource),
            resource_prefix: capability_watermark(
                resource,
                Domain::Resource,
                QueryCapability::Prefix,
            ),
            resource_temporal: capability_watermark(
                resource,
                Domain::Resource,
                QueryCapability::Temporal,
            ),
            claim_relationship_seek: relationship_seek_watermark(claim, Domain::Claim),
            resource_relationship_seek: relationship_seek_watermark(resource, Domain::Resource),
        }
    }
}

fn numeric_range_watermark(index: &dyn Index, domain: Domain) -> Option<u64> {
    (index.descriptor().domain == domain
        && index
            .descriptor()
            .capabilities
            .queries
            .contains(&QueryCapability::Range)
        && index
            .descriptor()
            .capabilities
            .queries
            .contains(&QueryCapability::NumericRange))
    .then_some(index.watermark().delta_seq.0)
}

fn relationship_seek_watermark(index: &dyn Index, domain: Domain) -> Option<u64> {
    (index.descriptor().domain == domain
        && index
            .descriptor()
            .capabilities
            .queries
            .contains(&QueryCapability::Exact)
        && index
            .descriptor()
            .capabilities
            .queries
            .contains(&QueryCapability::RelationshipSeek))
    .then_some(index.watermark().delta_seq.0)
}

pub(super) fn capability_watermark(
    index: &dyn Index,
    domain: Domain,
    capability: QueryCapability,
) -> Option<u64> {
    (index.descriptor().domain == domain
        && index
            .descriptor()
            .capabilities
            .queries
            .contains(&capability))
    .then_some(index.watermark().delta_seq.0)
}

pub(super) fn query_statistics(
    state: &State,
    tenant: &str,
    query: &BoundQuery,
    index_watermark: u64,
    access_capabilities: QueryAccessCapabilities,
) -> QueryStatistics {
    if query.snapshot == state.commit_seq
        && state.catalog.statistics.watermark() == state.commit_seq
    {
        return catalog_query_statistics(
            state,
            tenant,
            query,
            index_watermark,
            access_capabilities,
        );
    }
    scan_query_statistics(state, tenant, query, index_watermark, access_capabilities)
}

pub(super) fn scan_query_statistics(
    state: &State,
    tenant: &str,
    query: &BoundQuery,
    index_watermark: u64,
    access_capabilities: QueryAccessCapabilities,
) -> QueryStatistics {
    let claims: Vec<_> = state
        .knowledge
        .claim_versions
        .iter()
        .filter(|claim| {
            claim.tenant_id == tenant && claim.visible_at(query.snapshot, query.valid_time)
        })
        .collect();
    let resources: Vec<_> = state
        .resource
        .resource_versions
        .iter()
        .filter(|resource| {
            resource.tenant_id == tenant
                && resource.system_from <= query.snapshot
                && resource.system_to.is_none_or(|end| query.snapshot < end)
                && !resource.deleted
                && resource_valid_at(resource, query.valid_time)
        })
        .collect();
    let evidence: Vec<_> = state
        .knowledge
        .evidence
        .values()
        .filter(|evidence| evidence.tenant_id == tenant && evidence.commit_seq <= query.snapshot)
        .collect();
    let left_predicates: Vec<_> = query
        .predicates
        .iter()
        .filter(|predicate| predicate.alias == query.primary_alias)
        .collect();
    let left_filtered_rows = match query.entity {
        EntityKind::Claim => claims
            .iter()
            .filter(|claim| {
                left_predicates
                    .iter()
                    .all(|predicate| claim_predicate_matches(claim, predicate))
            })
            .count(),
        EntityKind::Resource => resources
            .iter()
            .filter(|resource| {
                left_predicates
                    .iter()
                    .all(|predicate| resource_predicate_matches(resource, predicate))
            })
            .count(),
        EntityKind::Evidence => 0,
    };
    let right_filtered_rows = query.relationship.as_ref().map_or(0, |relationship| {
        let predicates: Vec<_> = query
            .predicates
            .iter()
            .filter(|predicate| predicate.alias == relationship.alias)
            .collect();
        match relationship.entity {
            EntityKind::Claim => claims
                .iter()
                .filter(|claim| {
                    predicates
                        .iter()
                        .all(|predicate| claim_predicate_matches(claim, predicate))
                })
                .count(),
            EntityKind::Resource => resources
                .iter()
                .filter(|resource| {
                    predicates
                        .iter()
                        .all(|predicate| resource_predicate_matches(resource, predicate))
                })
                .count(),
            EntityKind::Evidence => evidence
                .iter()
                .filter(|item| {
                    predicates
                        .iter()
                        .all(|predicate| evidence_predicate_matches(item, predicate))
                })
                .count(),
        }
    });
    let mut degrees = BTreeMap::<String, u64>::new();
    for claim in &claims {
        for identity in claim_relationship_identities(claim) {
            let degree = degrees.entry(identity).or_default();
            *degree = degree.saturating_add(1);
        }
    }
    let total_degree = degrees.values().copied().sum::<u64>();
    let average_degree_milli = if degrees.is_empty() {
        0
    } else {
        total_degree
            .saturating_mul(1_000)
            .checked_div(degrees.len() as u64)
            .unwrap_or_default()
    };
    let mut access_paths = Vec::new();
    if supports_scalar_access(query) && query.snapshot == state.commit_seq {
        for spec in scalar_access_specs(query, access_capabilities) {
            if spec.watermark < query.snapshot {
                continue;
            }
            let Some(predicates) = access_constraint_predicates(query, &spec.constraint) else {
                continue;
            };
            let estimated_rows = resources
                .iter()
                .filter(|resource| {
                    spec.entity == EntityKind::Resource
                        && predicates
                            .iter()
                            .all(|predicate| resource_predicate_matches(resource, predicate))
                })
                .count() as u64
                + claims
                    .iter()
                    .filter(|claim| {
                        spec.entity == EntityKind::Claim
                            && predicates
                                .iter()
                                .all(|predicate| claim_predicate_matches(claim, predicate))
                    })
                    .count() as u64;
            let estimated_cost = estimated_index_lookup_cost(estimated_rows);
            access_paths.push(AccessPathCandidate {
                method: spec.method,
                entity: spec.entity,
                alias: spec.alias,
                constraint: spec.constraint,
                estimated_rows,
                estimated_cost,
                watermark: spec.watermark,
            });
        }
        if let Some(alias) = resource_endpoint_alias(query)
            && let Some(watermark) = access_capabilities
                .resource_temporal
                .filter(|watermark| *watermark >= query.snapshot)
        {
            let estimated_rows = resources
                .iter()
                .filter(|resource| resource_valid_at(resource, query.valid_time))
                .count() as u64;
            access_paths.push(AccessPathCandidate {
                method: AccessMethod::TemporalLookup,
                entity: EntityKind::Resource,
                alias: alias.to_owned(),
                constraint: AccessConstraint::ValidTime,
                estimated_rows,
                estimated_cost: estimated_index_lookup_cost(estimated_rows),
                watermark,
            });
        }
    }
    let relationship_seeks = if query.snapshot == state.commit_seq {
        relationship_seek_candidates(
            query,
            access_capabilities,
            left_filtered_rows as u64,
            right_filtered_rows as u64,
            average_degree_milli,
        )
    } else {
        Vec::new()
    };
    QueryStatistics {
        snapshot: query.snapshot,
        fresh: index_watermark >= query.snapshot,
        source: StatisticsSource::AuthorityScan,
        claim_rows: claims.len() as u64,
        resource_rows: resources.len() as u64,
        evidence_rows: evidence.len() as u64,
        left_filtered_rows: left_filtered_rows as u64,
        right_filtered_rows: right_filtered_rows as u64,
        average_degree_milli,
        index_watermark,
        access_paths,
        relationship_seeks,
    }
}

pub(super) fn catalog_query_statistics(
    state: &State,
    tenant: &str,
    query: &BoundQuery,
    index_watermark: u64,
    access_capabilities: QueryAccessCapabilities,
) -> QueryStatistics {
    let estimate = |alias: &str, entity: EntityKind| {
        let domain = statistics_domain(entity);
        let predicates: Vec<_> = query
            .predicates
            .iter()
            .filter(|predicate| predicate.alias == alias)
            .collect();
        let temporal_estimate =
            matches!(entity, EntityKind::Claim | EntityKind::Resource).then(|| {
                state
                    .catalog
                    .statistics
                    .temporal_frequency(tenant, domain, query.valid_time)
            });
        if predicates.is_empty() {
            return temporal_estimate
                .unwrap_or_else(|| state.catalog.statistics.rows(tenant, domain));
        }
        let equality_values: Vec<_> = predicates
            .iter()
            .filter(|predicate| predicate.operator == PredicateOperator::Equal)
            .map(|predicate| (predicate.field.as_str(), statistics_value(&predicate.value)))
            .collect();
        let equality_estimate = (!equality_values.is_empty()).then(|| {
            state.catalog.statistics.estimate_conjunction(
                tenant,
                domain,
                equality_values
                    .iter()
                    .map(|(field, value)| (*field, value.as_str())),
            )
        });
        let range_constraints = normalized_range_constraints(query, entity, alias);
        predicates
            .iter()
            .filter(|predicate| {
                predicate.operator != PredicateOperator::Equal
                    && !is_ordered_range_predicate(predicate)
            })
            .map(|predicate| {
                catalog_predicate_rows(&state.catalog.statistics, tenant, domain, predicate)
            })
            .chain(range_constraints.iter().map(|constraint| {
                catalog_access_rows(&state.catalog.statistics, tenant, domain, query, constraint)
            }))
            .chain(equality_estimate)
            .chain(temporal_estimate)
            .min()
            .unwrap_or_default()
    };
    let left_filtered_rows = estimate(&query.primary_alias, query.entity);
    let right_filtered_rows = query.relationship.as_ref().map_or(0, |relationship| {
        estimate(&relationship.alias, relationship.entity)
    });
    let mut access_paths = Vec::new();
    if supports_scalar_access(query) {
        for spec in scalar_access_specs(query, access_capabilities) {
            if spec.watermark < query.snapshot {
                continue;
            }
            let estimated_rows = catalog_access_rows(
                &state.catalog.statistics,
                tenant,
                statistics_domain(spec.entity),
                query,
                &spec.constraint,
            );
            access_paths.push(AccessPathCandidate {
                method: spec.method,
                entity: spec.entity,
                alias: spec.alias,
                constraint: spec.constraint,
                estimated_rows,
                estimated_cost: estimated_index_lookup_cost(estimated_rows),
                watermark: spec.watermark,
            });
        }
        if let Some(alias) = resource_endpoint_alias(query)
            && let Some(watermark) = access_capabilities
                .resource_temporal
                .filter(|watermark| *watermark >= query.snapshot)
        {
            let estimated_rows = state.catalog.statistics.temporal_frequency(
                tenant,
                StatisticsDomain::Resource,
                query.valid_time,
            );
            access_paths.push(AccessPathCandidate {
                method: AccessMethod::TemporalLookup,
                entity: EntityKind::Resource,
                alias: alias.to_owned(),
                constraint: AccessConstraint::ValidTime,
                estimated_rows,
                estimated_cost: estimated_index_lookup_cost(estimated_rows),
                watermark,
            });
        }
    }
    let relationship_seeks = relationship_seek_candidates(
        query,
        access_capabilities,
        left_filtered_rows,
        right_filtered_rows,
        state.catalog.statistics.average_claim_degree_milli(tenant),
    );
    QueryStatistics {
        snapshot: query.snapshot,
        fresh: true,
        source: StatisticsSource::IncrementalCatalog,
        claim_rows: state
            .catalog
            .statistics
            .rows(tenant, StatisticsDomain::Claim),
        resource_rows: state
            .catalog
            .statistics
            .rows(tenant, StatisticsDomain::Resource),
        evidence_rows: state
            .catalog
            .statistics
            .rows(tenant, StatisticsDomain::Evidence),
        left_filtered_rows,
        right_filtered_rows,
        average_degree_milli: state.catalog.statistics.average_claim_degree_milli(tenant),
        index_watermark,
        access_paths,
        relationship_seeks,
    }
}

fn supports_scalar_access(query: &BoundQuery) -> bool {
    query.relationship.as_ref().is_none_or(|relationship| {
        matches!(
            relationship.kind,
            RelationshipKind::Subject | RelationshipKind::Object
        )
    })
}

fn predicate_entity(query: &BoundQuery, predicate: &BoundPredicate) -> Option<EntityKind> {
    if predicate.alias == query.primary_alias {
        return Some(query.entity);
    }
    query
        .relationship
        .as_ref()
        .filter(|relationship| relationship.alias == predicate.alias)
        .map(|relationship| relationship.entity)
}

fn resource_endpoint_alias(query: &BoundQuery) -> Option<&str> {
    if query.entity == EntityKind::Resource {
        return Some(&query.primary_alias);
    }
    query
        .relationship
        .as_ref()
        .filter(|relationship| relationship.entity == EntityKind::Resource)
        .map(|relationship| relationship.alias.as_str())
}

fn relationship_seek_candidates(
    query: &BoundQuery,
    capabilities: QueryAccessCapabilities,
    left_filtered_rows: u64,
    right_filtered_rows: u64,
    average_degree_milli: u64,
) -> Vec<RelationshipSeekCandidate> {
    let Some(relationship) = query.relationship.as_ref().filter(|relationship| {
        query.entity == EntityKind::Claim
            && relationship.entity == EntityKind::Resource
            && matches!(
                relationship.kind,
                RelationshipKind::Subject | RelationshipKind::Object
            )
    }) else {
        return Vec::new();
    };
    let mut candidates = Vec::new();
    if let Some(watermark) = capabilities.resource_relationship_seek {
        let estimated_lookups = left_filtered_rows.saturating_mul(2);
        let estimated_rows = left_filtered_rows
            .saturating_mul(2)
            .min(right_filtered_rows);
        candidates.push(RelationshipSeekCandidate {
            strategy: RelationshipAccessStrategy::ClaimDriven,
            relationship: relationship.kind,
            source_entity: EntityKind::Claim,
            source_alias: query.primary_alias.clone(),
            target_entity: EntityKind::Resource,
            target_alias: relationship.alias.clone(),
            method: AccessMethod::ExactLookup,
            estimated_lookups,
            estimated_rows,
            estimated_cost: estimated_lookups.saturating_add(estimated_rows.saturating_mul(4)),
            watermark,
        });
    }
    if let Some(watermark) = capabilities.claim_relationship_seek {
        let identities = right_filtered_rows.saturating_mul(2);
        let estimated_rows = identities
            .saturating_mul(average_degree_milli.max(1))
            .div_ceil(1_000)
            .min(left_filtered_rows);
        candidates.push(RelationshipSeekCandidate {
            strategy: RelationshipAccessStrategy::ResourceDriven,
            relationship: relationship.kind,
            source_entity: EntityKind::Resource,
            source_alias: relationship.alias.clone(),
            target_entity: EntityKind::Claim,
            target_alias: query.primary_alias.clone(),
            method: AccessMethod::ExactLookup,
            estimated_lookups: identities,
            estimated_rows,
            estimated_cost: identities.saturating_add(estimated_rows.saturating_mul(4)),
            watermark,
        });
    }
    candidates
}

const fn statistics_domain(entity: EntityKind) -> StatisticsDomain {
    match entity {
        EntityKind::Claim => StatisticsDomain::Claim,
        EntityKind::Resource => StatisticsDomain::Resource,
        EntityKind::Evidence => StatisticsDomain::Evidence,
    }
}

fn estimated_index_lookup_cost(estimated_rows: u64) -> u64 {
    1_u64.saturating_add(estimated_rows.div_ceil(16))
}

fn catalog_access_rows(
    statistics: &StatisticsCatalog,
    tenant: &str,
    domain: StatisticsDomain,
    query: &BoundQuery,
    constraint: &AccessConstraint,
) -> u64 {
    match constraint {
        AccessConstraint::Predicate { ordinal } => predicate_at(query, *ordinal)
            .map_or(0, |value| {
                catalog_predicate_rows(statistics, tenant, domain, value)
            }),
        AccessConstraint::Range {
            field,
            lower_ordinal,
            upper_ordinal,
        } => {
            let lower = lower_ordinal.and_then(|ordinal| predicate_at(query, ordinal));
            let upper = upper_ordinal.and_then(|ordinal| predicate_at(query, ordinal));
            catalog_bounded_range_rows(statistics, tenant, domain, field, lower, upper)
        }
        AccessConstraint::ValidTime => 0,
    }
}

fn predicate_at(query: &BoundQuery, ordinal: u32) -> Option<&BoundPredicate> {
    usize::try_from(ordinal)
        .ok()
        .and_then(|ordinal| query.predicates.get(ordinal))
}

fn catalog_bounded_range_rows(
    statistics: &StatisticsCatalog,
    tenant: &str,
    domain: StatisticsDomain,
    field: &str,
    lower: Option<&BoundPredicate>,
    upper: Option<&BoundPredicate>,
) -> u64 {
    let lower_inclusive =
        lower.is_some_and(|predicate| predicate.operator == PredicateOperator::GreaterThanOrEqual);
    let upper_inclusive =
        upper.is_some_and(|predicate| predicate.operator == PredicateOperator::LessThanOrEqual);
    match (
        lower.map(|predicate| &predicate.value),
        upper.map(|predicate| &predicate.value),
    ) {
        (Some(serde_json::Value::String(lower)), Some(serde_json::Value::String(upper))) => {
            statistics.string_range_frequency(
                tenant,
                domain,
                field,
                Some((lower, lower_inclusive)),
                Some((upper, upper_inclusive)),
            )
        }
        (Some(serde_json::Value::String(lower)), None) => statistics.string_range_frequency(
            tenant,
            domain,
            field,
            Some((lower, lower_inclusive)),
            None,
        ),
        (None, Some(serde_json::Value::String(upper))) => statistics.string_range_frequency(
            tenant,
            domain,
            field,
            None,
            Some((upper, upper_inclusive)),
        ),
        (Some(serde_json::Value::Number(lower)), Some(serde_json::Value::Number(upper))) => {
            OrderedNumber::from_json(lower)
                .ok()
                .zip(OrderedNumber::from_json(upper).ok())
                .map_or(0, |(lower, upper)| {
                    statistics.number_range_frequency(
                        tenant,
                        domain,
                        field,
                        Some((&lower, lower_inclusive)),
                        Some((&upper, upper_inclusive)),
                    )
                })
        }
        (Some(serde_json::Value::Number(lower)), None) => {
            OrderedNumber::from_json(lower).map_or(0, |lower| {
                statistics.number_range_frequency(
                    tenant,
                    domain,
                    field,
                    Some((&lower, lower_inclusive)),
                    None,
                )
            })
        }
        (None, Some(serde_json::Value::Number(upper))) => {
            OrderedNumber::from_json(upper).map_or(0, |upper| {
                statistics.number_range_frequency(
                    tenant,
                    domain,
                    field,
                    None,
                    Some((&upper, upper_inclusive)),
                )
            })
        }
        _ => 0,
    }
}

pub(super) fn catalog_predicate_rows(
    statistics: &StatisticsCatalog,
    tenant: &str,
    domain: StatisticsDomain,
    predicate: &BoundPredicate,
) -> u64 {
    match predicate.operator {
        PredicateOperator::Equal => statistics.frequency(
            tenant,
            domain,
            &predicate.field,
            &statistics_value(&predicate.value),
        ),
        PredicateOperator::StartsWith => predicate.value.as_str().map_or(0, |prefix| {
            statistics.string_prefix_frequency(tenant, domain, &predicate.field, prefix)
        }),
        PredicateOperator::LessThan => {
            ordered_catalog_frequency(statistics, tenant, domain, predicate, false, true)
        }
        PredicateOperator::LessThanOrEqual => {
            ordered_catalog_frequency(statistics, tenant, domain, predicate, true, true)
        }
        PredicateOperator::GreaterThan => {
            ordered_catalog_frequency(statistics, tenant, domain, predicate, false, false)
        }
        PredicateOperator::GreaterThanOrEqual => {
            ordered_catalog_frequency(statistics, tenant, domain, predicate, true, false)
        }
    }
}

fn ordered_catalog_frequency(
    statistics: &StatisticsCatalog,
    tenant: &str,
    domain: StatisticsDomain,
    predicate: &BoundPredicate,
    inclusive: bool,
    upper: bool,
) -> u64 {
    match &predicate.value {
        serde_json::Value::String(value) => statistics.string_range_frequency(
            tenant,
            domain,
            &predicate.field,
            (!upper).then_some((value.as_str(), inclusive)),
            upper.then_some((value.as_str(), inclusive)),
        ),
        serde_json::Value::Number(value) => OrderedNumber::from_json(value).map_or(0, |value| {
            statistics.number_range_frequency(
                tenant,
                domain,
                &predicate.field,
                (!upper).then_some((&value, inclusive)),
                upper.then_some((&value, inclusive)),
            )
        }),
        _ => 0,
    }
}

pub(super) fn query_scalar_key(predicate: &BoundPredicate) -> Option<(String, String)> {
    if predicate.operator != PredicateOperator::Equal
        || !matches!(predicate.field.as_str(), "id" | "kind")
            && predicate
                .field
                .strip_prefix("attr.")
                .is_none_or(|name| name.is_empty())
    {
        return None;
    }
    let value = match &predicate.value {
        serde_json::Value::String(value) => value.clone(),
        serde_json::Value::Number(value) => value.to_string(),
        serde_json::Value::Bool(value) => value.to_string(),
        serde_json::Value::Null | serde_json::Value::Array(_) | serde_json::Value::Object(_) => {
            return None;
        }
    };
    Some((predicate.field.clone(), value))
}

pub(super) struct EngineQueryStatistics<'a> {
    state: &'a State,
    tenant: &'a str,
    index_watermark: u64,
    access_capabilities: QueryAccessCapabilities,
}

impl<'a> EngineQueryStatistics<'a> {
    pub(super) fn new(
        state: &'a State,
        tenant: &'a str,
        index_watermark: u64,
        access_capabilities: QueryAccessCapabilities,
    ) -> Self {
        Self {
            state,
            tenant,
            index_watermark,
            access_capabilities,
        }
    }
}

impl StatisticsProvider for EngineQueryStatistics<'_> {
    fn statistics(&self, query: &BoundQuery) -> cognivium_common::Result<QueryStatistics> {
        Ok(query_statistics(
            self.state,
            self.tenant,
            query,
            self.index_watermark,
            self.access_capabilities,
        ))
    }
}

pub(super) struct QueryExecution {
    pub(super) rows: Vec<serde_json::Value>,
    result_memory: Option<result_memory::QueryResultSession>,
    pub(super) scanned_rows: usize,
    pub(super) join_build_rows: usize,
    pub(super) join_probe_rows: usize,
    pub(super) path_frontier_rows: usize,
    pub(super) expanded_edges: usize,
    pub(super) sort_rows: usize,
    pub(super) actual_access_operator: Option<PhysicalOperator>,
    pub(super) candidate_rows: Option<usize>,
    pub(super) candidate_rows_by_path: Vec<usize>,
    pub(super) degraded: bool,
    pub(super) degradation_reason: Option<String>,
}

#[derive(Clone, Copy)]
pub(super) struct QueryExecutionLimits {
    pub(super) max_scan_rows: usize,
    pub(super) max_join_build_rows: usize,
    pub(super) max_path_frontier: usize,
    pub(super) max_expanded_edges: usize,
    pub(super) max_sort_rows: usize,
}

#[derive(Clone, Copy)]
pub(super) struct QueryExecutionContext<'a> {
    pub(super) started: Instant,
    pub(super) deadline: Duration,
    pub(super) limits: QueryExecutionLimits,
    pub(super) claim_index: &'a dyn Index,
    pub(super) resource_index: &'a dyn Index,
}

pub(super) fn execute_bound_query(
    state: &State,
    tenant: &str,
    query: &BoundQuery,
    physical_plan: &PhysicalPlan,
    context: QueryExecutionContext<'_>,
) -> Result<QueryExecution> {
    let QueryExecutionContext {
        started,
        deadline,
        limits,
        claim_index: _,
        resource_index: _,
    } = context;
    if query
        .relationship
        .as_ref()
        .is_some_and(|relationship| relationship.kind == RelationshipKind::Related)
    {
        return execute_related_query(state, tenant, query, started, deadline, limits);
    }
    if query
        .relationship
        .as_ref()
        .is_some_and(|relationship| relationship.kind == RelationshipKind::EvidencedBy)
    {
        return execute_evidence_query(state, tenant, query, started, deadline, limits);
    }
    if query.relationship.is_some() {
        return execute_relationship_query(state, tenant, query, physical_plan, context);
    }
    let mut degradation_reason = None;
    if !physical_plan.access_paths.is_empty() {
        match try_execute_index_query(state, tenant, query, physical_plan, context)? {
            IndexAccessAttempt::Executed(execution) => return Ok(execution),
            IndexAccessAttempt::Fallback(reason) => degradation_reason = Some(reason.into()),
        }
    }
    let mut scanned = 0_usize;
    let mut rows = Vec::new();
    let mut count = 0_usize;
    match query.entity {
        EntityKind::Claim => {
            for claim in &state.knowledge.claim_versions {
                query_deadline(started, deadline)?;
                if claim.tenant_id != tenant {
                    continue;
                }
                consume_query_scan(&mut scanned, limits.max_scan_rows)?;
                if !claim.visible_at(query.snapshot, query.valid_time)
                    || !query
                        .predicates
                        .iter()
                        .all(|predicate| claim_predicate_matches(claim, predicate))
                {
                    continue;
                }
                if query.aggregate_count {
                    count = count.checked_add(1).ok_or_else(query_budget_exceeded)?;
                } else {
                    rows.push((
                        claim.id.clone(),
                        project_claim(claim, query).map_err(Error::Serialization)?,
                    ));
                }
            }
        }
        EntityKind::Resource => {
            for resource in &state.resource.resource_versions {
                query_deadline(started, deadline)?;
                if resource.tenant_id != tenant {
                    continue;
                }
                consume_query_scan(&mut scanned, limits.max_scan_rows)?;
                if resource.system_from > query.snapshot
                    || resource.system_to.is_some_and(|end| query.snapshot >= end)
                    || resource.deleted
                    || !resource_valid_at(resource, query.valid_time)
                    || !query
                        .predicates
                        .iter()
                        .all(|predicate| resource_predicate_matches(resource, predicate))
                {
                    continue;
                }
                if query.aggregate_count {
                    count = count.checked_add(1).ok_or_else(query_budget_exceeded)?;
                } else {
                    rows.push((
                        resource.id.clone(),
                        project_resource(resource, query).map_err(Error::Serialization)?,
                    ));
                }
            }
        }
        EntityKind::Evidence => {
            return Err(Error::InvalidInput(
                "Evidence requires an EVIDENCED_BY relationship".into(),
            ));
        }
    }
    if query.aggregate_count {
        let (rows, sort_rows) = finalize_query_rows(
            vec![("count".into(), serde_json::json!({ "count": count }))],
            query,
            limits.max_sort_rows,
        )?;
        return Ok(QueryExecution {
            rows,
            result_memory: None,
            scanned_rows: scanned,
            join_build_rows: 0,
            join_probe_rows: 0,
            path_frontier_rows: 0,
            expanded_edges: 0,
            sort_rows,
            actual_access_operator: Some(match query.entity {
                EntityKind::Claim => PhysicalOperator::AuthorityClaimScan,
                EntityKind::Resource => PhysicalOperator::AuthorityResourceScan,
                EntityKind::Evidence => unreachable!("evidence scan was rejected"),
            }),
            candidate_rows: None,
            candidate_rows_by_path: Vec::new(),
            degraded: degradation_reason.is_some(),
            degradation_reason,
        });
    }
    let (rows, sort_rows) = finalize_query_rows(rows, query, limits.max_sort_rows)?;
    Ok(QueryExecution {
        rows,
        result_memory: None,
        scanned_rows: scanned,
        join_build_rows: 0,
        join_probe_rows: 0,
        path_frontier_rows: 0,
        expanded_edges: 0,
        sort_rows,
        actual_access_operator: Some(match query.entity {
            EntityKind::Claim => PhysicalOperator::AuthorityClaimScan,
            EntityKind::Resource => PhysicalOperator::AuthorityResourceScan,
            EntityKind::Evidence => unreachable!("evidence scan was rejected"),
        }),
        candidate_rows: None,
        candidate_rows_by_path: Vec::new(),
        degraded: degradation_reason.is_some(),
        degradation_reason,
    })
}

pub(super) enum IndexAccessAttempt {
    Executed(QueryExecution),
    Fallback(&'static str),
}

pub(super) fn try_execute_index_query(
    state: &State,
    tenant: &str,
    query: &BoundQuery,
    physical_plan: &PhysicalPlan,
    context: QueryExecutionContext<'_>,
) -> Result<IndexAccessAttempt> {
    let QueryExecutionContext {
        started,
        deadline,
        limits,
        claim_index,
        resource_index,
    } = context;
    let accesses = &physical_plan.access_paths;
    if accesses.is_empty() || accesses.len() > 3 || query.relationship.is_some() {
        return Ok(IndexAccessAttempt::Fallback("INDEX_PLAN_INVALID"));
    }
    let (index, expected_domain): (&dyn Index, Domain) = match query.entity {
        EntityKind::Claim => (claim_index, Domain::Claim),
        EntityKind::Resource => (resource_index, Domain::Resource),
        EntityKind::Evidence => {
            return Ok(IndexAccessAttempt::Fallback("INDEX_PLAN_INVALID"));
        }
    };
    if query.snapshot != state.commit_seq || index.descriptor().domain != expected_domain {
        return Ok(IndexAccessAttempt::Fallback("INDEX_PLAN_INVALID"));
    }

    let tenant_id = TenantId::parse(tenant).map_err(index_error)?;
    let remaining = deadline.saturating_sub(started.elapsed());
    let mut budget = ResourceBudget::new(
        limits.max_scan_rows,
        8 * 1024 * 1024,
        Deadline::after(remaining),
    );
    let fetched = match AccessSession::new(
        index,
        expected_domain,
        query,
        &tenant_id,
        &mut budget,
        limits.max_scan_rows,
    )
    .fetch_selected(query.entity, &query.primary_alias, accesses)
    {
        Ok(fetched) => fetched,
        Err(AccessFailure::Deadline) => return Err(Error::DeadlineExceeded),
        Err(error) => return Ok(IndexAccessAttempt::Fallback(error.degradation_code())),
    };
    let candidates = fetched.ids;
    let candidate_rows = candidates.len();
    let mut scanned_rows = 0_usize;
    let mut count = 0_usize;
    let mut rows = Vec::new();
    for id in candidates.iter() {
        query_deadline(started, deadline)?;
        consume_query_scan(&mut scanned_rows, limits.max_scan_rows)?;
        match query.entity {
            EntityKind::Claim => {
                let Some(claim) = state.knowledge.claims.get(id.as_str()) else {
                    continue;
                };
                if claim.tenant_id != tenant
                    || !claim.visible_at(query.snapshot, query.valid_time)
                    || !query
                        .predicates
                        .iter()
                        .all(|predicate| claim_predicate_matches(claim, predicate))
                {
                    continue;
                }
                if query.aggregate_count {
                    count = count.checked_add(1).ok_or_else(query_budget_exceeded)?;
                } else {
                    rows.push((
                        claim.id.clone(),
                        project_claim(claim, query).map_err(Error::Serialization)?,
                    ));
                }
            }
            EntityKind::Resource => {
                let Some(resource) = state.resource.resources.get(id.as_str()) else {
                    continue;
                };
                if resource.tenant_id != tenant
                    || resource.system_from > query.snapshot
                    || resource.system_to.is_some_and(|end| query.snapshot >= end)
                    || resource.deleted
                    || !resource_valid_at(resource, query.valid_time)
                    || !query
                        .predicates
                        .iter()
                        .all(|predicate| resource_predicate_matches(resource, predicate))
                {
                    continue;
                }
                if query.aggregate_count {
                    count = count.checked_add(1).ok_or_else(query_budget_exceeded)?;
                } else {
                    rows.push((
                        resource.id.clone(),
                        project_resource(resource, query).map_err(Error::Serialization)?,
                    ));
                }
            }
            EntityKind::Evidence => unreachable!("evidence index plan was rejected"),
        }
    }
    if query.aggregate_count {
        rows.push(("count".into(), serde_json::json!({ "count": count })));
    }
    let (rows, sort_rows) = finalize_query_rows(rows, query, limits.max_sort_rows)?;
    Ok(IndexAccessAttempt::Executed(QueryExecution {
        rows,
        result_memory: None,
        scanned_rows,
        join_build_rows: 0,
        join_probe_rows: 0,
        path_frontier_rows: 0,
        expanded_edges: 0,
        sort_rows,
        actual_access_operator: Some(fetched.operator),
        candidate_rows: Some(candidate_rows),
        candidate_rows_by_path: fetched.rows_by_path,
        degraded: false,
        degradation_reason: None,
    }))
}

pub(super) fn index_query_for_access(
    access: &cognivium_query::SelectedAccessPath,
    query: &BoundQuery,
    tenant: TenantId,
) -> Option<(IndexQuery, QueryCapability, PhysicalOperator)> {
    let snapshot = CommitSeq(query.snapshot);
    let predicate = match &access.constraint {
        AccessConstraint::Predicate { ordinal } => usize::try_from(*ordinal)
            .ok()
            .and_then(|ordinal| query.predicates.get(ordinal)),
        AccessConstraint::Range { .. } | AccessConstraint::ValidTime => None,
    };
    match (&access.method, &access.constraint) {
        (AccessMethod::ExactLookup, AccessConstraint::Predicate { .. }) => {
            let predicate = predicate?;
            let (field, value) = match access.entity {
                EntityKind::Claim
                    if predicate.operator == PredicateOperator::Equal
                        && predicate.value.is_string() =>
                {
                    (
                        predicate.field.clone(),
                        predicate.value.as_str()?.to_owned(),
                    )
                }
                EntityKind::Resource => query_scalar_key(predicate)?,
                EntityKind::Claim | EntityKind::Evidence => return None,
            };
            Some((
                IndexQuery::Exact {
                    tenant,
                    field,
                    value,
                    snapshot,
                },
                QueryCapability::Exact,
                PhysicalOperator::ExactIndexLookup,
            ))
        }
        (AccessMethod::PrefixLookup, AccessConstraint::Predicate { .. })
            if access.entity == EntityKind::Resource =>
        {
            let predicate = predicate?;
            if predicate.operator != PredicateOperator::StartsWith {
                return None;
            }
            Some((
                IndexQuery::Prefix {
                    tenant,
                    field: predicate.field.clone(),
                    prefix: predicate.value.as_str()?.to_owned(),
                    limit: usize::MAX,
                    snapshot,
                },
                QueryCapability::Prefix,
                PhysicalOperator::PrefixIndexLookup,
            ))
        }
        (AccessMethod::RangeLookup, AccessConstraint::Predicate { .. })
            if access.entity == EntityKind::Resource =>
        {
            let predicate = predicate?;
            let value = OrderedScalar::from_json(&predicate.value).ok().flatten()?;
            let (lower, upper, include_lower, include_upper) = match predicate.operator {
                PredicateOperator::LessThan => (None, Some(value), false, false),
                PredicateOperator::LessThanOrEqual => (None, Some(value), false, true),
                PredicateOperator::GreaterThan => (Some(value), None, false, false),
                PredicateOperator::GreaterThanOrEqual => (Some(value), None, true, false),
                PredicateOperator::Equal | PredicateOperator::StartsWith => return None,
            };
            Some((
                IndexQuery::Range {
                    tenant,
                    field: predicate.field.clone(),
                    lower,
                    upper,
                    include_lower,
                    include_upper,
                    limit: usize::MAX,
                    snapshot,
                },
                if predicate.value.is_number() {
                    QueryCapability::NumericRange
                } else {
                    QueryCapability::Range
                },
                PhysicalOperator::RangeIndexLookup,
            ))
        }
        (
            AccessMethod::RangeLookup,
            AccessConstraint::Range {
                field,
                lower_ordinal,
                upper_ordinal,
            },
        ) if access.entity == EntityKind::Resource => {
            bounded_index_range_query(access, query, tenant, field, *lower_ordinal, *upper_ordinal)
        }
        (AccessMethod::TemporalLookup, AccessConstraint::ValidTime)
            if access.entity == EntityKind::Resource =>
        {
            Some((
                IndexQuery::Temporal {
                    tenant,
                    valid_at: query.valid_time,
                    limit: usize::MAX,
                    snapshot,
                },
                QueryCapability::Temporal,
                PhysicalOperator::TemporalIndexLookup,
            ))
        }
        _ => None,
    }
}

fn bounded_index_range_query(
    access: &cognivium_query::SelectedAccessPath,
    query: &BoundQuery,
    tenant: TenantId,
    field: &str,
    lower_ordinal: Option<u32>,
    upper_ordinal: Option<u32>,
) -> Option<(IndexQuery, QueryCapability, PhysicalOperator)> {
    if lower_ordinal.is_none() && upper_ordinal.is_none() {
        return None;
    }
    let lower = index_range_bound(query, access, field, lower_ordinal, true)?;
    let upper = index_range_bound(query, access, field, upper_ordinal, false)?;
    let value_type = lower
        .as_ref()
        .map(|(value, _)| value)
        .or_else(|| upper.as_ref().map(|(value, _)| value))?;
    if lower
        .as_ref()
        .zip(upper.as_ref())
        .is_some_and(|((left, _), (right, _))| !left.same_type(right))
    {
        return None;
    }
    let capability = match value_type {
        OrderedScalar::Number(_) => QueryCapability::NumericRange,
        OrderedScalar::String(_) => QueryCapability::Range,
    };
    let (lower, include_lower) =
        lower.map_or((None, false), |(value, inclusive)| (Some(value), inclusive));
    let (upper, include_upper) =
        upper.map_or((None, false), |(value, inclusive)| (Some(value), inclusive));
    Some((
        IndexQuery::Range {
            tenant,
            field: field.to_owned(),
            lower,
            upper,
            include_lower,
            include_upper,
            limit: usize::MAX,
            snapshot: CommitSeq(query.snapshot),
        },
        capability,
        PhysicalOperator::RangeIndexLookup,
    ))
}

fn index_range_bound(
    query: &BoundQuery,
    access: &cognivium_query::SelectedAccessPath,
    field: &str,
    ordinal: Option<u32>,
    lower: bool,
) -> Option<Option<(OrderedScalar, bool)>> {
    let Some(ordinal) = ordinal else {
        return Some(None);
    };
    let predicate = predicate_at(query, ordinal)?;
    let inclusive = if lower {
        match predicate.operator {
            PredicateOperator::GreaterThan => false,
            PredicateOperator::GreaterThanOrEqual => true,
            _ => return None,
        }
    } else {
        match predicate.operator {
            PredicateOperator::LessThan => false,
            PredicateOperator::LessThanOrEqual => true,
            _ => return None,
        }
    };
    if predicate.alias != access.alias || predicate.field != field {
        return None;
    }
    OrderedScalar::from_json(&predicate.value)
        .ok()
        .flatten()
        .map(|value| Some((value, inclusive)))
}

pub(super) fn finalize_query_rows(
    mut rows: Vec<(String, serde_json::Value)>,
    query: &BoundQuery,
    max_sort_rows: usize,
) -> Result<(Vec<serde_json::Value>, usize)> {
    let sort_rows = if query.order_by.is_empty() {
        rows.sort_by(|left, right| left.0.cmp(&right.0));
        0
    } else {
        if rows.len() > max_sort_rows {
            return Err(query_budget_exceeded());
        }
        rows.sort_by(|left, right| {
            for sort in &query.order_by {
                let key = if query.relationship.is_some() {
                    format!("{}.{}", sort.alias, sort.field)
                } else {
                    sort.field.clone()
                };
                let mut order = compare_query_values(left.1.get(&key), right.1.get(&key));
                if sort.direction == cognivium_query::SortDirection::Descending {
                    order = order.reverse();
                }
                if !order.is_eq() {
                    return order;
                }
            }
            left.0.cmp(&right.0)
        });
        rows.len()
    };
    Ok((
        rows.into_iter()
            .skip(query.skip)
            .take(query.limit)
            .map(|(_, row)| row)
            .collect(),
        sort_rows,
    ))
}

pub(super) fn should_materialize_query_row(query: &BoundQuery, current_rows: usize) -> bool {
    !query.order_by.is_empty() || current_rows < query.skip.saturating_add(query.limit)
}

pub(super) fn compare_query_values(
    left: Option<&serde_json::Value>,
    right: Option<&serde_json::Value>,
) -> std::cmp::Ordering {
    let rank = |value: Option<&serde_json::Value>| match value {
        None | Some(serde_json::Value::Null) => 0_u8,
        Some(serde_json::Value::Bool(_)) => 1,
        Some(serde_json::Value::Number(_)) => 2,
        Some(serde_json::Value::String(_)) => 3,
        Some(serde_json::Value::Array(_)) => 4,
        Some(serde_json::Value::Object(_)) => 5,
    };
    rank(left)
        .cmp(&rank(right))
        .then_with(|| match (left, right) {
            (Some(serde_json::Value::Bool(left)), Some(serde_json::Value::Bool(right))) => {
                left.cmp(right)
            }
            (Some(serde_json::Value::Number(left)), Some(serde_json::Value::Number(right))) => left
                .as_f64()
                .unwrap_or_default()
                .total_cmp(&right.as_f64().unwrap_or_default()),
            (Some(serde_json::Value::String(left)), Some(serde_json::Value::String(right))) => {
                left.cmp(right)
            }
            (Some(left), Some(right)) => {
                canonical_query_value(left).cmp(&canonical_query_value(right))
            }
            _ => std::cmp::Ordering::Equal,
        })
}

pub(super) fn canonical_query_value(value: &serde_json::Value) -> Vec<u8> {
    fn normalize(value: &serde_json::Value) -> serde_json::Value {
        match value {
            serde_json::Value::Array(values) => {
                serde_json::Value::Array(values.iter().map(normalize).collect())
            }
            serde_json::Value::Object(values) => serde_json::Value::Object(
                values
                    .iter()
                    .map(|(key, value)| (key.clone(), normalize(value)))
                    .collect::<BTreeMap<_, _>>()
                    .into_iter()
                    .collect(),
            ),
            value => value.clone(),
        }
    }
    serde_json::to_vec(&normalize(value)).unwrap_or_default()
}

pub(super) fn execute_relationship_query(
    state: &State,
    tenant: &str,
    query: &BoundQuery,
    physical_plan: &PhysicalPlan,
    context: QueryExecutionContext<'_>,
) -> Result<QueryExecution> {
    let mut degradation_reason = None;
    if physical_plan.relationship_access.is_some() {
        match try_execute_relationship_index(state, tenant, query, physical_plan, context)? {
            RelationshipAccessAttempt::Executed(execution) => return Ok(execution),
            RelationshipAccessAttempt::Fallback(reason) => {
                degradation_reason = Some(reason.to_owned())
            }
        }
    }
    let QueryExecutionContext {
        started,
        deadline,
        limits,
        claim_index: _,
        resource_index: _,
    } = context;
    if physical_plan
        .operators
        .contains(&PhysicalOperator::ResourceThenClaimAdjacency)
    {
        let mut execution = execute_resource_then_claim_relationship(
            state, tenant, query, started, deadline, limits,
        )?;
        execution.actual_access_operator = Some(PhysicalOperator::ResourceThenClaimAdjacency);
        execution.degraded = degradation_reason.is_some();
        execution.degradation_reason = degradation_reason;
        return Ok(execution);
    }
    let relationship = query
        .relationship
        .as_ref()
        .ok_or_else(|| Error::InvalidInput("relationship plan is missing".into()))?;
    if query.entity != EntityKind::Claim || relationship.entity != EntityKind::Resource {
        return Err(Error::InvalidInput(
            "relationship plan has incompatible endpoint types".into(),
        ));
    }

    let right_predicates: Vec<_> = query
        .predicates
        .iter()
        .filter(|predicate| predicate.alias == relationship.alias)
        .collect();
    let left_predicates: Vec<_> = query
        .predicates
        .iter()
        .filter(|predicate| predicate.alias == query.primary_alias)
        .collect();
    let mut scanned_rows = 0_usize;
    let mut join_build_rows = 0_usize;
    let mut resources: BTreeMap<String, Vec<&ResourceObject>> = BTreeMap::new();
    for resource in &state.resource.resource_versions {
        query_deadline(started, deadline)?;
        if resource.tenant_id != tenant {
            continue;
        }
        consume_query_scan(&mut scanned_rows, limits.max_scan_rows)?;
        if resource.system_from > query.snapshot
            || resource.system_to.is_some_and(|end| query.snapshot >= end)
            || resource.deleted
            || !resource_valid_at(resource, query.valid_time)
            || !right_predicates
                .iter()
                .all(|predicate| resource_predicate_matches(resource, predicate))
        {
            continue;
        }
        join_build_rows = join_build_rows
            .checked_add(1)
            .ok_or_else(query_budget_exceeded)?;
        if join_build_rows > limits.max_join_build_rows {
            return Err(query_budget_exceeded());
        }
        resources
            .entry(resource.id.clone())
            .or_default()
            .push(resource);
        if let ResourcePayload::Entity { canonical_id, .. } = &resource.payload
            && canonical_id != &resource.id
        {
            resources
                .entry(canonical_id.clone())
                .or_default()
                .push(resource);
        }
    }
    for values in resources.values_mut() {
        values.sort_by(|left, right| left.id.cmp(&right.id));
    }

    let mut claims = Vec::new();
    for claim in &state.knowledge.claim_versions {
        query_deadline(started, deadline)?;
        if claim.tenant_id != tenant {
            continue;
        }
        consume_query_scan(&mut scanned_rows, limits.max_scan_rows)?;
        if claim.visible_at(query.snapshot, query.valid_time)
            && left_predicates
                .iter()
                .all(|predicate| claim_predicate_matches(claim, predicate))
        {
            claims.push(claim);
        }
    }
    claims.sort_by(|left, right| left.id.cmp(&right.id));

    let mut rows = Vec::new();
    let mut count = 0_usize;
    let mut join_probe_rows = 0_usize;
    for claim in claims {
        query_deadline(started, deadline)?;
        let identity = match relationship.kind {
            RelationshipKind::Subject => Some(claim.subject.as_str()),
            RelationshipKind::Object => claim.object.resource_id(),
            RelationshipKind::EvidencedBy => {
                return Err(Error::InvalidInput(
                    "EVIDENCED_BY reached the Resource relationship executor".into(),
                ));
            }
            RelationshipKind::Related => {
                return Err(Error::InvalidInput(
                    "RELATED reached the Resource relationship executor".into(),
                ));
            }
        };
        let Some(identity) = identity else {
            continue;
        };
        let Some(matches) = resources.get(identity) else {
            continue;
        };
        join_probe_rows = join_probe_rows
            .checked_add(matches.len())
            .ok_or_else(query_budget_exceeded)?;
        for resource in matches {
            query_deadline(started, deadline)?;
            count = count.checked_add(1).ok_or_else(query_budget_exceeded)?;
            if !query.aggregate_count && should_materialize_query_row(query, rows.len()) {
                rows.push((
                    format!("{}\0{}", claim.id, resource.id),
                    project_relationship_row(claim, resource, query)?,
                ));
            }
        }
    }
    if query.aggregate_count {
        rows.push(("count".into(), serde_json::json!({ "count": count })));
    }
    let (rows, sort_rows) = finalize_query_rows(rows, query, limits.max_sort_rows)?;
    Ok(QueryExecution {
        rows,
        result_memory: None,
        scanned_rows,
        join_build_rows,
        join_probe_rows,
        path_frontier_rows: 0,
        expanded_edges: 0,
        sort_rows,
        actual_access_operator: Some(PhysicalOperator::ClaimThenIdentityLookup),
        candidate_rows: None,
        candidate_rows_by_path: Vec::new(),
        degraded: degradation_reason.is_some(),
        degradation_reason,
    })
}

pub(super) fn execute_evidence_query(
    state: &State,
    tenant: &str,
    query: &BoundQuery,
    started: Instant,
    deadline: Duration,
    limits: QueryExecutionLimits,
) -> Result<QueryExecution> {
    let relationship = query
        .relationship
        .as_ref()
        .ok_or_else(|| Error::InvalidInput("evidence relationship plan is missing".into()))?;
    if query.entity != EntityKind::Claim
        || relationship.entity != EntityKind::Evidence
        || relationship.kind != RelationshipKind::EvidencedBy
    {
        return Err(Error::InvalidInput(
            "evidence relationship plan has incompatible endpoint types".into(),
        ));
    }
    let right_predicates: Vec<_> = query
        .predicates
        .iter()
        .filter(|predicate| predicate.alias == relationship.alias)
        .collect();
    let left_predicates: Vec<_> = query
        .predicates
        .iter()
        .filter(|predicate| predicate.alias == query.primary_alias)
        .collect();
    let mut scanned_rows = 0_usize;
    let mut join_build_rows = 0_usize;
    let mut evidence_by_id = BTreeMap::new();
    for evidence in state.knowledge.evidence.values() {
        query_deadline(started, deadline)?;
        if evidence.tenant_id != tenant {
            continue;
        }
        consume_query_scan(&mut scanned_rows, limits.max_scan_rows)?;
        if evidence.commit_seq > query.snapshot
            || !right_predicates
                .iter()
                .all(|predicate| evidence_predicate_matches(evidence, predicate))
        {
            continue;
        }
        join_build_rows = join_build_rows
            .checked_add(1)
            .ok_or_else(query_budget_exceeded)?;
        if join_build_rows > limits.max_join_build_rows {
            return Err(query_budget_exceeded());
        }
        evidence_by_id.insert(evidence.id.clone(), evidence);
    }

    let mut claims = Vec::new();
    for claim in &state.knowledge.claim_versions {
        query_deadline(started, deadline)?;
        if claim.tenant_id != tenant {
            continue;
        }
        consume_query_scan(&mut scanned_rows, limits.max_scan_rows)?;
        if claim.visible_at(query.snapshot, query.valid_time)
            && left_predicates
                .iter()
                .all(|predicate| claim_predicate_matches(claim, predicate))
        {
            claims.push(claim);
        }
    }
    claims.sort_by(|left, right| left.id.cmp(&right.id));

    let mut rows = Vec::new();
    let mut count = 0_usize;
    let mut join_probe_rows = 0_usize;
    for claim in claims {
        let mut evidence_ids = claim.evidence_ids.clone();
        evidence_ids.sort();
        evidence_ids.dedup();
        for evidence_id in evidence_ids {
            query_deadline(started, deadline)?;
            join_probe_rows = join_probe_rows
                .checked_add(1)
                .ok_or_else(query_budget_exceeded)?;
            let Some(evidence) = evidence_by_id.get(&evidence_id) else {
                continue;
            };
            // The map is not itself an authorization proof: recheck both the
            // tenant and the claim-owned reference immediately before output.
            if evidence.tenant_id != tenant || !claim.evidence_ids.contains(&evidence.id) {
                continue;
            }
            count = count.checked_add(1).ok_or_else(query_budget_exceeded)?;
            if !query.aggregate_count && should_materialize_query_row(query, rows.len()) {
                rows.push((
                    format!("{}\0{}", claim.id, evidence.id),
                    project_evidence_row(claim, evidence, query)?,
                ));
            }
        }
    }
    if query.aggregate_count {
        rows.push(("count".into(), serde_json::json!({ "count": count })));
    }
    let (rows, sort_rows) = finalize_query_rows(rows, query, limits.max_sort_rows)?;
    Ok(QueryExecution {
        rows,
        result_memory: None,
        scanned_rows,
        join_build_rows,
        join_probe_rows,
        path_frontier_rows: 0,
        expanded_edges: 0,
        sort_rows,
        actual_access_operator: None,
        candidate_rows: None,
        candidate_rows_by_path: Vec::new(),
        degraded: false,
        degradation_reason: None,
    })
}

pub(super) fn execute_resource_then_claim_relationship(
    state: &State,
    tenant: &str,
    query: &BoundQuery,
    started: Instant,
    deadline: Duration,
    limits: QueryExecutionLimits,
) -> Result<QueryExecution> {
    let relationship = query
        .relationship
        .as_ref()
        .ok_or_else(|| Error::InvalidInput("reverse relationship plan is missing".into()))?;
    if !matches!(
        relationship.kind,
        RelationshipKind::Subject | RelationshipKind::Object
    ) {
        return Err(Error::InvalidInput(
            "reverse relationship strategy requires SUBJECT or OBJECT".into(),
        ));
    }
    let left_predicates: Vec<_> = query
        .predicates
        .iter()
        .filter(|predicate| predicate.alias == query.primary_alias)
        .collect();
    let right_predicates: Vec<_> = query
        .predicates
        .iter()
        .filter(|predicate| predicate.alias == relationship.alias)
        .collect();
    let mut scanned_rows = 0_usize;
    let mut join_build_rows = 0_usize;
    let mut claims_by_identity: BTreeMap<String, Vec<&Claim>> = BTreeMap::new();
    for claim in &state.knowledge.claim_versions {
        query_deadline(started, deadline)?;
        if claim.tenant_id != tenant {
            continue;
        }
        consume_query_scan(&mut scanned_rows, limits.max_scan_rows)?;
        if !claim.visible_at(query.snapshot, query.valid_time)
            || !left_predicates
                .iter()
                .all(|predicate| claim_predicate_matches(claim, predicate))
        {
            continue;
        }
        let identity = match relationship.kind {
            RelationshipKind::Subject => Some(claim.subject.as_str()),
            RelationshipKind::Object => claim.object.resource_id(),
            _ => None,
        };
        let Some(identity) = identity else {
            continue;
        };
        join_build_rows = join_build_rows
            .checked_add(1)
            .ok_or_else(query_budget_exceeded)?;
        if join_build_rows > limits.max_join_build_rows {
            return Err(query_budget_exceeded());
        }
        claims_by_identity
            .entry(identity.to_owned())
            .or_default()
            .push(claim);
    }
    for claims in claims_by_identity.values_mut() {
        claims.sort_by(|left, right| left.id.cmp(&right.id));
    }

    let mut rows = Vec::new();
    let mut count = 0_usize;
    let mut join_probe_rows = 0_usize;
    let mut emitted = BTreeSet::new();
    for resource in &state.resource.resource_versions {
        query_deadline(started, deadline)?;
        if resource.tenant_id != tenant {
            continue;
        }
        consume_query_scan(&mut scanned_rows, limits.max_scan_rows)?;
        if resource.system_from > query.snapshot
            || resource.system_to.is_some_and(|end| query.snapshot >= end)
            || resource.deleted
            || !resource_valid_at(resource, query.valid_time)
            || !right_predicates
                .iter()
                .all(|predicate| resource_predicate_matches(resource, predicate))
        {
            continue;
        }
        for identity in resource_relationship_identities(resource) {
            let Some(claims) = claims_by_identity.get(&identity) else {
                continue;
            };
            join_probe_rows = join_probe_rows
                .checked_add(claims.len())
                .ok_or_else(query_budget_exceeded)?;
            for claim in claims {
                if !emitted.insert((claim.id.clone(), resource.id.clone())) {
                    continue;
                }
                count = count.checked_add(1).ok_or_else(query_budget_exceeded)?;
                if !query.aggregate_count && should_materialize_query_row(query, rows.len()) {
                    rows.push((
                        format!("{}\0{}", claim.id, resource.id),
                        project_relationship_row(claim, resource, query)?,
                    ));
                }
            }
        }
    }
    if query.aggregate_count {
        rows.push(("count".into(), serde_json::json!({ "count": count })));
    }
    let (rows, sort_rows) = finalize_query_rows(rows, query, limits.max_sort_rows)?;
    Ok(QueryExecution {
        rows,
        result_memory: None,
        scanned_rows,
        join_build_rows,
        join_probe_rows,
        path_frontier_rows: 0,
        expanded_edges: 0,
        sort_rows,
        actual_access_operator: None,
        candidate_rows: None,
        candidate_rows_by_path: Vec::new(),
        degraded: false,
        degradation_reason: None,
    })
}

pub(super) fn resource_relationship_identities(resource: &ResourceObject) -> Vec<String> {
    let mut identities = vec![resource.id.clone()];
    if let ResourcePayload::Entity { canonical_id, .. } = &resource.payload
        && canonical_id != &resource.id
    {
        identities.push(canonical_id.clone());
    }
    identities.sort();
    identities.dedup();
    identities
}

pub(super) fn execute_related_query(
    state: &State,
    tenant: &str,
    query: &BoundQuery,
    started: Instant,
    deadline: Duration,
    limits: QueryExecutionLimits,
) -> Result<QueryExecution> {
    let relationship = query
        .relationship
        .as_ref()
        .ok_or_else(|| Error::InvalidInput("path relationship plan is missing".into()))?;
    if query.entity != EntityKind::Claim
        || relationship.entity != EntityKind::Claim
        || relationship.kind != RelationshipKind::Related
        || relationship.min_hops != 1
        || !(1..=8).contains(&relationship.max_hops)
    {
        return Err(Error::InvalidInput(
            "RELATED path plan has incompatible bounds or endpoint types".into(),
        ));
    }
    let left_predicates: Vec<_> = query
        .predicates
        .iter()
        .filter(|predicate| predicate.alias == query.primary_alias)
        .collect();
    let right_predicates: Vec<_> = query
        .predicates
        .iter()
        .filter(|predicate| predicate.alias == relationship.alias)
        .collect();
    let mut scanned_rows = 0_usize;
    let mut claims = Vec::new();
    for claim in &state.knowledge.claim_versions {
        query_deadline(started, deadline)?;
        if claim.tenant_id != tenant {
            continue;
        }
        consume_query_scan(&mut scanned_rows, limits.max_scan_rows)?;
        if claim.visible_at(query.snapshot, query.valid_time) {
            claims.push(claim);
        }
    }
    claims.sort_by(|left, right| left.id.cmp(&right.id));
    if claims.len() > limits.max_join_build_rows {
        return Err(query_budget_exceeded());
    }
    let mut by_identity: BTreeMap<String, Vec<usize>> = BTreeMap::new();
    for (index, claim) in claims.iter().enumerate() {
        for identity in claim_relationship_identities(claim) {
            by_identity.entry(identity).or_default().push(index);
        }
    }

    let mut rows = Vec::new();
    let mut count = 0_usize;
    let mut expanded_edges = 0_usize;
    let mut path_frontier_rows = 0_usize;
    for (start_index, start_claim) in claims.iter().enumerate() {
        if !left_predicates
            .iter()
            .all(|predicate| claim_predicate_matches(start_claim, predicate))
        {
            continue;
        }
        let mut queue = VecDeque::from([(start_index, 0_u8)]);
        let mut visited = BTreeSet::from([(start_index, 0_u8)]);
        let mut emitted = BTreeSet::new();
        path_frontier_rows = path_frontier_rows
            .checked_add(1)
            .ok_or_else(query_budget_exceeded)?;
        if path_frontier_rows > limits.max_path_frontier {
            return Err(query_budget_exceeded());
        }
        while let Some((current_index, depth)) = queue.pop_front() {
            query_deadline(started, deadline)?;
            if depth >= relationship.max_hops {
                continue;
            }
            let next_depth = depth + 1;
            let mut neighbors = BTreeSet::new();
            for identity in claim_relationship_identities(claims[current_index]) {
                if let Some(indexes) = by_identity.get(&identity) {
                    for neighbor in indexes {
                        expanded_edges = expanded_edges
                            .checked_add(1)
                            .ok_or_else(query_budget_exceeded)?;
                        if expanded_edges > limits.max_expanded_edges {
                            return Err(query_budget_exceeded());
                        }
                        if *neighbor != current_index {
                            neighbors.insert(*neighbor);
                        }
                    }
                }
            }
            for neighbor in neighbors {
                if neighbor != start_index
                    && emitted.insert(neighbor)
                    && right_predicates
                        .iter()
                        .all(|predicate| claim_predicate_matches(claims[neighbor], predicate))
                {
                    count = count.checked_add(1).ok_or_else(query_budget_exceeded)?;
                    if !query.aggregate_count && should_materialize_query_row(query, rows.len()) {
                        rows.push((
                            format!(
                                "{}\0{:03}\0{}",
                                start_claim.id, next_depth, claims[neighbor].id
                            ),
                            project_claim_pair_row(start_claim, claims[neighbor], query)?,
                        ));
                    }
                }
                if next_depth < relationship.max_hops && visited.insert((neighbor, next_depth)) {
                    path_frontier_rows = path_frontier_rows
                        .checked_add(1)
                        .ok_or_else(query_budget_exceeded)?;
                    if path_frontier_rows > limits.max_path_frontier {
                        return Err(query_budget_exceeded());
                    }
                    queue.push_back((neighbor, next_depth));
                }
            }
        }
    }
    if query.aggregate_count {
        rows.push(("count".into(), serde_json::json!({ "count": count })));
    }
    let (rows, sort_rows) = finalize_query_rows(rows, query, limits.max_sort_rows)?;
    Ok(QueryExecution {
        rows,
        result_memory: None,
        scanned_rows,
        join_build_rows: claims.len(),
        join_probe_rows: 0,
        path_frontier_rows,
        expanded_edges,
        sort_rows,
        actual_access_operator: None,
        candidate_rows: None,
        candidate_rows_by_path: Vec::new(),
        degraded: false,
        degradation_reason: None,
    })
}

pub(super) fn claim_relationship_identities(claim: &Claim) -> Vec<String> {
    let mut identities = vec![claim.subject.clone()];
    if let Some(object) = claim.object.resource_id()
        && !object.is_empty()
    {
        identities.push(object.to_owned());
    }
    identities.sort();
    identities.dedup();
    identities
}

pub(super) fn project_claim_pair_row(
    left: &Claim,
    right: &Claim,
    query: &BoundQuery,
) -> Result<serde_json::Value> {
    let relationship = query
        .relationship
        .as_ref()
        .ok_or_else(|| Error::InvalidInput("path projection is missing".into()))?;
    let mut row = serde_json::Map::new();
    for projection in &query.output {
        let (alias, claim) = match projection {
            BoundProjection::Entity { alias } | BoundProjection::Field { alias, .. }
                if alias == &query.primary_alias =>
            {
                (alias, left)
            }
            BoundProjection::Entity { alias } | BoundProjection::Field { alias, .. }
                if alias == &relationship.alias =>
            {
                (alias, right)
            }
            BoundProjection::Count => {
                return Err(Error::InvalidInput(
                    "COUNT projection reached path row materialization".into(),
                ));
            }
            _ => {
                return Err(Error::InvalidInput(
                    "path projection contains an unknown alias".into(),
                ));
            }
        };
        match projection {
            BoundProjection::Entity { .. } => {
                row.insert(
                    alias.clone(),
                    serde_json::to_value(claim).map_err(Error::Serialization)?,
                );
            }
            BoundProjection::Field { field, .. } => {
                if let Some(value) = claim_field(claim, field) {
                    row.insert(format!("{alias}.{field}"), value);
                }
            }
            BoundProjection::Count => unreachable!(),
        }
    }
    Ok(serde_json::Value::Object(row))
}

pub(super) fn project_relationship_row(
    claim: &Claim,
    resource: &ResourceObject,
    query: &BoundQuery,
) -> Result<serde_json::Value> {
    let relationship = query
        .relationship
        .as_ref()
        .ok_or_else(|| Error::InvalidInput("relationship projection is missing".into()))?;
    let mut row = serde_json::Map::new();
    for projection in &query.output {
        match projection {
            BoundProjection::Entity { alias } if alias == &query.primary_alias => {
                row.insert(
                    alias.clone(),
                    serde_json::to_value(claim).map_err(Error::Serialization)?,
                );
            }
            BoundProjection::Entity { alias } if alias == &relationship.alias => {
                row.insert(
                    alias.clone(),
                    serde_json::to_value(resource).map_err(Error::Serialization)?,
                );
            }
            BoundProjection::Field { alias, field } if alias == &query.primary_alias => {
                if let Some(value) = claim_field(claim, field) {
                    row.insert(format!("{alias}.{field}"), value);
                }
            }
            BoundProjection::Field { alias, field } if alias == &relationship.alias => {
                if let Some(value) = resource_field(resource, field) {
                    row.insert(format!("{alias}.{field}"), value);
                }
            }
            BoundProjection::Count => {
                return Err(Error::InvalidInput(
                    "COUNT projection reached row materialization".into(),
                ));
            }
            _ => {
                return Err(Error::InvalidInput(
                    "relationship projection contains an unknown alias".into(),
                ));
            }
        }
    }
    Ok(serde_json::Value::Object(row))
}

pub(super) fn project_evidence_row(
    claim: &Claim,
    evidence: &Evidence,
    query: &BoundQuery,
) -> Result<serde_json::Value> {
    let relationship = query
        .relationship
        .as_ref()
        .ok_or_else(|| Error::InvalidInput("evidence projection is missing".into()))?;
    let mut row = serde_json::Map::new();
    for projection in &query.output {
        match projection {
            BoundProjection::Entity { alias } if alias == &query.primary_alias => {
                row.insert(
                    alias.clone(),
                    serde_json::to_value(claim).map_err(Error::Serialization)?,
                );
            }
            BoundProjection::Entity { alias } if alias == &relationship.alias => {
                row.insert(
                    alias.clone(),
                    serde_json::to_value(evidence).map_err(Error::Serialization)?,
                );
            }
            BoundProjection::Field { alias, field } if alias == &query.primary_alias => {
                if let Some(value) = claim_field(claim, field) {
                    row.insert(format!("{alias}.{field}"), value);
                }
            }
            BoundProjection::Field { alias, field } if alias == &relationship.alias => {
                if let Some(value) = evidence_field(evidence, field) {
                    row.insert(format!("{alias}.{field}"), value);
                }
            }
            BoundProjection::Count => {
                return Err(Error::InvalidInput(
                    "COUNT projection reached evidence row materialization".into(),
                ));
            }
            _ => {
                return Err(Error::InvalidInput(
                    "evidence projection contains an unknown alias".into(),
                ));
            }
        }
    }
    Ok(serde_json::Value::Object(row))
}

pub(super) fn consume_query_scan(scanned: &mut usize, limit: usize) -> Result<()> {
    *scanned = scanned.checked_add(1).ok_or_else(query_budget_exceeded)?;
    if *scanned > limit {
        Err(query_budget_exceeded())
    } else {
        Ok(())
    }
}

pub(super) fn query_budget_exceeded() -> Error {
    Error::InvalidInput("query execution budget exceeded".into())
}

pub(super) fn query_deadline(started: Instant, deadline: Duration) -> Result<()> {
    if started.elapsed() >= deadline {
        Err(Error::DeadlineExceeded)
    } else {
        Ok(())
    }
}

pub(super) fn claim_predicate_matches(claim: &Claim, predicate: &BoundPredicate) -> bool {
    predicate_matches(claim_field(claim, &predicate.field).as_ref(), predicate)
}

pub(super) fn resource_predicate_matches(
    resource: &ResourceObject,
    predicate: &BoundPredicate,
) -> bool {
    predicate_matches(
        resource_field(resource, &predicate.field).as_ref(),
        predicate,
    )
}

pub(super) fn evidence_predicate_matches(evidence: &Evidence, predicate: &BoundPredicate) -> bool {
    predicate_matches(
        evidence_field(evidence, &predicate.field).as_ref(),
        predicate,
    )
}

pub(super) fn predicate_matches(
    value: Option<&serde_json::Value>,
    predicate: &BoundPredicate,
) -> bool {
    let Some(value) = value else {
        return false;
    };
    match predicate.operator {
        PredicateOperator::Equal => value == &predicate.value,
        PredicateOperator::StartsWith => value
            .as_str()
            .zip(predicate.value.as_str())
            .is_some_and(|(value, prefix)| value.starts_with(prefix)),
        PredicateOperator::LessThan
        | PredicateOperator::LessThanOrEqual
        | PredicateOperator::GreaterThan
        | PredicateOperator::GreaterThanOrEqual => ordered_predicate_matches(
            compare_predicate_values(value, &predicate.value),
            predicate.operator,
        ),
    }
}

pub(super) fn compare_predicate_values(
    left: &serde_json::Value,
    right: &serde_json::Value,
) -> Option<std::cmp::Ordering> {
    match (left, right) {
        (serde_json::Value::String(left), serde_json::Value::String(right)) => {
            Some(left.cmp(right))
        }
        (serde_json::Value::Number(left), serde_json::Value::Number(right)) => {
            OrderedNumber::from_json(left)
                .ok()
                .zip(OrderedNumber::from_json(right).ok())
                .map(|(left, right)| left.cmp(&right))
        }
        _ => None,
    }
}

pub(super) fn ordered_predicate_matches(
    order: Option<std::cmp::Ordering>,
    operator: PredicateOperator,
) -> bool {
    order.is_some_and(|order| match operator {
        PredicateOperator::LessThan => order.is_lt(),
        PredicateOperator::LessThanOrEqual => order.is_le(),
        PredicateOperator::GreaterThan => order.is_gt(),
        PredicateOperator::GreaterThanOrEqual => order.is_ge(),
        PredicateOperator::Equal | PredicateOperator::StartsWith => false,
    })
}

pub(super) fn project_claim(
    claim: &Claim,
    query: &BoundQuery,
) -> serde_json::Result<serde_json::Value> {
    if query.return_entity {
        return serde_json::to_value(claim);
    }
    Ok(serde_json::Value::Object(
        query
            .projections
            .iter()
            .filter_map(|field| claim_field(claim, field).map(|value| (field.clone(), value)))
            .collect(),
    ))
}

pub(super) fn project_resource(
    resource: &ResourceObject,
    query: &BoundQuery,
) -> serde_json::Result<serde_json::Value> {
    if query.return_entity {
        return serde_json::to_value(resource);
    }
    Ok(serde_json::Value::Object(
        query
            .projections
            .iter()
            .filter_map(|field| resource_field(resource, field).map(|value| (field.clone(), value)))
            .collect(),
    ))
}

pub(super) fn claim_field(claim: &Claim, field: &str) -> Option<serde_json::Value> {
    match field {
        "id" => Some(claim.id.clone().into()),
        "subject" => Some(claim.subject.clone().into()),
        "predicate" => Some(claim.predicate.clone().into()),
        "object" => serde_json::to_value(&claim.object).ok(),
        "status" => serde_json::to_value(claim.status).ok(),
        "valid_from" => Some(claim.valid_from.into()),
        "valid_to" => Some(claim.valid_to.map_or(serde_json::Value::Null, Into::into)),
        "system_from" => Some(claim.system_from.into()),
        "system_to" => Some(claim.system_to.map_or(serde_json::Value::Null, Into::into)),
        _ => None,
    }
}

pub(super) fn resource_field(resource: &ResourceObject, field: &str) -> Option<serde_json::Value> {
    match field {
        "id" => Some(resource.id.clone().into()),
        "kind" => Some(resource.payload.type_name().into()),
        "version" => Some(resource.version.into()),
        "system_from" => Some(resource.system_from.into()),
        "system_to" => Some(
            resource
                .system_to
                .map_or(serde_json::Value::Null, Into::into),
        ),
        "deleted" => Some(resource.deleted.into()),
        _ => field
            .strip_prefix("attr.")
            .and_then(|name| resource.attributes.get(name).cloned()),
    }
}

pub(super) fn evidence_field(evidence: &Evidence, field: &str) -> Option<serde_json::Value> {
    match field {
        "id" => Some(evidence.id.clone().into()),
        "artifact_id" => evidence
            .artifact_ref
            .as_ref()
            .map(|reference| reference.artifact_id.clone().into()),
        "artifact_version" => evidence
            .artifact_ref
            .as_ref()
            .map(|reference| reference.artifact_version.into()),
        "artifact_system_from" => evidence
            .artifact_ref
            .as_ref()
            .map(|reference| reference.artifact_system_from.into()),
        "artifact_uri" => Some(evidence.artifact_uri.clone().into()),
        "content_hash" => Some(evidence.content_hash.clone().into()),
        "locator" => Some(evidence.locator.clone().into()),
        "trust" => Some(evidence.trust.into()),
        "commit_seq" => Some(evidence.commit_seq.into()),
        _ => None,
    }
}

pub(super) fn resource_valid_at(resource: &ResourceObject, valid_time: i64) -> bool {
    let valid_from = resource
        .attributes
        .get("valid_from")
        .and_then(serde_json::Value::as_i64);
    let valid_to = resource
        .attributes
        .get("valid_to")
        .and_then(serde_json::Value::as_i64);
    valid_from.is_none_or(|start| start <= valid_time)
        && valid_to.is_none_or(|end| valid_time < end)
}

pub(super) fn query_error(error: cognivium_common::StableError) -> Error {
    Error::InvalidInput(format!("query {}: {}", error.code, error.message))
}
