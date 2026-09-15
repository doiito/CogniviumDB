use super::*;

/// Executes the bounded resident authority fallback for a single entity.
/// Index and storage routing stay outside this module so a fallback cannot
/// accidentally retry an already failed provider.
pub(super) fn execute(
    state: &State,
    tenant: &str,
    query: &BoundQuery,
    context: QueryExecutionContext<'_>,
    degradation_reason: Option<&str>,
) -> Result<QueryExecution> {
    if query.relationship.is_some() {
        return Err(Error::InvalidInput(
            "authority entity scan received a relationship query".into(),
        ));
    }
    let QueryExecutionContext {
        started,
        deadline,
        limits,
        claim_index: _,
        resource_index: _,
        result_memory,
    } = context;
    let mut scanned = 0_usize;
    let mut collector =
        result_memory::QueryRowCollector::new(query, limits.max_sort_rows, result_memory)?;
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
                collector.push_source(&claim.id, claim, || {
                    project_claim(claim, query).map_err(Error::Serialization)
                })?;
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
                collector.push_source(&resource.id, resource, || {
                    project_resource(resource, query).map_err(Error::Serialization)
                })?;
            }
        }
        EntityKind::Evidence => {
            return Err(Error::InvalidInput(
                "Evidence requires an EVIDENCED_BY relationship".into(),
            ));
        }
    }
    let (rows, result_memory) = collector.finish()?;
    let (rows, sort_rows) = finalize_query_rows(rows, query, limits.max_sort_rows)?;
    Ok(QueryExecution {
        rows,
        result_memory,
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
        degradation_reason: degradation_reason.map(str::to_owned),
    })
}
