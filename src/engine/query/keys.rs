//! Ordinary single-entity queries may read a finite primary key set directly.
//! The pinned authority remains responsible for version, closure and identity.
use super::*;
use crate::engine::authority::AuthorityReadSnapshot;
use result_memory::{QueryResultMemory, QueryRowCollector};

pub(super) struct Candidates {
    ids: Vec<String>,
    _lease: QueryResultLease,
}

impl Candidates {
    pub(super) fn copy<'a>(
        memory: &QueryResultMemory,
        keys: impl Iterator<Item = &'a str> + Clone,
    ) -> Result<Self> {
        let bytes = keys.clone().try_fold(0usize, |used, key| {
            used.checked_add(key.len() + size_of::<String>() + 32)
                .ok_or_else(query_budget_exceeded)
        })?;
        let lease = memory.retain_bytes(bytes.max(1))?;
        let mut ids: Vec<_> = keys.map(str::to_owned).collect();
        ids.sort_unstable();
        ids.dedup();
        Ok(Self { ids, _lease: lease })
    }

    pub(super) fn from_query(memory: &QueryResultMemory, query: &BoundQuery) -> Result<Self> {
        let keys = query
            .authority_keys()
            .ok_or_else(|| Error::Conflict("primary key plan lost its predicate".into()))?;
        Self::copy(memory, keys.into_iter())
    }

    pub(super) fn batch(&self, after: Option<&str>, maximum: usize) -> (&[String], bool) {
        let start = after.map_or(0, |key| self.ids.partition_point(|id| id.as_str() <= key));
        let end = start.saturating_add(maximum).min(self.ids.len());
        (&self.ids[start..end], end == self.ids.len())
    }
}

pub(super) fn statistics(query: &BoundQuery) -> Option<QueryStatistics> {
    let rows = query.authority_keys()?.len() as u64;
    Some(QueryStatistics {
        snapshot: query.snapshot,
        fresh: true,
        source: StatisticsSource::KeyConstraint,
        claim_rows: 0,
        resource_rows: 0,
        evidence_rows: 0,
        left_filtered_rows: rows,
        right_filtered_rows: 0,
        average_degree_milli: 0,
        index_watermark: 0,
        access_paths: Vec::new(),
        relationship_seeks: Vec::new(),
    })
}

pub(super) fn execute(
    authority: &dyn AuthorityReadSnapshot,
    tenant: &str,
    query: &BoundQuery,
    context: QueryExecutionContext<'_>,
) -> Result<QueryExecution> {
    query_deadline(context.started, context.deadline)?;
    let deadline = Deadline::after(context.deadline.saturating_sub(context.started.elapsed()));
    let keys = Candidates::from_query(context.result_memory, query)?;
    let count = keys.ids.len();
    if count > context.limits.max_scan_rows {
        return Err(query_budget_exceeded());
    }
    let mut collector =
        QueryRowCollector::new(query, context.limits.max_sort_rows, context.result_memory)?;
    // Keep only one small batch of authority payloads live. Misses consume
    // the same logical lookup allowance as hits.
    for ids in keys.ids.chunks(16) {
        match query.entity {
            EntityKind::Claim => {
                let rows = authority.claims_by_ids(tenant, ids, deadline)?;
                aligned(ids, rows, |id, claim| {
                    if claim.tenant_id != tenant || claim.id != id {
                        return Err(identity_error());
                    }
                    if claim.visible_at(query.snapshot, query.valid_time)
                        && query
                            .predicates
                            .iter()
                            .all(|p| claim_predicate_matches(&claim, p))
                    {
                        collector.push_source(id, &claim, || {
                            project_claim(&claim, query).map_err(Error::Serialization)
                        })?;
                    }
                    query_deadline(context.started, context.deadline)
                })?;
            }
            EntityKind::Resource => {
                let rows = authority.resources_by_ids(tenant, ids, deadline)?;
                aligned(ids, rows, |id, resource| {
                    if resource.tenant_id != tenant || resource.id != id {
                        return Err(identity_error());
                    }
                    if !resource.deleted
                        && resource.system_from <= query.snapshot
                        && resource.system_to.is_none_or(|end| query.snapshot < end)
                        && resource_valid_at(&resource, query.valid_time)
                        && query
                            .predicates
                            .iter()
                            .all(|p| resource_predicate_matches(&resource, p))
                    {
                        collector.push_source(id, &resource, || {
                            project_resource(&resource, query).map_err(Error::Serialization)
                        })?;
                    }
                    query_deadline(context.started, context.deadline)
                })?;
            }
            EntityKind::Evidence => return Err(identity_error()),
        }
    }
    query_deadline(context.started, context.deadline)?;
    let (rows, result_memory) = collector.finish()?;
    let (rows, sort_rows) = finalize_query_rows(rows, query, context.limits.max_sort_rows)?;
    Ok(QueryExecution {
        rows,
        result_memory,
        scanned_rows: count,
        join_build_rows: 0,
        join_probe_rows: 0,
        path_frontier_rows: 0,
        expanded_edges: 0,
        sort_rows,
        actual_access_operator: Some(PhysicalOperator::AuthorityKeyLookup),
        candidate_rows: Some(count),
        candidate_rows_by_path: Vec::new(),
        degraded: false,
        degradation_reason: None,
    })
}

fn aligned<T>(
    ids: &[String],
    rows: Vec<Option<T>>,
    mut visit: impl FnMut(&str, T) -> Result<()>,
) -> Result<()> {
    if ids.len() != rows.len() {
        return Err(identity_error());
    }
    for (id, row) in ids.iter().zip(rows) {
        if let Some(value) = row {
            visit(id, value)?;
        }
    }
    Ok(())
}

fn identity_error() -> Error {
    Error::Corruption {
        offset: 0,
        reason: "primary key batch lost identity or slot alignment".into(),
    }
}
