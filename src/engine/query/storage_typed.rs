use super::*;

use cognivium_common::read_observer::{ReadOperationObserver, ReadOperationReceipt};
use cognivium_storage_api::StorageReadReceipt;
use cognivium_storage_columnar::{TypedColumnValue, TypedPredicate, TypedPredicateAlgorithmKey};
use cognivium_storage_local::{
    LocalStorage, LocalStorageConfig, LocalTypedSnapshot, TypedSnapshotScanReceipt,
    TypedSnapshotScanRequest,
};

use crate::engine::authority::{
    CLAIM_SCHEMA_ID, LocalAuthoritySnapshot, RESOURCE_SCHEMA_ID, TENANT_FIELD_ID,
};

const AUTHORITY_SCHEMA_VERSION: u16 = 1;
const POINT_BATCH_ROWS: usize = 256;

pub(super) struct Plan {
    authority: LocalAuthoritySnapshot,
    snapshot: LocalTypedSnapshot,
    request: Option<TypedSnapshotScanRequest>,
    deadline: Deadline,
}

pub(super) enum Preparation {
    NotApplicable,
    Fallback(&'static str),
    Ready(Box<Plan>),
}

pub(super) enum Attempt {
    Executed(QueryExecution, Box<StorageTypedScanTrace>),
    AdmissionFallback(&'static str),
}

#[allow(clippy::too_many_arguments)]
pub(super) fn prepare(
    storage: &LocalStorage,
    config: &LocalStorageConfig,
    head: u64,
    tenant: &str,
    query: &BoundQuery,
    physical: &PhysicalPlan,
    started: Instant,
    timeout: Duration,
) -> Result<Preparation> {
    if query.relationship.is_some()
        || !physical.access_paths.is_empty()
        || !matches!(query.entity, EntityKind::Claim | EntityKind::Resource)
    {
        return Ok(Preparation::NotApplicable);
    }
    query_deadline(started, timeout)?;
    let deadline = Deadline::after(timeout.saturating_sub(started.elapsed()));
    let snapshot = storage
        .typed_snapshot(CommitSeq(query.snapshot))
        .map_err(typed_error)?;
    let schema_id = match query.entity {
        EntityKind::Claim => CLAIM_SCHEMA_ID,
        EntityKind::Resource => RESOURCE_SCHEMA_ID,
        EntityKind::Evidence => unreachable!("evidence typed scans are ineligible"),
    };
    let Some(selection) = snapshot
        .selection(schema_id, AUTHORITY_SCHEMA_VERSION, TENANT_FIELD_ID)
        .map_err(typed_error)?
    else {
        return Ok(Preparation::Fallback("STORAGE_TYPED_CAPABILITY"));
    };
    let candidates = snapshot
        .physical_candidate_upper_bound()
        .map_err(typed_error)?;
    let request = if candidates == 0 {
        None
    } else if let Some(request) =
        request(&snapshot, config, selection, tenant, candidates, deadline)?
    {
        Some(request)
    } else {
        return Ok(Preparation::Fallback("STORAGE_TYPED_PLAN_ADMISSION"));
    };
    let authority = LocalAuthoritySnapshot::capture(storage, head, query.snapshot)?;
    Ok(Preparation::Ready(Box::new(Plan {
        authority,
        snapshot,
        request,
        deadline,
    })))
}

fn request(
    snapshot: &LocalTypedSnapshot,
    config: &LocalStorageConfig,
    selection: cognivium_storage_columnar::TypedColumnSelection,
    tenant: &str,
    candidates: usize,
    deadline: Deadline,
) -> Result<Option<TypedSnapshotScanRequest>> {
    let memory = snapshot.scan_memory_limit_bytes();
    let candidate_id_bytes = candidates
        .checked_mul(config.columnar.max_resource_id_bytes)
        .ok_or_else(query_budget_exceeded)?;
    let point_batch_rows = candidates
        .min(config.max_point_batch_rows)
        .clamp(1, POINT_BATCH_ROWS);
    let result_slots = candidates
        .checked_mul(std::mem::size_of::<cognivium_storage_api::SnapshotRow>())
        .ok_or_else(query_budget_exceeded)?;
    let authority_bytes = (memory / 3).min(config.max_point_batch_materialized_bytes);
    let result_bytes = authority_bytes;
    let projector_bytes = memory / 6;
    let candidate_admission = snapshot
        .candidate_admission_bytes(candidates, candidate_id_bytes, point_batch_rows)
        .map_err(typed_error)?;
    let resolve_admission = authority_bytes
        .checked_add(result_bytes)
        .and_then(|bytes| bytes.checked_add(projector_bytes))
        .ok_or_else(query_budget_exceeded)?;
    if candidate_id_bytes == 0
        || result_slots > result_bytes
        || authority_bytes == 0
        || projector_bytes == 0
        || candidate_admission
            .checked_add(resolve_admission)
            .is_none_or(|total| total > memory)
    {
        return Ok(None);
    }
    Ok(Some(TypedSnapshotScanRequest {
        selection,
        predicate: TypedPredicate::equal(
            TypedPredicateAlgorithmKey::scalar_v1(),
            TypedColumnValue::Utf8String(tenant.to_owned()),
        )
        .map_err(typed_error)?,
        max_physical_candidates: candidates,
        max_candidate_id_bytes: candidate_id_bytes,
        max_unique_candidates: candidates,
        point_batch_rows,
        max_authority_materialized_bytes: authority_bytes,
        max_projector_memory_bytes: projector_bytes,
        max_result_rows: candidates,
        max_result_bytes: result_bytes,
        deadline: Some(deadline),
        observer: None,
    }))
}

pub(super) fn execute(
    plan: Box<Plan>,
    tenant: &str,
    query: &BoundQuery,
    limits: QueryExecutionLimits,
) -> Result<Attempt> {
    plan.deadline.check().map_err(typed_error)?;
    let Some(request) = plan.request else {
        let rows = if query.aggregate_count {
            vec![("count".into(), serde_json::json!({ "count": 0 }))]
        } else {
            Vec::new()
        };
        return Ok(Attempt::Executed(
            finish(rows, 0, query, limits)?,
            Box::new(empty_trace()),
        ));
    };
    let result = match plan.snapshot.scan(&request) {
        Ok(result) => result,
        Err(error) if error.code == "STORAGE_METADATA_MEMORY" => {
            return Ok(Attempt::AdmissionFallback("STORAGE_TYPED_ADMISSION"));
        }
        Err(error) => return Err(typed_error(error)),
    };
    let mut rows = Vec::new();
    let mut count = 0usize;
    let mut scanned = 0usize;
    let mut closure_lookups = 0u64;
    let closure_reads = ReadOperationObserver::new();
    for row in &result.rows {
        plan.deadline.check().map_err(typed_error)?;
        consume_query_scan(&mut scanned, limits.max_scan_rows)?;
        if plan.authority.requires_closure_lookup() {
            closure_lookups = closure_lookups.saturating_add(1);
        }
        match query.entity {
            EntityKind::Claim => {
                let claim = plan.authority.decode_typed_claim_candidate(
                    row,
                    tenant,
                    plan.deadline,
                    closure_reads.clone(),
                )?;
                if !claim.visible_at(query.snapshot, query.valid_time)
                    || !query
                        .predicates
                        .iter()
                        .all(|predicate| claim_predicate_matches(&claim, predicate))
                {
                    continue;
                }
                push_result(&mut rows, &mut count, claim.id.clone(), query, || {
                    project_claim(&claim, query)
                })?;
            }
            EntityKind::Resource => {
                let resource = plan.authority.decode_typed_resource_candidate(
                    row,
                    tenant,
                    plan.deadline,
                    closure_reads.clone(),
                )?;
                if resource.system_from > query.snapshot
                    || resource.system_to.is_some_and(|end| query.snapshot >= end)
                    || resource.deleted
                    || !resource_valid_at(&resource, query.valid_time)
                    || !query
                        .predicates
                        .iter()
                        .all(|predicate| resource_predicate_matches(&resource, predicate))
                {
                    continue;
                }
                push_result(&mut rows, &mut count, resource.id.clone(), query, || {
                    project_resource(&resource, query)
                })?;
            }
            EntityKind::Evidence => unreachable!("evidence typed scans are ineligible"),
        }
    }
    let trace = trace(
        result.receipt.clone(),
        closure_lookups,
        closure_reads.receipt(),
    );
    drop(result);
    if query.aggregate_count {
        rows.push(("count".into(), serde_json::json!({ "count": count })));
    }
    Ok(Attempt::Executed(
        finish(rows, scanned, query, limits)?,
        Box::new(trace),
    ))
}

fn push_result(
    rows: &mut Vec<(String, serde_json::Value)>,
    count: &mut usize,
    id: String,
    query: &BoundQuery,
    project: impl FnOnce() -> serde_json::Result<serde_json::Value>,
) -> Result<()> {
    if query.aggregate_count {
        *count = count.checked_add(1).ok_or_else(query_budget_exceeded)?;
    } else if should_materialize_query_row(query, rows.len()) {
        rows.push((id, project().map_err(Error::Serialization)?));
    }
    Ok(())
}

fn finish(
    rows: Vec<(String, serde_json::Value)>,
    scanned: usize,
    query: &BoundQuery,
    limits: QueryExecutionLimits,
) -> Result<QueryExecution> {
    let (rows, sort_rows) = finalize_query_rows(rows, query, limits.max_sort_rows)?;
    Ok(QueryExecution {
        rows,
        scanned_rows: scanned,
        join_build_rows: 0,
        join_probe_rows: 0,
        path_frontier_rows: 0,
        expanded_edges: 0,
        sort_rows,
        actual_access_operator: Some(match query.entity {
            EntityKind::Claim => PhysicalOperator::AuthorityClaimScan,
            EntityKind::Resource => PhysicalOperator::AuthorityResourceScan,
            EntityKind::Evidence => unreachable!("evidence typed scans are ineligible"),
        }),
        candidate_rows: None,
        candidate_rows_by_path: Vec::new(),
        degraded: false,
        degradation_reason: None,
    })
}

fn typed_error(error: cognivium_common::StableError) -> Error {
    if error.code == "DEADLINE_EXCEEDED" {
        Error::DeadlineExceeded
    } else {
        storage_error(error)
    }
}

fn empty_trace() -> StorageTypedScanTrace {
    trace(
        TypedSnapshotScanReceipt::default(),
        0,
        ReadOperationReceipt::default(),
    )
}

fn trace(
    receipt: TypedSnapshotScanReceipt,
    closure_lookups: u64,
    closure_source: ReadOperationReceipt,
) -> StorageTypedScanTrace {
    let authority = receipt.authority;
    StorageTypedScanTrace {
        eligible_bases: receipt.eligible_bases,
        unavailable_bases: receipt.unavailable_bases,
        eligible_runs: receipt.eligible_runs,
        unavailable_runs: receipt.unavailable_runs,
        delta_rows_considered: receipt.delta_rows_considered,
        schema_pruned_file_rows: receipt.schema_pruned_file_rows,
        schema_pruned_delta_rows: receipt.schema_pruned_delta_rows,
        schema_summary_pruned_file_groups: receipt.schema_summary_pruned_file_groups,
        schema_summary_pruned_file_rows: receipt.schema_summary_pruned_file_rows,
        groups_considered: receipt.groups_considered,
        groups_pruned_by_statistics: receipt.groups_pruned_by_statistics,
        groups_evaluated: receipt.groups_evaluated,
        groups_requiring_fallback: receipt.groups_requiring_fallback,
        typed_rows_tested: receipt.typed_rows_tested,
        typed_rows_matched: receipt.typed_rows_matched,
        typed_statistics_read_calls: receipt.typed_statistics_read_calls,
        typed_statistics_read_bytes: receipt.typed_statistics_read_bytes,
        typed_value_read_calls: receipt.typed_value_read_calls,
        typed_value_read_bytes: receipt.typed_value_read_bytes,
        authority_header_read_calls: receipt.authority_header_read_calls,
        authority_header_read_bytes: receipt.authority_header_read_bytes,
        physical_candidates: receipt.physical_candidates,
        fallback_candidates: receipt.fallback_candidates,
        unique_candidates: receipt.unique_candidates,
        fallback_unique_candidates: receipt.fallback_unique_candidates,
        point_resolved_winners: receipt.point_resolved_winners,
        fallback_winners: receipt.fallback_winners,
        projected_winners: receipt.projected_winners,
        predicate_evaluations: receipt.predicate_evaluations,
        matched_winners: receipt.matched_winners,
        candidate_admitted_bytes: receipt.candidate_admitted_bytes,
        candidate_retained_bytes: receipt.candidate_retained_bytes,
        authority_materialized_bytes: receipt.authority_materialized_bytes,
        maximum_projector_memory_bytes: receipt.maximum_projector_memory_bytes,
        result_bytes: receipt.result_bytes,
        resolve_admitted_bytes: receipt.resolve_admitted_bytes,
        authority_point_batch_calls: authority.work.point_batch_calls,
        authority_point_batch_ids: authority.work.point_batch_ids,
        authority_point_batch_groups: authority.work.point_batch_groups,
        authority_payload_materializations: authority.work.payload_materializations,
        authority_payload_read_pages: authority.work.payload_read_pages,
        authority_payload_read_extents: authority.work.payload_read_extents,
        authority_payload_extent_cache_hits: authority.work.payload_extent_cache_hits,
        authority_payload_read_bytes: authority.work.payload_read_bytes,
        authority_payload_decoded_bytes: authority.work.payload_decoded_bytes,
        authority_payload_materialized_bytes: authority.work.payload_materialized_bytes,
        authority_payload_errors: authority.work.payload_errors,
        closure_lookups,
        candidate_source: source_trace(receipt.candidate_source),
        authority_source: source_trace(authority),
        closure_source: source_trace(closure_source),
    }
}

fn source_trace(receipt: impl IntoSourceReceipt) -> ReadSourceTrace {
    let receipt = receipt.into_source();
    ReadSourceTrace {
        resident_calls: receipt.resident_calls,
        resident_bytes: receipt.resident_bytes,
        source_calls: receipt.source_calls,
        source_requested_bytes: receipt.source_requested_bytes,
        source_completed_bytes: receipt.source_completed_bytes,
        source_errors: receipt.source_errors,
        backend: receipt.backend.map(|backend| ReadBackendTrace {
            calls: backend.backend_calls,
            bytes: backend.bytes,
            interrupts: backend.interrupts,
            short_progress: backend.short_progress,
        }),
    }
}

trait IntoSourceReceipt {
    fn into_source(self) -> ReadOperationReceipt;
}

impl IntoSourceReceipt for ReadOperationReceipt {
    fn into_source(self) -> ReadOperationReceipt {
        self
    }
}

impl IntoSourceReceipt for StorageReadReceipt {
    fn into_source(self) -> ReadOperationReceipt {
        self.operation
    }
}
