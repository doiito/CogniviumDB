use super::*;

mod plan;

use super::result_memory::{QueryResultMemory, QueryResultSession, QueryRowCollector};

use cognivium_common::read_observer::{ReadOperationObserver, ReadOperationReceipt};
use cognivium_storage_api::StorageReadReceipt;
use cognivium_storage_columnar::{TypedColumnValue, TypedPredicate, TypedPredicateAlgorithmKey};
use cognivium_storage_local::{
    LocalStorage, LocalStorageConfig, LocalTypedSnapshot, TypedScanContinuation,
    TypedSnapshotScanPhase, TypedSnapshotScanReceipt, TypedSnapshotScanRequest,
};

use crate::engine::authority::{
    CLAIM_SCHEMA_ID, LocalAuthoritySnapshot, RESOURCE_SCHEMA_ID, TENANT_FIELD_ID,
    authority_candidate_key_space,
};

const AUTHORITY_SCHEMA_VERSION: u16 = 1;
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

pub(super) struct Failure {
    pub error: Error,
    pub stage: QueryFailureStage,
    pub completed_pages: u64,
    pub failed_page_ordinal: Option<u64>,
    pub scanned_rows: usize,
    pub discarded_rows: usize,
    pub trace: Box<StorageTypedScanTrace>,
}

#[allow(clippy::too_many_arguments)]
pub(super) fn prepare(
    storage: &LocalStorage,
    config: &LocalStorageConfig,
    head: u64,
    tenant: &str,
    query: &BoundQuery,
    started: Instant,
    timeout: Duration,
) -> Result<Preparation> {
    if query.relationship.is_some()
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
        plan::request(&snapshot, config, selection, tenant, candidates, deadline)?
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

pub(super) fn execute(
    plan: Box<Plan>,
    tenant: &str,
    query: &BoundQuery,
    limits: QueryExecutionLimits,
    result_memory: &QueryResultMemory,
) -> std::result::Result<Attempt, Failure> {
    plan.deadline.check().map_err(|error| {
        execution_failure(
            typed_error(error),
            QueryFailureStage::Execution,
            TypedSnapshotScanReceipt::default(),
            0,
            ReadOperationReceipt::default(),
            None,
            0,
            0,
        )
    })?;
    let Some(request) = plan.request else {
        let collector = QueryRowCollector::new(query, limits.max_sort_rows, result_memory)
            .map_err(|error| empty_execution_failure(error, QueryFailureStage::Execution))?;
        let (rows, memory) = collector
            .finish()
            .map_err(|error| empty_execution_failure(error, QueryFailureStage::Finalization))?;
        return Ok(Attempt::Executed(
            finish(rows, memory, 0, query, limits)
                .map_err(|error| empty_execution_failure(error, QueryFailureStage::Finalization))?,
            Box::new(empty_trace()),
        ));
    };
    let mut collector = QueryRowCollector::new(query, limits.max_sort_rows, result_memory)
        .map_err(|error| empty_execution_failure(error, QueryFailureStage::Execution))?;
    let mut continuation: Option<TypedScanContinuation> = None;
    let mut aggregate = TypedSnapshotScanReceipt::default();
    let mut scanned = 0usize;
    let mut closure_lookups = 0u64;
    let closure_reads = ReadOperationObserver::new();
    loop {
        let page = match plan
            .snapshot
            .scan_page_diagnostic(&request, continuation.as_ref())
        {
            Ok(result) => result,
            Err(failure)
                if failure.error.code == "STORAGE_METADATA_MEMORY"
                    && aggregate.pages == 0
                    && scanned == 0
                    && collector.buffered_rows() == 0
                    && !receipt_has_source_work(&failure.receipt) =>
            {
                return Ok(Attempt::AdmissionFallback("STORAGE_TYPED_ADMISSION"));
            }
            Err(failure) => {
                let failed_page_ordinal = aggregate.pages.saturating_add(1);
                aggregate.saturating_merge_page(*failure.receipt);
                return Err(execution_failure(
                    typed_error(failure.error),
                    failure_stage(failure.phase),
                    aggregate,
                    closure_lookups,
                    closure_reads.receipt(),
                    Some(failed_page_ordinal),
                    scanned,
                    collector.buffered_rows(),
                ));
            }
        };
        let next = page.next.clone();
        aggregate.saturating_merge_page(page.receipt.clone());
        for row in &page.rows {
            if let Err(error) = plan.deadline.check().map_err(typed_error) {
                return Err(execution_failure(
                    error,
                    QueryFailureStage::RowProcessing,
                    aggregate,
                    closure_lookups,
                    closure_reads.receipt(),
                    None,
                    scanned,
                    collector.buffered_rows(),
                ));
            }
            if let Err(error) = consume_query_scan(&mut scanned, limits.max_scan_rows) {
                return Err(execution_failure(
                    error,
                    QueryFailureStage::RowProcessing,
                    aggregate,
                    closure_lookups,
                    closure_reads.receipt(),
                    None,
                    scanned,
                    collector.buffered_rows(),
                ));
            }
            if plan.authority.requires_closure_lookup() {
                closure_lookups = closure_lookups.saturating_add(1);
            }
            match query.entity {
                EntityKind::Claim => {
                    let claim = match plan.authority.decode_typed_claim_candidate(
                        row,
                        tenant,
                        plan.deadline,
                        closure_reads.clone(),
                    ) {
                        Ok(claim) => claim,
                        Err(error) => {
                            return Err(execution_failure(
                                error,
                                QueryFailureStage::RowProcessing,
                                aggregate,
                                closure_lookups,
                                closure_reads.receipt(),
                                None,
                                scanned,
                                collector.buffered_rows(),
                            ));
                        }
                    };
                    if !claim.visible_at(query.snapshot, query.valid_time)
                        || !query
                            .predicates
                            .iter()
                            .all(|predicate| claim_predicate_matches(&claim, predicate))
                    {
                        continue;
                    }
                    if let Err(error) = collector.push_source(&claim.id, &claim, || {
                        project_claim(&claim, query).map_err(Error::Serialization)
                    }) {
                        return Err(execution_failure(
                            error,
                            QueryFailureStage::RowProcessing,
                            aggregate,
                            closure_lookups,
                            closure_reads.receipt(),
                            None,
                            scanned,
                            collector.buffered_rows(),
                        ));
                    }
                }
                EntityKind::Resource => {
                    let resource = match plan.authority.decode_typed_resource_candidate(
                        row,
                        tenant,
                        plan.deadline,
                        closure_reads.clone(),
                    ) {
                        Ok(resource) => resource,
                        Err(error) => {
                            return Err(execution_failure(
                                error,
                                QueryFailureStage::RowProcessing,
                                aggregate,
                                closure_lookups,
                                closure_reads.receipt(),
                                None,
                                scanned,
                                collector.buffered_rows(),
                            ));
                        }
                    };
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
                    if let Err(error) = collector.push_source(&resource.id, &resource, || {
                        project_resource(&resource, query).map_err(Error::Serialization)
                    }) {
                        return Err(execution_failure(
                            error,
                            QueryFailureStage::RowProcessing,
                            aggregate,
                            closure_lookups,
                            closure_reads.receipt(),
                            None,
                            scanned,
                            collector.buffered_rows(),
                        ));
                    }
                }
                EntityKind::Evidence => unreachable!("evidence typed scans are ineligible"),
            }
        }
        drop(page);
        let Some(next) = next else { break };
        continuation = Some(next);
    }
    let trace = trace(aggregate, closure_lookups, closure_reads.receipt());
    let discarded_rows = collector.buffered_rows();
    let (rows, memory) = collector.finish().map_err(|error| Failure {
        error,
        stage: QueryFailureStage::Finalization,
        completed_pages: trace.pages,
        failed_page_ordinal: None,
        scanned_rows: scanned,
        discarded_rows,
        trace: Box::new(trace.clone()),
    })?;
    Ok(Attempt::Executed(
        finish(rows, memory, scanned, query, limits).map_err(|error| Failure {
            error,
            stage: QueryFailureStage::Finalization,
            completed_pages: trace.pages,
            failed_page_ordinal: None,
            scanned_rows: scanned,
            discarded_rows,
            trace: Box::new(trace.clone()),
        })?,
        Box::new(trace),
    ))
}

#[allow(clippy::too_many_arguments)]
fn execution_failure(
    error: Error,
    stage: QueryFailureStage,
    receipt: TypedSnapshotScanReceipt,
    closure_lookups: u64,
    closure_source: ReadOperationReceipt,
    failed_page_ordinal: Option<u64>,
    scanned_rows: usize,
    discarded_rows: usize,
) -> Failure {
    let completed_pages = receipt.pages;
    Failure {
        error,
        stage,
        completed_pages,
        failed_page_ordinal,
        scanned_rows,
        discarded_rows,
        trace: Box::new(trace(receipt, closure_lookups, closure_source)),
    }
}

fn empty_execution_failure(error: Error, stage: QueryFailureStage) -> Failure {
    execution_failure(
        error,
        stage,
        TypedSnapshotScanReceipt::default(),
        0,
        ReadOperationReceipt::default(),
        None,
        0,
        0,
    )
}

fn failure_stage(phase: TypedSnapshotScanPhase) -> QueryFailureStage {
    match phase {
        TypedSnapshotScanPhase::Validate => QueryFailureStage::Execution,
        TypedSnapshotScanPhase::Candidate => QueryFailureStage::CandidateScan,
        TypedSnapshotScanPhase::Authority => QueryFailureStage::AuthorityResolve,
        TypedSnapshotScanPhase::Continuation => QueryFailureStage::Continuation,
    }
}

fn receipt_has_source_work(receipt: &TypedSnapshotScanReceipt) -> bool {
    let candidate = receipt.candidate_source;
    let authority = receipt.authority.operation;
    candidate.resident_calls != 0
        || candidate.source_calls != 0
        || authority.resident_calls != 0
        || authority.source_calls != 0
}

fn finish(
    rows: Vec<(String, serde_json::Value)>,
    memory: QueryResultSession,
    scanned: usize,
    query: &BoundQuery,
    limits: QueryExecutionLimits,
) -> Result<QueryExecution> {
    let (rows, sort_rows) = finalize_query_rows(rows, query, limits.max_sort_rows)?;
    Ok(QueryExecution {
        rows,
        result_memory: memory,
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
        pages: receipt.pages,
        continuation_pages: receipt.continuation_pages,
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
        typed_pack_read_calls: receipt.typed_pack_read_calls,
        typed_pack_read_bytes: receipt.typed_pack_read_bytes,
        typed_pack_coalesced_groups: receipt.typed_pack_coalesced_groups,
        typed_pack_fragmented_groups: receipt.typed_pack_fragmented_groups,
        typed_pack_coalesced_extra_read_bytes: receipt.typed_pack_coalesced_extra_read_bytes,
        authority_header_read_calls: receipt.authority_header_read_calls,
        authority_header_read_bytes: receipt.authority_header_read_bytes,
        cursor_skipped_file_groups: receipt.cursor_skipped_file_groups,
        cursor_skipped_file_rows: receipt.cursor_skipped_file_rows,
        cursor_skipped_delta_boundary_versions: receipt.cursor_skipped_delta_boundary_versions,
        candidate_lookahead: receipt.candidate_lookahead,
        candidate_source_early_stops: receipt.candidate_source_early_stops,
        candidate_window_capacity: receipt.candidate_window_capacity,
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
        continuation_admitted_bytes: receipt.continuation_admitted_bytes,
        continuation_retained_bytes: receipt.continuation_retained_bytes,
        continuation_id_bytes: receipt.continuation_id_bytes,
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
