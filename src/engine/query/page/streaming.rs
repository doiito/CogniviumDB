use std::fmt;
use std::mem;
use std::sync::Arc;
use std::time::{Duration, Instant};

use cognivium_index_ordered::{OrderedIdentityDomain, OrderedIdentityReadSnapshot};
use cognivium_types::{CommitSeq, TenantId};

use super::execute::{CursorState, TOKEN_WIRE_PLACEHOLDER};
use super::invalid_request;
use crate::engine::authority::{AuthorityReadSnapshot, AuthorityRepository};
use crate::engine::query::{planning, result_memory};
use crate::engine::*;

const AUTHORITY_BATCH_ROWS: usize = 256;
const MAX_LOGICAL_ID_BYTES: usize = 4_096;
const IDENTITY_ALLOCATION_OVERHEAD: usize = 32;

struct StreamingSession {
    tenant: String,
    tenant_id: TenantId,
    query: BoundQuery,
    trace: QueryPlanTrace,
    authority: Box<dyn AuthorityReadSnapshot>,
    identities: Box<dyn OrderedIdentityReadSnapshot>,
    started: Instant,
    deadline: Duration,
    max_scan_rows: usize,
    page_rows: usize,
    _metadata_memory: QueryResultLease,
    _cursor_memory: QueryResultLease,
}

pub(super) struct StreamingCursorState {
    session: Arc<StreamingSession>,
    after: Option<String>,
    scanned: usize,
    skipped: usize,
    emitted: usize,
    ordered_identity_candidates: usize,
    authority_point_reads: usize,
    authority_point_batch_calls: usize,
    ordinal: u64,
}

struct Progress {
    after: Option<String>,
    scanned: usize,
    skipped: usize,
    emitted: usize,
    ordered_identity_candidates: usize,
    authority_point_reads: usize,
    authority_point_batch_calls: usize,
}

struct IdentityBatch {
    ids: Vec<String>,
    exhausted: bool,
    _memory: QueryResultLease,
}

struct StepFailure {
    error: Error,
    stage: QueryFailureStage,
}

impl fmt::Debug for StreamingCursorState {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StreamingCursorState")
            .field("snapshot", &self.session.query.snapshot)
            .field("after", &self.after)
            .field("scanned", &self.scanned)
            .field("emitted", &self.emitted)
            .field("page_rows", &self.session.page_rows)
            .field("ordinal", &self.ordinal)
            .finish_non_exhaustive()
    }
}

impl StreamingCursorState {
    pub(super) fn page_rows(&self) -> usize {
        self.session.page_rows
    }
}

pub(super) fn begin(
    database: &Database,
    tenant: &str,
    request: &QueryRequest,
    page_rows: usize,
    allow_fallback: bool,
) -> std::result::Result<(QueryPageResponse, Option<CursorState>), QueryFailure> {
    let started = Instant::now();
    let state = database
        .state
        .read()
        .map_err(lock_error)
        .map_err(QueryFailure::without_receipt)?;
    let planned = planning::prepare(database, &state, tenant, request)
        .map_err(QueryFailure::without_receipt)?;
    if !eligible(&planned.query) {
        drop(state);
        if allow_fallback {
            database.query_pages.record_auto_fallback();
            return database.begin_materialized_page(tenant, request, page_rows);
        }
        database.query_pages.record_streaming_rejection();
        return Err(QueryFailure::without_receipt(invalid_request(
            "streaming pages require a single Claim or Resource query without relationship, aggregate, ORDER BY, or EXPLAIN",
        )));
    }
    let durable_head = state.commit_seq;
    let identities = database.ordered_identities.capture(CommitSeq(durable_head));
    drop(state);
    let identities = match identities {
        Ok(identities) => identities,
        Err(error) if allow_fallback => {
            let _ = error;
            database.query_pages.record_auto_fallback();
            return database.begin_materialized_page(tenant, request, page_rows);
        }
        Err(error) => {
            database.query_pages.record_streaming_rejection();
            return Err(QueryFailure::without_receipt(ordered_index_error(error)));
        }
    };
    let authority = AuthorityRepository::capture_authority(
        &database.storage,
        durable_head,
        planned.query.snapshot,
    )
    .map_err(QueryFailure::without_receipt)?;
    let tenant_id = TenantId::parse(tenant)
        .map_err(|error| QueryFailure::without_receipt(Error::InvalidInput(error.message)))?;
    let metadata_memory = database
        .query_result_memory
        .retain_serialized(&(
            tenant,
            &planned.query,
            &planned.trace,
            page_rows,
            request.max_scan_rows,
        ))
        .map_err(QueryFailure::without_receipt)?;
    let cursor_memory = database
        .query_result_memory
        .retain_bytes(
            2 * (MAX_LOGICAL_ID_BYTES + mem::size_of::<String>() + IDENTITY_ALLOCATION_OVERHEAD),
        )
        .map_err(QueryFailure::without_receipt)?;
    let session = Arc::new(StreamingSession {
        tenant: tenant.to_owned(),
        tenant_id,
        query: planned.query,
        trace: planned.trace,
        authority,
        identities,
        started,
        deadline: Duration::from_millis(request.deadline_ms),
        max_scan_rows: request.max_scan_rows,
        page_rows,
        _metadata_memory: metadata_memory,
        _cursor_memory: cursor_memory,
    });
    execute(
        database,
        &StreamingCursorState {
            session,
            after: None,
            scanned: 0,
            skipped: 0,
            emitted: 0,
            ordered_identity_candidates: 0,
            authority_point_reads: 0,
            authority_point_batch_calls: 0,
            ordinal: 0,
        },
    )
}

pub(super) fn execute(
    database: &Database,
    cursor: &StreamingCursorState,
) -> std::result::Result<(QueryPageResponse, Option<CursorState>), QueryFailure> {
    let session = &cursor.session;
    let mut collector = result_memory::QueryPageRowCollector::new(
        &session.query,
        session.page_rows,
        &database.query_result_memory,
    )
    .map_err(|error| {
        failure(
            cursor,
            error,
            QueryFailureStage::Execution,
            cursor.scanned,
            0,
        )
    })?;
    let mut progress = Progress {
        after: cursor.after.clone(),
        scanned: cursor.scanned,
        skipped: cursor.skipped,
        emitted: cursor.emitted,
        ordered_identity_candidates: cursor.ordered_identity_candidates,
        authority_point_reads: cursor.authority_point_reads,
        authority_point_batch_calls: cursor.authority_point_batch_calls,
    };
    let complete_at_start = progress.emitted >= session.query.limit;
    let exhausted = if complete_at_start {
        false
    } else {
        scan_page(database, session, &mut progress, &mut collector).map_err(|step_failure| {
            failure(
                cursor,
                step_failure.error,
                step_failure.stage,
                progress.scanned,
                collector.len(),
            )
        })?
    };
    let complete = complete_at_start || progress.emitted >= session.query.limit || exhausted;
    let (rows, mut memory) = collector.finish();
    let next = (!complete).then(|| {
        CursorState::Streaming(StreamingCursorState {
            session: Arc::clone(session),
            after: progress.after.clone(),
            scanned: progress.scanned,
            skipped: progress.skipped,
            emitted: progress.emitted,
            ordered_identity_candidates: progress.ordered_identity_candidates,
            authority_point_reads: progress.authority_point_reads,
            authority_point_batch_calls: progress.authority_point_batch_calls,
            ordinal: cursor.ordinal.saturating_add(1),
        })
    });
    let mut response = QueryPageResponse {
        mode: session.query.explain,
        snapshot_seq: session.query.snapshot,
        valid_time: session.query.valid_time,
        rows,
        continuation: next.as_ref().map(|_| TOKEN_WIRE_PLACEHOLDER.to_owned()),
        complete,
        receipt: QueryPageReceipt {
            ordinal: cursor.ordinal,
            row_offset: cursor.emitted,
            next_row_offset: progress.emitted,
            total_rows: complete.then_some(progress.emitted),
            source_plan_digest: session.trace.plan_digest.clone(),
            source_physical_plan_digest: session.trace.physical_plan_digest.clone(),
            source_scanned_rows: Some(progress.scanned),
            storage_typed_scan: None,
            result_admitted_bytes: usize::MAX,
            result_retained_bytes: usize::MAX,
            execution: QueryPageExecution::Streaming,
            source_complete: complete,
            ordered_identity_candidates: progress.ordered_identity_candidates,
            authority_point_reads: progress.authority_point_reads,
            authority_point_batch_calls: progress.authority_point_batch_calls,
        },
        _result_memory: None,
        _continuation_newly_published: false,
        _predecessor: None,
    };
    let discarded = response.rows.len();
    let retained = memory.admit_response(&response).map_err(|error| {
        failure(
            cursor,
            error,
            QueryFailureStage::Finalization,
            progress.scanned,
            discarded,
        )
    })?;
    response.receipt.result_admitted_bytes = memory.bytes();
    response.receipt.result_retained_bytes = retained;
    response._result_memory = Some(memory.finish());
    database
        .query_pages
        .record_page(QueryPageExecution::Streaming);
    Ok((response, next))
}

fn scan_page(
    database: &Database,
    session: &StreamingSession,
    progress: &mut Progress,
    collector: &mut result_memory::QueryPageRowCollector,
) -> std::result::Result<bool, StepFailure> {
    loop {
        query_deadline(session.started, session.deadline).map_err(execution_failure)?;
        if collector.len() >= session.page_rows || progress.emitted >= session.query.limit {
            return Ok(false);
        }
        let batch = collect_identity_batch(database, session, progress, collector.len())?;
        if batch.ids.is_empty() {
            return Ok(batch.exhausted);
        }
        admit_candidate_work(session, progress, &batch.ids)?;
        progress.authority_point_batch_calls = progress
            .authority_point_batch_calls
            .checked_add(1)
            .ok_or_else(counter_failure)?;
        progress.authority_point_reads = progress
            .authority_point_reads
            .checked_add(batch.ids.len())
            .ok_or_else(counter_failure)?;
        let deadline = Deadline::after(session.deadline.saturating_sub(session.started.elapsed()));
        match session.query.entity {
            EntityKind::Claim => {
                let claims = session
                    .authority
                    .claims_by_ids(&session.tenant, &batch.ids, deadline)
                    .map_err(authority_failure)?;
                if claims.len() != batch.ids.len() {
                    return Err(authority_failure(Error::Corruption {
                        offset: 0,
                        reason: "authority Claim batch lost caller-order alignment".into(),
                    }));
                }
                for (logical_id, claim) in batch.ids.iter().zip(claims) {
                    let Some(claim) = claim else {
                        continue;
                    };
                    process_claim(session, progress, collector, logical_id, &claim)?;
                }
            }
            EntityKind::Resource => {
                let resources = session
                    .authority
                    .resources_by_ids(&session.tenant, &batch.ids, deadline)
                    .map_err(authority_failure)?;
                if resources.len() != batch.ids.len() {
                    return Err(authority_failure(Error::Corruption {
                        offset: 0,
                        reason: "authority Resource batch lost caller-order alignment".into(),
                    }));
                }
                for (logical_id, resource) in batch.ids.iter().zip(resources) {
                    let Some(resource) = resource else {
                        continue;
                    };
                    process_resource(session, progress, collector, logical_id, &resource)?;
                }
            }
            EntityKind::Evidence => unreachable!("streaming eligibility rejected Evidence"),
        }
        if batch.exhausted {
            return Ok(true);
        }
    }
}

fn collect_identity_batch(
    database: &Database,
    session: &StreamingSession,
    progress: &mut Progress,
    collected_rows: usize,
) -> std::result::Result<IdentityBatch, StepFailure> {
    let output_remaining = session.page_rows.saturating_sub(collected_rows);
    let limit_remaining = session.query.limit.saturating_sub(progress.emitted);
    let scan_remaining = session.max_scan_rows.saturating_sub(progress.scanned);
    let maximum = AUTHORITY_BATCH_ROWS
        .min(output_remaining)
        .min(limit_remaining)
        .min(scan_remaining.saturating_add(1));
    if maximum == 0 {
        return Err(execution_failure(query_budget_exceeded()));
    }
    let bytes = maximum
        .checked_mul(
            mem::size_of::<String>()
                .checked_add(MAX_LOGICAL_ID_BYTES)
                .and_then(|bytes| bytes.checked_add(IDENTITY_ALLOCATION_OVERHEAD))
                .ok_or_else(counter_failure)?,
        )
        .ok_or_else(counter_failure)?;
    let memory = database
        .query_result_memory
        .retain_bytes(bytes)
        .map_err(execution_failure)?;
    let mut ids = Vec::new();
    ids.try_reserve_exact(maximum).map_err(|_| {
        execution_failure(Error::Backpressure {
            code: "QUERY_RESULT_MEMORY".into(),
            message: "streaming identity batch allocation failed".into(),
        })
    })?;
    let mut allocation_failure = false;
    let domain = match session.query.entity {
        EntityKind::Claim => OrderedIdentityDomain::Claim,
        EntityKind::Resource => OrderedIdentityDomain::Resource,
        EntityKind::Evidence => unreachable!("streaming eligibility rejected Evidence"),
    };
    let receipt = session
        .identities
        .visit_after(
            domain,
            &session.tenant_id,
            progress.after.as_deref(),
            maximum,
            &mut |logical_id| {
                let mut owned = String::new();
                if owned.try_reserve_exact(logical_id.len()).is_err() {
                    allocation_failure = true;
                    return false;
                }
                owned.push_str(logical_id);
                ids.push(owned);
                true
            },
        )
        .map_err(ordered_index_error)
        .map_err(execution_failure)?;
    if allocation_failure {
        return Err(execution_failure(Error::Backpressure {
            code: "QUERY_RESULT_MEMORY".into(),
            message: "streaming logical identity allocation failed".into(),
        }));
    }
    Ok(IdentityBatch {
        ids,
        exhausted: receipt.exhausted,
        _memory: memory,
    })
}

fn admit_candidate_work(
    session: &StreamingSession,
    progress: &mut Progress,
    ids: &[String],
) -> std::result::Result<(), StepFailure> {
    for logical_id in ids {
        progress.after = Some(logical_id.clone());
        progress.ordered_identity_candidates = progress
            .ordered_identity_candidates
            .checked_add(1)
            .ok_or_else(counter_failure)?;
        progress.scanned = progress
            .scanned
            .checked_add(1)
            .ok_or_else(counter_failure)?;
        if progress.scanned > session.max_scan_rows {
            return Err(execution_failure(query_budget_exceeded()));
        }
    }
    Ok(())
}

fn process_claim(
    session: &StreamingSession,
    progress: &mut Progress,
    collector: &mut result_memory::QueryPageRowCollector,
    logical_id: &str,
    claim: &Claim,
) -> std::result::Result<(), StepFailure> {
    query_deadline(session.started, session.deadline).map_err(execution_failure)?;
    if claim.visible_at(session.query.snapshot, session.query.valid_time)
        && session
            .query
            .predicates
            .iter()
            .all(|predicate| claim_predicate_matches(claim, predicate))
    {
        emit_or_skip(session, progress, collector, logical_id, claim, || {
            project_claim(claim, &session.query).map_err(Error::Serialization)
        })?;
    }
    Ok(())
}

fn process_resource(
    session: &StreamingSession,
    progress: &mut Progress,
    collector: &mut result_memory::QueryPageRowCollector,
    logical_id: &str,
    resource: &ResourceObject,
) -> std::result::Result<(), StepFailure> {
    query_deadline(session.started, session.deadline).map_err(execution_failure)?;
    if resource.system_from <= session.query.snapshot
        && resource
            .system_to
            .is_none_or(|end| session.query.snapshot < end)
        && !resource.deleted
        && resource_valid_at(resource, session.query.valid_time)
        && session
            .query
            .predicates
            .iter()
            .all(|predicate| resource_predicate_matches(resource, predicate))
    {
        emit_or_skip(session, progress, collector, logical_id, resource, || {
            project_resource(resource, &session.query).map_err(Error::Serialization)
        })?;
    }
    Ok(())
}

fn emit_or_skip<T: serde::Serialize>(
    session: &StreamingSession,
    progress: &mut Progress,
    collector: &mut result_memory::QueryPageRowCollector,
    logical_id: &str,
    source: &T,
    project: impl FnOnce() -> Result<serde_json::Value>,
) -> std::result::Result<(), StepFailure> {
    if progress.skipped < session.query.skip {
        progress.skipped = progress
            .skipped
            .checked_add(1)
            .ok_or_else(counter_failure)?;
        return Ok(());
    }
    collector
        .push_source(logical_id, source, project)
        .map_err(row_failure)?;
    progress.emitted = progress
        .emitted
        .checked_add(1)
        .ok_or_else(counter_failure)?;
    Ok(())
}

fn eligible(query: &BoundQuery) -> bool {
    query.relationship.is_none()
        && !query.aggregate_count
        && query.order_by.is_empty()
        && query.explain != ExplainMode::Explain
        && matches!(query.entity, EntityKind::Claim | EntityKind::Resource)
}

fn failure(
    cursor: &StreamingCursorState,
    error: Error,
    stage: QueryFailureStage,
    scanned: usize,
    discarded: usize,
) -> QueryFailure {
    QueryFailure::with_receipt(
        error,
        QueryFailureReceipt {
            version: super::super::QUERY_FAILURE_RECEIPT_VERSION,
            stage,
            work_complete: false,
            snapshot_seq: cursor.session.query.snapshot,
            valid_time: cursor.session.query.valid_time,
            plan_digest: cursor.session.trace.plan_digest.clone(),
            physical_plan_digest: cursor.session.trace.physical_plan_digest.clone(),
            completed_pages: cursor.ordinal,
            failed_page_ordinal: Some(cursor.ordinal),
            scanned_rows: Some(scanned),
            discarded_rows: Some(discarded),
            storage_typed_scan: None,
            elapsed_micros: cursor
                .session
                .started
                .elapsed()
                .as_micros()
                .try_into()
                .unwrap_or(u64::MAX),
        },
    )
}

fn execution_failure(error: Error) -> StepFailure {
    StepFailure {
        error,
        stage: QueryFailureStage::Execution,
    }
}

fn authority_failure(error: Error) -> StepFailure {
    StepFailure {
        error,
        stage: QueryFailureStage::AuthorityResolve,
    }
}

fn row_failure(error: Error) -> StepFailure {
    StepFailure {
        error,
        stage: QueryFailureStage::RowProcessing,
    }
}

fn counter_failure() -> StepFailure {
    execution_failure(query_budget_exceeded())
}

fn ordered_index_error(error: cognivium_common::StableError) -> Error {
    if error.retryable {
        Error::Backpressure {
            code: error.code,
            message: error.message,
        }
    } else {
        Error::Conflict(format!("{}: {}", error.code, error.message))
    }
}
