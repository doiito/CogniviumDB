use std::fmt;
use std::mem;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use cognivium_index_ordered::{
    OrderedIdentityDomain, OrderedIdentityReadSnapshot, OrderedRelationshipTargetReadSnapshot,
};
use cognivium_policy::ObjectKind;
use cognivium_types::{CommitSeq, TenantId};

use super::execute::{CursorState, TOKEN_WIRE_PLACEHOLDER};
use super::invalid_request;
use crate::engine::authority::{AuthorityReadSnapshot, AuthorityRepository};
use crate::engine::query::{keys::Candidates, planning, result_memory};
use crate::engine::query_context::QueryHookConstraint;
use crate::engine::*;

mod relationship;
#[cfg(feature = "sql")]
pub(super) mod sql;

const AUTHORITY_BATCH_ROWS: usize = 256;
const MAX_LOGICAL_ID_BYTES: usize = 4_096;
const MAX_AUTHORIZED_ID_BYTES: usize = 256;
const IDENTITY_ALLOCATION_OVERHEAD: usize = 32;

struct StreamingSession {
    tenant: String,
    tenant_id: TenantId,
    query: BoundQuery,
    plan_digest: String,
    physical_plan_digest: String,
    authority: Arc<dyn AuthorityReadSnapshot>,
    identities: Arc<dyn OrderedIdentityReadSnapshot>,
    candidates: Option<Candidates>,
    #[cfg(feature = "sql")]
    sql_scan: Option<sql::ScanScope>,
    relationship_targets: Option<Box<dyn OrderedRelationshipTargetReadSnapshot>>,
    started: Instant,
    deadline: Duration,
    max_scan_rows: usize,
    max_expanded_edges: usize,
    page_rows: usize,
    _metadata_memory: QueryResultLease,
    _cursor_memory: QueryResultLease,
    security: Option<SecuredStreaming>,
}

struct SecuredStreaming {
    context: Arc<Mutex<SecurityQueryContext>>,
    witness: Arc<AuthorizedQueryPageWitness>,
    authorization: StreamingAuthorization,
    audit_basis: Option<Arc<query_audit::QueryAuditBasis>>,
}

enum StreamingAuthorization {
    Entity(cognivium_query::QueryAuthorizationTarget),
    Relationship(relationship::Authorization),
}

pub(super) enum SecuredBegin {
    Streaming(
        Box<QueryPageResponse>,
        Option<CursorState>,
        Arc<AuthorizedQueryPageWitness>,
    ),
    Fallback(SecurityQueryContext),
}

pub(super) struct StreamingCursorState {
    session: Arc<StreamingSession>,
    committed_audit: Mutex<Option<Box<QueryAuditPage>>>,
    after: Option<String>,
    relationship: Option<relationship::Cursor>,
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
    relationship: Option<relationship::Cursor>,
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
            .field("relationship", &self.relationship)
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

    pub(super) fn witness(&self) -> Option<Arc<AuthorizedQueryPageWitness>> {
        self.session
            .security
            .as_ref()
            .map(|security| Arc::clone(&security.witness))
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
    let candidates = (planned.physical.operators.first()
        == Some(&PhysicalOperator::AuthorityKeyLookup))
    .then(|| Candidates::from_query(&database.query_result_memory, &planned.query))
    .transpose()
    .map_err(QueryFailure::without_receipt)?;
    let session = Arc::new(StreamingSession {
        candidates,
        tenant: tenant.to_owned(),
        tenant_id,
        query: planned.query,
        plan_digest: planned.trace.plan_digest,
        physical_plan_digest: planned.trace.physical_plan_digest,
        authority: authority.into(),
        identities: identities.into(),
        #[cfg(feature = "sql")]
        sql_scan: None,
        relationship_targets: None,
        started,
        deadline: Duration::from_millis(request.deadline_ms),
        max_scan_rows: request.max_scan_rows,
        max_expanded_edges: request.max_expanded_edges,
        page_rows,
        _metadata_memory: metadata_memory,
        _cursor_memory: cursor_memory,
        security: None,
    });
    execute(
        database,
        &StreamingCursorState {
            session,
            committed_audit: Mutex::new(None),
            after: None,
            relationship: None,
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

pub(super) fn begin_secured(
    database: &Database,
    context: SecurityQueryContext,
    request: &QueryRequest,
    page_rows: usize,
    allow_fallback: bool,
    hook: &QueryHookConstraint,
) -> Result<SecuredBegin> {
    super::super::validate_query_request("governed", request)?;
    let (tenant, snapshot, _) = context.governed_query_scope(
        database,
        hook.maximum_rows,
        Duration::from_millis(request.deadline_ms),
    )?;
    let mut planned = planning::prepare_secured(
        database,
        snapshot,
        request,
        hook.maximum_rows,
        hook.primary_id_prefix.as_deref(),
    )?;
    context.bind_hook_plan_trace(&mut planned.planned.trace);
    let authorization = if eligible(&planned.planned.query) {
        let requirement = planned
            .authorization
            .targets()
            .first()
            .filter(|target| {
                planned.authorization.targets().len() == 1
                    && target.alias() == planned.planned.query.primary_alias
                    && target.entity() == planned.planned.query.entity
            })
            .ok_or_else(|| {
                Error::InvalidInput("governed streaming authorization plan is invalid".into())
            })?
            .clone();
        StreamingAuthorization::Entity(requirement)
    } else if relationship::eligible(&planned.planned.query) {
        StreamingAuthorization::Relationship(relationship::Authorization::new(
            &planned.planned.query,
            &planned.authorization,
        )?)
    } else {
        if allow_fallback {
            return Ok(SecuredBegin::Fallback(context));
        }
        database.query_pages.record_streaming_rejection();
        return Err(invalid_request(
            "governed streaming pages require a single Claim/Resource query or one outgoing SUBJECT/OBJECT/EVIDENCED_BY hop without aggregate, ORDER BY, or EXPLAIN",
        ));
    };
    let audit_basis = hook
        .audit_stamp
        .map(|stamp| {
            query_audit::prepare_streaming_query_audit_basis(
                &context,
                request,
                &planned.authorization,
                &planned.planned.trace,
                snapshot,
                stamp,
                page_rows,
            )
        })
        .transpose()?
        .map(Arc::new);
    let durable_head = database.state.read().map_err(lock_error)?.commit_seq;
    if durable_head < snapshot {
        return Err(Error::Conflict(
            "query authority state is behind its fixed snapshot".into(),
        ));
    }
    let identities = match database.ordered_identities.capture(CommitSeq(durable_head)) {
        Ok(identities) => identities,
        Err(_) if allow_fallback => return Ok(SecuredBegin::Fallback(context)),
        Err(error) => {
            database.query_pages.record_streaming_rejection();
            return Err(ordered_index_error(error));
        }
    };
    let relationship_targets = if matches!(
        &authorization,
        StreamingAuthorization::Relationship(authorization)
            if relationship::uses_resource_target_directory(authorization)
    ) {
        match database
            .ordered_identities
            .capture_relationship_targets(CommitSeq(durable_head))
        {
            Ok(targets) => Some(targets),
            Err(error)
                if error.retryable
                    || error.code.as_str() == "ORDERED_RELATIONSHIP_TARGET_UNSUPPORTED" =>
            {
                None
            }
            Err(error) => {
                database.query_pages.record_streaming_rejection();
                return Err(ordered_index_error(error));
            }
        }
    } else {
        None
    };
    let authority =
        AuthorityRepository::capture_authority(&database.storage, durable_head, snapshot)?;
    let tenant_id = TenantId::parse(&tenant).map_err(|error| Error::InvalidInput(error.message))?;
    let metadata_memory = database.query_result_memory.retain_serialized(&(
        &tenant,
        &planned.planned.query,
        &planned.planned.trace,
        &planned.authorization,
        page_rows,
        request.max_scan_rows,
    ))?;
    let cursor_identity_slots = match &authorization {
        StreamingAuthorization::Entity(_) => 2,
        StreamingAuthorization::Relationship(_) => 8,
    };
    let cursor_memory = database.query_result_memory.retain_bytes(
        cursor_identity_slots
            * (MAX_LOGICAL_ID_BYTES + mem::size_of::<String>() + IDENTITY_ALLOCATION_OVERHEAD),
    )?;
    let relationship_cursor = matches!(&authorization, StreamingAuthorization::Relationship(_))
        .then(relationship::Cursor::default);
    let witness = Arc::new(context.capture_query_page_witness());
    let session = Arc::new(StreamingSession {
        candidates: None,
        tenant,
        tenant_id,
        query: planned.planned.query,
        plan_digest: planned.planned.trace.plan_digest,
        physical_plan_digest: planned.planned.trace.physical_plan_digest,
        authority: authority.into(),
        identities: identities.into(),
        #[cfg(feature = "sql")]
        sql_scan: None,
        relationship_targets,
        started: Instant::now(),
        deadline: Duration::from_millis(request.deadline_ms),
        max_scan_rows: request.max_scan_rows,
        max_expanded_edges: request.max_expanded_edges,
        page_rows,
        _metadata_memory: metadata_memory,
        _cursor_memory: cursor_memory,
        security: Some(SecuredStreaming {
            context: Arc::new(Mutex::new(context)),
            witness: Arc::clone(&witness),
            authorization,
            audit_basis,
        }),
    });
    let cursor = StreamingCursorState {
        session,
        committed_audit: Mutex::new(None),
        after: None,
        relationship: relationship_cursor,
        scanned: 0,
        skipped: 0,
        emitted: 0,
        ordered_identity_candidates: 0,
        authority_point_reads: 0,
        authority_point_batch_calls: 0,
        ordinal: 0,
    };
    let (response, next) = execute(database, &cursor).map_err(|failure| failure.error)?;
    commit_audit_page(database, &cursor, &response, None)?;
    Ok(SecuredBegin::Streaming(Box::new(response), next, witness))
}

pub(super) fn commit_audit_page(
    database: &Database,
    cursor: &StreamingCursorState,
    response: &QueryPageResponse,
    fresh_context: Option<&SecurityQueryContext>,
) -> Result<()> {
    let Some(security) = cursor.session.security.as_ref() else {
        return Ok(());
    };
    let Some(basis) = security.audit_basis.as_ref() else {
        return Ok(());
    };
    if response.snapshot_seq != cursor.session.query.snapshot {
        return Err(Error::Forbidden);
    }
    let page = basis.page(
        QueryAuditPublication::StreamingPage,
        response.receipt.ordinal,
        &response.rows,
    )?;
    let mut committed = cursor.committed_audit.lock().map_err(lock_error)?;
    if let Some(previous) = committed.as_ref() {
        if previous.as_ref() != &page {
            return Err(Error::Conflict(
                "streaming page retry differs from its committed audit".into(),
            ));
        }
        if let Some(context) = fresh_context {
            context.verify_audit(database)?;
        }
        security.witness.verify(database)?;
        return Ok(());
    }
    let context = security.context.lock().map_err(lock_error)?;
    database.commit_query_audit_page(&context, page.clone(), &|| {
        if let Some(context) = fresh_context {
            context.verify_audit(database)?;
        }
        security.witness.verify(database)
    })?;
    *committed = Some(Box::new(page));
    Ok(())
}

pub(super) fn execute(
    database: &Database,
    cursor: &StreamingCursorState,
) -> std::result::Result<(QueryPageResponse, Option<CursorState>), QueryFailure> {
    let session = &cursor.session;
    let page_started = if session.security.is_some() {
        Instant::now()
    } else {
        session.started
    };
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
        relationship: cursor.relationship.clone(),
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
        scan_page(
            database,
            session,
            page_started,
            &mut progress,
            &mut collector,
        )
        .map_err(|step_failure| {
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
        let next = StreamingCursorState {
            session: Arc::clone(session),
            committed_audit: Mutex::new(None),
            after: progress.after.clone(),
            relationship: progress.relationship.clone(),
            scanned: progress.scanned,
            skipped: progress.skipped,
            emitted: progress.emitted,
            ordered_identity_candidates: progress.ordered_identity_candidates,
            authority_point_reads: progress.authority_point_reads,
            authority_point_batch_calls: progress.authority_point_batch_calls,
            ordinal: cursor.ordinal.saturating_add(1),
        };
        if session.security.is_some() {
            CursorState::GovernedStreaming(next)
        } else {
            CursorState::Streaming(next)
        }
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
            source_plan_digest: session.plan_digest.clone(),
            source_physical_plan_digest: session.physical_plan_digest.clone(),
            source_scanned_rows: Some(if session.security.is_some() {
                progress.authority_point_reads
            } else {
                progress.scanned
            }),
            storage_typed_scan: None,
            result_admitted_bytes: usize::MAX,
            result_retained_bytes: usize::MAX,
            execution: QueryPageExecution::Streaming,
            source_complete: complete,
            ordered_identity_candidates: if session.security.is_some() {
                0
            } else {
                progress.ordered_identity_candidates
            },
            authority_point_reads: progress.authority_point_reads,
            authority_point_batch_calls: progress.authority_point_batch_calls,
        },
        _result_memory: None,
        _continuation_newly_published: false,
        _predecessor: None,
    };
    let discarded = response.rows.len();
    let retained = memory.admit_page_response(&response).map_err(|error| {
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
    page_started: Instant,
    progress: &mut Progress,
    collector: &mut result_memory::QueryPageRowCollector,
) -> std::result::Result<bool, StepFailure> {
    if let Some(mut cursor) = progress.relationship.take() {
        let security = session.security.as_ref().ok_or_else(|| {
            authority_failure(Error::Conflict(
                "relationship streaming lacks its security context".into(),
            ))
        })?;
        let StreamingAuthorization::Relationship(authorization) = &security.authorization else {
            return Err(authority_failure(Error::Conflict(
                "relationship streaming authorization shape changed".into(),
            )));
        };
        let result = relationship::scan_page(
            database,
            session,
            security,
            authorization,
            page_started,
            progress,
            &mut cursor,
            collector,
        );
        progress.relationship = Some(cursor);
        return result;
    }
    loop {
        query_deadline(page_started, session.deadline).map_err(execution_failure)?;
        if collector.len() >= session.page_rows || progress.emitted >= session.query.limit {
            return Ok(false);
        }
        let mut batch = collect_identity_batch(database, session, progress, collector.len())?;
        if batch.ids.is_empty() {
            return Ok(batch.exhausted);
        }
        admit_candidate_work(session, progress, &batch.ids)?;
        let authorized_kinds = if let Some(security) = &session.security {
            let StreamingAuthorization::Entity(requirement) = &security.authorization else {
                return Err(authority_failure(Error::Conflict(
                    "entity streaming authorization shape changed".into(),
                )));
            };
            Some(authorize_identity_batch(
                database,
                session,
                security,
                requirement,
                session.query.entity,
                progress,
                &mut batch,
            )?)
        } else {
            None
        };
        #[cfg(feature = "sql")]
        if session.security.is_some()
            && let Some(scope) = &session.sql_scan
        {
            scope.charge(batch.ids.len()).map_err(execution_failure)?;
        }
        if batch.ids.is_empty() {
            if batch.exhausted {
                return Ok(true);
            }
            continue;
        }
        query_deadline(page_started, session.deadline).map_err(execution_failure)?;
        progress.authority_point_batch_calls = progress
            .authority_point_batch_calls
            .checked_add(1)
            .ok_or_else(counter_failure)?;
        progress.authority_point_reads = progress
            .authority_point_reads
            .checked_add(batch.ids.len())
            .ok_or_else(counter_failure)?;
        let deadline = Deadline::after(session.deadline.saturating_sub(page_started.elapsed()));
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
                for (index, (logical_id, claim)) in batch.ids.iter().zip(claims).enumerate() {
                    let Some(claim) = claim else {
                        continue;
                    };
                    if authorized_kinds.is_some()
                        && (claim.tenant_id != session.tenant
                            || claim.id != *logical_id
                            || authorized_kinds.as_ref().and_then(|kinds| kinds.get(index))
                                != Some(&ObjectKind::Claim))
                    {
                        return Err(authority_failure(Error::Conflict(
                            "governed streaming Claim identity changed after authorization".into(),
                        )));
                    }
                    process_claim(
                        session,
                        page_started,
                        progress,
                        collector,
                        logical_id,
                        &claim,
                    )?;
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
                for (index, (logical_id, resource)) in batch.ids.iter().zip(resources).enumerate() {
                    let Some(resource) = resource else {
                        continue;
                    };
                    if authorized_kinds.is_some()
                        && (resource.tenant_id != session.tenant
                            || resource.id != *logical_id
                            || authorized_kinds.as_ref().and_then(|kinds| kinds.get(index))
                                != Some(
                                    &ObjectLabelTarget::for_resource(
                                        &resource.id,
                                        &resource.payload,
                                    )
                                    .kind,
                                ))
                    {
                        return Err(authority_failure(Error::Conflict(
                            "governed streaming Resource identity changed after authorization"
                                .into(),
                        )));
                    }
                    process_resource(
                        session,
                        page_started,
                        progress,
                        collector,
                        logical_id,
                        &resource,
                    )?;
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
    if let Some(candidates) = &session.candidates {
        let (ids, exhausted) = candidates.batch(progress.after.as_deref(), maximum);
        let bytes = ids
            .iter()
            .map(|id| id.len() + mem::size_of::<String>() + IDENTITY_ALLOCATION_OVERHEAD)
            .sum::<usize>();
        let memory = database
            .query_result_memory
            .retain_bytes(bytes.max(1))
            .map_err(execution_failure)?;
        return Ok(IdentityBatch {
            ids: ids.to_vec(),
            exhausted,
            _memory: memory,
        });
    }
    let domain = match session.query.entity {
        EntityKind::Claim => OrderedIdentityDomain::Claim,
        EntityKind::Resource => OrderedIdentityDomain::Resource,
        EntityKind::Evidence => unreachable!("streaming eligibility rejected Evidence"),
    };
    collect_ordered_identity_batch(
        database,
        session,
        domain,
        progress.after.as_deref(),
        maximum,
    )
}

fn collect_ordered_identity_batch(
    database: &Database,
    session: &StreamingSession,
    domain: OrderedIdentityDomain,
    after: Option<&str>,
    maximum: usize,
) -> std::result::Result<IdentityBatch, StepFailure> {
    let bytes = maximum
        .checked_mul(
            mem::size_of::<String>()
                .checked_add(MAX_LOGICAL_ID_BYTES)
                .and_then(|bytes| bytes.checked_add(IDENTITY_ALLOCATION_OVERHEAD))
                .and_then(|bytes| {
                    if session.security.is_some() {
                        bytes.checked_add(
                            mem::size_of::<String>()
                                + 2 * mem::size_of::<ObjectKind>()
                                + MAX_AUTHORIZED_ID_BYTES,
                        )
                    } else {
                        Some(bytes)
                    }
                })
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
    let receipt = session
        .identities
        .visit_after(
            domain,
            &session.tenant_id,
            after,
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

fn collect_relationship_target_batch(
    database: &Database,
    session: &StreamingSession,
    link: &str,
    after: Option<&str>,
    maximum: usize,
) -> std::result::Result<IdentityBatch, StepFailure> {
    let bytes = maximum
        .checked_mul(
            mem::size_of::<String>()
                .checked_add(MAX_LOGICAL_ID_BYTES)
                .and_then(|bytes| bytes.checked_add(IDENTITY_ALLOCATION_OVERHEAD))
                .and_then(|bytes| {
                    bytes.checked_add(
                        mem::size_of::<String>()
                            + 2 * mem::size_of::<ObjectKind>()
                            + MAX_AUTHORIZED_ID_BYTES,
                    )
                })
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
            message: "relationship target batch allocation failed".into(),
        })
    })?;
    let mut allocation_failure = false;
    let targets = session.relationship_targets.as_ref().ok_or_else(|| {
        execution_failure(Error::Conflict(
            "relationship target snapshot is unavailable".into(),
        ))
    })?;
    let receipt = targets
        .visit_targets_after(
            &session.tenant_id,
            link,
            after,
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
            message: "relationship target identity allocation failed".into(),
        }));
    }
    Ok(IdentityBatch {
        ids,
        exhausted: receipt.exhausted,
        _memory: memory,
    })
}

fn authorize_identity_batch(
    database: &Database,
    session: &StreamingSession,
    security: &SecuredStreaming,
    requirement: &cognivium_query::QueryAuthorizationTarget,
    entity: EntityKind,
    progress: &mut Progress,
    batch: &mut IdentityBatch,
) -> std::result::Result<Vec<ObjectKind>, StepFailure> {
    let mut candidate_kinds = Vec::new();
    candidate_kinds
        .try_reserve_exact(batch.ids.len())
        .map_err(|_| {
            execution_failure(Error::Backpressure {
                code: "QUERY_RESULT_MEMORY".into(),
                message: "governed streaming type allocation failed".into(),
            })
        })?;
    match entity {
        EntityKind::Claim => candidate_kinds.resize(batch.ids.len(), ObjectKind::Claim),
        EntityKind::Resource => {
            let state = database
                .state
                .read()
                .map_err(lock_error)
                .map_err(authority_failure)?;
            if state.commit_seq < session.query.snapshot {
                return Err(authority_failure(Error::Conflict(
                    "governed streaming kind directory is behind its snapshot".into(),
                )));
            }
            for id in &batch.ids {
                let kind = state
                    .resource
                    .resources
                    .get(id)
                    .filter(|resource| resource.tenant_id == session.tenant)
                    .map(|resource| ObjectLabelTarget::for_resource(id, &resource.payload).kind)
                    .ok_or_else(|| {
                        authority_failure(Error::Conflict(
                            "governed streaming candidate kind is unavailable".into(),
                        ))
                    })?;
                candidate_kinds.push(kind);
            }
        }
        EntityKind::Evidence => candidate_kinds.resize(batch.ids.len(), ObjectKind::Evidence),
    }
    let mut admitted = Vec::new();
    admitted.try_reserve_exact(batch.ids.len()).map_err(|_| {
        execution_failure(Error::Backpressure {
            code: "QUERY_RESULT_MEMORY".into(),
            message: "governed streaming identity allocation failed".into(),
        })
    })?;
    let mut admitted_kinds = Vec::new();
    admitted_kinds
        .try_reserve_exact(batch.ids.len())
        .map_err(|_| {
            execution_failure(Error::Backpressure {
                code: "QUERY_RESULT_MEMORY".into(),
                message: "governed streaming type allocation failed".into(),
            })
        })?;
    let mut context = security.context.lock().map_err(|_| {
        authority_failure(Error::Conflict(
            "governed streaming security context lock poisoned".into(),
        ))
    })?;
    if batch
        .ids
        .iter()
        .any(|id| id.len() > MAX_AUTHORIZED_ID_BYTES)
    {
        return Err(authority_failure(Error::InvalidInput(
            "governed streaming candidate ID exceeds the label bound".into(),
        )));
    }
    let target_bytes = batch
        .ids
        .len()
        .checked_mul(
            std::mem::size_of::<ObjectLabelTarget>()
                + MAX_AUTHORIZED_ID_BYTES
                + std::mem::size_of::<bool>(),
        )
        .ok_or_else(counter_failure)?;
    let _target_scratch = context
        .reserve_governed_query_scratch(target_bytes)
        .map_err(authority_failure)?;
    let mut field_refs = [""; cognivium_query::MAX_QUERY_AUTHORIZATION_FIELDS];
    let field_count = requirement.fields().len();
    if field_count > field_refs.len() {
        return Err(authority_failure(Error::InvalidInput(
            "governed streaming authorization fields exceed the bound".into(),
        )));
    }
    for (slot, field) in field_refs.iter_mut().zip(requirement.fields()) {
        *slot = field;
    }
    let fields = &field_refs[..field_count];
    let mut targets = Vec::new();
    targets.try_reserve_exact(batch.ids.len()).map_err(|_| {
        execution_failure(Error::Backpressure {
            code: "QUERY_RESULT_MEMORY".into(),
            message: "governed streaming target batch allocation failed".into(),
        })
    })?;
    targets.extend(
        batch
            .ids
            .iter()
            .zip(&candidate_kinds)
            .map(|(id, kind)| ObjectLabelTarget {
                kind: *kind,
                id: id.clone(),
            }),
    );
    let decisions = super::super::secured::decide_targets(
        database,
        &mut context,
        requirement,
        fields,
        &targets,
    )
    .map_err(authority_failure)?;
    for ((id, kind), allowed) in batch.ids.drain(..).zip(candidate_kinds).zip(decisions) {
        if allowed {
            progress.scanned = progress
                .scanned
                .checked_add(1)
                .ok_or_else(counter_failure)?;
            if progress.scanned > session.max_scan_rows {
                return Err(execution_failure(query_budget_exceeded()));
            }
            admitted.push(id);
            admitted_kinds.push(kind);
        }
    }
    batch.ids = admitted;
    Ok(admitted_kinds)
}

fn admit_candidate_work(
    session: &StreamingSession,
    progress: &mut Progress,
    ids: &[String],
) -> std::result::Result<(), StepFailure> {
    #[cfg(feature = "sql")]
    if session.security.is_none()
        && let Some(scope) = &session.sql_scan
    {
        scope.charge(ids.len()).map_err(execution_failure)?;
        // Only a completed batch needs its last key. Keep the original
        // row-by-row accounting for overflow and scan-limit failures.
        if let Some(last) = ids.last()
            && let Some(scanned) = progress.scanned.checked_add(ids.len())
            && scanned <= session.max_scan_rows
            && let Some(ordered) =
                progress
                    .ordered_identity_candidates
                    .checked_add(if session.candidates.is_none() {
                        ids.len()
                    } else {
                        0
                    })
        {
            progress.scanned = scanned;
            progress.ordered_identity_candidates = ordered;
            progress.after = Some(last.clone());
            return Ok(());
        }
    }
    for logical_id in ids {
        progress.after = Some(logical_id.clone());
        if session.candidates.is_none() {
            progress.ordered_identity_candidates = progress
                .ordered_identity_candidates
                .checked_add(1)
                .ok_or_else(counter_failure)?;
        }
        if session.security.is_none() {
            progress.scanned = progress
                .scanned
                .checked_add(1)
                .ok_or_else(counter_failure)?;
            if progress.scanned > session.max_scan_rows {
                return Err(execution_failure(query_budget_exceeded()));
            }
        }
    }
    Ok(())
}

fn process_claim(
    session: &StreamingSession,
    page_started: Instant,
    progress: &mut Progress,
    collector: &mut result_memory::QueryPageRowCollector,
    logical_id: &str,
    claim: &Claim,
) -> std::result::Result<(), StepFailure> {
    query_deadline(page_started, session.deadline).map_err(execution_failure)?;
    #[cfg(feature = "sql")]
    if session.sql_scan.is_some() && (claim.tenant_id != session.tenant || claim.id != logical_id) {
        return Err(authority_failure(Error::Conflict(
            "SQL claim identity mismatch".into(),
        )));
    }
    if claim.visible_at(session.query.snapshot, session.query.valid_time)
        && session
            .query
            .predicates
            .iter()
            .all(|predicate| claim_predicate_matches(claim, predicate))
    {
        emit_or_skip(
            session,
            progress,
            collector,
            logical_id,
            claim,
            #[cfg(feature = "sql")]
            &claim.attributes,
            || project_claim(claim, &session.query).map_err(Error::Serialization),
        )?;
    }
    Ok(())
}

fn process_resource(
    session: &StreamingSession,
    page_started: Instant,
    progress: &mut Progress,
    collector: &mut result_memory::QueryPageRowCollector,
    logical_id: &str,
    resource: &ResourceObject,
) -> std::result::Result<(), StepFailure> {
    query_deadline(page_started, session.deadline).map_err(execution_failure)?;
    #[cfg(feature = "sql")]
    if session.sql_scan.is_some()
        && (resource.tenant_id != session.tenant || resource.id != logical_id)
    {
        return Err(authority_failure(Error::Conflict(
            "SQL resource identity mismatch".into(),
        )));
    }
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
        emit_or_skip(
            session,
            progress,
            collector,
            logical_id,
            resource,
            #[cfg(feature = "sql")]
            &resource.attributes,
            || project_resource(resource, &session.query).map_err(Error::Serialization),
        )?;
    }
    Ok(())
}

fn emit_or_skip<T: serde::Serialize>(
    session: &StreamingSession,
    progress: &mut Progress,
    collector: &mut result_memory::QueryPageRowCollector,
    logical_id: &str,
    source: &T,
    #[cfg(feature = "sql")] attributes: &std::collections::BTreeMap<String, serde_json::Value>,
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
        .push_source(
            logical_id,
            source,
            #[cfg(feature = "sql")]
            attributes,
            project,
        )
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
            plan_digest: cursor.session.plan_digest.clone(),
            physical_plan_digest: cursor.session.physical_plan_digest.clone(),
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
