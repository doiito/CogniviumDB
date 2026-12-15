//! A bounded materialized page keeps the original governed result alive.
use std::sync::{Arc, Mutex};

use super::execute::{CursorState, TOKEN_WIRE_PLACEHOLDER, validate_page_rows};
use super::{expired, invalid_request};
use crate::engine::query::result_memory;
use crate::engine::*;

pub(super) struct GovernedCursorState {
    source: Arc<AuthorizedQueryResponse>,
    audit_basis: Option<Arc<query_audit::QueryAuditBasis>>,
    committed_audit: Mutex<Option<Box<QueryAuditPage>>>,
    offset: usize,
    page_rows: usize,
    ordinal: u64,
}

impl std::fmt::Debug for GovernedCursorState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GovernedCursorState")
            .field("offset", &self.offset)
            .field("page_rows", &self.page_rows)
            .field("ordinal", &self.ordinal)
            .finish_non_exhaustive()
    }
}

impl GovernedCursorState {
    pub(super) fn page_rows(&self) -> usize {
        self.page_rows
    }
}

/// A page whose original query authority remains live through publication.
#[must_use]
pub struct AuthorizedQueryPageResponse {
    pub(crate) response: QueryPageResponse,
    authority: PageAuthority,
}

enum PageAuthority {
    Materialized(Arc<AuthorizedQueryResponse>),
    Streaming(Arc<AuthorizedQueryPageWitness>),
}

impl AuthorizedQueryPageResponse {
    pub fn value<'a>(&'a self, database: &Database) -> Result<&'a QueryPageResponse> {
        match &self.authority {
            PageAuthority::Materialized(source) => {
                source.value(database)?;
            }
            PageAuthority::Streaming(witness) => witness.verify(database)?,
        }
        Ok(&self.response)
    }

    pub(crate) fn rollback(&self, database: &Database) {
        database.rollback_query_page_response(&self.response);
    }
}

impl std::fmt::Debug for AuthorizedQueryPageResponse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthorizedQueryPageResponse")
            .finish_non_exhaustive()
    }
}

impl Database {
    /// Materialized governed pages share one fixed snapshot and original
    /// witness. Streaming execution is admitted only after its candidate
    /// authority checks can carry the same witness across continuations.
    pub fn query_page_with_security_context(
        &self,
        mut context: SecurityQueryContext,
        request: &QueryPageRequest,
    ) -> Result<AuthorizedQueryPageResponse> {
        let (tenant, identity) = context.governed_page_identity(self)?;
        match (&request.query, &request.continuation) {
            (Some(query), None) => {
                let config = self.query_pages.config();
                let page_rows = request.page_rows.unwrap_or(config.maximum_page_rows);
                validate_page_rows(page_rows, config.maximum_page_rows)?;
                let hook = context.constrain_query(self, query.max_rows)?;
                let reservation = self.query_pages.reserve(
                    &tenant,
                    Some(identity),
                    Some(context.governed_page_ttl()),
                )?;
                let (mut response, next, authority) = match request.execution.unwrap_or_default() {
                    QueryPageExecution::Materialized => self.begin_governed_materialized(
                        &mut context,
                        query,
                        page_rows,
                        hook.audit_stamp,
                    )?,
                    QueryPageExecution::Streaming | QueryPageExecution::Auto => {
                        let allow_fallback = request.execution == Some(QueryPageExecution::Auto);
                        match super::streaming::begin_secured(
                            self,
                            context,
                            query,
                            page_rows,
                            allow_fallback,
                            &hook,
                        )? {
                            super::streaming::SecuredBegin::Streaming(response, next, witness) => {
                                (*response, next, PageAuthority::Streaming(witness))
                            }
                            super::streaming::SecuredBegin::Fallback(mut context) => {
                                let result = self.begin_governed_materialized(
                                    &mut context,
                                    query,
                                    page_rows,
                                    hook.audit_stamp,
                                )?;
                                self.query_pages.record_auto_fallback();
                                result
                            }
                        }
                    }
                };
                if let Some(next) = next {
                    response.continuation = Some(reservation.publish(next)?);
                    response.complete = false;
                    response._continuation_newly_published = true;
                }
                self.query_pages.record_session(response.receipt.execution);
                Ok(AuthorizedQueryPageResponse {
                    response,
                    authority,
                })
            }
            (None, Some(continuation)) if request.execution.is_none() => {
                let token = self
                    .query_pages
                    .resolve(&tenant, continuation, Some(identity))?;
                let page_rows = match &token.cursor {
                    CursorState::GovernedMaterialized(cursor) => cursor.page_rows,
                    CursorState::GovernedStreaming(cursor) => cursor.page_rows(),
                    _ => return Err(expired()),
                };
                if request.page_rows.is_some_and(|rows| rows != page_rows) {
                    return Err(invalid_request(
                        "page_rows cannot change after a query page session starts",
                    ));
                }
                let _execution = token.lock_execution()?;
                let (mut response, next, authority) = match &token.cursor {
                    CursorState::GovernedMaterialized(cursor) => {
                        let (response, next) = self.execute_governed_cursor(cursor)?;
                        self.commit_governed_materialized_page(&context, cursor, &response)?;
                        (
                            response,
                            next.map(CursorState::GovernedMaterialized),
                            PageAuthority::Materialized(Arc::clone(&cursor.source)),
                        )
                    }
                    CursorState::GovernedStreaming(cursor) => {
                        let (response, next) = super::streaming::execute(self, cursor)
                            .map_err(|failure| failure.error)?;
                        super::streaming::commit_audit_page(
                            self,
                            cursor,
                            &response,
                            Some(&context),
                        )?;
                        let witness = cursor.witness().ok_or_else(expired)?;
                        (response, next, PageAuthority::Streaming(witness))
                    }
                    _ => return Err(expired()),
                };
                if let Some(next) = next {
                    let (successor, created) = self.query_pages.publish_successor(&token, next)?;
                    response.continuation = Some(successor);
                    response.complete = false;
                    response._continuation_newly_published = created;
                    response._predecessor = Some(continuation.to_owned());
                }
                Ok(AuthorizedQueryPageResponse {
                    response,
                    authority,
                })
            }
            (None, Some(_)) => Err(invalid_request(
                "execution cannot change after a query page session starts",
            )),
            _ => Err(invalid_request(
                "exactly one of query or continuation must be provided",
            )),
        }
    }

    fn begin_governed_materialized(
        &self,
        context: &mut SecurityQueryContext,
        query: &QueryRequest,
        page_rows: usize,
        expected_audit: Option<cognivium_hook_ir::RuleStamp>,
    ) -> Result<(QueryPageResponse, Option<CursorState>, PageAuthority)> {
        let (source, audit_basis) =
            self.query_with_security_context_for_pages(context, query, page_rows)?;
        if audit_basis
            .as_ref()
            .map(query_audit::QueryAuditBasis::rule_stamp)
            != expected_audit
        {
            return Err(Error::Forbidden);
        }
        let source = Arc::new(source);
        let cursor = GovernedCursorState {
            source: Arc::clone(&source),
            audit_basis: audit_basis.map(Arc::new),
            committed_audit: Mutex::new(None),
            offset: 0,
            page_rows,
            ordinal: 0,
        };
        let (response, next) = self.execute_governed_cursor(&cursor)?;
        self.commit_governed_materialized_page(context, &cursor, &response)?;
        Ok((
            response,
            next.map(CursorState::GovernedMaterialized),
            PageAuthority::Materialized(source),
        ))
    }

    fn execute_governed_cursor(
        &self,
        cursor: &GovernedCursorState,
    ) -> Result<(QueryPageResponse, Option<GovernedCursorState>)> {
        let source = cursor.source.value(self)?;
        let total_rows = source.rows.len();
        if cursor.offset > total_rows {
            return Err(Error::Corruption {
                offset: 0,
                reason: "governed query page offset exceeds the result".into(),
            });
        }
        let next_offset = cursor
            .offset
            .saturating_add(cursor.page_rows)
            .min(total_rows);
        let (rows, mut memory) = result_memory::clone_response_rows(
            &source.rows[cursor.offset..next_offset],
            &self.query_result_memory,
        )?;
        let next = (next_offset < total_rows).then(|| GovernedCursorState {
            source: Arc::clone(&cursor.source),
            audit_basis: cursor.audit_basis.clone(),
            committed_audit: Mutex::new(None),
            offset: next_offset,
            page_rows: cursor.page_rows,
            ordinal: cursor.ordinal.saturating_add(1),
        });
        let mut response = QueryPageResponse {
            mode: source.mode,
            snapshot_seq: source.snapshot_seq,
            valid_time: source.valid_time,
            rows,
            continuation: next.as_ref().map(|_| TOKEN_WIRE_PLACEHOLDER.to_owned()),
            complete: next.is_none(),
            receipt: QueryPageReceipt {
                ordinal: cursor.ordinal,
                row_offset: cursor.offset,
                next_row_offset: next_offset,
                total_rows: Some(total_rows),
                source_plan_digest: source.plan.plan_digest.clone(),
                source_physical_plan_digest: source.plan.physical_plan_digest.clone(),
                source_scanned_rows: source.plan.scanned_rows,
                storage_typed_scan: source.plan.storage_typed_scan.clone(),
                result_admitted_bytes: usize::MAX,
                result_retained_bytes: usize::MAX,
                execution: QueryPageExecution::Materialized,
                source_complete: true,
                ordered_identity_candidates: 0,
                authority_point_reads: 0,
                authority_point_batch_calls: 0,
            },
            _result_memory: None,
            _continuation_newly_published: false,
            _predecessor: None,
        };
        let retained = memory.admit_page_response(&response)?;
        response.receipt.result_admitted_bytes = memory.bytes();
        response.receipt.result_retained_bytes = retained;
        response._result_memory = Some(memory.finish());
        cursor.source.value(self)?;
        self.query_pages
            .record_page(QueryPageExecution::Materialized);
        Ok((response, next))
    }

    fn commit_governed_materialized_page(
        &self,
        context: &SecurityQueryContext,
        cursor: &GovernedCursorState,
        response: &QueryPageResponse,
    ) -> Result<()> {
        let Some(basis) = cursor.audit_basis.as_ref() else {
            return Ok(());
        };
        if response.snapshot_seq != cursor.source.value(self)?.snapshot_seq {
            return Err(Error::Forbidden);
        }
        let page = basis.page(
            QueryAuditPublication::MaterializedPage,
            response.receipt.ordinal,
            &response.rows,
        )?;
        let mut committed = cursor.committed_audit.lock().map_err(lock_error)?;
        if let Some(previous) = committed.as_ref() {
            if previous.as_ref() != &page {
                return Err(Error::Conflict(
                    "query page retry differs from its committed audit".into(),
                ));
            }
            context.verify_audit(self)?;
            cursor.source.value(self)?;
            return Ok(());
        }
        self.commit_query_audit_page(context, page.clone(), &|| {
            cursor.source.value(self)?;
            Ok(())
        })?;
        *committed = Some(Box::new(page));
        Ok(())
    }
}
