use std::fmt;
use std::sync::Arc;

use super::invalid_request;
use crate::engine::query::result_memory;
use crate::engine::query::validate_query_request;
use crate::engine::*;

const TOKEN_WIRE_PLACEHOLDER: &str = "00000000-0000-4000-8000-000000000000";

struct MaterializedResult {
    mode: ExplainMode,
    snapshot_seq: u64,
    valid_time: TimestampMillis,
    rows: Vec<serde_json::Value>,
    plan: QueryPlanTrace,
    _result_memory: Option<QueryResultLease>,
}

pub(super) struct CursorState {
    result: Arc<MaterializedResult>,
    offset: usize,
    page_rows: usize,
    ordinal: u64,
}

impl fmt::Debug for CursorState {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CursorState")
            .field("snapshot", &self.result.snapshot_seq)
            .field("total_rows", &self.result.rows.len())
            .field("offset", &self.offset)
            .field("page_rows", &self.page_rows)
            .field("ordinal", &self.ordinal)
            .finish_non_exhaustive()
    }
}

impl Database {
    pub fn query_page(
        &self,
        tenant: &str,
        request: &QueryPageRequest,
    ) -> Result<QueryPageResponse> {
        self.query_page_with_receipt(tenant, request)
            .map_err(|failure| failure.error)
    }

    pub fn query_page_with_receipt(
        &self,
        tenant: &str,
        request: &QueryPageRequest,
    ) -> std::result::Result<QueryPageResponse, super::super::QueryFailure> {
        match (&request.query, &request.continuation) {
            (Some(query), None) => self.begin_query_page(tenant, query, request.page_rows),
            (None, Some(continuation)) => self
                .continue_query_page(tenant, continuation, request.page_rows)
                .map_err(super::super::QueryFailure::without_receipt),
            _ => Err(super::super::QueryFailure::without_receipt(
                invalid_request("exactly one of query or continuation must be provided"),
            )),
        }
    }

    fn begin_query_page(
        &self,
        tenant: &str,
        request: &QueryRequest,
        requested_page_rows: Option<usize>,
    ) -> std::result::Result<QueryPageResponse, super::super::QueryFailure> {
        validate_query_request(tenant, request)
            .map_err(super::super::QueryFailure::without_receipt)?;
        let config = self.query_pages.config();
        let page_rows = requested_page_rows.unwrap_or(config.maximum_page_rows);
        validate_page_rows(page_rows, config.maximum_page_rows)
            .map_err(super::super::QueryFailure::without_receipt)?;
        let reservation = self
            .query_pages
            .reserve(tenant)
            .map_err(super::super::QueryFailure::without_receipt)?;
        let response = self.query_with_receipt(tenant, request)?;
        let result = Arc::new(MaterializedResult {
            mode: response.mode,
            snapshot_seq: response.snapshot_seq,
            valid_time: response.valid_time,
            rows: response.rows,
            plan: response.plan,
            _result_memory: response._result_memory,
        });
        let cursor = CursorState {
            result,
            offset: 0,
            page_rows,
            ordinal: 0,
        };
        let (mut response, next) = self
            .execute_query_page_cursor(&cursor)
            .map_err(super::super::QueryFailure::without_receipt)?;
        if let Some(next) = next {
            response.continuation = Some(
                reservation
                    .publish(next)
                    .map_err(super::super::QueryFailure::without_receipt)?,
            );
            response.complete = false;
            response._continuation_newly_published = true;
        }
        Ok(response)
    }

    fn continue_query_page(
        &self,
        tenant: &str,
        continuation: &str,
        requested_page_rows: Option<usize>,
    ) -> Result<QueryPageResponse> {
        let token = self.query_pages.resolve(tenant, continuation)?;
        if requested_page_rows.is_some_and(|rows| rows != token.cursor.page_rows) {
            return Err(invalid_request(
                "page_rows cannot change after a query page session starts",
            ));
        }
        let _execution = token.lock_execution()?;
        let (mut response, next) = self.execute_query_page_cursor(&token.cursor)?;
        if let Some(next) = next {
            let (successor, created) = self.query_pages.publish_successor(&token, next)?;
            response.continuation = Some(successor);
            response.complete = false;
            response._continuation_newly_published = created;
            response._predecessor = Some(continuation.to_owned());
        }
        Ok(response)
    }

    fn execute_query_page_cursor(
        &self,
        cursor: &CursorState,
    ) -> Result<(QueryPageResponse, Option<CursorState>)> {
        let total_rows = cursor.result.rows.len();
        if cursor.offset > total_rows {
            return Err(Error::Corruption {
                offset: 0,
                reason: "query page offset exceeds the materialized result".into(),
            });
        }
        let next_offset = cursor
            .offset
            .saturating_add(cursor.page_rows)
            .min(total_rows);
        let (rows, mut memory) = result_memory::clone_response_rows(
            &cursor.result.rows[cursor.offset..next_offset],
            &self.query_result_memory,
        )?;
        let next = (next_offset < total_rows).then(|| CursorState {
            result: Arc::clone(&cursor.result),
            offset: next_offset,
            page_rows: cursor.page_rows,
            ordinal: cursor.ordinal.saturating_add(1),
        });
        let has_next = next.is_some();
        let mut response = QueryPageResponse {
            mode: cursor.result.mode,
            snapshot_seq: cursor.result.snapshot_seq,
            valid_time: cursor.result.valid_time,
            rows,
            continuation: has_next.then(|| TOKEN_WIRE_PLACEHOLDER.to_owned()),
            complete: !has_next,
            receipt: QueryPageReceipt {
                ordinal: cursor.ordinal,
                row_offset: cursor.offset,
                next_row_offset: next_offset,
                total_rows,
                source_plan_digest: cursor.result.plan.plan_digest.clone(),
                source_physical_plan_digest: cursor.result.plan.physical_plan_digest.clone(),
                source_scanned_rows: cursor.result.plan.scanned_rows,
                storage_typed_scan: cursor.result.plan.storage_typed_scan.clone(),
                result_admitted_bytes: usize::MAX,
                result_retained_bytes: usize::MAX,
            },
            _result_memory: None,
            _continuation_newly_published: false,
            _predecessor: None,
        };
        let retained = memory.admit_response(&response)?;
        response.receipt.result_admitted_bytes = memory.bytes();
        response.receipt.result_retained_bytes = retained;
        response._result_memory = Some(memory.finish());
        Ok((response, next))
    }

    pub(crate) fn rollback_query_page_response(&self, response: &QueryPageResponse) {
        if response._continuation_newly_published
            && let Some(token) = response.continuation.as_deref()
        {
            self.query_pages
                .rollback_successor(response._predecessor.as_deref(), token);
        }
    }
}

fn validate_page_rows(page_rows: usize, maximum: usize) -> Result<()> {
    if page_rows == 0 || page_rows > maximum {
        return Err(invalid_request(format!(
            "page_rows must be within 1..{maximum}"
        )));
    }
    Ok(())
}
