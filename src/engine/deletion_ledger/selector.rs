//! Fixed-head, range-seek selection of due physical deletion obligations.

use std::mem::size_of;
use std::time::Duration;

use cognivium_common::Deadline;
use cognivium_common::read_observer::ReadOperationObserver;
use cognivium_deletion_api::{DeletionDomain, DeletionObligationState};
use cognivium_storage_api::{
    IdRangePageRequest, PointBatchOptions, SnapshotReader, StorageEngine, StorageReadReceipt,
};
use cognivium_types::{CommitSeq, ResourceId};

use super::{format, schedule};
use crate::engine::persistence::{corrupt_message, storage_error};
use crate::engine::{Database, Error, Result, lock_error};

const MAX_PAGE_CANDIDATES: usize = 65_536;
const MAX_DEADLINE_MILLIS: u64 = 300_000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeletionScheduleCursor(ResourceId);

#[derive(Debug, Clone)]
pub struct DeletionSchedulePageRequest {
    pub domain: DeletionDomain,
    pub cutoff_millis: i64,
    pub after: Option<DeletionScheduleCursor>,
    pub max_candidates: usize,
    pub max_schedule_materialized_bytes: usize,
    pub max_ledger_validation_bytes: usize,
    pub deadline_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeletionScheduleCandidate {
    pub tenant_id: String,
    pub deletion_id: String,
    pub domain: DeletionDomain,
    pub next_at_millis: i64,
    pub source_commit_seq: u64,
    pub expected_revision: u64,
    pub expected_revision_commit_seq: u64,
    pub attempt: u32,
    pub retry_commit_seq: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeletionSchedulePage {
    pub authority_head: u64,
    pub scanned_rows: usize,
    pub candidates: Vec<DeletionScheduleCandidate>,
    pub next_after: Option<DeletionScheduleCursor>,
    pub ledger_validation_bytes: usize,
    pub read: StorageReadReceipt,
}

impl Database {
    pub fn due_deletion_obligations(
        &self,
        request: &DeletionSchedulePageRequest,
    ) -> Result<DeletionSchedulePage> {
        validate_request(request)?;
        if request.max_candidates > self.config.storage.max_range_page_rows
            || request.max_schedule_materialized_bytes
                > self.config.storage.max_range_page_materialized_bytes
        {
            return Err(Error::InvalidInput(
                "deletion schedule page exceeds the configured storage provider limits".into(),
            ));
        }
        let deadline = Deadline::after(Duration::from_millis(request.deadline_ms));
        let (lower, upper) = schedule::due_range(request.domain, request.cutoff_millis)?;
        if request
            .after
            .as_ref()
            .is_some_and(|cursor| cursor.0 < lower || cursor.0 >= upper)
        {
            return Err(Error::InvalidInput(
                "deletion schedule cursor is outside the requested domain and cutoff".into(),
            ));
        }
        let candidate_slots = request
            .max_candidates
            .checked_mul(size_of::<DeletionScheduleCandidate>())
            .ok_or_else(|| schedule_limit("deletion schedule candidate memory overflow"))?;
        let retained_bytes = request
            .max_schedule_materialized_bytes
            .checked_add(request.max_ledger_validation_bytes)
            .and_then(|bytes| bytes.checked_add(candidate_slots))
            .ok_or_else(|| schedule_limit("deletion schedule memory plan overflow"))?;
        let _memory = self
            .resource_governor
            .retained_memory()
            .reserve(retained_bytes)
            .map_err(schedule_resource_error)?;

        let (authority_head, snapshot) = {
            let _commit_guard = self.lock_consistent_read()?;
            let authority_head = self.state.read().map_err(lock_error)?.commit_seq;
            if self.storage.head().map_err(storage_error)?.0 != authority_head {
                return Err(Error::Conflict(
                    "deletion schedule authority requires recovery".into(),
                ));
            }
            let snapshot = self
                .storage
                .snapshot(CommitSeq(authority_head))
                .map_err(storage_error)?;
            (authority_head, snapshot)
        };
        let read_observer = ReadOperationObserver::new();
        let page = snapshot
            .scan_id_range_page(&IdRangePageRequest {
                lower_inclusive: lower,
                upper_exclusive: upper,
                after: request.after.as_ref().map(|cursor| cursor.0.clone()),
                max_rows: request.max_candidates,
                max_materialized_bytes: request.max_schedule_materialized_bytes,
                deadline: Some(deadline),
                observer: Some(read_observer.clone()),
            })
            .map_err(selector_storage_error)?;
        let mut read = page.read;
        let scanned_rows = page.rows.len();
        let mut candidates = Vec::new();
        candidates
            .try_reserve_exact(page.rows.len())
            .map_err(|_| schedule_limit("deletion schedule result allocation failed"))?;
        let mut ledger_validation_bytes = 0usize;
        for row in page.rows {
            deadline.check().map_err(selector_storage_error)?;
            let entry = schedule::decode(&row)?;
            if entry.domain != request.domain || entry.next_at_millis > request.cutoff_millis {
                return Err(corrupt_message(
                    "deletion schedule row escaped its domain or due range",
                ));
            }
            let ledger = read_ledger(
                snapshot.as_ref(),
                &entry.tenant_id,
                &entry.deletion_id,
                deadline,
                &read_observer,
            )?;
            ledger_validation_bytes = ledger_validation_bytes
                .checked_add(snapshot_row_bytes(&ledger)?)
                .ok_or_else(|| schedule_limit("deletion ledger validation size overflow"))?;
            if ledger_validation_bytes > request.max_ledger_validation_bytes {
                return Err(schedule_limit(
                    "deletion ledger validation exceeds the requested byte limit",
                ));
            }
            let record = format::decode(&ledger, &entry.tenant_id, &entry.deletion_id)?;
            let obligation = record
                .obligations
                .iter()
                .find(|obligation| obligation.domain == entry.domain)
                .ok_or_else(|| corrupt_message("deletion schedule domain is absent from ledger"))?;
            if record.hold.is_some()
                || record.intent.source_commit_seq != entry.source_commit_seq
                || record.revision != entry.expected_revision
                || record.revision_commit_seq != entry.expected_revision_commit_seq
                || obligation.state != DeletionObligationState::Pending
                || obligation.proof.is_some()
            {
                return Err(corrupt_message(
                    "deletion schedule row disagrees with its fixed-head ledger revision",
                ));
            }
            let retry = read_retry(
                snapshot.as_ref(),
                &entry.tenant_id,
                &entry.deletion_id,
                entry.domain,
                deadline,
                &read_observer,
            )?;
            if let Some((row, retry)) = retry.as_ref() {
                ledger_validation_bytes = ledger_validation_bytes
                    .checked_add(snapshot_row_bytes(row)?)
                    .ok_or_else(|| schedule_limit("deletion retry validation size overflow"))?;
                if ledger_validation_bytes > request.max_ledger_validation_bytes {
                    return Err(schedule_limit(
                        "deletion ledger and retry validation exceeds the requested byte limit",
                    ));
                }
                if retry.source_commit_seq != record.intent.source_commit_seq
                    || retry.target_digest != record.intent.targets.digest
                {
                    return Err(corrupt_message(
                        "deletion retry row disagrees with its fixed-head ledger intent",
                    ));
                }
                if retry.next_at_millis > request.cutoff_millis {
                    continue;
                }
            }
            let next_at_millis = retry
                .as_ref()
                .map_or(entry.next_at_millis, |(_, retry)| retry.next_at_millis);
            let attempt = retry
                .as_ref()
                .map_or(entry.attempt, |(_, retry)| retry.attempt);
            let retry_commit_seq = retry.as_ref().map(|(_, retry)| retry.retry_commit_seq);
            candidates.push(DeletionScheduleCandidate {
                tenant_id: entry.tenant_id,
                deletion_id: entry.deletion_id,
                domain: entry.domain,
                next_at_millis,
                source_commit_seq: entry.source_commit_seq,
                expected_revision: entry.expected_revision,
                expected_revision_commit_seq: entry.expected_revision_commit_seq,
                attempt,
                retry_commit_seq,
            });
        }
        read.operation = read_observer.receipt();
        Ok(DeletionSchedulePage {
            authority_head,
            scanned_rows,
            candidates,
            next_after: page.next_after.map(DeletionScheduleCursor),
            ledger_validation_bytes,
            read,
        })
    }
}

fn read_retry(
    snapshot: &dyn SnapshotReader,
    tenant_id: &str,
    deletion_id: &str,
    domain: DeletionDomain,
    deadline: Deadline,
    observer: &ReadOperationObserver,
) -> Result<
    Option<(
        cognivium_storage_api::SnapshotRow,
        super::retry::DeletionRetryState,
    )>,
> {
    let rows = snapshot
        .get_rows_with_options(
            &[super::retry::key(tenant_id, deletion_id, domain)?],
            PointBatchOptions {
                deadline: Some(deadline),
                observer: Some(observer.clone()),
            },
        )
        .map_err(storage_error)?;
    let Some(row) = rows.into_iter().next().flatten() else {
        return Ok(None);
    };
    let retry = super::retry::decode(&row, tenant_id, deletion_id, domain)?;
    Ok(Some((row, retry)))
}

fn validate_request(request: &DeletionSchedulePageRequest) -> Result<()> {
    if !request.domain.is_physical()
        || request.cutoff_millis <= 0
        || request.max_candidates == 0
        || request.max_candidates > MAX_PAGE_CANDIDATES
        || request.max_schedule_materialized_bytes == 0
        || request.max_ledger_validation_bytes == 0
        || request.deadline_ms == 0
        || request.deadline_ms > MAX_DEADLINE_MILLIS
    {
        return Err(Error::InvalidInput(
            "deletion schedule domain, cutoff, limits, and deadline must be valid and bounded"
                .into(),
        ));
    }
    Ok(())
}

fn read_ledger(
    snapshot: &dyn SnapshotReader,
    tenant_id: &str,
    deletion_id: &str,
    deadline: Deadline,
    observer: &ReadOperationObserver,
) -> Result<cognivium_storage_api::SnapshotRow> {
    let rows = snapshot
        .get_rows_with_options(
            &[format::key(tenant_id, deletion_id)],
            PointBatchOptions {
                deadline: Some(deadline),
                observer: Some(observer.clone()),
            },
        )
        .map_err(storage_error)?;
    rows.into_iter()
        .next()
        .flatten()
        .ok_or_else(|| corrupt_message("deletion schedule references a missing ledger record"))
}

fn snapshot_row_bytes(row: &cognivium_storage_api::SnapshotRow) -> Result<usize> {
    size_of::<cognivium_storage_api::SnapshotRow>()
        .checked_add(row.resource_id.as_str().len())
        .and_then(|bytes| bytes.checked_add(row.type_url.len()))
        .and_then(|bytes| bytes.checked_add(row.payload.len()))
        .ok_or_else(|| schedule_limit("deletion ledger row size overflow"))
}

fn selector_storage_error(error: cognivium_common::StableError) -> Error {
    match error.code.as_str() {
        "DEADLINE_EXCEEDED" => Error::DeadlineExceeded,
        "INVALID_RANGE_PAGE" => Error::InvalidInput(error.message),
        _ => storage_error(error),
    }
}

fn schedule_resource_error(error: cognivium_common::StableError) -> Error {
    if error.retryable {
        return Error::Backpressure {
            code: error.code,
            message: error.message,
        };
    }
    Error::InvalidInput(format!("{}: {}", error.code, error.message))
}

fn schedule_limit(message: impl Into<String>) -> Error {
    Error::Backpressure {
        code: "DELETION_SCHEDULE_LIMIT".into(),
        message: message.into(),
    }
}
