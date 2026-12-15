//! Fixed-head, bounded range selection from the persistent expiry schedule.

use std::mem::size_of;
use std::time::{Duration, Instant};

use cognivium_common::read_observer::ReadOperationObserver;
use cognivium_common::{Deadline, MemoryReservation, SharedMemoryBudget};
use cognivium_storage_api::{
    IdRangePageRequest, SnapshotReader, StorageEngine, StorageReadReceipt,
};
use cognivium_types::{CommitSeq, ResourceId};

use super::super::*;
use super::{ExpiryReadWork, format};

const MAX_ITEMS: usize = 1_000;
const MAX_DEADLINE_MS: u64 = 60_000;
const MAX_AUTHORITY_VALIDATION_BYTES: usize = 256 * 1024 * 1024;

#[derive(Debug, Clone)]
pub(in crate::engine) struct ExpiryCandidate {
    pub(in crate::engine) key: ResourceId,
    pub(in crate::engine) observation_id: String,
    pub(in crate::engine) expected_commit_seq: u64,
    pub(in crate::engine) expected_status: ObservationStatus,
    pub(in crate::engine) expected_expires_at: TimestampMillis,
    pub(in crate::engine) expected_policy_version: u32,
}

pub(in crate::engine) struct CandidatePage {
    pub(in crate::engine) authority_head: u64,
    pub(in crate::engine) candidates: Vec<ExpiryCandidate>,
    pub(in crate::engine) scanned: usize,
    pub(in crate::engine) next_after: Option<ResourceId>,
    pub(in crate::engine) read: StorageReadReceipt,
    pub(in crate::engine) work: ExpiryReadWork,
    _memory: MemoryReservation,
}

pub(in crate::engine) struct PreparedCandidateSelection {
    authority_head: u64,
    schedule_snapshot: Box<dyn SnapshotReader>,
    authority: Box<dyn authority::AuthorityReadSnapshot>,
    tenant: String,
    cutoff: TimestampMillis,
    cursor: Option<ResourceId>,
    max_items: usize,
    max_schedule_materialized_bytes: usize,
    work: ExpiryReadWork,
    deadline: Deadline,
    memory: MemoryReservation,
}

pub(in crate::engine) struct ExpirySelectionContext<'a> {
    config: &'a DatabaseConfig,
    memory_budget: &'a SharedMemoryBudget,
    storage: &'a LocalStorage,
    authority_head: u64,
    request_started: Instant,
}

impl<'a> ExpirySelectionContext<'a> {
    pub(in crate::engine) const fn new(
        config: &'a DatabaseConfig,
        memory_budget: &'a SharedMemoryBudget,
        storage: &'a LocalStorage,
        authority_head: u64,
        request_started: Instant,
    ) -> Self {
        Self {
            config,
            memory_budget,
            storage,
            authority_head,
            request_started,
        }
    }

    pub(in crate::engine) fn capture(
        self,
        tenant: &str,
        cutoff: TimestampMillis,
        after: Option<&ObservationExpiryCursor>,
        request: &ObservationQuarantineReapRequest,
    ) -> Result<PreparedCandidateSelection> {
        capture_expiry_selection(self, tenant, cutoff, after, request)
    }
}

impl Database {
    pub(super) fn select_observation_expiry_candidates(
        &self,
        tenant: &str,
        cutoff: TimestampMillis,
        after: Option<&ObservationExpiryCursor>,
        request: &ObservationQuarantineReapRequest,
        request_started: Instant,
    ) -> Result<CandidatePage> {
        let prepared = {
            let _commit_guard = self.lock_commit()?;
            let authority_head = self.state.read().map_err(lock_error)?.commit_seq;
            ExpirySelectionContext::new(
                &self.config,
                self.resource_governor.retained_memory(),
                &self.storage,
                authority_head,
                request_started,
            )
            .capture(tenant, cutoff, after, request)?
        };
        prepared.scan()
    }
}

fn capture_expiry_selection(
    context: ExpirySelectionContext<'_>,
    tenant: &str,
    cutoff: TimestampMillis,
    after: Option<&ObservationExpiryCursor>,
    request: &ObservationQuarantineReapRequest,
) -> Result<PreparedCandidateSelection> {
    validate_request(context.config, tenant, cutoff, after, request)?;
    let candidate_bytes = request
        .max_items
        .checked_add(1)
        .and_then(|items| items.checked_mul(size_of::<ExpiryCandidate>()))
        .and_then(|bytes| bytes.checked_add(request.max_schedule_materialized_bytes))
        .and_then(|bytes| bytes.checked_add(request.max_authority_validation_bytes))
        .and_then(|bytes| {
            tenant
                .len()
                .checked_mul(2)
                .and_then(|n| bytes.checked_add(n))
        })
        .and_then(|bytes| {
            after
                .map_or(0, |v| v.token.len())
                .checked_mul(2)
                .and_then(|n| bytes.checked_add(n))
        })
        .and_then(|bytes| bytes.checked_add(4096))
        .ok_or_else(|| limit("observation expiry memory plan overflows"))?;
    let expires_at = context
        .request_started
        .checked_add(Duration::from_millis(request.deadline_ms))
        .ok_or_else(|| limit("observation expiry deadline overflows"))?;
    let deadline = Deadline::at(expires_at);
    deadline.check().map_err(|_| Error::DeadlineExceeded)?;
    let mut memory = context
        .memory_budget
        .reserve(candidate_bytes)
        .map_err(|error| Error::Backpressure {
            code: "OBSERVATION_EXPIRY_MEMORY".into(),
            message: error.to_string(),
        })?;
    deadline.check().map_err(|_| Error::DeadlineExceeded)?;
    let work = ExpiryReadWork::new(
        request.max_items,
        request.max_authority_validation_bytes,
        deadline,
        memory
            .split_off(request.max_authority_validation_bytes)
            .map_err(storage_error)?,
    )?;
    let (lower, upper) = format::due_range(tenant, cutoff)?;
    let cursor = after
        .map(|cursor| ResourceId::parse(cursor.token.clone()).map_err(resource_error))
        .transpose()?;
    if cursor
        .as_ref()
        .is_some_and(|cursor| cursor < &lower || cursor >= &upper)
    {
        return Err(Error::InvalidInput(
            "observation expiry cursor is outside the tenant/cutoff range".into(),
        ));
    }
    if context.storage.head().map_err(storage_error)?.0 != context.authority_head {
        return Err(Error::Conflict(
            "observation expiry authority requires recovery".into(),
        ));
    }
    let schedule_snapshot = context
        .storage
        .snapshot(CommitSeq(context.authority_head))
        .map_err(storage_error)?;
    let authority = authority::AuthorityRepository::capture_authority(
        context.storage,
        context.authority_head,
        context.authority_head,
    )?;
    Ok(PreparedCandidateSelection {
        authority_head: context.authority_head,
        schedule_snapshot,
        authority,
        tenant: tenant.to_owned(),
        cutoff,
        cursor,
        max_items: request.max_items,
        max_schedule_materialized_bytes: request.max_schedule_materialized_bytes,
        work,
        deadline,
        memory,
    })
}

impl PreparedCandidateSelection {
    pub(in crate::engine) fn scan(mut self) -> Result<CandidatePage> {
        self.deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        let (lower, upper) = format::due_range(&self.tenant, self.cutoff)?;
        let observer = ReadOperationObserver::new();
        let scan_rows = self
            .max_items
            .checked_add(1)
            .ok_or_else(|| limit("observation expiry page size overflows"))?;
        let page = self
            .schedule_snapshot
            .scan_id_range_page(&IdRangePageRequest {
                lower_inclusive: lower,
                upper_exclusive: upper,
                after: self.cursor,
                max_rows: scan_rows,
                max_materialized_bytes: self.max_schedule_materialized_bytes,
                deadline: Some(self.deadline),
                observer: Some(observer),
            })
            .map_err(|error| range_error(error, self.deadline))?;
        let scanned_rows = page.rows.len();
        let mut candidates = Vec::new();
        candidates
            .try_reserve_exact(scanned_rows)
            .map_err(|_| limit("observation expiry candidate allocation failed"))?;
        for row in page.rows {
            self.deadline.check().map_err(|_| Error::DeadlineExceeded)?;
            let decode_bytes = row
                .payload
                .len()
                .checked_mul(2)
                .and_then(|n| {
                    row.resource_id
                        .as_str()
                        .len()
                        .checked_mul(2)
                        .and_then(|id| n.checked_add(id))
                })
                .and_then(|n| n.checked_add(1024))
                .ok_or_else(|| limit("expiry schedule decode size overflows"))?;
            self.memory
                .grow(decode_bytes)
                .map_err(|error| Error::Backpressure {
                    code: "OBSERVATION_EXPIRY_MEMORY".into(),
                    message: error.message,
                })?;
            let entry = format::decode(&row)?;
            if entry.tenant_id != self.tenant || entry.expires_at > self.cutoff {
                return Err(corrupt_message(
                    "observation expiry row escaped its tenant/cutoff range",
                ));
            }
            let parts =
                self.work
                    .read(self.authority.as_ref(), &self.tenant, &entry.observation_id)?;
            let owner = parts.1;
            let observation = parts.0;
            format::verify_schedule_binding(&entry, &observation)?;
            drop(observation);
            self.work.recycle(owner)?;
            candidates.push(ExpiryCandidate {
                key: entry.key,
                observation_id: entry.observation_id,
                expected_commit_seq: entry.observation_commit_seq,
                expected_status: entry.status,
                expected_expires_at: entry.expires_at,
                expected_policy_version: entry.policy_version,
            });
        }
        let has_more = candidates.len() > self.max_items;
        candidates.truncate(self.max_items);
        let scanned = candidates.len();
        let next_after = has_more
            .then(|| candidates.last().map(|candidate| candidate.key.clone()))
            .flatten();
        self.deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        Ok(CandidatePage {
            authority_head: self.authority_head,
            candidates,
            scanned,
            next_after,
            read: page.read,
            work: self.work,
            _memory: self.memory,
        })
    }
}

fn validate_request(
    config: &DatabaseConfig,
    tenant: &str,
    cutoff: TimestampMillis,
    after: Option<&ObservationExpiryCursor>,
    request: &ObservationQuarantineReapRequest,
) -> Result<()> {
    if tenant.is_empty() {
        return Err(Error::InvalidInput("tenant is required".into()));
    }
    if request.cutoff.is_some_and(|value| value != cutoff)
        || !(1..=MAX_ITEMS).contains(&request.max_items)
        || !(1..=MAX_DEADLINE_MS).contains(&request.deadline_ms)
        || request.max_schedule_materialized_bytes == 0
        || request.max_authority_validation_bytes == 0
        || request.max_authority_validation_bytes > MAX_AUTHORITY_VALIDATION_BYTES
        || request
            .max_items
            .checked_add(1)
            .is_none_or(|rows| rows > config.storage.max_range_page_rows)
        || request.max_schedule_materialized_bytes
            > config.storage.max_range_page_materialized_bytes
        || after.is_some_and(|cursor| cursor.token.is_empty() || cursor.token.len() > 512)
    {
        return Err(Error::InvalidInput(
            "observation expiry page limits or cursor are invalid".into(),
        ));
    }
    Ok(())
}

fn limit(message: impl Into<String>) -> Error {
    Error::Backpressure {
        code: "OBSERVATION_EXPIRY_LIMIT".into(),
        message: message.into(),
    }
}

fn range_error(error: cognivium_common::StableError, deadline: Deadline) -> Error {
    match error.code.as_str() {
        "DEADLINE_EXCEEDED" => Error::DeadlineExceeded,
        "STORAGE_LIMIT" | "IO_ADMISSION_TIMEOUT" if deadline.check().is_err() => {
            Error::DeadlineExceeded
        }
        "STORAGE_LIMIT" => limit(error.message),
        _ => storage_error(error),
    }
}
