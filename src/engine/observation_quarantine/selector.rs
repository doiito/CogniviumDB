//! Fixed-head, bounded range selection from the persistent expiry schedule.

use std::mem::size_of;
use std::time::Duration;

use cognivium_common::Deadline;
use cognivium_common::read_observer::ReadOperationObserver;
use cognivium_storage_api::{IdRangePageRequest, StorageEngine, StorageReadReceipt};
use cognivium_types::{CommitSeq, ResourceId};

use super::super::*;
use super::format;

const MAX_ITEMS: usize = 1_000;
const MAX_DEADLINE_MS: u64 = 60_000;
const MAX_AUTHORITY_VALIDATION_BYTES: usize = 256 * 1024 * 1024;

#[derive(Debug, Clone)]
pub(super) struct ExpiryCandidate {
    pub(super) key: ResourceId,
    pub(super) observation_id: String,
    pub(super) expected_commit_seq: u64,
    pub(super) expected_status: ObservationStatus,
    pub(super) expected_expires_at: TimestampMillis,
    pub(super) expected_policy_version: u32,
}

pub(super) struct CandidatePage {
    pub(super) authority_head: u64,
    pub(super) candidates: Vec<ExpiryCandidate>,
    pub(super) scanned: usize,
    pub(super) next_after: Option<ResourceId>,
    pub(super) authority_validation_bytes: usize,
    pub(super) read: StorageReadReceipt,
    _memory: cognivium_common::MemoryReservation,
}

impl Database {
    pub(super) fn select_observation_expiry_candidates(
        &self,
        tenant: &str,
        cutoff: TimestampMillis,
        after: Option<&ObservationExpiryCursor>,
        request: &ObservationQuarantineReapRequest,
    ) -> Result<CandidatePage> {
        validate_request(self, tenant, cutoff, after, request)?;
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
        let candidate_bytes = request
            .max_items
            .checked_add(1)
            .and_then(|items| items.checked_mul(size_of::<ExpiryCandidate>()))
            .and_then(|bytes| bytes.checked_add(request.max_schedule_materialized_bytes))
            .and_then(|bytes| bytes.checked_add(request.max_authority_validation_bytes))
            .ok_or_else(|| limit("observation expiry memory plan overflows"))?;
        let memory = self
            .resource_governor
            .retained_memory()
            .reserve(candidate_bytes)
            .map_err(|error| Error::Backpressure {
                code: "OBSERVATION_EXPIRY_MEMORY".into(),
                message: error.to_string(),
            })?;
        let deadline = Deadline::after(Duration::from_millis(request.deadline_ms));
        let (authority_head, schedule_snapshot, authority) = {
            let _commit_guard = self.lock_commit()?;
            let authority_head = self.state.read().map_err(lock_error)?.commit_seq;
            if self.storage.head().map_err(storage_error)?.0 != authority_head {
                return Err(Error::Conflict(
                    "observation expiry authority requires recovery".into(),
                ));
            }
            let schedule_snapshot = self
                .storage
                .snapshot(CommitSeq(authority_head))
                .map_err(storage_error)?;
            let authority = authority::AuthorityRepository::capture_authority(
                &self.storage,
                authority_head,
                authority_head,
            )?;
            (authority_head, schedule_snapshot, authority)
        };
        let observer = ReadOperationObserver::new();
        let scan_rows = request
            .max_items
            .checked_add(1)
            .ok_or_else(|| limit("observation expiry page size overflows"))?;
        let page = schedule_snapshot
            .scan_id_range_page(&IdRangePageRequest {
                lower_inclusive: lower,
                upper_exclusive: upper,
                after: cursor,
                max_rows: scan_rows,
                max_materialized_bytes: request.max_schedule_materialized_bytes,
                deadline: Some(deadline),
                observer: Some(observer),
            })
            .map_err(storage_error)?;
        let scanned_rows = page.rows.len();
        let mut candidates = Vec::new();
        candidates
            .try_reserve_exact(scanned_rows)
            .map_err(|_| limit("observation expiry candidate allocation failed"))?;
        let mut authority_validation_bytes = 0usize;
        for row in page.rows {
            deadline.check().map_err(storage_error)?;
            let entry = format::decode(&row)?;
            if entry.tenant_id != tenant || entry.expires_at > cutoff {
                return Err(corrupt_message(
                    "observation expiry row escaped its tenant/cutoff range",
                ));
            }
            let observation = authority.observation(tenant, &entry.observation_id)?;
            format::verify_schedule_binding(&entry, &observation)?;
            let mut counter = cognivium_common::stream_io::DigestWriter::default();
            serde_json::to_writer(&mut counter, &observation)?;
            let (_, bytes) = counter.finish();
            let bytes = usize::try_from(bytes)
                .map_err(|_| limit("observation authority row exceeds address space"))?;
            authority_validation_bytes = authority_validation_bytes
                .checked_add(bytes)
                .ok_or_else(|| limit("observation authority validation size overflows"))?;
            if authority_validation_bytes > request.max_authority_validation_bytes {
                return Err(limit(
                    "observation authority validation exceeds requested byte limit",
                ));
            }
            candidates.push(ExpiryCandidate {
                key: entry.key,
                observation_id: entry.observation_id,
                expected_commit_seq: entry.observation_commit_seq,
                expected_status: entry.status,
                expected_expires_at: entry.expires_at,
                expected_policy_version: entry.policy_version,
            });
        }
        let has_more = candidates.len() > request.max_items;
        candidates.truncate(request.max_items);
        let scanned = candidates.len();
        let next_after = has_more
            .then(|| candidates.last().map(|candidate| candidate.key.clone()))
            .flatten();
        Ok(CandidatePage {
            authority_head,
            candidates,
            scanned,
            next_after,
            authority_validation_bytes,
            read: page.read,
            _memory: memory,
        })
    }
}

fn validate_request(
    database: &Database,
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
            .is_none_or(|rows| rows > database.config.storage.max_range_page_rows)
        || request.max_schedule_materialized_bytes
            > database.config.storage.max_range_page_materialized_bytes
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
