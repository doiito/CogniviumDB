//! Bounded automatic deletion scheduling with durable retry backoff.

use std::time::{Duration, Instant};

use cognivium_common::Digest;
use cognivium_common::positioned_io::PositionedReadReceipt;
use cognivium_common::read_observer::ReadOperationReceipt;
use cognivium_deletion_api::{DeletionDomain, DeletionProofReceipt};
use cognivium_storage_api::{StorageEngine, StorageReadReceipt, StorageReadWork};
use cognivium_types::{CommitSeq, ProviderId};

use super::reconcile::DeletionReconcileRequest;
use super::selector::{
    DeletionScheduleCandidate, DeletionScheduleCursor, DeletionSchedulePageRequest,
};
use super::{format, retry};
use crate::engine::persistence::storage_error;
use crate::engine::{Database, Error, Result, lock_error, now_millis};
use crate::model::{DeletionRetryApplication, IntegrationOperation, ManagedWriteResponse};

const MAX_SWEEP_DEADLINE_MS: u64 = 300_000;
const MAX_SWEEP_ACTIONS: usize = 65_536;
const MAX_SWEEP_PAGES: usize = 262_144;
const MAX_RETRY_DELAY_MS: u64 = 30 * 24 * 60 * 60 * 1_000;

#[derive(Debug, Clone)]
pub struct DeletionSweepRequest {
    pub domain: DeletionDomain,
    pub provider_id: ProviderId,
    pub cutoff_millis: i64,
    pub max_acknowledgements: usize,
    pub max_retries: usize,
    pub max_pages: usize,
    pub page_candidates: usize,
    pub max_schedule_materialized_bytes: usize,
    pub max_validation_bytes: usize,
    pub provider_max_candidates: u64,
    pub provider_max_logical_read_bytes: u64,
    pub provider_max_backend_read_calls: u64,
    pub retry_base_delay_ms: u64,
    pub retry_max_delay_ms: u64,
    pub deadline_ms: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DeletionSweepReceipt {
    pub pages: usize,
    pub schedule_rows: usize,
    pub acknowledged: usize,
    pub rescheduled: usize,
    pub concurrent_skips: usize,
    pub last_commit_seq: Option<u64>,
    pub deadline_exhausted: bool,
    pub selector_read: StorageReadReceipt,
    pub provider: DeletionProofReceipt,
}

impl Database {
    /// Runs a bounded maintenance quantum for one physical deletion domain.
    pub fn run_deletion_sweep(
        &self,
        request: &DeletionSweepRequest,
    ) -> Result<DeletionSweepReceipt> {
        self.run_deletion_sweep_at(request, now_millis())
    }

    pub(in crate::engine) fn run_deletion_sweep_at(
        &self,
        request: &DeletionSweepRequest,
        now: i64,
    ) -> Result<DeletionSweepReceipt> {
        validate_request(request, now)?;
        let expires = Instant::now() + Duration::from_millis(request.deadline_ms);
        let mut result = DeletionSweepReceipt::default();
        let mut provider_receipts = 0_u64;
        let mut cursor: Option<DeletionScheduleCursor> = None;

        while result.pages < request.max_pages
            && result.acknowledged < request.max_acknowledgements
            && result.rescheduled < request.max_retries
        {
            let Some(remaining_ms) = remaining_millis(expires) else {
                result.deadline_exhausted = true;
                break;
            };
            let page = self.due_deletion_obligations(&DeletionSchedulePageRequest {
                domain: request.domain,
                cutoff_millis: request.cutoff_millis,
                after: cursor.clone(),
                max_candidates: request.page_candidates,
                max_schedule_materialized_bytes: request.max_schedule_materialized_bytes,
                max_ledger_validation_bytes: request.max_validation_bytes,
                deadline_ms: remaining_ms,
            })?;
            result.pages = result.pages.saturating_add(1);
            result.schedule_rows = result.schedule_rows.saturating_add(page.scanned_rows);
            add_storage_receipt(&mut result.selector_read, page.read);
            let next_cursor = page.next_after;
            let Some(candidate) = page.candidates.into_iter().next() else {
                let Some(next) = next_cursor else {
                    break;
                };
                cursor = Some(next);
                continue;
            };

            let Some(provider_deadline_ms) = remaining_millis(expires) else {
                result.deadline_exhausted = true;
                break;
            };
            let reconcile = DeletionReconcileRequest {
                domain: request.domain,
                provider_id: request.provider_id.clone(),
                deadline_ms: provider_deadline_ms,
                max_candidates: request.provider_max_candidates,
                max_logical_read_bytes: request.provider_max_logical_read_bytes,
                max_backend_read_calls: request.provider_max_backend_read_calls,
            };
            match self.reconcile_deletion_candidate(&candidate, page.authority_head, &reconcile) {
                Ok(receipt) => {
                    result.acknowledged = result.acknowledged.saturating_add(1);
                    result.last_commit_seq = Some(receipt.response.commit_seq);
                    add_provider_receipt(&mut result.provider, receipt.provider, provider_receipts);
                    provider_receipts = provider_receipts.saturating_add(1);
                    cursor = None;
                }
                Err(Error::Conflict(_)) => {
                    result.concurrent_skips = result.concurrent_skips.saturating_add(1);
                    cursor = None;
                }
                Err(error) if retry_code(&error).is_some() => {
                    let Some(_) = remaining_millis(expires) else {
                        result.deadline_exhausted = true;
                        break;
                    };
                    let code = retry_code(&error).expect("guarded retry classification");
                    match self.commit_deletion_retry(
                        &candidate,
                        page.authority_head,
                        request,
                        now,
                        code,
                        &error.to_string(),
                    ) {
                        Ok(response) => {
                            result.rescheduled = result.rescheduled.saturating_add(1);
                            result.last_commit_seq = Some(response.commit_seq);
                        }
                        Err(Error::Conflict(_)) => {
                            result.concurrent_skips = result.concurrent_skips.saturating_add(1);
                        }
                        Err(error) => return Err(error),
                    }
                    cursor = None;
                }
                Err(error) => return Err(error),
            }
        }
        if remaining_millis(expires).is_none() {
            result.deadline_exhausted = true;
        }
        Ok(result)
    }

    fn commit_deletion_retry(
        &self,
        candidate: &DeletionScheduleCandidate,
        authority_head: u64,
        request: &DeletionSweepRequest,
        now: i64,
        error_code: &str,
        error_message: &str,
    ) -> Result<ManagedWriteResponse> {
        let _commit_guard = self.lock_commit()?;
        let head = self.state.read().map_err(lock_error)?.commit_seq;
        if head != authority_head || self.storage.head().map_err(storage_error)?.0 != head {
            return Err(Error::Conflict(
                "deletion retry authority head changed".into(),
            ));
        }
        let snapshot = self
            .storage
            .snapshot(CommitSeq(head))
            .map_err(storage_error)?;
        let record_row = snapshot
            .get_row(&format::key(&candidate.tenant_id, &candidate.deletion_id))
            .map_err(storage_error)?
            .ok_or(Error::NotFound)?;
        let record = format::decode(&record_row, &candidate.tenant_id, &candidate.deletion_id)?;
        if record.intent.source_commit_seq != candidate.source_commit_seq
            || record.revision != candidate.expected_revision
            || record.revision_commit_seq != candidate.expected_revision_commit_seq
        {
            return Err(Error::Conflict(
                "deletion retry candidate ledger predecessor changed".into(),
            ));
        }
        let retry_row = snapshot
            .get_row(&retry::key(
                &candidate.tenant_id,
                &candidate.deletion_id,
                candidate.domain,
            )?)
            .map_err(storage_error)?;
        let previous_retry = retry_row
            .as_ref()
            .map(|row| {
                retry::decode(
                    row,
                    &candidate.tenant_id,
                    &candidate.deletion_id,
                    candidate.domain,
                )
            })
            .transpose()?;
        if previous_retry.as_ref().map(|state| state.attempt)
            != (candidate.attempt > 0).then_some(candidate.attempt)
            || previous_retry.as_ref().map(|state| state.retry_commit_seq)
                != candidate.retry_commit_seq
        {
            return Err(Error::Conflict(
                "deletion retry overlay predecessor changed".into(),
            ));
        }
        let attempt = candidate
            .attempt
            .checked_add(1)
            .ok_or_else(|| Error::Conflict("deletion retry attempt exhausted".into()))?;
        let next_at_millis = retry_time(
            &candidate.deletion_id,
            candidate.domain,
            attempt,
            request.retry_base_delay_ms,
            request.retry_max_delay_ms,
            now.max(request.cutoff_millis),
        )?;
        let next_commit = head
            .checked_add(1)
            .ok_or_else(|| Error::Conflict("commit sequence exhausted".into()))?;
        let error_digest = error_digest(error_code, error_message);
        let application = DeletionRetryApplication {
            deletion_id: candidate.deletion_id.clone(),
            domain: candidate.domain,
            source_commit_seq: candidate.source_commit_seq,
            target_digest: record.intent.targets.digest.clone(),
            expected_deletion_revision: candidate.expected_revision,
            expected_deletion_revision_commit_seq: candidate.expected_revision_commit_seq,
            expected_retry_attempt: previous_retry.as_ref().map(|state| state.attempt),
            expected_retry_commit_seq: previous_retry.as_ref().map(|state| state.retry_commit_seq),
            attempt,
            next_at_millis,
            error_code: error_code.into(),
            error_digest: error_digest.clone(),
        };
        let idempotency_key = format!(
            "system:deletion-retry:{}:{}:{}:{}",
            schedule_domain_code(candidate.domain),
            candidate.source_commit_seq,
            attempt,
            error_digest.value
        );
        let response = self.commit_integration(
            &candidate.tenant_id,
            &idempotency_key,
            IntegrationOperation::ApplyDeletionRetry {
                application: Box::new(application),
            },
            "deletion.retry",
            "",
            &candidate.deletion_id,
            u64::from(attempt),
        )?;
        if response.commit_seq != next_commit {
            return Err(Error::Corruption {
                offset: 0,
                reason: "deletion retry committed at an unexpected sequence".into(),
            });
        }
        Ok(response)
    }
}

fn validate_request(request: &DeletionSweepRequest, now: i64) -> Result<()> {
    if !request.domain.is_physical()
        || request.cutoff_millis <= 0
        || request.cutoff_millis > now
        || request.max_acknowledgements == 0
        || request.max_acknowledgements > MAX_SWEEP_ACTIONS
        || request.max_retries == 0
        || request.max_retries > MAX_SWEEP_ACTIONS
        || request.max_pages == 0
        || request.max_pages > MAX_SWEEP_PAGES
        || request.page_candidates == 0
        || request.max_schedule_materialized_bytes == 0
        || request.max_validation_bytes == 0
        || request.provider_max_candidates == 0
        || request.provider_max_logical_read_bytes == 0
        || request.provider_max_backend_read_calls == 0
        || request.retry_base_delay_ms == 0
        || request.retry_base_delay_ms > request.retry_max_delay_ms
        || request.retry_max_delay_ms > MAX_RETRY_DELAY_MS
        || request.deadline_ms == 0
        || request.deadline_ms > MAX_SWEEP_DEADLINE_MS
    {
        return Err(Error::InvalidInput(
            "deletion sweep domain, cutoff, work limits, retry policy, and deadline must be valid and bounded".into(),
        ));
    }
    Ok(())
}

fn retry_code(error: &Error) -> Option<&'static str> {
    match error {
        Error::DeadlineExceeded => Some("deadline_exceeded"),
        Error::Backpressure { code, .. } if code == "DELETION_PROVIDER_UNAVAILABLE" => {
            Some("provider_unavailable")
        }
        Error::Backpressure { .. } => Some("backpressure"),
        _ => None,
    }
}

fn retry_time(
    deletion_id: &str,
    domain: DeletionDomain,
    attempt: u32,
    base_delay_ms: u64,
    max_delay_ms: u64,
    anchor_millis: i64,
) -> Result<i64> {
    let exponent = attempt.saturating_sub(1).min(63);
    let factor = 1_u64.checked_shl(exponent).unwrap_or(u64::MAX);
    let delay = base_delay_ms.saturating_mul(factor).min(max_delay_ms);
    let jitter_bound = delay / 8;
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium.deletion.retry.jitter.v1\0");
    hasher.update(&[schedule_domain_code(domain)]);
    hasher.update(&(deletion_id.len() as u64).to_le_bytes());
    hasher.update(deletion_id.as_bytes());
    hasher.update(&attempt.to_le_bytes());
    let digest = hasher.finalize();
    let mut prefix = [0_u8; 8];
    prefix.copy_from_slice(&digest.as_bytes()[..8]);
    let jitter = u64::from_le_bytes(prefix) % jitter_bound.saturating_add(1);
    let total = delay
        .checked_add(jitter)
        .ok_or_else(|| Error::InvalidInput("deletion retry delay overflow".into()))?;
    let total = i64::try_from(total)
        .map_err(|_| Error::InvalidInput("deletion retry delay exceeds timestamp range".into()))?;
    anchor_millis
        .checked_add(total)
        .filter(|value| *value > 0)
        .ok_or_else(|| Error::InvalidInput("deletion retry timestamp overflow".into()))
}

fn error_digest(code: &str, message: &str) -> Digest {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium.deletion.retry.error.v1\0");
    hasher.update(&(code.len() as u64).to_le_bytes());
    hasher.update(code.as_bytes());
    hasher.update(&(message.len() as u64).to_le_bytes());
    hasher.update(message.as_bytes());
    Digest::from_blake3_bytes(*hasher.finalize().as_bytes())
}

fn remaining_millis(expires: Instant) -> Option<u64> {
    let remaining = expires.saturating_duration_since(Instant::now());
    (!remaining.is_zero()).then(|| {
        u64::try_from(remaining.as_millis())
            .unwrap_or(u64::MAX)
            .clamp(1, MAX_SWEEP_DEADLINE_MS)
    })
}

fn schedule_domain_code(domain: DeletionDomain) -> u8 {
    super::schedule::domain_code(domain)
}

fn add_provider_receipt(
    total: &mut DeletionProofReceipt,
    item: DeletionProofReceipt,
    previous_count: u64,
) {
    total.examined_candidates = total
        .examined_candidates
        .saturating_add(item.examined_candidates);
    total.logical_read_bytes = total
        .logical_read_bytes
        .saturating_add(item.logical_read_bytes);
    total.backend_read_calls = total
        .backend_read_calls
        .saturating_add(item.backend_read_calls);
    total.elapsed_micros = total.elapsed_micros.saturating_add(item.elapsed_micros);
    if previous_count == 0 {
        total.physical_read_bytes = item.physical_read_bytes;
        total.physical_read_operations = item.physical_read_operations;
    } else {
        total.physical_read_bytes = total
            .physical_read_bytes
            .zip(item.physical_read_bytes)
            .map(|(left, right)| left.saturating_add(right));
        total.physical_read_operations = total
            .physical_read_operations
            .zip(item.physical_read_operations)
            .map(|(left, right)| left.saturating_add(right));
    }
}

fn add_storage_receipt(total: &mut StorageReadReceipt, item: StorageReadReceipt) {
    add_operation_receipt(&mut total.operation, item.operation);
    add_storage_work(&mut total.work, item.work);
}

fn add_operation_receipt(total: &mut ReadOperationReceipt, item: ReadOperationReceipt) {
    total.resident_calls = total.resident_calls.saturating_add(item.resident_calls);
    total.resident_bytes = total.resident_bytes.saturating_add(item.resident_bytes);
    total.source_calls = total.source_calls.saturating_add(item.source_calls);
    total.source_requested_bytes = total
        .source_requested_bytes
        .saturating_add(item.source_requested_bytes);
    total.source_completed_bytes = total
        .source_completed_bytes
        .saturating_add(item.source_completed_bytes);
    total.source_errors = total.source_errors.saturating_add(item.source_errors);
    total.backend = match (total.backend, item.backend) {
        (Some(left), Some(right)) => Some(PositionedReadReceipt {
            backend_calls: left.backend_calls.saturating_add(right.backend_calls),
            bytes: left.bytes.saturating_add(right.bytes),
            interrupts: left.interrupts.saturating_add(right.interrupts),
            short_progress: left.short_progress.saturating_add(right.short_progress),
        }),
        _ => None,
    };
}

macro_rules! add_fields {
    ($total:expr, $item:expr, $($field:ident),+ $(,)?) => {
        $(
            $total.$field = $total.$field.saturating_add($item.$field);
        )+
    };
}

fn add_storage_work(total: &mut StorageReadWork, item: StorageReadWork) {
    add_fields!(
        total,
        item,
        point_batch_calls,
        point_batch_ids,
        point_batch_groups,
        metadata_read_calls,
        metadata_read_bytes,
        payload_materializations,
        payload_read_pages,
        payload_read_extents,
        payload_extent_cache_hits,
        payload_read_bytes,
        payload_decoded_bytes,
        payload_available_bytes,
        payload_materialized_bytes,
        payload_errors,
    );
    add_fields!(
        total.codec,
        item.codec,
        encoded_crc_calls,
        encoded_crc_bytes,
        decoded_crc_calls,
        decoded_crc_bytes,
        decode_calls,
        decode_input_bytes,
        decode_output_bytes,
        decode_failures,
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retry_backoff_is_bounded_deterministic_and_attempt_sensitive() {
        let id = "deletion:00000000000000000001:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        let first = retry_time(id, DeletionDomain::Cache, 1, 1_000, 8_000, 10_000).unwrap();
        assert_eq!(
            first,
            retry_time(id, DeletionDomain::Cache, 1, 1_000, 8_000, 10_000).unwrap()
        );
        let second = retry_time(id, DeletionDomain::Cache, 2, 1_000, 8_000, 10_000).unwrap();
        assert!((11_000..=11_125).contains(&first));
        assert!((12_000..=12_250).contains(&second));
        let saturated = retry_time(id, DeletionDomain::Cache, 99, 1_000, 8_000, 10_000).unwrap();
        assert!((18_000..=19_000).contains(&saturated));
    }

    #[test]
    fn receipt_aggregation_propagates_unknown_physical_counters() {
        let mut total = DeletionProofReceipt::default();
        add_provider_receipt(
            &mut total,
            DeletionProofReceipt {
                physical_read_bytes: Some(7),
                physical_read_operations: Some(1),
                ..DeletionProofReceipt::default()
            },
            0,
        );
        add_provider_receipt(
            &mut total,
            DeletionProofReceipt {
                logical_read_bytes: 11,
                ..DeletionProofReceipt::default()
            },
            1,
        );
        assert_eq!(total.logical_read_bytes, 11);
        assert!(total.physical_read_bytes.is_none());
        assert!(total.physical_read_operations.is_none());
    }
}
