use std::time::{Duration, Instant};

use super::super::*;
use super::selector::ExpiryCandidate;

const INTERNAL_IDEMPOTENCY_PREFIX: &str = "__cognivium_internal/observation_ttl/v1/";

impl Database {
    pub fn reap_expired_observations(
        &self,
        tenant: &str,
        request: &ObservationQuarantineReapRequest,
    ) -> Result<ObservationQuarantineReapResponse> {
        increment(&self.metrics.observation_ttl_reaper_runs, 1);
        let result = self.reap_expired_observations_inner(tenant, request);
        if result.is_err() {
            increment(&self.metrics.observation_ttl_reaper_failures, 1);
        }
        result
    }

    fn reap_expired_observations_inner(
        &self,
        tenant: &str,
        request: &ObservationQuarantineReapRequest,
    ) -> Result<ObservationQuarantineReapResponse> {
        let now = now_millis();
        if request.cutoff.is_some_and(|cutoff| cutoff > now) {
            return Err(Error::InvalidInput(
                "observation expiry cutoff cannot be in the future".into(),
            ));
        }
        let cutoff = request.cutoff.unwrap_or(now);
        let started = Instant::now();
        let page = self.select_observation_expiry_candidates(
            tenant,
            cutoff,
            request.after.as_ref(),
            request,
        )?;
        increment(
            &self.metrics.observation_ttl_reaper_candidates,
            u64::try_from(page.candidates.len()).unwrap_or(u64::MAX),
        );
        let deadline = Duration::from_millis(request.deadline_ms);
        let mut reaped = 0usize;
        let mut concurrent_skips = 0usize;
        let mut last_commit_seq = None;
        let mut last_processed = None;
        let mut deadline_exhausted = false;
        let batch_size = super::batch::maximum_batch_size(self.config.storage.max_batch_rows)?;
        for candidates in page.candidates.chunks(batch_size) {
            if started.elapsed() >= deadline {
                deadline_exhausted = true;
                break;
            }
            let outcome = self.expire_observation_candidates(tenant, cutoff, candidates)?;
            reaped = reaped.saturating_add(outcome.reaped);
            concurrent_skips = concurrent_skips.saturating_add(outcome.concurrent_skips);
            if outcome.commit_seq.is_some() {
                last_commit_seq = outcome.commit_seq;
            }
            last_processed = candidates.last().map(|candidate| candidate.key.clone());
        }
        let next_after = if deadline_exhausted {
            last_processed.or_else(|| {
                request
                    .after
                    .as_ref()
                    .and_then(|cursor| cognivium_types::ResourceId::parse(&cursor.token).ok())
            })
        } else {
            page.next_after
        }
        .map(|key| ObservationExpiryCursor {
            token: key.as_str().to_owned(),
        });
        increment(
            &self.metrics.observation_ttl_reaper_reaped,
            u64::try_from(reaped).unwrap_or(u64::MAX),
        );
        increment(
            &self.metrics.observation_ttl_reaper_concurrent_skips,
            u64::try_from(concurrent_skips).unwrap_or(u64::MAX),
        );
        if deadline_exhausted {
            increment(&self.metrics.observation_ttl_reaper_deadline_exhausted, 1);
        }
        self.metrics
            .observation_ttl_reaper_last_cutoff
            .store(cutoff, Ordering::Relaxed);
        if let Some(seq) = last_commit_seq {
            self.metrics
                .observation_ttl_reaper_last_commit_seq
                .store(seq, Ordering::Relaxed);
        }
        Ok(ObservationQuarantineReapResponse {
            authority_head: page.authority_head,
            cutoff,
            scanned: page.scanned,
            reaped,
            concurrent_skips,
            last_commit_seq,
            next_after,
            deadline_exhausted,
            authority_validation_bytes: page.authority_validation_bytes,
            read: page.read,
        })
    }

    #[cfg(test)]
    pub(super) fn expire_observation_candidate(
        &self,
        tenant: &str,
        cutoff: TimestampMillis,
        candidate: &ExpiryCandidate,
    ) -> Result<Option<u64>> {
        Ok(self
            .expire_observation_candidates(tenant, cutoff, std::slice::from_ref(candidate))?
            .commit_seq)
    }

    pub(super) fn expire_observation_candidates(
        &self,
        tenant: &str,
        cutoff: TimestampMillis,
        candidates: &[ExpiryCandidate],
    ) -> Result<ExpiryBatchOutcome> {
        let _commit_guard = self.lock_commit()?;
        let state = self.state.read().map_err(lock_error)?;
        let head = state.commit_seq;
        if self.storage.head().map_err(storage_error)?.0 != head {
            return Err(Error::Conflict(
                "observation expiry authority requires recovery".into(),
            ));
        }
        let authority =
            authority::AuthorityRepository::capture_authority(&self.storage, head, head)?;
        let mut transitions = Vec::new();
        transitions
            .try_reserve_exact(candidates.len())
            .map_err(|_| Error::Backpressure {
                code: "OBSERVATION_EXPIRY_MEMORY".into(),
                message: "observation expiry batch allocation failed".into(),
            })?;
        let mut concurrent_skips = 0usize;
        for candidate in candidates {
            let previous = match authority.observation(tenant, &candidate.observation_id) {
                Ok(previous) => previous,
                Err(Error::NotFound) => {
                    concurrent_skips = concurrent_skips.saturating_add(1);
                    continue;
                }
                Err(error) => return Err(error),
            };
            let matches = previous.commit_seq == candidate.expected_commit_seq
                && previous.status == candidate.expected_status
                && previous.quarantine.as_ref().is_some_and(|quarantine| {
                    quarantine.expires_at == candidate.expected_expires_at
                        && quarantine.policy_version == candidate.expected_policy_version
                        && quarantine.expires_at <= cutoff
                });
            if matches {
                transitions.push(ObservationExpiryTransition {
                    observation_id: candidate.observation_id.clone(),
                    expected_commit_seq: candidate.expected_commit_seq,
                    expected_status: candidate.expected_status,
                    expected_expires_at: candidate.expected_expires_at,
                    expected_policy_version: candidate.expected_policy_version,
                });
            } else {
                concurrent_skips = concurrent_skips.saturating_add(1);
            }
        }
        if transitions.is_empty() {
            return Ok(ExpiryBatchOutcome {
                reaped: 0,
                concurrent_skips,
                commit_seq: None,
            });
        }
        transitions.sort_by(|left, right| left.observation_id.cmp(&right.observation_id));
        super::batch::validate_batch_shape(cutoff, &transitions)?;
        let seq = next_sequence(&state)?;
        drop(state);
        let now = now_millis().max(cutoff);
        let batch_id = super::batch::batch_resource_id(tenant, cutoff, &transitions)?;
        let idempotency_key = expiry_batch_idempotency_key(tenant, cutoff, &transitions);
        let audit = AuditEvent {
            id: resource_id(tenant, "audit"),
            tenant_id: tenant.into(),
            action: "knowledge.observation.batch_expire".into(),
            subject: "observation-ttl-reaper".into(),
            object_ids: transitions
                .iter()
                .map(|transition| transition.observation_id.clone())
                .collect(),
            outcome: "expired".into(),
            timestamp: now,
            commit_seq: seq,
        };
        let outbox = OutboxEvent {
            id: resource_id(tenant, "outbox"),
            tenant_id: tenant.into(),
            event_type: "observation.batch_expired".into(),
            aggregate_id: batch_id,
            commit_seq: seq,
            created_at: now,
        };
        let record = ManagementRecord {
            format_version: 1,
            commit_seq: seq,
            committed_at: now,
            tenant_id: tenant.into(),
            idempotency_key,
            operation: ManagementOperation::ExpireObservationBatch {
                cutoff,
                transitions: transitions.clone(),
            },
            audit: audit.clone(),
            outbox,
        };
        let durable = DurableRecord::Management(Box::new(record.clone()));
        let prepared = self.prepare_storage_record(&durable)?;
        self.append_wal_record(&durable)?;
        self.publish_prepared_record(prepared, seq);
        let mut state = self.state.write().map_err(lock_error)?;
        apply_management_record(&mut state, record)?;
        let index_sync_failed = self.synchronize_indexes_after_commit(&state, seq).is_err();
        drop(state);
        let retention_sync_failed = !self.synchronize_retention_after_commit(&durable, seq);
        if index_sync_failed || retention_sync_failed {
            self.metrics.ready.store(false, Ordering::Release);
        }
        Ok(ExpiryBatchOutcome {
            reaped: transitions.len(),
            concurrent_skips,
            commit_seq: Some(seq),
        })
    }
}

pub(super) struct ExpiryBatchOutcome {
    pub(super) reaped: usize,
    pub(super) concurrent_skips: usize,
    pub(super) commit_seq: Option<u64>,
}

fn increment(counter: &AtomicU64, value: u64) {
    let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        Some(current.saturating_add(value))
    });
}

fn expiry_batch_idempotency_key(
    tenant: &str,
    cutoff: TimestampMillis,
    transitions: &[ObservationExpiryTransition],
) -> String {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium.observation.expiry.batch.idempotency.v1\0");
    hasher.update(
        &u64::try_from(tenant.len())
            .unwrap_or(u64::MAX)
            .to_le_bytes(),
    );
    hasher.update(tenant.as_bytes());
    hasher.update(&cutoff.to_le_bytes());
    for transition in transitions {
        let id = transition.observation_id.as_bytes();
        hasher.update(&u64::try_from(id.len()).unwrap_or(u64::MAX).to_le_bytes());
        hasher.update(id);
        hasher.update(&transition.expected_commit_seq.to_le_bytes());
        hasher.update(&transition.expected_expires_at.to_le_bytes());
        hasher.update(&transition.expected_policy_version.to_le_bytes());
        hasher.update(&[match transition.expected_status {
            ObservationStatus::Committed => 0,
            ObservationStatus::ReviewRequired => 1,
            ObservationStatus::Rejected => 2,
            ObservationStatus::Expired => 3,
        }]);
    }
    format!(
        "{INTERNAL_IDEMPOTENCY_PREFIX}{}",
        hasher.finalize().to_hex()
    )
}

pub(in crate::engine) fn internal_idempotency_prefix() -> &'static str {
    INTERNAL_IDEMPOTENCY_PREFIX
}
