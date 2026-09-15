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
        for candidate in &page.candidates {
            if started.elapsed() >= deadline {
                deadline_exhausted = true;
                break;
            }
            match self.expire_observation_candidate(tenant, cutoff, candidate)? {
                Some(commit_seq) => {
                    reaped = reaped.saturating_add(1);
                    last_commit_seq = Some(commit_seq);
                }
                None => concurrent_skips = concurrent_skips.saturating_add(1),
            }
            last_processed = Some(candidate.key.clone());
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

    pub(super) fn expire_observation_candidate(
        &self,
        tenant: &str,
        cutoff: TimestampMillis,
        candidate: &ExpiryCandidate,
    ) -> Result<Option<u64>> {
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
        let previous = match authority.observation(tenant, &candidate.observation_id) {
            Ok(previous) => previous,
            Err(Error::NotFound) => return Ok(None),
            Err(error) => return Err(error),
        };
        let matches = previous.commit_seq == candidate.expected_commit_seq
            && previous.status == candidate.expected_status
            && previous.quarantine.as_ref().is_some_and(|quarantine| {
                quarantine.expires_at == candidate.expected_expires_at
                    && quarantine.policy_version == candidate.expected_policy_version
                    && quarantine.expires_at <= cutoff
            });
        if !matches {
            return Ok(None);
        }
        let seq = next_sequence(&state)?;
        drop(state);
        let now = now_millis();
        let idempotency_key = expiry_idempotency_key(tenant, candidate);
        let audit = AuditEvent {
            id: resource_id(tenant, "audit"),
            tenant_id: tenant.into(),
            action: "knowledge.observation.expire".into(),
            subject: "observation-ttl-reaper".into(),
            object_ids: vec![candidate.observation_id.clone()],
            outcome: "expired".into(),
            timestamp: now,
            commit_seq: seq,
        };
        let outbox = OutboxEvent {
            id: resource_id(tenant, "outbox"),
            tenant_id: tenant.into(),
            event_type: "observation.expired".into(),
            aggregate_id: candidate.observation_id.clone(),
            commit_seq: seq,
            created_at: now,
        };
        let record = ManagementRecord {
            format_version: 1,
            commit_seq: seq,
            committed_at: now,
            tenant_id: tenant.into(),
            idempotency_key,
            operation: ManagementOperation::ExpireObservation {
                observation_id: candidate.observation_id.clone(),
                expected_commit_seq: candidate.expected_commit_seq,
                expected_status: candidate.expected_status,
                expected_expires_at: candidate.expected_expires_at,
                expected_policy_version: candidate.expected_policy_version,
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
        Ok(Some(seq))
    }
}

fn increment(counter: &AtomicU64, value: u64) {
    let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        Some(current.saturating_add(value))
    });
}

fn expiry_idempotency_key(tenant: &str, candidate: &ExpiryCandidate) -> String {
    let mut hasher = blake3::Hasher::new();
    for value in [tenant.as_bytes(), candidate.observation_id.as_bytes()] {
        hasher.update(&u64::try_from(value.len()).unwrap_or(u64::MAX).to_le_bytes());
        hasher.update(value);
    }
    hasher.update(&candidate.expected_commit_seq.to_le_bytes());
    hasher.update(&candidate.expected_expires_at.to_le_bytes());
    format!(
        "{INTERNAL_IDEMPOTENCY_PREFIX}{}",
        hasher.finalize().to_hex()
    )
}

pub(in crate::engine) fn internal_idempotency_prefix() -> &'static str {
    INTERNAL_IDEMPOTENCY_PREFIX
}
