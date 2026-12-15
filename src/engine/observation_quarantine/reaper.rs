use std::time::{Duration, Instant};

use super::super::*;
use super::ExpiryReadWork;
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
        let mut page = self.select_observation_expiry_candidates(
            tenant,
            cutoff,
            request.after.as_ref(),
            request,
            started,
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
            let hook_deadline = page.work.deadline();
            let outcome = self.expire_observation_candidates(
                tenant,
                cutoff,
                candidates,
                hook_deadline,
                &mut page.work,
            )?;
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
            authority_validation_bytes: page.work.validated_bytes(),
            read: page.read,
        })
    }

    #[cfg(test)]
    pub(super) fn expire_observation_candidate(
        &self,
        tenant: &str,
        cutoff: TimestampMillis,
        candidate: &ExpiryCandidate,
        work: &mut ExpiryReadWork,
    ) -> Result<Option<u64>> {
        Ok(self
            .expire_observation_candidates(
                tenant,
                cutoff,
                std::slice::from_ref(candidate),
                Deadline::after(Duration::from_secs(30)),
                work,
            )?
            .commit_seq)
    }

    pub(super) fn expire_observation_candidates(
        &self,
        tenant: &str,
        cutoff: TimestampMillis,
        candidates: &[ExpiryCandidate],
        hook_deadline: Deadline,
        work: &mut ExpiryReadWork,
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
        let selected = super::batch::current_expiry_transitions(
            authority.as_ref(),
            tenant,
            cutoff,
            candidates,
            work,
        )?;
        let transitions = selected.transitions.as_slice();
        let concurrent_skips = selected.concurrent_skips;
        if transitions.is_empty() {
            return Ok(ExpiryBatchOutcome {
                reaped: 0,
                concurrent_skips,
                commit_seq: None,
            });
        }
        if let Some(response) =
            super::batch::replay_expiry_batch(&state, tenant, cutoff, transitions)
        {
            return Ok(ExpiryBatchOutcome {
                reaped: transitions.len(),
                concurrent_skips,
                commit_seq: Some(response.commit_seq),
            });
        }
        let now = now_millis().max(cutoff);
        let event =
            hook_rules::route_observation_expiry_outbox(&state, tenant, hook_deadline, now)?;
        let record = super::batch::prepare_expiry_batch(
            &state,
            tenant,
            cutoff,
            transitions,
            hook_rules::ManagementEventAdmission {
                committed_at: now,
                event,
            },
        )?;
        hook_rules::validate_management_outbox_route(&state, &record)?;
        let seq = record.commit_seq;
        drop(state);
        let durable = DurableRecord::Management(Box::new(record.clone()));
        let prepared = self.prepare_storage_record(&durable)?;
        self.append_wal_record(&durable)?;
        self.publish_prepared_record(prepared, seq)?;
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

pub(in crate::engine) fn internal_idempotency_prefix() -> &'static str {
    INTERNAL_IDEMPOTENCY_PREFIX
}
