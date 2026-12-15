//! Governed Observation expiry inside the encrypted transaction boundary.

#[cfg(test)]
mod recovery_probe;

use std::time::{Duration, Instant};

use cognivium_common::Deadline;
use cognivium_types::ResourceId;

use super::{EncryptedDatabaseRuntime, require_commit_owners};
use crate::engine::encrypted_index_commit::CommitFault;
use crate::engine::{Error, Result, governance_memory, hook_rules, storage_error};
use crate::model::{
    ManagementResponse, ObservationExpiryCursor, ObservationExpiryTransition,
    ObservationQuarantineReapRequest, ObservationQuarantineReapResponse, TimestampMillis,
};

impl EncryptedDatabaseRuntime {
    pub(in crate::engine) fn expire_observation_batch(
        &self,
        tenant: &str,
        cutoff: TimestampMillis,
        transitions: &[ObservationExpiryTransition],
    ) -> Result<ManagementResponse> {
        self.expire_observation_batch_using(tenant, cutoff, transitions, CommitFault::None)
    }

    pub(in crate::engine) fn expire_observation_batch_using(
        &self,
        tenant: &str,
        cutoff: TimestampMillis,
        transitions: &[ObservationExpiryTransition],
        fault: CommitFault,
    ) -> Result<ManagementResponse> {
        crate::engine::observation_quarantine::validate_expiry_batch_request(
            tenant,
            cutoff,
            transitions,
        )?;
        let inner = self.lock()?;
        inner.coordinator.require_healthy()?;
        if let Some(response) = governance_memory::replay_expiry(
            &inner.transaction_memory,
            &inner.replayed.state,
            tenant,
            cutoff,
            transitions,
        )? {
            return Ok(response);
        }
        require_commit_owners(&inner)?;
        let deadline = Deadline::after(Duration::from_secs(30));
        let original_memory = inner.transaction_memory.clone();
        let planning = governance_memory::reserve(
            &original_memory,
            &inner.replayed.state,
            tenant,
            governance_memory::expiry_key_bytes(),
            governance_memory::Input::Expiry(cutoff, transitions),
        )?;
        let now = crate::engine::now_millis();
        let event = hook_rules::route_observation_expiry_outbox(
            &inner.replayed.state,
            tenant,
            deadline,
            now,
        )?;
        let record = crate::engine::observation_quarantine::prepare_expiry_batch(
            &inner.replayed.state,
            tenant,
            cutoff,
            transitions,
            hook_rules::ManagementEventAdmission {
                committed_at: now,
                event,
            },
        )?;
        hook_rules::validate_management_outbox_route(&inner.replayed.state, &record)?;
        let owned = governance_memory::OwnedGovernanceRecord::new(record, deadline, planning);
        self.commit_governance(inner, owned, original_memory, fault)
    }

    pub(in crate::engine) fn reap_expired_observations(
        &self,
        tenant: &str,
        request: &ObservationQuarantineReapRequest,
    ) -> Result<ObservationQuarantineReapResponse> {
        self.reap_expired_observations_using(tenant, request, CommitFault::None)
    }

    pub(in crate::engine) fn reap_expired_observations_using(
        &self,
        tenant: &str,
        request: &ObservationQuarantineReapRequest,
        fault: CommitFault,
    ) -> Result<ObservationQuarantineReapResponse> {
        let now = crate::engine::now_millis();
        if request.cutoff.is_some_and(|cutoff| cutoff > now) {
            return Err(Error::InvalidInput(
                "observation expiry cutoff cannot be in the future".into(),
            ));
        }
        let cutoff = request.cutoff.unwrap_or(now);
        let started = Instant::now();
        let (prepared, batch_size) = {
            let inner = self.lock()?;
            inner.coordinator.require_healthy()?;
            require_commit_owners(&inner)?;
            let head = inner.replayed.state.commit_seq;
            let prepared = crate::engine::observation_quarantine::ExpirySelectionContext::new(
                &inner.replayed.config,
                &inner.transaction_memory,
                inner.replayed.storage.as_ref(),
                head,
                started,
            )
            .capture(tenant, cutoff, request.after.as_ref(), request)?;
            let batch_size = crate::engine::observation_quarantine::maximum_batch_size(
                inner.replayed.config.storage.max_batch_rows,
            )?;
            (prepared, batch_size)
        };
        let mut page = prepared.scan()?;
        let deadline = Duration::from_millis(request.deadline_ms);
        let mut reaped = 0usize;
        let mut concurrent_skips = 0usize;
        let mut last_commit_seq = None;
        let mut last_processed = None;
        let mut deadline_exhausted = false;
        for candidates in page.candidates.chunks(batch_size) {
            if started.elapsed() >= deadline {
                deadline_exhausted = true;
                break;
            }
            let hook_deadline = page.work.deadline();
            let outcome = self.expire_selected_observations(
                tenant,
                cutoff,
                candidates,
                hook_deadline,
                &mut page.work,
                fault,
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
                    .and_then(|cursor| ResourceId::parse(&cursor.token).ok())
            })
        } else {
            page.next_after
        }
        .map(|key| ObservationExpiryCursor {
            token: key.as_str().to_owned(),
        });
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

    fn expire_selected_observations(
        &self,
        tenant: &str,
        cutoff: TimestampMillis,
        candidates: &[crate::engine::observation_quarantine::ExpiryCandidate],
        hook_deadline: Deadline,
        work: &mut crate::engine::observation_quarantine::ExpiryReadWork,
        fault: CommitFault,
    ) -> Result<EncryptedExpiryOutcome> {
        let inner = self.lock()?;
        inner.coordinator.require_healthy()?;
        require_commit_owners(&inner)?;
        let head = inner.replayed.state.commit_seq;
        if inner.replayed.storage.head().map_err(storage_error)?.0 != head {
            return Err(Error::Conflict(
                "observation expiry authority requires recovery".into(),
            ));
        }
        let authority = crate::engine::authority::AuthorityRepository::capture_authority(
            inner.replayed.storage.as_ref(),
            head,
            head,
        )?;
        let selected = crate::engine::observation_quarantine::current_expiry_transitions(
            authority.as_ref(),
            tenant,
            cutoff,
            candidates,
            work,
        )?;
        let transitions = selected.transitions.as_slice();
        let concurrent_skips = selected.concurrent_skips;
        if transitions.is_empty() {
            return Ok(EncryptedExpiryOutcome {
                reaped: 0,
                concurrent_skips,
                commit_seq: None,
            });
        }
        if let Some(response) = governance_memory::replay_expiry(
            &inner.transaction_memory,
            &inner.replayed.state,
            tenant,
            cutoff,
            transitions,
        )? {
            return Ok(EncryptedExpiryOutcome {
                reaped: transitions.len(),
                concurrent_skips,
                commit_seq: Some(response.commit_seq),
            });
        }
        crate::engine::observation_quarantine::validate_expiry_batch_request(
            tenant,
            cutoff,
            transitions,
        )?;
        let original_memory = inner.transaction_memory.clone();
        let planning = governance_memory::reserve(
            &original_memory,
            &inner.replayed.state,
            tenant,
            governance_memory::expiry_key_bytes(),
            governance_memory::Input::Expiry(cutoff, transitions),
        )?;
        let now = crate::engine::now_millis().max(cutoff);
        let event = hook_rules::route_observation_expiry_outbox(
            &inner.replayed.state,
            tenant,
            hook_deadline,
            now,
        )?;
        let record = crate::engine::observation_quarantine::prepare_expiry_batch(
            &inner.replayed.state,
            tenant,
            cutoff,
            transitions,
            hook_rules::ManagementEventAdmission {
                committed_at: now,
                event,
            },
        )?;
        hook_rules::validate_management_outbox_route(&inner.replayed.state, &record)?;
        let reaped = transitions.len();
        let owned = governance_memory::OwnedGovernanceRecord::new(record, hook_deadline, planning);
        let response = self.commit_governance(inner, owned, original_memory, fault)?;
        Ok(EncryptedExpiryOutcome {
            reaped,
            concurrent_skips,
            commit_seq: Some(response.commit_seq),
        })
    }
}

struct EncryptedExpiryOutcome {
    reaped: usize,
    concurrent_skips: usize,
    commit_seq: Option<u64>,
}
