//! Canonical, bounded and all-or-nothing durable expiry batches.

use super::super::*;
use super::ExpiryReadWork;
use super::selector::ExpiryCandidate;

pub(in crate::engine) struct OwnedExpiryTransitions {
    pub(in crate::engine) transitions: Vec<ObservationExpiryTransition>,
    pub(in crate::engine) concurrent_skips: usize,
    _memory: cognivium_common::MemoryReservation,
}

pub(super) const MAX_EXPIRY_BATCH: usize = 256;
const MAX_IDENTIFIER_BYTES: usize = 4_096;

pub(in crate::engine) fn validate_expiry_batch_request(
    tenant: &str,
    cutoff: TimestampMillis,
    transitions: &[ObservationExpiryTransition],
) -> Result<()> {
    if tenant.trim().is_empty() || cutoff < 0 || cutoff > now_millis() {
        return Err(Error::InvalidInput(
            "observation expiry tenant or cutoff is invalid".into(),
        ));
    }
    validate_batch_shape(cutoff, transitions).map_err(|_| {
        Error::InvalidInput("observation expiry batch shape, order or bounds are invalid".into())
    })
}

pub(in crate::engine) fn validate_batch_shape(
    cutoff: TimestampMillis,
    transitions: &[ObservationExpiryTransition],
) -> Result<()> {
    let invalid = transitions.is_empty()
        || transitions.len() > MAX_EXPIRY_BATCH
        || transitions.iter().any(|transition| {
            transition.observation_id.trim().is_empty()
                || transition.observation_id.len() > MAX_IDENTIFIER_BYTES
                || transition.expected_commit_seq == 0
                || !matches!(
                    transition.expected_status,
                    ObservationStatus::ReviewRequired | ObservationStatus::Rejected
                )
                || transition.expected_expires_at > cutoff
                || transition.expected_policy_version != super::policy::POLICY_VERSION
        })
        || transitions
            .windows(2)
            .any(|pair| pair[0].observation_id >= pair[1].observation_id);
    if invalid {
        return Err(corrupt_message(
            "observation expiry batch shape, order or bounds are invalid",
        ));
    }
    Ok(())
}

pub(in crate::engine) fn batch_resource_id(
    tenant: &str,
    cutoff: TimestampMillis,
    transitions: &[ObservationExpiryTransition],
) -> Result<String> {
    let canonical = serde_json::to_vec(&(tenant, cutoff, transitions))?;
    Ok(format!(
        "observation-expiry-batch:{}",
        Digest::blake3(&canonical).value
    ))
}

pub(in crate::engine) fn validate_batch_envelope(record: &ManagementRecord) -> Result<()> {
    let ManagementOperation::ExpireObservationBatch {
        cutoff,
        transitions,
    } = &record.operation
    else {
        return Err(corrupt_message(
            "management operation is not an observation expiry batch",
        ));
    };
    validate_batch_shape(*cutoff, transitions)?;
    let expected_ids = transitions
        .iter()
        .map(|transition| transition.observation_id.clone())
        .collect::<Vec<_>>();
    let expected_batch = batch_resource_id(&record.tenant_id, *cutoff, transitions)
        .map_err(|error| corrupt_message(error.to_string()))?;
    let expected_key = expiry_batch_idempotency_key(&record.tenant_id, *cutoff, transitions);
    let hook_format_valid = record.audit.hook.is_none()
        && matches!(
            (record.format_version, record.outbox.hook.as_ref()),
            (1, None) | (5, Some(_))
        );
    if !hook_format_valid
        || record.tenant_id.trim().is_empty()
        || *cutoff > record.committed_at
        || record.idempotency_key != expected_key
        || record.audit.id.is_empty()
        || record.audit.tenant_id != record.tenant_id
        || record.audit.commit_seq != record.commit_seq
        || record.audit.timestamp != record.committed_at
        || record.audit.action != "knowledge.observation.batch_expire"
        || record.audit.subject != "observation-ttl-reaper"
        || record.audit.object_ids != expected_ids
        || record.audit.outcome != "expired"
        || record.outbox.id.is_empty()
        || record.outbox.tenant_id != record.tenant_id
        || record.outbox.commit_seq != record.commit_seq
        || record.outbox.created_at != record.committed_at
        || record.outbox.event_type != "observation.batch_expired"
        || record.outbox.aggregate_id != expected_batch
    {
        return Err(corrupt_message(
            "observation expiry batch durable envelope is inconsistent",
        ));
    }
    Ok(())
}

pub(in crate::engine) fn replay_expiry_batch(
    state: &State,
    tenant: &str,
    cutoff: TimestampMillis,
    transitions: &[ObservationExpiryTransition],
) -> Option<ManagementResponse> {
    let key = expiry_batch_idempotency_key(tenant, cutoff, transitions);
    state
        .knowledge
        .management_idempotency
        .get(&(tenant.to_owned(), key))
        .cloned()
        .map(|mut response| {
            response.idempotent_replay = true;
            response
        })
}

pub(in crate::engine) fn current_expiry_transitions(
    authority: &dyn authority::AuthorityReadSnapshot,
    tenant: &str,
    cutoff: TimestampMillis,
    candidates: &[ExpiryCandidate],
    work: &mut ExpiryReadWork,
) -> Result<OwnedExpiryTransitions> {
    let mut bytes = candidates
        .len()
        .checked_mul(std::mem::size_of::<ObservationExpiryTransition>())
        .and_then(|n| n.checked_add(64))
        .ok_or_else(|| Error::InvalidInput("expiry transition memory overflows".into()))?;
    for candidate in candidates {
        bytes = candidate
            .observation_id
            .len()
            .checked_mul(2)
            .and_then(|n| n.checked_add(64))
            .and_then(|n| bytes.checked_add(n))
            .ok_or_else(|| Error::InvalidInput("expiry transition memory overflows".into()))?;
    }
    let owner = work.reserve(bytes)?;
    let mut transitions = Vec::new();
    transitions
        .try_reserve_exact(candidates.len())
        .map_err(|_| Error::Backpressure {
            code: "OBSERVATION_EXPIRY_MEMORY".into(),
            message: "observation expiry batch allocation failed".into(),
        })?;
    let mut concurrent_skips = 0usize;
    for candidate in candidates {
        let parts = match work.read(authority, tenant, &candidate.observation_id) {
            Ok(parts) => parts,
            Err(Error::NotFound) => {
                concurrent_skips = concurrent_skips.saturating_add(1);
                continue;
            }
            Err(error) => return Err(error),
        };
        let decoder_owner = parts.1;
        let previous = parts.0;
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
        drop(previous);
        work.recycle(decoder_owner)?;
    }
    transitions.sort_by(|left, right| left.observation_id.cmp(&right.observation_id));
    if !transitions.is_empty() {
        validate_batch_shape(cutoff, &transitions)?;
    }
    work.deadline()
        .check()
        .map_err(|_| Error::DeadlineExceeded)?;
    Ok(OwnedExpiryTransitions {
        transitions,
        concurrent_skips,
        _memory: owner,
    })
}

pub(in crate::engine) fn prepare_expiry_batch(
    state: &State,
    tenant: &str,
    cutoff: TimestampMillis,
    transitions: &[ObservationExpiryTransition],
    admission: hook_rules::ManagementEventAdmission,
) -> Result<ManagementRecord> {
    let hook_rules::ManagementEventAdmission {
        committed_at,
        event,
    } = admission;
    validate_batch_shape(cutoff, transitions)?;
    if tenant.trim().is_empty() || cutoff > committed_at {
        return Err(corrupt_message(
            "observation expiry tenant or commit time is invalid",
        ));
    }
    let idempotency_key = expiry_batch_idempotency_key(tenant, cutoff, transitions);
    if state
        .knowledge
        .management_idempotency
        .contains_key(&(tenant.to_owned(), idempotency_key.clone()))
    {
        return Err(Error::Conflict(
            "committed observation expiry batch must use the replay path".into(),
        ));
    }
    let commit_seq = next_sequence(state)?;
    for transition in transitions {
        let previous = state
            .knowledge
            .observations
            .get(&transition.observation_id)
            .filter(|observation| observation.tenant_id == tenant)
            .ok_or_else(|| {
                Error::Conflict(format!(
                    "observation expiry batch target {} changed after selection",
                    transition.observation_id
                ))
            })?;
        super::policy::validate_expiration_predecessor_online(
            previous,
            transition.expected_commit_seq,
            transition.expected_status,
            transition.expected_expires_at,
            transition.expected_policy_version,
            commit_seq,
        )?;
    }
    let batch_id = batch_resource_id(tenant, cutoff, transitions)?;
    let record = ManagementRecord {
        format_version: if event.is_some() { 5 } else { 1 },
        commit_seq,
        committed_at,
        tenant_id: tenant.to_owned(),
        idempotency_key,
        operation: ManagementOperation::ExpireObservationBatch {
            cutoff,
            transitions: transitions.to_vec(),
        },
        audit: AuditEvent {
            id: resource_id(tenant, "audit"),
            tenant_id: tenant.to_owned(),
            action: "knowledge.observation.batch_expire".into(),
            subject: "observation-ttl-reaper".into(),
            object_ids: transitions
                .iter()
                .map(|transition| transition.observation_id.clone())
                .collect(),
            outcome: "expired".into(),
            timestamp: committed_at,
            commit_seq,
            hook: None,
        },
        outbox: OutboxEvent {
            id: resource_id(tenant, "outbox"),
            tenant_id: tenant.to_owned(),
            event_type: "observation.batch_expired".into(),
            aggregate_id: batch_id,
            commit_seq,
            created_at: committed_at,
            hook: event,
        },
    };
    validate_batch_envelope(&record)?;
    Ok(record)
}

pub(in crate::engine) fn expiry_batch_idempotency_key(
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
        "{}{}",
        super::internal_idempotency_prefix(),
        hasher.finalize().to_hex()
    )
}

pub(in crate::engine) fn apply_expiry_batch(
    state: &mut State,
    tenant: &str,
    commit_seq: u64,
    cutoff: TimestampMillis,
    transitions: &[ObservationExpiryTransition],
) -> Result<()> {
    validate_batch_shape(cutoff, transitions)?;
    // Validate every predecessor under exclusive State access before installing
    // any successor. The shape check above also guarantees distinct target IDs.
    for transition in transitions {
        let previous = state
            .knowledge
            .observations
            .get(&transition.observation_id)
            .filter(|observation| observation.tenant_id == tenant)
            .ok_or_else(|| {
                corrupt_message(format!(
                    "observation expiry batch target {} does not exist",
                    transition.observation_id
                ))
            })?;
        super::policy::validate_expiration_predecessor(
            previous,
            transition.expected_commit_seq,
            transition.expected_status,
            transition.expected_expires_at,
            transition.expected_policy_version,
            commit_seq,
        )?;
    }
    for transition in transitions {
        let observation = state
            .knowledge
            .observations
            .get_mut(&transition.observation_id)
            .expect("batch predecessors validated under exclusive State access");
        observation.expire(commit_seq);
    }
    Ok(())
}

pub(in crate::engine) fn maximum_batch_size(maximum_storage_rows: usize) -> Result<usize> {
    // Schedule removal, closure, object and identity; record plus both coverage
    // rows. The configured cap and original 256-item batch limit stay fixed.
    let by_storage = maximum_storage_rows.saturating_sub(3) / 4;
    let maximum = by_storage.min(MAX_EXPIRY_BATCH);
    if maximum == 0 {
        return Err(Error::Backpressure {
            code: "OBSERVATION_EXPIRY_STORAGE_LIMIT".into(),
            message: "storage atomic row limit cannot hold an observation expiry batch".into(),
        });
    }
    Ok(maximum)
}
