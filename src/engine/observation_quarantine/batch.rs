//! Canonical, bounded and all-or-nothing durable expiry batches.

use super::super::*;

pub(super) const MAX_EXPIRY_BATCH: usize = 256;
const MAX_IDENTIFIER_BYTES: usize = 4_096;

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
    if record.format_version != 1
        || record.tenant_id.trim().is_empty()
        || *cutoff > record.committed_at
        || record.idempotency_key.is_empty()
        || record.idempotency_key.len() > 512
        || !record
            .idempotency_key
            .starts_with(super::internal_idempotency_prefix())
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

pub(in crate::engine) fn apply_expiry_batch(
    state: &mut State,
    tenant: &str,
    commit_seq: u64,
    cutoff: TimestampMillis,
    transitions: &[ObservationExpiryTransition],
) -> Result<()> {
    validate_batch_shape(cutoff, transitions)?;
    let mut planned = Vec::new();
    planned
        .try_reserve_exact(transitions.len())
        .map_err(|_| corrupt_message("observation expiry batch plan allocation failed"))?;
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
        let next = super::policy::expire_observation(
            previous,
            transition.expected_commit_seq,
            transition.expected_status,
            transition.expected_expires_at,
            transition.expected_policy_version,
            commit_seq,
        )?;
        planned.push((transition.observation_id.clone(), next));
    }
    for (observation_id, next) in planned {
        state.knowledge.observations.insert(observation_id, next);
    }
    Ok(())
}

pub(super) fn maximum_batch_size(maximum_storage_rows: usize) -> Result<usize> {
    let by_storage = maximum_storage_rows.saturating_sub(2) / 3;
    let maximum = by_storage.min(MAX_EXPIRY_BATCH);
    if maximum == 0 {
        return Err(Error::Backpressure {
            code: "OBSERVATION_EXPIRY_STORAGE_LIMIT".into(),
            message: "storage atomic row limit cannot hold an observation expiry batch".into(),
        });
    }
    Ok(maximum)
}
