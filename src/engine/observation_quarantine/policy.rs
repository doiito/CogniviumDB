use std::time::Duration;

use super::super::*;

pub(super) const POLICY_VERSION: u32 = 1;
const MIN_TTL: Duration = Duration::from_secs(1);
const MAX_TTL: Duration = Duration::from_secs(10 * 365 * 24 * 60 * 60);

#[derive(Debug, Clone, Copy)]
pub struct ObservationQuarantineConfig {
    pub review_ttl: Option<Duration>,
    pub rejected_ttl: Option<Duration>,
}

impl Default for ObservationQuarantineConfig {
    fn default() -> Self {
        Self {
            review_ttl: Some(Duration::from_secs(30 * 24 * 60 * 60)),
            rejected_ttl: Some(Duration::from_secs(7 * 24 * 60 * 60)),
        }
    }
}

impl ObservationQuarantineConfig {
    pub fn validate(self) -> Result<()> {
        for (name, ttl) in [
            ("review_ttl", self.review_ttl),
            ("rejected_ttl", self.rejected_ttl),
        ] {
            if ttl.is_some_and(|value| !(MIN_TTL..=MAX_TTL).contains(&value)) {
                return Err(Error::InvalidInput(format!(
                    "observation quarantine {name} must be 1 second..10 years or disabled"
                )));
            }
        }
        Ok(())
    }
}

pub(in crate::engine) fn quarantine_for_status(
    config: ObservationQuarantineConfig,
    status: ObservationStatus,
    created_at: TimestampMillis,
) -> Result<Option<ObservationQuarantine>> {
    let (retention_class, ttl) = match status {
        ObservationStatus::ReviewRequired => ("review", config.review_ttl),
        ObservationStatus::Rejected => ("rejected", config.rejected_ttl),
        ObservationStatus::Committed | ObservationStatus::Expired => return Ok(None),
    };
    let Some(ttl) = ttl else {
        return Ok(None);
    };
    let millis = i64::try_from(ttl.as_millis())
        .map_err(|_| Error::InvalidInput("observation quarantine TTL overflows".into()))?;
    let expires_at = created_at.checked_add(millis).ok_or_else(|| {
        Error::InvalidInput("observation quarantine expiration overflows timestamp".into())
    })?;
    Ok(Some(ObservationQuarantine {
        retention_class: retention_class.into(),
        expires_at,
        policy_version: POLICY_VERSION,
    }))
}

pub(in crate::engine) fn validate_observation_shape<'a>(
    observation: impl Into<super::ObservationLifecycle<'a>>,
) -> Result<()> {
    let observation = observation.into();
    match (observation.status, observation.quarantine) {
        (ObservationStatus::Committed | ObservationStatus::Expired, None) => Ok(()),
        (ObservationStatus::ReviewRequired, Some(quarantine))
            if quarantine.retention_class == "review" =>
        {
            validate_quarantine(observation, quarantine)
        }
        (ObservationStatus::Rejected, Some(quarantine))
            if quarantine.retention_class == "rejected" =>
        {
            validate_quarantine(observation, quarantine)
        }
        (ObservationStatus::ReviewRequired | ObservationStatus::Rejected, None) => Ok(()),
        _ => Err(corrupt(format!(
            "observation {} status/quarantine shape is invalid",
            observation.id
        ))),
    }
}

fn validate_quarantine(
    observation: super::ObservationLifecycle<'_>,
    quarantine: &ObservationQuarantine,
) -> Result<()> {
    if quarantine.policy_version != POLICY_VERSION
        || quarantine.expires_at <= observation.created_at
    {
        return Err(corrupt(format!(
            "observation {} quarantine policy or deadline is invalid",
            observation.id
        )));
    }
    Ok(())
}

pub(in crate::engine) fn expire_observation(
    previous: &Observation,
    expected_commit_seq: u64,
    expected_status: ObservationStatus,
    expected_expires_at: TimestampMillis,
    expected_policy_version: u32,
    commit_seq: u64,
) -> Result<Observation> {
    validate_expiration_predecessor(
        previous,
        expected_commit_seq,
        expected_status,
        expected_expires_at,
        expected_policy_version,
        commit_seq,
    )?;
    let mut next = previous.clone();
    install_expiration(&mut next, commit_seq);
    Ok(next)
}

/// Install the successor after checking its predecessor. An expired observation
/// has no quarantine, irrespective of its original retention class.
pub(super) fn install_expiration(observation: &mut Observation, commit_seq: u64) {
    observation.status = ObservationStatus::Expired;
    observation.commit_seq = commit_seq;
    observation.quarantine = None;
}

pub(in crate::engine) fn validate_expiration_predecessor<'a>(
    previous: impl Into<super::ObservationLifecycle<'a>>,
    expected_commit_seq: u64,
    expected_status: ObservationStatus,
    expected_expires_at: TimestampMillis,
    expected_policy_version: u32,
    commit_seq: u64,
) -> Result<()> {
    let previous = previous.into();
    validate_expiration_predecessor_with(
        previous,
        expected_commit_seq,
        expected_status,
        expected_expires_at,
        expected_policy_version,
        commit_seq,
        || {
            corrupt(format!(
                "observation {} expiration predecessor mismatch",
                previous.id
            ))
        },
    )
}

pub(super) fn validate_expiration_predecessor_online<'a>(
    previous: impl Into<super::ObservationLifecycle<'a>>,
    expected_commit_seq: u64,
    expected_status: ObservationStatus,
    expected_expires_at: TimestampMillis,
    expected_policy_version: u32,
    commit_seq: u64,
) -> Result<()> {
    validate_expiration_predecessor_with(
        previous.into(),
        expected_commit_seq,
        expected_status,
        expected_expires_at,
        expected_policy_version,
        commit_seq,
        || Error::Conflict("observation expiry target changed after selection".into()),
    )
}

fn validate_expiration_predecessor_with(
    previous: super::ObservationLifecycle<'_>,
    expected_commit_seq: u64,
    expected_status: ObservationStatus,
    expected_expires_at: TimestampMillis,
    expected_policy_version: u32,
    commit_seq: u64,
    mismatch_error: impl FnOnce() -> Error,
) -> Result<()> {
    validate_observation_shape(previous)?;
    let mismatch = !matches!(
        expected_status,
        ObservationStatus::ReviewRequired | ObservationStatus::Rejected
    ) || previous.commit_seq != expected_commit_seq
        || previous.status != expected_status
        || previous.quarantine.as_ref().is_none_or(|quarantine| {
            quarantine.expires_at != expected_expires_at
                || quarantine.policy_version != expected_policy_version
        })
        || commit_seq <= previous.commit_seq;
    if mismatch {
        return Err(mismatch_error());
    }
    Ok(())
}

pub(in crate::engine) fn validate_expiration_envelope(record: &ManagementRecord) -> Result<()> {
    let ManagementOperation::ExpireObservation {
        observation_id,
        expected_expires_at,
        ..
    } = &record.operation
    else {
        return Err(corrupt(
            "management operation is not observation expiration",
        ));
    };
    if record.format_version != 1
        || record.tenant_id.is_empty()
        || observation_id.is_empty()
        || *expected_expires_at > record.committed_at
        || !record
            .idempotency_key
            .starts_with(super::internal_idempotency_prefix())
        || record.audit.action != "knowledge.observation.expire"
        || record.audit.tenant_id != record.tenant_id
        || record.audit.commit_seq != record.commit_seq
        || record.audit.timestamp != record.committed_at
        || record.audit.object_ids.len() != 1
        || record.audit.object_ids[0] != *observation_id
        || record.outbox.event_type != "observation.expired"
        || record.outbox.tenant_id != record.tenant_id
        || record.outbox.aggregate_id != *observation_id
        || record.outbox.commit_seq != record.commit_seq
        || record.outbox.created_at != record.committed_at
    {
        return Err(corrupt(
            "observation expiration durable envelope is invalid",
        ));
    }
    Ok(())
}

fn corrupt(reason: impl Into<String>) -> Error {
    Error::Corruption {
        offset: 0,
        reason: reason.into(),
    }
}
