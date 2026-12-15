use cognivium_storage_api::{Mutation, MutationOperation, SnapshotRow};
use cognivium_types::ResourceId;
use serde::{Deserialize, Serialize};

use super::super::*;

const PREFIX: &str = "system:observation-expiry:1:";
pub(super) const TYPE_URL: &str = "cognivium.observation.expiry.v1";
const SCHEMA_VERSION: u32 = 1;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ScheduleEntry {
    version: u32,
    tenant_id: String,
    observation_id: String,
    observation_commit_seq: u64,
    status: ObservationStatus,
    expires_at: TimestampMillis,
    policy_version: u32,
}

#[derive(Debug, Clone)]
pub(super) struct DecodedScheduleEntry {
    pub(super) key: ResourceId,
    pub(super) tenant_id: String,
    pub(super) observation_id: String,
    pub(super) observation_commit_seq: u64,
    pub(super) status: ObservationStatus,
    pub(super) expires_at: TimestampMillis,
    pub(super) policy_version: u32,
}

pub(in crate::engine) fn append_schedule_transition(
    previous: Option<&Observation>,
    next: &Observation,
    mutations: &mut Vec<Mutation>,
) -> Result<()> {
    if let Some(previous) = previous
        && previous.quarantine.is_some()
    {
        mutations.push(delete_mutation(previous)?);
    }
    if next.quarantine.is_some() {
        mutations.push(put_mutation(next)?);
    }
    Ok(())
}

pub(super) fn verify_schedule_binding<'a>(
    decoded: &DecodedScheduleEntry,
    observation: impl Into<super::ObservationLifecycle<'a>>,
) -> Result<()> {
    let observation = observation.into();
    let quarantine = observation.quarantine.as_ref().ok_or_else(|| {
        corrupt_message("observation expiry schedule points to an unscheduled observation")
    })?;
    if decoded.tenant_id != observation.tenant_id
        || decoded.observation_id != observation.id
        || decoded.observation_commit_seq != observation.commit_seq
        || decoded.status != observation.status
        || decoded.expires_at != quarantine.expires_at
        || decoded.policy_version != quarantine.policy_version
        || decoded.key != schedule_key(observation)?
    {
        return Err(corrupt_message(
            "observation expiry schedule disagrees with authority",
        ));
    }
    Ok(())
}

pub(super) fn decode(row: &SnapshotRow) -> Result<DecodedScheduleEntry> {
    if row.type_url != TYPE_URL || row.schema_version != SCHEMA_VERSION {
        return Err(corrupt_message(
            "observation expiry schedule row has an invalid type",
        ));
    }
    let entry: ScheduleEntry = serde_json::from_slice(&row.payload)
        .map_err(|error| corrupt_message(format!("invalid observation expiry row: {error}")))?;
    if entry.version != SCHEMA_VERSION
        || !matches!(
            entry.status,
            ObservationStatus::ReviewRequired | ObservationStatus::Rejected
        )
    {
        return Err(corrupt_message(
            "observation expiry schedule payload is invalid",
        ));
    }
    let decoded = DecodedScheduleEntry {
        key: row.resource_id.clone(),
        tenant_id: entry.tenant_id,
        observation_id: entry.observation_id,
        observation_commit_seq: entry.observation_commit_seq,
        status: entry.status,
        expires_at: entry.expires_at,
        policy_version: entry.policy_version,
    };
    if decoded.key
        != schedule_key_parts(
            &decoded.tenant_id,
            &decoded.observation_id,
            decoded.expires_at,
        )?
    {
        return Err(corrupt_message(
            "observation expiry schedule key and payload disagree",
        ));
    }
    Ok(decoded)
}

pub(super) fn due_range(tenant: &str, cutoff: TimestampMillis) -> Result<(ResourceId, ResourceId)> {
    let prefix = tenant_prefix(tenant);
    let lower = ResourceId::parse(format!("{prefix}0000000000000000:")).map_err(resource_error)?;
    let upper_time = ordered_time(cutoff).checked_add(1);
    let upper = match upper_time {
        Some(value) => ResourceId::parse(format!("{prefix}{value:016x}:")),
        None => ResourceId::parse(format!("{prefix}g")),
    }
    .map_err(resource_error)?;
    Ok((lower, upper))
}

fn put_mutation(observation: &Observation) -> Result<Mutation> {
    let quarantine = observation
        .quarantine
        .as_ref()
        .ok_or_else(|| corrupt_message("scheduled observation has no quarantine"))?;
    let entry = ScheduleEntry {
        version: SCHEMA_VERSION,
        tenant_id: observation.tenant_id.clone(),
        observation_id: observation.id.clone(),
        observation_commit_seq: observation.commit_seq,
        status: observation.status,
        expires_at: quarantine.expires_at,
        policy_version: quarantine.policy_version,
    };
    Ok(Mutation {
        resource_id: schedule_key(observation)?,
        type_url: TYPE_URL.into(),
        schema_version: SCHEMA_VERSION,
        operation: MutationOperation::Put,
        payload: serde_json::to_vec(&entry)?,
    })
}

fn delete_mutation(observation: &Observation) -> Result<Mutation> {
    Ok(Mutation {
        resource_id: schedule_key(observation)?,
        type_url: TYPE_URL.into(),
        schema_version: SCHEMA_VERSION,
        operation: MutationOperation::Delete,
        payload: Vec::new(),
    })
}

pub(super) fn schedule_key<'a>(
    observation: impl Into<super::ObservationLifecycle<'a>>,
) -> Result<ResourceId> {
    let observation = observation.into();
    let expires_at = observation
        .quarantine
        .as_ref()
        .ok_or_else(|| corrupt_message("unscheduled observation has no expiry key"))?
        .expires_at;
    schedule_key_parts(observation.tenant_id, observation.id, expires_at)
}

fn schedule_key_parts(
    tenant: &str,
    observation_id: &str,
    expires_at: TimestampMillis,
) -> Result<ResourceId> {
    ResourceId::parse(format!(
        "{}{:016x}:{}",
        tenant_prefix(tenant),
        ordered_time(expires_at),
        blake3::hash(observation_id.as_bytes()).to_hex()
    ))
    .map_err(resource_error)
}

fn tenant_prefix(tenant: &str) -> String {
    format!("{PREFIX}{}:", blake3::hash(tenant.as_bytes()).to_hex())
}

const fn ordered_time(value: TimestampMillis) -> u64 {
    (value as u64) ^ (1_u64 << 63)
}
