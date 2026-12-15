//! Original governance records and their parent-funded transient allocations.
use super::*;
use cognivium_common::{MemoryReservation, SharedMemoryBudget};
use std::mem::size_of;

mod shapes;

pub(in crate::engine) enum Input<'a> {
    Claim(&'a str, &'a ClaimTransitionRequest),
    Batch(&'a ClaimBatchTransitionRequest),
    Open(&'a OpenContradictionRequest),
    Resolve(&'a str, &'a ResolveContradictionRequest),
    Expiry(TimestampMillis, &'a [ObservationExpiryTransition]),
}

pub(in crate::engine) struct OwnedGovernanceRecord {
    record: ManagementRecord,
    deadline: Deadline,
    // Whole-input rejection destroys the data before refunding this owner.
    planning: MemoryReservation,
}

impl OwnedGovernanceRecord {
    pub(in crate::engine) fn new(
        record: ManagementRecord,
        deadline: Deadline,
        planning: MemoryReservation,
    ) -> Self {
        Self {
            record,
            deadline,
            planning,
        }
    }

    pub(in crate::engine) fn into_parts(self) -> (ManagementRecord, Deadline, MemoryReservation) {
        (self.record, self.deadline, self.planning)
    }
}

pub(in crate::engine) fn reserve(
    memory: &SharedMemoryBudget,
    state: &State,
    tenant: &str,
    key_bytes: usize,
    input: Input<'_>,
) -> Result<MemoryReservation> {
    // Admit the real envelope before even allocating the deterministic relation
    // lookup ID. Its predecessor is then inspected by point lookup, not a scan.
    let mut owner = memory
        .reserve(envelope_bytes(tenant, key_bytes)?)
        .map_err(memory_error)?;
    let extra = shapes::input_bytes(state, tenant, input)?;
    owner.grow(extra).map_err(memory_error)?;
    Ok(owner)
}

pub(in crate::engine) fn replay(
    memory: &SharedMemoryBudget,
    state: &State,
    tenant: &str,
    key: &str,
) -> Result<Option<ManagementResponse>> {
    knowledge::validate_management_identity(tenant, key)?;
    replay_inner(memory, state, tenant, key)
}

pub(in crate::engine) fn replay_expiry(
    memory: &SharedMemoryBudget,
    state: &State,
    tenant: &str,
    cutoff: TimestampMillis,
    transitions: &[ObservationExpiryTransition],
) -> Result<Option<ManagementResponse>> {
    // The internal digest key is streamed by the original implementation. Only
    // its fixed-size output allocation needs this earlier original-parent fee.
    let _key_owner = memory
        .reserve(string(expiry_key_bytes())?)
        .map_err(memory_error)?;
    let key = observation_quarantine::expiry_batch_idempotency_key(tenant, cutoff, transitions);
    replay_inner(memory, state, tenant, &key)
}

fn replay_inner(
    memory: &SharedMemoryBudget,
    state: &State,
    tenant: &str,
    key: &str,
) -> Result<Option<ManagementResponse>> {
    let mut owner = memory
        .reserve(add(string(tenant.len())?, string(key.len())?)?)
        .map_err(memory_error)?;
    let lookup = (tenant.to_owned(), key.to_owned());
    let Some(cached) = state.knowledge.management_idempotency.get(&lookup) else {
        return Ok(None);
    };
    // A shared key may name another Management operation: price the actual
    // cached response, not the current request's Claim ID or presumed kind.
    Ok(Some(clone_replay_response(
        &mut owner, state, tenant, cached,
    )?))
}

pub(in crate::engine) fn clone_replay_response(
    owner: &mut MemoryReservation,
    state: &State,
    tenant: &str,
    cached: &ManagementResponse,
) -> Result<ManagementResponse> {
    super::encrypted_commit_receipt::verify_replay_action(
        state,
        tenant,
        cached.commit_seq,
        &cached.trace_id,
        |action| {
            matches!(
                action,
                "claim.transition"
                    | "claim.batch_transition"
                    | "contradiction.open"
                    | "contradiction.resolve"
                    | "knowledge.observation.expire"
                    | "knowledge.observation.batch_expire"
            )
        },
    )?;
    owner
        .grow(add(
            string(cached.resource_id.len())?,
            string(cached.trace_id.len())?,
        )?)
        .map_err(memory_error)?;
    let mut response = cached.clone();
    response.idempotent_replay = true;
    Ok(response)
}

pub(in crate::engine) fn expiry_key_bytes() -> usize {
    observation_quarantine::internal_idempotency_prefix().len() + 64
}

fn envelope_bytes(tenant: &str, key_bytes: usize) -> Result<usize> {
    let mut bytes = allocation(size_of::<ManagementRecord>())?;
    // Record/audit/outbox, builder lookup and coordinator lookup/identity data.
    bytes = add(bytes, mul(string(tenant.len())?, 8)?)?;
    bytes = add(bytes, mul(string(key_bytes)?, 4)?)?;
    for kind in ["audit", "outbox"] {
        bytes = add(bytes, string(add(add(tenant.len(), kind.len())?, 41)?)?)?;
    }
    // Fixed protocol strings, digest IDs and their verification temporaries.
    for len in [33, 24, 21, 128, 128, 128, 128] {
        bytes = add(bytes, string(len)?)?;
    }
    add(bytes, string(cognivium_hook_ir::MAX_ROUTE_BYTES)?)
}

fn string(len: usize) -> Result<usize> {
    allocation(mul(len, 2)?)
}
fn allocation(bytes: usize) -> Result<usize> {
    if bytes == 0 { Ok(0) } else { add(bytes, 64) }
}
fn add(a: usize, b: usize) -> Result<usize> {
    a.checked_add(b).ok_or_else(overflow)
}
fn mul(a: usize, b: usize) -> Result<usize> {
    a.checked_mul(b).ok_or_else(overflow)
}
fn overflow() -> Error {
    Error::InvalidInput("governance planning memory overflows".into())
}
fn memory_error(_: cognivium_common::StableError) -> Error {
    Error::Backpressure {
        code: "GOVERNANCE_PLANNING_MEMORY".into(),
        message: "governance planning memory is unavailable".into(),
    }
}

#[cfg(test)]
mod tests;
