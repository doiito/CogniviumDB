//! Admit the native mutation's real copies before its original pure builder.
use super::*;
use crate::engine::memory_state_memory;
use crate::model::{IntegrationRecord, MemoryWriteRequest};
use cognivium_common::{MemoryReservation, SharedMemoryBudget};
use std::mem::size_of;

pub(in crate::engine) fn reserve_upsert(
    memory: &SharedMemoryBudget,
    tenant: &str,
    key: &str,
    request: &MemoryWriteRequest,
) -> Result<MemoryReservation> {
    let id_len = match &request.id {
        Some(id) => id.len(),
        None => add(add(tenant.len(), "memory".len())?, 41)?,
    };
    let payload = memory_state_memory::write_request_clone_bytes(tenant, id_len, request)?;
    reserve(memory, add(payload, envelope_bytes(tenant, key, id_len)?)?)
}

pub(in crate::engine) fn reserve_delete(
    memory: &SharedMemoryBudget,
    state: &State,
    tenant: &str,
    key: &str,
    id: &str,
) -> Result<MemoryReservation> {
    let current = state
        .resource
        .memories
        .get(id)
        .filter(|item| item.tenant_id == tenant && !item.deleted)
        .ok_or(Error::NotFound)?;
    let payload = memory_state_memory::record_clone_bytes(current)?;
    reserve(
        memory,
        add(payload, envelope_bytes(tenant, key, id.len())?)?,
    )
}

fn envelope_bytes(tenant: &str, key: &str, id_len: usize) -> Result<usize> {
    let mut bytes = allocation(mul(size_of::<IntegrationRecord>(), 2)?)?;
    // Original record, audit, outbox, lookup and coordinator identity copies.
    bytes = add(bytes, mul(string(tenant.len())?, 8)?)?;
    bytes = add(bytes, mul(string(key.len())?, 3)?)?;
    bytes = add(bytes, mul(string(id_len)?, 4)?)?;
    bytes = add(bytes, allocation(mul(size_of::<String>(), 2)?)?)?;
    for kind in ["audit", "outbox"] {
        bytes = add(bytes, string(add(add(tenant.len(), kind.len())?, 41)?)?)?;
    }
    for len in [
        "memory.upsert".len(),
        "memory.changed".len(),
        "committed".len(),
    ] {
        bytes = add(bytes, string(len)?)?;
    }
    // Verified Event routes have this existing protocol cap; RuleStamp is inline.
    add(bytes, string(cognivium_hook_ir::MAX_ROUTE_BYTES)?)
}

fn reserve(memory: &SharedMemoryBudget, bytes: usize) -> Result<MemoryReservation> {
    memory.reserve(bytes).map_err(|_| Error::Backpressure {
        code: "MEMORY_MUTATION_PLANNING_MEMORY".into(),
        message: "Memory mutation planning memory is unavailable".into(),
    })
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
    Error::InvalidInput("Memory mutation planning size overflows".into())
}

#[cfg(test)]
mod tests;
