//! Retained-memory plans for the in-process Memory authority projection.
//!
//! The plan binds each owner to the complete durable record and deliberately
//! overestimates allocator/container overhead. It covers the immutable history
//! clone, the current-authority clone and key, the corresponding owner slots,
//! and the optional current TTL-directory entry.

use std::mem::size_of;

use cognivium_common::{Digest, stream_io::DigestWriter};

use super::*;

const ALLOCATION_OVERHEAD_BYTES: usize = 64;
const CONTAINER_SLOT_MULTIPLIER: usize = 2;
const HASH_ENTRY_UPPER_BYTES: usize = 512;
const TREE_ENTRY_UPPER_BYTES: usize = 512;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct MemoryStatePlan {
    pub id: String,
    pub version: u64,
    pub commit_seq: u64,
    pub binding_digest: Digest,
    pub history_bytes: usize,
    pub current_bytes: usize,
}

impl MemoryStatePlan {
    pub(super) fn total_bytes(&self) -> Result<usize> {
        add(self.history_bytes, self.current_bytes)
    }
}

pub(super) fn plan(record: &MemoryRecord, commit_seq: u64) -> Result<MemoryStatePlan> {
    let record_bytes = record_clone_bytes(record)?;
    let history_bytes = add(
        add(record_bytes, vector_slot_bytes::<MemoryRecord>()?)?,
        vector_slot_bytes::<cognivium_common::MemoryReservation>()?,
    )?;
    let mut current_bytes = add(
        add(record_bytes, hash_entry_bytes(record.id.len())?)?,
        hash_entry_bytes(record.id.len())?,
    )?;
    if record.kind == MemoryKind::Working && !record.deleted && record.expires_at.is_some() {
        current_bytes = add(
            current_bytes,
            add(
                TREE_ENTRY_UPPER_BYTES,
                add(
                    owned_string_bytes(record.tenant_id.len())?,
                    owned_string_bytes(record.id.len())?,
                )?,
            )?,
        )?;
    }
    Ok(MemoryStatePlan {
        id: record.id.clone(),
        version: record.version,
        commit_seq,
        binding_digest: binding_digest(record, commit_seq)?,
        history_bytes,
        current_bytes,
    })
}

fn binding_digest(record: &MemoryRecord, commit_seq: u64) -> Result<Digest> {
    let mut writer = DigestWriter::default();
    serde_json::to_writer(&mut writer, &(record, commit_seq))?;
    Ok(Digest::from_blake3_bytes(writer.finish().0))
}

pub(super) fn record_clone_bytes(record: &MemoryRecord) -> Result<usize> {
    let mut bytes = allocation_bytes(mul(size_of::<MemoryRecord>(), CONTAINER_SLOT_MULTIPLIER)?)?;
    for value in [
        &record.id,
        &record.tenant_id,
        &record.agent_id,
        &record.text,
    ] {
        bytes = add(bytes, owned_string_bytes(value.len())?)?;
    }
    if let Some(value) = &record.source_digest {
        bytes = add(bytes, owned_string_bytes(value.len())?)?;
    }
    bytes = add(
        bytes,
        cognivium_semantic::json_value_cloned_retained_bytes(&record.content)
            .map_err(semantic_error)?,
    )?;
    bytes = add(bytes, string_vector_bytes(&record.provenance_ids)?)?;
    if let Some(derivation) = &record.derivation {
        bytes = add(
            bytes,
            owned_string_bytes(derivation.consolidation_id.len())?,
        )?;
        bytes = add(bytes, owned_string_bytes(derivation.policy_id.len())?)?;
        bytes = add(
            bytes,
            vector_bytes::<MemoryVersionRef>(derivation.source_memories.len())?,
        )?;
        for reference in &derivation.source_memories {
            bytes = add(bytes, owned_string_bytes(reference.memory_id.len())?)?;
        }
    }
    Ok(bytes)
}

/// The same retained-clone bounds before a new MemoryRecord is allocated.
pub(super) fn write_request_clone_bytes(
    tenant: &str,
    id_len: usize,
    request: &MemoryWriteRequest,
) -> Result<usize> {
    let mut bytes = allocation_bytes(mul(size_of::<MemoryRecord>(), CONTAINER_SLOT_MULTIPLIER)?)?;
    for len in [
        id_len,
        tenant.len(),
        request.agent_id.len(),
        request.text.len(),
    ] {
        bytes = add(bytes, owned_string_bytes(len)?)?;
    }
    if let Some(value) = &request.source_digest {
        bytes = add(bytes, owned_string_bytes(value.len())?)?;
    }
    bytes = add(
        bytes,
        cognivium_semantic::json_value_cloned_retained_bytes(&request.content)
            .map_err(semantic_error)?,
    )?;
    add(bytes, string_vector_bytes(&request.provenance_ids)?)
}

fn string_vector_bytes(values: &[String]) -> Result<usize> {
    values
        .iter()
        .try_fold(vector_bytes::<String>(values.len())?, |total, value| {
            add(total, owned_string_bytes(value.len())?)
        })
}

fn hash_entry_bytes(key_len: usize) -> Result<usize> {
    add(HASH_ENTRY_UPPER_BYTES, owned_string_bytes(key_len)?)
}

fn vector_slot_bytes<T>() -> Result<usize> {
    allocation_bytes(mul(size_of::<T>(), CONTAINER_SLOT_MULTIPLIER)?)
}

fn vector_bytes<T>(len: usize) -> Result<usize> {
    allocation_bytes(mul(mul(len, size_of::<T>())?, CONTAINER_SLOT_MULTIPLIER)?)
}

fn owned_string_bytes(len: usize) -> Result<usize> {
    allocation_bytes(mul(len, CONTAINER_SLOT_MULTIPLIER)?)
}

fn allocation_bytes(bytes: usize) -> Result<usize> {
    if bytes == 0 {
        Ok(0)
    } else {
        add(bytes, ALLOCATION_OVERHEAD_BYTES)
    }
}

fn mul(left: usize, right: usize) -> Result<usize> {
    left.checked_mul(right).ok_or_else(memory_size_error)
}

fn add(left: usize, right: usize) -> Result<usize> {
    left.checked_add(right).ok_or_else(memory_size_error)
}

fn memory_size_error() -> Error {
    Error::InvalidInput("Memory State retained size exceeds address space".into())
}
