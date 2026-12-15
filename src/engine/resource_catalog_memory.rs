//! Retained-memory plan for immutable provenance and execution authority rows.
//!
//! Each record is cloned into its authority map and each retained owner is
//! indexed independently. The plan deliberately overestimates allocator and
//! hash-table overhead and binds the reservation to the exact durable value.

use std::mem::size_of;

use cognivium_common::{Digest, stream_io::DigestWriter};

use super::*;

const ALLOCATION_OVERHEAD_BYTES: usize = 64;
const CONTAINER_SLOT_MULTIPLIER: usize = 2;
const HASH_ENTRY_UPPER_BYTES: usize = 512;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum ResourceCatalogKind {
    Provenance,
    ExecutionReceipt,
    MemoryFeedbackAdjudication,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ResourceCatalogPlan {
    pub kind: ResourceCatalogKind,
    pub id: String,
    pub commit_seq: u64,
    pub binding_digest: Digest,
    pub bytes: usize,
}

pub(super) fn plan(
    operation: &IntegrationOperation,
    commit_seq: u64,
) -> Result<Option<ResourceCatalogPlan>> {
    let (kind, id, cloned_bytes) = match operation {
        IntegrationOperation::RegisterProvenance { reference } => (
            ResourceCatalogKind::Provenance,
            reference.id.as_str(),
            provenance_clone_bytes(reference)?,
        ),
        IntegrationOperation::RecordExecution { receipt } => (
            ResourceCatalogKind::ExecutionReceipt,
            receipt.id.as_str(),
            receipt_clone_bytes(receipt)?,
        ),
        IntegrationOperation::AdjudicateMemoryFeedback { adjudication } => (
            ResourceCatalogKind::MemoryFeedbackAdjudication,
            adjudication.id.as_str(),
            adjudication_clone_bytes(adjudication)?,
        ),
        _ => return Ok(None),
    };
    let bytes = add(
        cloned_bytes,
        add(hash_entry_bytes(id.len())?, hash_entry_bytes(id.len())?)?,
    )?;
    let mut writer = DigestWriter::default();
    serde_json::to_writer(&mut writer, &(operation, commit_seq))?;
    Ok(Some(ResourceCatalogPlan {
        kind,
        id: id.to_owned(),
        commit_seq,
        binding_digest: Digest::from_blake3_bytes(writer.finish().0),
        bytes,
    }))
}

pub(super) fn provenance_clone_bytes(reference: &ExternalProvenanceRef) -> Result<usize> {
    let mut bytes = allocation_bytes(mul(
        size_of::<ExternalProvenanceRef>(),
        CONTAINER_SLOT_MULTIPLIER,
    )?)?;
    for value in [
        reference.id.as_str(),
        reference.tenant_id.as_str(),
        reference.kind.as_str(),
        reference.external_id.as_str(),
        reference.version.as_str(),
        reference.digest.as_str(),
        reference.producer_system.as_str(),
    ] {
        bytes = add(bytes, owned_string_bytes(value.len())?)?;
    }
    if let Some(uri) = reference.uri.as_deref() {
        bytes = add(bytes, owned_string_bytes(uri.len())?)?;
    }
    Ok(bytes)
}

pub(super) fn receipt_clone_bytes(receipt: &ExecutionReceipt) -> Result<usize> {
    let mut bytes = allocation_bytes(mul(
        size_of::<ExecutionReceipt>(),
        CONTAINER_SLOT_MULTIPLIER,
    )?)?;
    for value in [
        receipt.id.as_str(),
        receipt.tenant_id.as_str(),
        receipt.invocation_id.as_str(),
        receipt.producer_system.as_str(),
        receipt.input_digest.as_str(),
        receipt.output_digest.as_str(),
        receipt.status.as_str(),
    ] {
        bytes = add(bytes, owned_string_bytes(value.len())?)?;
    }
    bytes = add(
        bytes,
        allocation_bytes(mul(
            mul(receipt.external_provenance_ids.len(), size_of::<String>())?,
            CONTAINER_SLOT_MULTIPLIER,
        )?)?,
    )?;
    for id in &receipt.external_provenance_ids {
        bytes = add(bytes, owned_string_bytes(id.len())?)?;
    }
    if let Some(signature) = receipt.signature.as_deref() {
        bytes = add(bytes, owned_string_bytes(signature.len())?)?;
    }
    Ok(bytes)
}

pub(super) fn adjudication_clone_bytes(
    adjudication: &MemoryFeedbackAdjudicationRecord,
) -> Result<usize> {
    let mut bytes = allocation_bytes(mul(
        size_of::<MemoryFeedbackAdjudicationRecord>(),
        CONTAINER_SLOT_MULTIPLIER,
    )?)?;
    for value in [
        adjudication.id.as_str(),
        adjudication.tenant_id.as_str(),
        adjudication.feedback_id.as_str(),
        adjudication.reviewer_subject.as_str(),
        adjudication.reason.as_str(),
        adjudication.security_context_digest.algorithm.as_str(),
        adjudication.security_context_digest.value.as_str(),
    ] {
        bytes = add(bytes, owned_string_bytes(value.len())?)?;
    }
    if let Some(id) = adjudication.previous_adjudication_id.as_deref() {
        bytes = add(bytes, owned_string_bytes(id.len())?)?;
    }
    bytes = add(
        bytes,
        allocation_bytes(mul(
            mul(adjudication.evidence_ids.len(), size_of::<String>())?,
            CONTAINER_SLOT_MULTIPLIER,
        )?)?,
    )?;
    for id in &adjudication.evidence_ids {
        bytes = add(bytes, owned_string_bytes(id.len())?)?;
    }
    // ID map, ordered history key/value and latest projection key/value.
    bytes = add(bytes, hash_entry_bytes(adjudication.id.len())?)?;
    bytes = add(bytes, hash_entry_bytes(adjudication.feedback_id.len())?)?;
    add(bytes, hash_entry_bytes(adjudication.feedback_id.len())?)
}

fn hash_entry_bytes(key_len: usize) -> Result<usize> {
    add(HASH_ENTRY_UPPER_BYTES, owned_string_bytes(key_len)?)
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
    Error::InvalidInput("provenance catalog retained size exceeds address space".into())
}
