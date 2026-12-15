//! Actual borrowed generation and record headers, charged before their clones.
use super::*;
use std::mem::size_of;

pub(super) fn bytes(
    generation: &RetentionGenerationRecord,
    identity: &PublicationIdentity<'_>,
) -> Result<usize> {
    let mut bytes = generation
        .clone_admission_bytes()
        .map_err(super::super::runtime_error)?;
    bytes = add(bytes, allocation(size_of::<IntegrationRecord>())?)?;
    bytes = add(
        bytes,
        allocation(size_of::<
            crate::engine::encrypted_index_commit::PreparedRetentionGenerationCommit,
        >())?,
    )?;
    bytes = add(
        bytes,
        allocation(size_of::<Charge>() + 2 * size_of::<usize>())?,
    )?;
    // Fixed audit/outbox/UUID/object and transient canonical descriptor digest.
    bytes = add(bytes, 4096)?;
    for (text, copies) in [
        (identity.tenant, 7),
        (identity.subject, 1),
        (identity.key, 3),
        (identity.digest, 2),
    ] {
        bytes = add(
            bytes,
            allocation(text.len())?
                .checked_mul(copies)
                .ok_or_else(overflow)?,
        )?;
    }
    Ok(bytes)
}

fn allocation(bytes: usize) -> Result<usize> {
    add(bytes.checked_mul(2).ok_or_else(overflow)?, 64)
}
fn add(a: usize, b: usize) -> Result<usize> {
    a.checked_add(b).ok_or_else(overflow)
}
fn overflow() -> Error {
    Error::InvalidInput("Retention publication metadata charge overflows".into())
}
