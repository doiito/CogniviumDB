use cognivium_common::Result;
use cognivium_envelope_crypto::MAX_KEY_ID_BYTES;

use super::CONTROL_MEMORY_ENVELOPE_BYTES;
use crate::error::limit;
use crate::framed_object::FRAMED_OBJECT_MEMORY_HARD_BYTES;

const RESIDENT_MEMORY_MULTIPLIER: usize = 2;

pub(super) fn resident_memory_bytes(maximum_control_bytes: u64) -> Result<usize> {
    let maximum = usize::try_from(maximum_control_bytes)
        .map_err(|_| limit("encrypted replication control exceeds address space"))?;
    maximum
        .checked_mul(RESIDENT_MEMORY_MULTIPLIER)
        .and_then(|bytes| bytes.checked_add(MAX_KEY_ID_BYTES + CONTROL_MEMORY_ENVELOPE_BYTES))
        .ok_or_else(|| limit("encrypted replication resident control memory overflows"))
}

pub(super) fn control_scratch_bytes(maximum_control_bytes: u64) -> Result<usize> {
    usize::try_from(maximum_control_bytes)
        .map_err(|_| limit("encrypted replication control exceeds address space"))?
        .checked_add(CONTROL_MEMORY_ENVELOPE_BYTES)
        .ok_or_else(|| limit("encrypted replication control scratch memory overflows"))
}

/// Minimum owner memory needed to initialize one fixed source head.
///
/// Catalog records remain cumulatively charged from the same bounded pool as
/// they become reachable; this value deliberately proves only that an empty
/// source can perform its first atomic publication.
pub fn minimum_source_control_memory_bytes(
    config: crate::EncryptedReplicationConfig,
) -> Result<usize> {
    let config = config.validate()?;
    resident_memory_bytes(config.max_control_bytes)?
        .checked_add(control_scratch_bytes(config.max_control_bytes)?)
        .and_then(|bytes| bytes.checked_add(FRAMED_OBJECT_MEMORY_HARD_BYTES))
        .and_then(|bytes| bytes.checked_add(crate::store::root_owner_memory_bytes()))
        .ok_or_else(|| limit("encrypted replication initial control memory overflows"))
}

/// Minimum owner memory retaining one source head while atomically publishing
/// a successor retention head. Catalog records remain independently charged.
pub fn minimum_source_retention_control_memory_bytes(
    config: crate::EncryptedReplicationConfig,
) -> Result<usize> {
    let config = config.validate()?;
    let resident = resident_memory_bytes(config.max_control_bytes)?;
    let scratch = control_scratch_bytes(config.max_control_bytes)?;
    resident
        .checked_mul(2)
        .and_then(|bytes| bytes.checked_add(scratch))
        .and_then(|bytes| bytes.checked_add(FRAMED_OBJECT_MEMORY_HARD_BYTES))
        .and_then(|bytes| bytes.checked_add(crate::store::root_owner_memory_bytes()))
        .ok_or_else(|| limit("encrypted replication retention control memory overflows"))
}
