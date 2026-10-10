//! Read-only instantaneous lock/Manifest observation; no deletion capability.
use cognivium_common::{Digest, ResourceBudget, Result};
use cognivium_file_lock::FileLockMode;
use cognivium_index_api::{ArtifactKey, ArtifactReclamationAvailability};

use crate::{LocalArtifactStore, error, generation_lock::GenerationProtection, io::OperationIo};

pub(crate) fn probe(
    store: &LocalArtifactStore,
    key: &ArtifactKey,
    digest: &Digest,
    budget: &mut ResourceBudget,
) -> Result<ArtifactReclamationAvailability> {
    crate::validate_key(key)?;
    crate::validate_digest(digest)?;
    budget.consume_candidates(1)?;
    budget.ensure_io(1)?;
    let path_bytes = GenerationProtection::path_bytes_bound(store)?;
    let bytes = path_bytes
        .checked_add(256)
        .and_then(|bytes| bytes.checked_mul(8))
        .and_then(|bytes| bytes.checked_add(64 * 1024))
        .and_then(|bytes| {
            bytes.checked_add(GenerationProtection::charge_path_bytes(path_bytes).ok()?)
        })
        .ok_or_else(|| error("ARTIFACT_MEMORY_SIZE", "reclamation probe charge overflows"))?;
    let _memory = store.load_memory.reserve_generation_guard(bytes)?;
    let directory = store.generation_path(key)?;
    let operation = OperationIo {
        governor: &store.device_io,
        context: store.io_context(),
        deadline: Some(budget.deadline()),
    };
    // Do not construct a GenerationProtection or capture writable authority.
    let (lock, _) =
        match GenerationProtection::open_lock(&directory, FileLockMode::Exclusive, operation) {
            Ok(value) => value,
            Err(value) if value.code == "ARTIFACT_GENERATION_BUSY" => {
                return Ok(ArtifactReclamationAvailability::Busy);
            }
            Err(value) => return Err(value),
        };
    let manifest = crate::bound_manifest::load_with_operation(
        store,
        &directory,
        key,
        digest,
        Some(budget),
        operation,
    )?;
    GenerationProtection::validate_path_impl(
        operation.governor,
        &directory,
        &lock,
        operation.context,
        operation.deadline,
    )?;
    budget.check_deadline()?;
    drop(manifest);
    drop(lock);
    Ok(ArtifactReclamationAvailability::Available)
}

#[cfg(test)]
mod tests;
