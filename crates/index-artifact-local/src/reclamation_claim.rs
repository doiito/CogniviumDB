//! Actual exclusive protection bound to one canonical Manifest identity.
use std::mem::size_of;

use cognivium_common::{Digest, ResourceBudget, Result};
use cognivium_file_lock::FileLockMode;
use cognivium_index_api::{ArtifactKey, ArtifactQuarantineReceipt, ArtifactReclamationClaim};

use crate::bound_manifest::ManifestBinding;
use crate::{LocalArtifactStore, error, generation_lock::GenerationProtection};

#[derive(Debug)]
pub(crate) struct BoundReclamationClaim<'a> {
    store: &'a LocalArtifactStore,
    key: ArtifactKey,
    digest: Digest,
    pub(crate) guard: std::sync::Arc<GenerationProtection>,
}

impl<'a> BoundReclamationClaim<'a> {
    pub(crate) fn acquire(
        store: &'a LocalArtifactStore,
        key: &ArtifactKey,
        digest: &Digest,
        budget: &mut ResourceBudget,
    ) -> Result<Self> {
        store.require_writable()?;
        crate::validate_key(key)?;
        crate::validate_digest(digest)?;
        budget.consume_candidates(1)?;
        let operation = crate::io::OperationIo {
            governor: &store.device_io,
            context: store.io_context(),
            deadline: Some(budget.deadline()),
        };
        Self::acquire_admitted(store, key, digest, budget, operation)
    }

    pub(crate) fn acquire_admitted(
        store: &'a LocalArtifactStore,
        key: &ArtifactKey,
        digest: &Digest,
        budget: &mut ResourceBudget,
        operation: crate::io::OperationIo<'_>,
    ) -> Result<Self> {
        Self::acquire_binding(
            store,
            key,
            ManifestBinding::Digest(digest),
            budget,
            operation,
        )
    }

    pub(crate) fn acquire_interrupted(
        store: &'a LocalArtifactStore,
        seed: &cognivium_index_api::ArtifactManifestSeed,
        budget: &mut ResourceBudget,
    ) -> Result<Self> {
        store.require_writable()?;
        let binding = ManifestBinding::Seed(seed);
        binding.validate()?;
        budget.consume_candidates(1)?;
        Self::acquire_binding(
            store,
            &seed.key,
            binding,
            budget,
            crate::io::OperationIo {
                governor: &store.device_io,
                context: store.io_context(),
                deadline: Some(budget.deadline()),
            },
        )
    }

    fn acquire_binding(
        store: &'a LocalArtifactStore,
        key: &ArtifactKey,
        binding: ManifestBinding<'_>,
        budget: &mut ResourceBudget,
        operation: crate::io::OperationIo<'_>,
    ) -> Result<Self> {
        budget.ensure_io(1)?;
        let path_bytes = GenerationProtection::path_bytes_bound(store)?;
        let working = path_bytes
            .checked_add(256)
            .and_then(|bytes| bytes.checked_mul(8))
            // Fixed directory iterator/metadata working area; inventory never
            // accumulates a tree, filenames, path Vec or sorting table.
            .and_then(|bytes| bytes.checked_add(64 * 1024))
            .ok_or_else(|| error("ARTIFACT_MEMORY_SIZE", "claim working space overflows"))?;
        let bytes = GenerationProtection::charge_path_bytes(path_bytes)?
            .checked_add(size_of::<Self>() + 128)
            .and_then(|bytes| bytes.checked_add(key.index_id.as_str().len()))
            // Both bindings admit canonical BLAKE3 only. Pay for the actual
            // owned digest before reading it from a Seed-bound Manifest.
            .and_then(|bytes| bytes.checked_add("blake3".len() + 64))
            .and_then(|bytes| bytes.checked_add(working))
            .ok_or_else(|| error("ARTIFACT_MEMORY_SIZE", "claim charge overflows"))?;
        let memory = store.load_memory.reserve_generation_guard(bytes)?;
        // All path/hash/key/digest/Box/Arc allocations follow parent admission.
        let directory = store.generation_path(key)?;
        let guard = GenerationProtection::acquire_prepaid_with_io(
            &directory,
            FileLockMode::Exclusive,
            memory,
            operation,
        )?;
        let manifest = crate::bound_manifest::load_with_binding(
            store,
            &directory,
            key,
            binding,
            Some(budget),
            operation,
        )?;
        let digest = manifest.manifest.manifest_digest.clone();
        drop(manifest);
        budget.check_deadline()?;
        if let Some(deadline) = operation.deadline {
            deadline.check()?;
        }
        #[cfg(any(test, feature = "fault-injection"))]
        store.hit_reclamation_fault(crate::ReclamationFaultPoint::ClaimBound)?;
        Ok(Self {
            store,
            key: key.clone(),
            digest,
            guard,
        })
    }
}

impl ArtifactReclamationClaim for BoundReclamationClaim<'_> {
    fn key(&self) -> &ArtifactKey {
        &self.key
    }
    fn manifest_digest(&self) -> &Digest {
        &self.digest
    }
    fn reserved_memory_bytes(&self) -> usize {
        self.guard.reserved_memory_bytes()
    }

    fn quarantine(self: Box<Self>, reason: &str) -> Result<ArtifactQuarantineReceipt> {
        crate::quarantine::move_generation_with_claim(self.store, &self.key, reason, &self.guard)
    }
}

#[cfg(test)]
mod tests;
