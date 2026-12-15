//! Allocation-free catalog reads for generation allocation and backup inventory.

use cognivium_common::{Deadline, Digest, Result, Retained, SharedMemoryBudget, StableError};
use cognivium_types::Generation;

use super::{
    RetentionCatalog, RetentionCatalogSummary, RetentionGenerationMetadata, RetentionLifecycleState,
};

/// Compact, coherent catalog view; does not open or synchronize runtime state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct RetentionCatalogReadStatus {
    pub summary: RetentionCatalogSummary,
    pub active_generation: Option<Generation>,
}

impl RetentionCatalog {
    /// Exact, borrowed physical ownership for a replayed publication. Includes
    /// still-bound terminal generations and never treats Reclaimed as custody.
    pub fn owns_encrypted_artifact(
        &self,
        generation: Generation,
        logical: &Digest,
        encrypted: &Digest,
    ) -> Result<bool> {
        let state = self.read()?;
        Ok(state.entries.get(&generation).is_some_and(|record| {
            record.state != RetentionLifecycleState::Reclaimed
                && record.artifact.as_ref().is_some_and(|binding| {
                    &binding.manifest_digest == logical
                        && binding.encryption.as_ref().is_some_and(|physical| {
                            &physical.encrypted_manifest_digest == encrypted
                        })
                })
        }))
    }

    /// Pays for one immutable Active capture before cloning. This is metadata,
    /// not artifact authentication or a physical generation lease.
    pub fn capture_active(
        &self,
        memory: &SharedMemoryBudget,
        deadline: Deadline,
    ) -> Result<Option<Retained<super::RetentionGenerationRecord>>> {
        deadline.check()?;
        let state = self.try_read()?;
        let Some(generation) = state.active else {
            return Ok(None);
        };
        let record = state.entries.get(&generation).ok_or_else(super::missing)?;
        let captured = Retained::new(memory, super::memory::record_bytes(record)?, || {
            record.record.clone()
        })?;
        deadline.check()?;
        Ok(Some(captured))
    }

    /// Exact borrowed revalidation of any original generation. This does not
    /// require Active, allocate a record clone, or grant a mutation/physical lease.
    pub fn matches_generation(&self, record: &super::RetentionGenerationRecord) -> Result<bool> {
        Ok(self
            .try_read()?
            .entries
            .get(&record.descriptor.generation)
            .is_some_and(|stored| stored.record == *record))
    }

    /// Allocation-free revalidation against the original live Catalog.
    pub fn matches_active(&self, record: &super::RetentionGenerationRecord) -> Result<bool> {
        let state = self.try_read()?;
        Ok(state.active == Some(record.descriptor.generation)
            && state
                .entries
                .get(&record.descriptor.generation)
                .is_some_and(|stored| stored.record == *record))
    }

    /// Visits complete nonreclaimed bindings for authenticated physical owners.
    /// Does not copy records or grant a physical lease. The visitor must not
    /// reenter this Catalog; the caller separately owns its mutation boundary.
    pub fn visit_bound_generations<E>(
        &self,
        mut visitor: impl FnMut(
            &super::RetentionGenerationRecord,
            &super::RetentionArtifactBinding,
        ) -> std::result::Result<(), E>,
    ) -> Result<std::result::Result<(), E>> {
        let state = self.read()?;
        for record in state.entries.values() {
            if record.state != RetentionLifecycleState::Reclaimed
                && let Some(binding) = &record.artifact
            {
                if let Some(pin) = &record.artifact_pin {
                    pin.require_healthy()?;
                }
                if let Err(error) = visitor(record, binding) {
                    return Ok(Err(error));
                }
            }
        }
        Ok(Ok(()))
    }

    /// Copies only fixed-size public metadata, never the provider config or
    /// artifact proof. Uses nonblocking catalog admission and performs no I/O.
    pub fn metadata(&self, generation: Generation) -> Result<Option<RetentionGenerationMetadata>> {
        Ok(self
            .try_read()?
            .entries
            .get(&generation)
            .map(RetentionGenerationMetadata::from))
    }

    pub fn read_status(&self) -> Result<RetentionCatalogReadStatus> {
        let state = self.try_read()?;
        Ok(RetentionCatalogReadStatus {
            summary: state.summary,
            active_generation: state.active,
        })
    }

    /// Visits only a canonical bounded selection, borrowing even large records.
    /// Includes unbound members as None. No physical I/O or catalog reentry is
    /// allowed in the visitor. This is not lifecycle validation or a lease.
    /// Rejects any selected encrypted binding before invoking the visitor.
    pub fn visit_selected_bindings<E>(
        &self,
        generations: &[Generation],
        visitor: impl FnMut(Generation, Option<&Digest>) -> std::result::Result<(), E>,
    ) -> Result<std::result::Result<(), E>> {
        self.visit_selected_bindings_with_access(generations, false, visitor)
    }

    /// Same bounded borrowed contract, without waiting for a Catalog writer.
    pub fn try_visit_selected_bindings<E>(
        &self,
        generations: &[Generation],
        visitor: impl FnMut(Generation, Option<&Digest>) -> std::result::Result<(), E>,
    ) -> Result<std::result::Result<(), E>> {
        self.visit_selected_bindings_with_access(generations, true, visitor)
    }

    fn visit_selected_bindings_with_access<E>(
        &self,
        generations: &[Generation],
        nonblocking: bool,
        mut visitor: impl FnMut(Generation, Option<&Digest>) -> std::result::Result<(), E>,
    ) -> Result<std::result::Result<(), E>> {
        if generations.is_empty()
            || generations.len() > super::generation_batch::MAX_GENERATIONS
            || generations[0].0 == 0
            || generations.windows(2).any(|pair| pair[0] >= pair[1])
        {
            return Err(super::transition(
                "selected bindings require a bounded canonical set",
            ));
        }
        let state = if nonblocking {
            self.try_read()?
        } else {
            self.read()?
        };
        // Reject a missing later member before invoking any visitor.
        for generation in generations {
            let record = state.entries.get(generation).ok_or_else(super::missing)?;
            if let Some(binding) = &record.artifact {
                binding.require_plaintext()?;
            }
        }
        for generation in generations {
            let record = &state.entries[generation];
            if let Err(error) = visitor(
                *generation,
                record
                    .artifact
                    .as_ref()
                    .map(|binding| &binding.manifest_digest),
            ) {
                return Ok(Err(error));
            }
        }
        Ok(Ok(()))
    }

    /// Returns fixed-size inventory maintained by successful catalog mutations.
    pub fn summary(&self) -> Result<RetentionCatalogSummary> {
        Ok(self.read()?.summary)
    }

    /// Returns the next identity without cloning records or provider configs.
    ///
    /// This does not reserve the identity. A caller that registers it must hold
    /// its mutation gate across selection and registration; registration still
    /// independently rejects duplicate or regressing generations.
    pub fn next_generation(&self) -> Result<Generation> {
        match self.read()?.entries.last_key_value() {
            None => Ok(Generation(1)),
            Some((last, _)) => last.0.checked_add(1).map(Generation).ok_or_else(|| {
                StableError::new(
                    "RETENTION_GENERATION_EXHAUSTED",
                    "retention generation identity is exhausted",
                )
            }),
        }
    }

    /// Visits the complete bound-artifact inventory in generation order.
    ///
    /// Failed generations with a binding remain part of the inventory until
    /// durably reclaimed. Building/unbound and Reclaimed entries are omitted.
    /// The catalog adds no per-record allocation and stops on the first visitor
    /// error. The outer result describes catalog access, the inner visitor work.
    ///
    /// The visitor runs under the catalog read lock and must not reenter this
    /// catalog. It borrows the digest only for the duration of the call. Callers
    /// must separately pin artifacts for the entire copy/read operation; this
    /// catalog lock alone is not an artifact lease.
    /// Logical-only export refuses encrypted selections before any callback;
    /// an encrypted owner must retain the full authenticated physical binding.
    pub fn visit_bound_artifacts<E>(
        &self,
        mut visitor: impl FnMut(Generation, &Digest) -> std::result::Result<(), E>,
    ) -> Result<std::result::Result<(), E>> {
        let state = self.read()?;
        // Reject a later encrypted selection before any logical-only callback.
        for record in state.entries.values() {
            if record.state != RetentionLifecycleState::Reclaimed
                && let Some(binding) = &record.artifact
            {
                binding.require_plaintext()?;
            }
        }
        for (generation, record) in &state.entries {
            if record.state == RetentionLifecycleState::Reclaimed {
                continue;
            }
            if let Some(binding) = &record.artifact
                && let Err(error) = visitor(*generation, &binding.manifest_digest)
            {
                return Ok(Err(error));
            }
        }
        Ok(Ok(()))
    }
}
