//! Allocation-free catalog reads for generation allocation and backup inventory.

use cognivium_common::{Digest, Result, StableError};
use cognivium_types::Generation;

use super::{RetentionCatalog, RetentionCatalogSummary, RetentionLifecycleState};

impl RetentionCatalog {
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
    pub fn visit_bound_artifacts<E>(
        &self,
        mut visitor: impl FnMut(Generation, &Digest) -> std::result::Result<(), E>,
    ) -> Result<std::result::Result<(), E>> {
        let state = self.read()?;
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
