//! One-key cleanup admission retained from before publication through failure handling.
use std::mem::size_of;

use cognivium_common::Result;
use cognivium_index_api::{ArtifactKey, ArtifactQuarantinePreparation, ArtifactQuarantineReceipt};

use crate::{
    LocalArtifactStore, error, generation_lock::GenerationProtection,
    memory::ArtifactLoadReservation,
};

#[derive(Debug)]
pub(crate) struct PreparedQuarantine<'a> {
    store: &'a LocalArtifactStore,
    key: ArtifactKey,
    memory: ArtifactLoadReservation,
}

impl<'a> PreparedQuarantine<'a> {
    pub(crate) fn new(store: &'a LocalArtifactStore, key: &ArtifactKey) -> Result<Self> {
        store.require_writable()?;
        crate::validate_key(key)?;
        // Bound the canonical path without allocating its hash or PathBuf.
        let path_bytes = store
            .root
            .as_os_str()
            .len()
            .checked_add("/generations/i-".len() + 64 + "-g-".len() + 20)
            .ok_or_else(|| error("ARTIFACT_MEMORY_SIZE", "cleanup path bound overflows"))?;
        let bytes = GenerationProtection::charge_path_bytes(path_bytes)?
            .checked_add(size_of::<Self>() + 128)
            .and_then(|bytes| bytes.checked_add(key.index_id.as_str().len()))
            .ok_or_else(|| {
                error(
                    "ARTIFACT_MEMORY_SIZE",
                    "cleanup preparation charge overflows",
                )
            })?;
        // Key clone and the caller's Box allocation happen only after admission.
        let memory = store.load_memory.reserve_generation_guard(bytes)?;
        Ok(Self {
            store,
            key: key.clone(),
            memory,
        })
    }
}

impl ArtifactQuarantinePreparation for PreparedQuarantine<'_> {
    fn key(&self) -> &ArtifactKey {
        &self.key
    }

    fn reserved_memory_bytes(&self) -> usize {
        self.memory.bytes()
    }

    fn quarantine(self: Box<Self>, reason: &str) -> Result<ArtifactQuarantineReceipt> {
        let Self { store, key, memory } = *self;
        crate::quarantine::move_generation_with_memory(store, &key, reason, Some(memory))
    }
}

#[cfg(test)]
mod tests;
