//! A charge belongs to one view; its budget can admit subsequent views.
use std::sync::Arc;

use cognivium_common::{MemoryReservation, Result, SharedMemoryBudget, StableError};

use crate::manifest::Manifest;

#[derive(Debug)]
pub(crate) struct MetadataOwner {
    pub budget: SharedMemoryBudget,
    _memory: MemoryReservation,
}

impl MetadataOwner {
    pub fn reserve(manifest: &Manifest, budget: &SharedMemoryBudget) -> Result<Arc<Self>> {
        // Four overlapping metadata copies: candidate, physical/logical runtime
        // binding and immutable view. Encrypted file names, IDs, key IDs and
        // digests are canonical/bounded; 4096 covers their per-file envelope,
        // vector slots and typed eligibility. Reader payloads have other owners.
        let mut bytes = 4096usize;
        for base in &manifest.bases {
            let keys = base
                .min_resource_id
                .iter()
                .chain(&base.max_resource_id)
                .try_fold(0usize, |total, id| total.checked_add(id.as_str().len()))
                .ok_or_else(limit)?;
            add_envelope(&mut bytes, keys, 4096)?;
        }
        for _ in &manifest.runs {
            add_envelope(&mut bytes, 0, 4096)?;
        }
        if let Some(bands) = &manifest.range_watermarks {
            for band in bands {
                let keys = band
                    .start
                    .iter()
                    .chain(&band.end)
                    .try_fold(0usize, |total, id| total.checked_add(id.as_str().len()))
                    .ok_or_else(limit)?;
                add_envelope(&mut bytes, keys, 256)?;
            }
        } else {
            add_envelope(&mut bytes, 0, 256)?;
        }
        let memory = budget.reserve(bytes).map_err(|_| limit())?;
        Ok(Arc::new(Self {
            budget: budget.clone(),
            _memory: memory,
        }))
    }

    #[cfg(test)]
    pub fn bytes(&self) -> usize {
        self._memory.bytes()
    }
}

fn add_envelope(bytes: &mut usize, keys: usize, fixed: usize) -> Result<()> {
    *bytes = keys
        .checked_add(fixed)
        .and_then(|part| part.checked_mul(4))
        .and_then(|part| bytes.checked_add(part))
        .ok_or_else(limit)?;
    Ok(())
}

fn limit() -> StableError {
    StableError {
        code: "STORAGE_MANIFEST_MEMORY".into(),
        message: "retained file view metadata exceeds its shared memory budget".into(),
        retryable: true,
    }
}
