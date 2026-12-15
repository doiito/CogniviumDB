//! A fresh authenticated owner has no old-process reader leases.
use super::*;

impl EncryptedManifestFiles<'_> {
    pub(in crate::encrypted_manifest::files) fn restore_retirement(
        &mut self,
        manifest: &EncryptedManifest,
    ) -> Result<()> {
        if self.retired.head.is_some()
            || self.retired.pending != 0
            || !manifest.retired.is_paid_on(self.memory)
        {
            return Err(stale());
        }
        let count = manifest.retired.len();
        if count == 0 {
            return Ok(());
        }
        let mut bytes = size_of::<RetirementBatch>() + size_of::<[usize; 8]>();
        for r in manifest.retired.iter() {
            bytes = bytes
                .checked_add(size_of::<RetiredInput>())
                .and_then(|n| n.checked_add(r.name.len()))
                .and_then(|n| n.checked_add(r.physical.file_id.len()))
                .and_then(|n| n.checked_add(r.physical.key_id.len()))
                .and_then(|n| n.checked_add(16 * size_of::<usize>()))
                .ok_or_else(limit)?;
        }
        let memory = reserve_memory(self.memory, bytes)?;
        let mut entries = Vec::new();
        entries
            .try_reserve_exact(count)
            .map_err(|_| super::super::allocation_failed())?;
        for r in manifest.retired.iter() {
            entries.push(RetiredInput {
                index: 0,
                name: r.name.clone(),
                physical: r.physical.clone(),
                retired_generation: r.retired_generation,
                lease: None,
            });
        }
        let pending = self.retired.install(Some(Box::new(RetirementBatch {
            entries,
            next: None,
            _memory: memory,
        })))?;
        self.physical_metrics.publish_retired_pending(pending);
        Ok(())
    }
}
