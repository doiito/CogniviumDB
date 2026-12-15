//! Account for the peak encrypted output before creating a DEK or a file.

use cognivium_common::{Result, StableError};
use cognivium_resource_governor::current_io_context;

use super::{EncryptedManifestFiles, corrupt, head, immutable_writer, limit, reclaim};
use crate::metadata_io::{self, MetadataMemoryPool};
use crate::{config::LocalStorageConfig, manifest::FileRole};

pub(super) struct EncryptedOutputInventory {
    bytes: u64,
    entries: usize,
}

/// Minted only by the original three-name output peak admission.
/// The immutable output carries this authority with its bound sync facts.
#[derive(Debug)]
pub(in crate::encrypted_manifest) struct AdmittedControlPair {
    _private: (),
}

impl EncryptedManifestFiles<'_> {
    pub(super) fn output_inventory(&self) -> Result<EncryptedOutputInventory> {
        let context = current_io_context();
        let memory = MetadataMemoryPool::new(self.memory.clone());
        let mut managed_bytes = 0_u64;
        let mut managed_entries = 0_usize;
        metadata_io::try_fold_directory_bounded(
            &self.directory,
            self.config.max_directory_entries,
            self.governor,
            context,
            &memory,
            |entry| {
                let name = entry.name.to_str().ok_or_else(corrupt)?;
                if !entry.file_type.is_file() || !reclaim::recognized_name(name, &[]) {
                    return Err(corrupt());
                }
                let metadata = metadata_io::symlink_metadata(
                    &self.directory.join(name),
                    self.governor,
                    context,
                )?;
                if !metadata.file_type().is_file() {
                    return Err(corrupt());
                }
                managed_bytes = managed_bytes
                    .checked_add(metadata.len())
                    .ok_or_else(limit)?;
                managed_entries = managed_entries.checked_add(1).ok_or_else(limit)?;
                Ok(())
            },
        )?;
        Ok(EncryptedOutputInventory {
            bytes: managed_bytes,
            entries: managed_entries,
        })
    }

    pub(super) fn admit_staged_output(&self, role: FileRole) -> Result<AdmittedControlPair> {
        self.output_inventory()?.admit(self.config, role)
    }
}

impl EncryptedOutputInventory {
    pub(super) fn admit(
        &self,
        config: &LocalStorageConfig,
        role: FileRole,
    ) -> Result<AdmittedControlPair> {
        // The immutable temporary/committed name, Control-slot temporary and
        // head temporary can coexist before their atomic replacements.
        let peak_bytes = self
            .bytes
            .checked_add(immutable_writer::maximum_physical_output_bytes(
                config, role,
            )?)
            .and_then(|bytes| bytes.checked_add(config.max_manifest_bytes as u64))
            .and_then(|bytes| bytes.checked_add(head::MAX_FILE_BYTES as u64))
            .ok_or_else(limit)?;
        let peak_entries = self.entries.checked_add(3).ok_or_else(limit)?;
        if peak_bytes > config.max_storage_directory_bytes
            || peak_entries > config.max_directory_entries
        {
            return Err(StableError {
                code: "STORAGE_BACKPRESSURE".into(),
                message: "encrypted Storage directory output limit reached".into(),
                retryable: true,
            });
        }
        Ok(AdmittedControlPair { _private: () })
    }

    pub(super) fn record(&mut self, bytes: u64) -> Result<()> {
        self.bytes = self.bytes.checked_add(bytes).ok_or_else(limit)?;
        self.entries = self.entries.checked_add(1).ok_or_else(limit)?;
        Ok(())
    }
}
