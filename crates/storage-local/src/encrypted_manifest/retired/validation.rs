//! Structural validation is independent of old key availability.
use super::{RetirementCatalog, RetirementPhase};
use crate::config::LocalStorageConfig;
use crate::encrypted_manifest::{EncryptedManifest, corrupt, limit};
use cognivium_common::Result;
use cognivium_envelope_crypto::MAX_KEY_ID_BYTES;
use cognivium_envelope_immutable::{CHUNK_BYTES, maximum_physical_bytes};
use std::collections::HashSet;

impl RetirementCatalog {
    pub(crate) fn validate(
        &self,
        manifest: &EncryptedManifest,
        config: &LocalStorageConfig,
    ) -> Result<()> {
        let total = self
            .len()
            .checked_add(manifest.physical.len())
            .ok_or_else(|| limit("retirement count overflow"))?;
        if total
            .checked_add(3)
            .is_none_or(|n| n > config.max_directory_entries)
        {
            return Err(limit("persistent retirement count exceeds directory limit"));
        }
        let mut ids = HashSet::new();
        let mut objects = HashSet::new();
        ids.try_reserve(total).map_err(|_| super::fee_error())?;
        objects.try_reserve(total).map_err(|_| super::fee_error())?;
        for physical in &manifest.physical {
            ids.insert(physical.file_id.as_str());
            objects.insert(physical.object_id);
        }
        for record in self.iter() {
            let p = &record.physical;
            let valid_id = p
                .file_id
                .split_once('-')
                .is_some_and(|(generation, ordinal)| {
                    generation.len() == 20
                        && ordinal.len() == 4
                        && generation.bytes().all(|b| b.is_ascii_digit())
                        && ordinal.bytes().all(|b| b.is_ascii_digit())
                        && generation.parse::<u64>().ok() == Some(p.generation)
                });
            let valid_name = record.name == format!("BASE-{}.cvseg.enc", p.file_id)
                || record.name == format!("RUN-{}.cvdelta.enc", p.file_id);
            let maximum = maximum_physical_bytes(p.logical_bytes)
                .map_err(|_| corrupt("invalid retired physical length"))?;
            if !valid_id
                || !valid_name
                || p.generation == 0
                || record.retired_generation <= p.generation
                || record.retired_generation > manifest.generation
                || p.object_id == [0; 16]
                || p.physical_digest == [0; 32]
                || p.header_digest == [0; 32]
                || p.terminal_digest == [0; 32]
                || p.logical_digest == [0; 32]
                || p.logical_bytes == 0
                || p.physical_bytes <= p.logical_bytes
                || p.physical_bytes > maximum
                || p.physical_bytes > config.max_storage_directory_bytes
                || u64::from(p.data_frames) != p.logical_bytes.div_ceil(CHUNK_BYTES as u64)
                || p.key_id.is_empty()
                || p.key_id.len() > MAX_KEY_ID_BYTES
                || !p.key_id.bytes().all(|b| b.is_ascii_graphic())
                || !ids.insert(p.file_id.as_str())
                || !objects.insert(p.object_id)
                || matches!(
                    record.phase,
                    RetirementPhase::Quarantined {
                        started_unix_millis: 0
                    }
                )
            {
                return Err(corrupt("invalid or active persistent retirement identity"));
            }
        }
        Ok(())
    }
}
