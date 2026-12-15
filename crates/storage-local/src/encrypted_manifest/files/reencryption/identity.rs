//! Names remain reserved until their authenticated retirement is confirmed.
use super::corrupt;
use crate::encrypted_manifest::{EncryptedFileBinding, EncryptedManifest};
use cognivium_common::{Result, StableError};

pub(super) const ORDINAL_COUNT: usize = 10_000;
const WORD_BITS: usize = u64::BITS as usize;
const WORDS: usize = ORDINAL_COUNT.div_ceil(WORD_BITS);

pub(super) struct ReservedOrdinals([u64; WORDS]);

impl ReservedOrdinals {
    pub(super) fn new(manifest: &EncryptedManifest, generation: u64) -> Result<Self> {
        let mut used = [0u64; WORDS];
        for binding in bindings(manifest).filter(|binding| binding.generation == generation) {
            let ordinal = binding
                .file_id
                .rsplit_once('-')
                .and_then(|(_, ordinal)| ordinal.parse::<usize>().ok())
                .filter(|ordinal| *ordinal < ORDINAL_COUNT)
                .ok_or_else(corrupt)?;
            used[ordinal / WORD_BITS] |= 1u64 << (ordinal % WORD_BITS);
        }
        Ok(Self(used))
    }

    pub(super) fn contains(&self, ordinal: usize) -> bool {
        ordinal >= ORDINAL_COUNT
            || self.0[ordinal / WORD_BITS] & (1u64 << (ordinal % WORD_BITS)) != 0
    }
}

fn bindings(manifest: &EncryptedManifest) -> impl Iterator<Item = &EncryptedFileBinding> {
    manifest
        .physical
        .iter()
        .chain(manifest.retired.iter().map(|record| &record.physical))
}

pub(super) fn unique_object_id(manifest: &EncryptedManifest) -> Result<[u8; 16]> {
    for _ in 0..32 {
        let mut object_id = [0; 16];
        getrandom::fill(&mut object_id).map_err(|_| {
            StableError::new(
                "STORAGE_ENCRYPTION_ERROR",
                "reencryption object ID unavailable",
            )
        })?;
        if object_id != [0; 16] && !bindings(manifest).any(|binding| binding.object_id == object_id)
        {
            return Ok(object_id);
        }
    }
    Err(corrupt())
}
