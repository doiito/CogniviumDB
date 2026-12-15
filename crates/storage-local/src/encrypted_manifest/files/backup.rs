//! Physical backup inventory for an authenticated Storage v7 generation.

use std::collections::BTreeMap;
use std::path::PathBuf;

use cognivium_common::stream_io::FileIntegrity;
use cognivium_common::{Digest, Result};
use cognivium_resource_governor::IoContext;

use super::{
    AuthenticatedHeadProof, EncryptedManifest, EncryptedManifestFiles, HEAD_NAME, SLOT_NAMES,
    corrupt, limit,
};
use crate::BackupFiles;

impl EncryptedManifestFiles<'_> {
    /// The caller holds the database root lock. Copying each source must check
    /// this inventory's physical integrity before a backup can be published.
    pub(crate) fn backup_inventory(
        &self,
        authenticated: &EncryptedManifest,
    ) -> Result<BackupFiles> {
        let context = IoContext::bulk();
        let _context = context.enter()?;
        self.root.validate_disk(&self.database_dir, self.governor)?;
        let expected_head = self.current_head_for(authenticated)?;
        let control = self.control.as_ref().ok_or_else(corrupt)?;
        let (verified, model) = control.authenticate(self)?;
        let observed_head = &verified.head;
        if observed_head != expected_head || model.manifest != *authenticated {
            return Err(corrupt());
        }
        self.backup_inventory_from_proof(
            authenticated,
            AuthenticatedHeadProof {
                digest: verified.digest,
                bytes: verified.bytes,
                payload_digest: observed_head.payload_digest,
                generation: observed_head.generation,
                slot: observed_head.slot,
            },
        )
    }

    /// Reuses the digest and length produced by the authenticated reopen.
    pub(crate) fn backup_inventory_from_proof(
        &self,
        authenticated: &EncryptedManifest,
        proof: AuthenticatedHeadProof,
    ) -> Result<BackupFiles> {
        let expected_head = self.current_head_for(authenticated)?;
        if proof.payload_digest != expected_head.payload_digest
            || proof.generation != expected_head.generation
            || proof.slot != expected_head.slot
        {
            return Err(corrupt());
        }
        let count = authenticated
            .physical
            .len()
            .checked_add(2)
            .ok_or_else(limit)?;
        if count > self.config.max_directory_entries {
            return Err(limit());
        }
        let mut files = Vec::new();
        files
            .try_reserve_exact(count)
            .map_err(|_| super::allocation_failed())?;
        let mut integrity = BTreeMap::new();
        add_file(
            &mut files,
            &mut integrity,
            self.directory.join(HEAD_NAME),
            proof.bytes,
            proof.digest,
        );
        add_file(
            &mut files,
            &mut integrity,
            self.directory.join(SLOT_NAMES[expected_head.slot as usize]),
            expected_head.file_bytes,
            expected_head.file_digest,
        );
        for (logical, physical) in super::logical_files(authenticated).zip(&authenticated.physical)
        {
            add_file(
                &mut files,
                &mut integrity,
                self.directory.join(&logical.name),
                physical.physical_bytes,
                physical.physical_digest,
            );
        }
        Ok(BackupFiles {
            files,
            integrity,
            _encrypted_control: self.control.clone(),
        })
    }
}

fn add_file(
    files: &mut Vec<PathBuf>,
    integrity: &mut BTreeMap<PathBuf, FileIntegrity>,
    path: PathBuf,
    bytes: u64,
    digest: [u8; 32],
) {
    integrity.insert(
        path.clone(),
        FileIntegrity {
            bytes,
            digest: Digest {
                algorithm: "blake3".into(),
                value: blake3::Hash::from_bytes(digest).to_hex().to_string(),
            },
        },
    );
    files.push(path);
}
