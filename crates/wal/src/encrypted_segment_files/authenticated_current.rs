//! Immutable authentication summaries, then a local byte-bound recheck.
use super::*;

pub(crate) struct AuthenticatedCurrent {
    directory: PathBuf,
    database_id: [u8; 16],
    security_domain: [u8; 16],
    identity: SegmentIdentity,
    pub(super) witness: WitnessChain,
    witness_bytes: u64,
    witness_digest: [u8; 32],
    pub(super) verified: RecoveredCurrent,
    pub(super) _owner: cognivium_common::MemoryReservation,
}
pub(crate) struct RecheckedCurrent(AuthenticatedCurrent);
impl RecheckedCurrent {
    pub(super) fn into_current(self) -> AuthenticatedCurrent {
        self.0
    }
}
impl AuthenticatedCurrent {
    pub(crate) fn frozen_head(&self) -> u64 {
        self.witness.latest.commit_seq
    }
}

impl<'a> EncryptedSegmentFiles<'a> {
    /// Strict AEAD verification runs before the live runtime guard. A real
    /// concurrent append may change a previously opened length during KMS; that
    /// invalidates this capture instead of being mistaken for a stable corrupt
    /// file. No record or opener is retained.
    pub(crate) fn authenticate_current(
        &self,
        manifest: &EncryptedManifest,
        expected_lengths: (u64, u64),
    ) -> Result<Option<AuthenticatedCurrent>> {
        if self.current_lengths_changed(&manifest.current, expected_lengths)? {
            return Ok(None);
        }
        let result: Result<(WitnessObservation, RecoveredCurrent)> = (|| {
            let witness = self.observe_witness(&manifest.current, WitnessTailMode::Strict)?;
            let verified =
                self.scan_segment_with(&manifest.current, Some(witness.chain), &mut |_| Ok(()))?;
            Ok((witness, verified))
        })();
        let (witness, verified) = match result {
            Ok(result) => result,
            Err(error) => {
                if error.code == "WAL_CORRUPT"
                    && self.current_lengths_changed(&manifest.current, expected_lengths)?
                {
                    return Ok(None);
                }
                return Err(error);
            }
        };
        if self.current_lengths_changed(&manifest.current, expected_lengths)? {
            return Ok(None);
        }
        if Some(witness.chain.latest.commit_seq) != verified.next_commit_seq.checked_sub(1)
            || witness.chain.latest.file_bytes != verified.observed_bytes
            || witness.chain.latest.file_digest != verified.file_digest
            || witness.chain.latest.frame_count != verified.frame_count
        {
            return Err(corrupt(
                "encrypted WAL current authentication differs from witness",
            ));
        }
        let bytes = size_of::<AuthenticatedCurrent>()
            .checked_add(self.directory.as_os_str().len())
            .and_then(|n| n.checked_add(manifest.current.key_id.len()))
            .and_then(|n| n.checked_add(4096))
            .ok_or_else(|| limit("encrypted WAL current authentication memory overflow"))?;
        let owner = self.memory.reserve_adapter_decode(bytes)?;
        Ok(Some(AuthenticatedCurrent {
            directory: self.directory.clone(),
            database_id: self.root.database_id,
            security_domain: self.root.security_domain,
            identity: manifest.current.clone(),
            witness: witness.chain,
            witness_bytes: witness.physical_bytes,
            witness_digest: witness.digest,
            verified,
            _owner: owner,
        }))
    }

    fn current_lengths_changed(
        &self,
        identity: &SegmentIdentity,
        expected: (u64, u64),
    ) -> Result<bool> {
        let io = self.io(IoContext::commit_recovery());
        let current = namespace::verified_open_io(
            &files::encrypted_segment_path(&self.directory, identity.id),
            false,
            io,
            &self.namespace,
        )?;
        let witness = namespace::verified_open_io(
            &files::encrypted_witness_path(&self.directory, identity.id),
            false,
            io,
            &self.namespace,
        )?;
        Ok((current.bytes, witness.bytes) != expected)
    }

    pub(crate) fn recheck_authenticated_current(
        &self,
        proof: AuthenticatedCurrent,
        current: &CurrentSegmentWriter,
        manifest: &EncryptedManifest,
    ) -> Result<RecheckedCurrent> {
        if proof.directory != self.directory
            || proof.database_id != self.root.database_id
            || proof.security_domain != self.root.security_domain
            || proof.identity != manifest.current
            || current.identity != proof.identity
            || proof.witness.latest != current.witness
            || proof.verified.observed_bytes != current.bytes
            || proof.witness_bytes != current.witness_bytes
            || proof.verified.frame_count != current.frame_count
            || proof.verified.next_commit_seq != current.next_commit_seq
            || proof.verified.file_digest != *current.file_hash.finalize().as_bytes()
            || !proof.verified.frames.is_empty()
            || proof.verified.repair_file.is_some()
        {
            return Err(corrupt("encrypted WAL authenticated current owner differs"));
        }
        let io = self.io(IoContext::commit_recovery());
        crate::encrypted_io::verify_file_digest(
            &files::encrypted_witness_path(&self.directory, manifest.current.id),
            proof.witness_bytes,
            proof.witness_digest,
            self.memory,
            io,
            &self.namespace,
        )?;
        crate::encrypted_io::verify_file_digest(
            &files::encrypted_segment_path(&self.directory, manifest.current.id),
            proof.verified.observed_bytes,
            proof.verified.file_digest,
            self.memory,
            io,
            &self.namespace,
        )?;
        Ok(RecheckedCurrent(proof))
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn rotate_current_authenticated(
        &self,
        current: CurrentSegmentWriter,
        manifest: &EncryptedManifest,
        manifests: &mut EncryptedManifestFiles<'a>,
        prepared: (PreparedCurrentSegment, PreparedManifestPublication),
        proof: RecheckedCurrent,
        hooks: &Hooks,
    ) -> Result<(CurrentSegmentWriter, EncryptedManifest)> {
        self.rotate_current_inner(
            current,
            manifest,
            manifests,
            ReplacementTransition::Rotate,
            super::ReplacementPublication::Prepared(PreparedReplacementPublication {
                current: prepared.0,
                manifest: prepared.1,
                authenticated: Some(proof),
            }),
            hooks,
        )
    }
}
