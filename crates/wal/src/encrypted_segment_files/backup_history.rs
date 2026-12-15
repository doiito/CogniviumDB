//! Strict selected sealed witnesses and their original physical read proofs.
use super::*;

#[derive(Clone, Copy, Debug)]
pub(crate) struct SealedBackupProof {
    pub(crate) id: u64,
    pub(crate) segment_bytes: u64,
    pub(crate) segment_digest: [u8; 32],
    pub(crate) witness_bytes: u64,
    pub(crate) witness_digest: [u8; 32],
}

impl EncryptedSegmentFiles<'_> {
    pub(super) fn observe_backup_witness(
        &self,
        sealed: &SealedSegment,
        manifest: &EncryptedManifest,
    ) -> Result<WitnessObservation> {
        let observed = self.observe_witness(&sealed.identity, WitnessTailMode::Strict)?;
        let latest = observed.chain.latest;
        if observed.complete_bytes != observed.physical_bytes || observed.repair_file.is_some() {
            return Err(corrupt("encrypted WAL sealed backup witness differs"));
        }
        if latest.commit_seq == sealed.last_commit_seq {
            if latest.file_bytes != sealed.bytes
                || latest.frame_count != sealed.frame_count
                || !sealed.digest.matches_blake3(latest.file_digest)
            {
                return Err(corrupt("encrypted WAL sealed backup witness differs"));
            }
        } else {
            let range = manifest
                .unresolved_commits
                .binary_search_by_key(&sealed.identity.id, |r| r.segment_id)
                .ok()
                .map(|index| &manifest.unresolved_commits[index]);
            if latest.commit_seq >= sealed.last_commit_seq
                || latest.file_bytes >= sealed.bytes
                || latest.frame_count >= sealed.frame_count
                || !range.is_some_and(|r| {
                    Some(r.first_commit_seq) == latest.commit_seq.checked_add(1)
                        && r.last_commit_seq == sealed.last_commit_seq
                })
            {
                return Err(corrupt("encrypted WAL sealed backup uncertainty differs"));
            }
        }
        // Both callers feed this chain into the original strict data scan:
        // bind initial/latest prefix hash, offset and frames, then the complete
        // sealed hash/EOF. Never synthesize an acknowledgement for the suffix.
        Ok(observed)
    }

    pub(crate) fn visit_backup_history(
        &self,
        manifest: &EncryptedManifest,
        visitor: &mut impl FnMut(RecoveredFrame) -> Result<()>,
        mut proof: impl FnMut(SealedBackupProof),
    ) -> Result<u64> {
        // Control already validates the selected model; callers may not use
        // an untrusted model to select paths or expose provisional records.
        let mut head = manifest
            .retention_anchor
            .as_ref()
            .map_or(0, |a| a.commit_seq);
        for sealed in &manifest.sealed {
            if head.checked_add(1) != Some(sealed.identity.first_commit_seq) {
                return Err(corrupt("encrypted WAL backup history sequence differs"));
            }
            let witness = self.observe_backup_witness(sealed, manifest)?;
            let scan =
                self.scan_segment_with(&sealed.identity, Some(witness.chain), &mut |frame| {
                    visitor(frame)?;
                    self.memory.delivered();
                    Ok(())
                })?;
            if !sealed_matches_scan(sealed, &scan) {
                return Err(corrupt("encrypted WAL backup history segment differs"));
            }
            proof(SealedBackupProof {
                id: sealed.identity.id,
                segment_bytes: scan.observed_bytes,
                segment_digest: scan.file_digest,
                witness_bytes: witness.physical_bytes,
                witness_digest: witness.digest,
            });
            head = sealed.last_commit_seq;
        }
        if head != manifest.durable_head
            || head.checked_add(1) != Some(manifest.current.first_commit_seq)
        {
            return Err(corrupt("encrypted WAL backup current boundary differs"));
        }
        Ok(head)
    }
}
