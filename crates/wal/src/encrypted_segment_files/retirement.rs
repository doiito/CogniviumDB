use cognivium_common::Result;
use cognivium_resource_governor::IoContext;

use super::{EncryptedSegmentFiles, sealed_matches_scan};
use crate::{
    encrypted_manifest::{SealedSegment, SegmentIdentity},
    files,
    model::corrupt,
    namespace,
};

impl EncryptedSegmentFiles<'_> {
    /// Authenticate one publication-retired sealed segment and its witness.
    /// Either file may already be absent after an earlier partial reclaim;
    /// every file that is still present must independently match the captured
    /// identity before the namespace mutation pass can begin.
    pub(crate) fn verify_retired_sealed(&self, sealed: &SealedSegment) -> Result<()> {
        let segment_present = namespace::path_exists_io(
            &files::encrypted_segment_path(&self.directory, sealed.identity.id),
            self.io(IoContext::maintenance()),
            &self.namespace,
        )?;
        if segment_present {
            let recovered = self.scan_segment_with(&sealed.identity, None, &mut |_| Ok(()))?;
            if !sealed_matches_scan(sealed, &recovered) {
                return Err(corrupt(
                    "encrypted WAL retired sealed segment differs from publication",
                ));
            }
        }
        let witness_present = namespace::path_exists_io(
            &files::encrypted_witness_path(&self.directory, sealed.identity.id),
            self.io(IoContext::maintenance()),
            &self.namespace,
        )?;
        if witness_present {
            let witness = self.read_witness(&sealed.identity)?;
            if witness.latest.commit_seq != sealed.last_commit_seq
                || witness.latest.file_bytes != sealed.bytes
                || witness.latest.frame_count != sealed.frame_count
                || !sealed.digest.matches_blake3(witness.latest.file_digest)
            {
                return Err(corrupt(
                    "encrypted WAL retired sealed witness differs from publication",
                ));
            }
        }
        Ok(())
    }

    /// Authenticate an empty parent current retired by a successful planned
    /// publication. An empty object has no sealed digest in the parent model,
    /// so its segment and initial witness prove each other when both remain.
    pub(crate) fn verify_retired_empty(&self, identity: &SegmentIdentity) -> Result<()> {
        let segment_present = namespace::path_exists_io(
            &files::encrypted_segment_path(&self.directory, identity.id),
            self.io(IoContext::maintenance()),
            &self.namespace,
        )?;
        let recovered = segment_present
            .then(|| self.scan_segment_with(identity, None, &mut |_| Ok(())))
            .transpose()?;
        if recovered.as_ref().is_some_and(|scan| {
            scan.next_commit_seq != identity.first_commit_seq || scan.frame_count != 1
        }) {
            return Err(corrupt("encrypted WAL retired current is not empty"));
        }
        let witness_present = namespace::path_exists_io(
            &files::encrypted_witness_path(&self.directory, identity.id),
            self.io(IoContext::maintenance()),
            &self.namespace,
        )?;
        if witness_present {
            let witness = self.read_witness(identity)?;
            if witness.latest != witness.initial
                || witness.latest.commit_seq.checked_add(1) != Some(identity.first_commit_seq)
                || recovered.as_ref().is_some_and(|scan| {
                    witness.latest.file_bytes != scan.observed_bytes
                        || witness.latest.frame_count != scan.frame_count
                        || witness.latest.file_digest != scan.file_digest
                })
            {
                return Err(corrupt(
                    "encrypted WAL retired current witness differs from publication",
                ));
            }
        }
        Ok(())
    }
}
