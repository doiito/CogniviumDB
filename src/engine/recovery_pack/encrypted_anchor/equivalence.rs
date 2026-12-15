//! Bounded equality proof over authenticated logical records before WAL
//! retention stops referencing their original physical segments.

use super::*;
use cognivium_common::StableError;

const TRANSCRIPT_DOMAIN: &[u8] = b"cogniviumdb-encrypted-retention-records-v1\0";

struct RecordTranscript {
    next_seq: u64,
    hasher: blake3::Hasher,
}

impl RecordTranscript {
    fn new() -> Self {
        let mut hasher = blake3::Hasher::new();
        hasher.update(TRANSCRIPT_DOMAIN);
        Self {
            next_seq: 1,
            hasher,
        }
    }

    fn push(&mut self, seq: u64, payload: &[u8]) -> cognivium_common::Result<()> {
        if seq != self.next_seq {
            return Err(StableError::new(
                "RECOVERY_PACK_HISTORY_SEQUENCE",
                "retention history is not a contiguous commit sequence",
            ));
        }
        let length = u64::try_from(payload.len()).map_err(|_| {
            StableError::new(
                "RECOVERY_PACK_HISTORY_LIMIT",
                "retention record length exceeds the transcript limit",
            )
        })?;
        self.hasher.update(&seq.to_le_bytes());
        self.hasher.update(&length.to_le_bytes());
        self.hasher.update(payload);
        self.next_seq = seq.checked_add(1).ok_or_else(|| {
            StableError::new(
                "RECOVERY_PACK_HISTORY_LIMIT",
                "retention commit sequence is exhausted",
            )
        })?;
        Ok(())
    }

    fn digest_at(&self, head: u64) -> Result<[u8; 32]> {
        if head.checked_add(1) != Some(self.next_seq) {
            return Err(corrupt_message(
                "encrypted retention transcript does not cover WAL head",
            ));
        }
        Ok(*self.hasher.finalize().as_bytes())
    }
}

pub(super) fn prove(
    wal: &EncryptedWalRuntime,
    database_dir: &Path,
    candidate: &EncryptedPackDescriptor,
    config: &RecoveryPackConfig,
    resources: RecoveryPackResources<'_>,
    read: EncryptedPackReadContext<'_>,
) -> Result<()> {
    let mut expected = RecordTranscript::new();
    if let Some(anchor) = wal.retention_anchor() {
        let epoch = wal.retention_anchor_epoch().ok_or_else(|| {
            corrupt_message("authenticated WAL retention anchor lacks retention epoch")
        })?;
        let old_expected = EncryptedPackReadExpectation {
            generation: epoch,
            ..read.expected
        };
        let old_descriptor = descriptor_from_anchor(anchor, config, old_expected)?;
        let inspection = cognivium_recovery_pack_local::visit_encrypted_with_resources(
            &directory(database_dir),
            &old_descriptor,
            config,
            resources,
            EncryptedPackReadContext {
                expected: old_expected,
                ..read
            },
            |seq, payload| expected.push(seq, payload),
        )
        .map_err(provider_error)?;
        if inspection.descriptor != old_descriptor.logical {
            return Err(corrupt_message(
                "retained encrypted recovery pack inspection changed",
            ));
        }
    }
    let recovered_head = wal
        .visit_authenticated_records(|frame| expected.push(frame.commit_seq, &frame.payload))
        .map_err(crate::wal::map_error)?;
    if recovered_head != wal.head() {
        return Err(corrupt_message(
            "authenticated WAL history head changed during retention proof",
        ));
    }
    let expected_digest = expected.digest_at(wal.head())?;

    let mut actual = RecordTranscript::new();
    let inspection = cognivium_recovery_pack_local::visit_encrypted_with_resources(
        &directory(database_dir),
        candidate,
        config,
        resources,
        read,
        |seq, payload| actual.push(seq, payload),
    )
    .map_err(provider_error)?;
    if inspection.descriptor != candidate.logical
        || actual.digest_at(wal.head())? != expected_digest
    {
        return Err(corrupt_message(
            "encrypted recovery pack records differ from authenticated history",
        ));
    }
    Ok(())
}
