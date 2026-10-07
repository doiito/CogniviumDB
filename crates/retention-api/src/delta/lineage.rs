use cognivium_common::{Deadline, Digest, Result};
use cognivium_types::CommitSeq;

use super::{PreparedRetentionDeltaBatch, limit, validate_sequence};

const LINEAGE_CONTEXT: &[u8] = b"cognivium.retention.delta.lineage.v1\0";

/// Chained canonical mutations, not a certificate of durable authority coverage.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetentionDeltaLineage {
    watermark: CommitSeq,
    digest: [u8; 32],
}

impl RetentionDeltaLineage {
    pub fn initial(base_seq: CommitSeq) -> Self {
        let mut hasher = blake3::Hasher::new();
        hasher.update(LINEAGE_CONTEXT);
        hasher.update(&base_seq.0.to_be_bytes());
        Self {
            watermark: base_seq,
            digest: *hasher.finalize().as_bytes(),
        }
    }

    pub const fn watermark(self) -> CommitSeq {
        self.watermark
    }

    pub fn digest(self) -> Digest {
        Digest::from_blake3_bytes(self.digest)
    }

    pub fn advance(self, batch: &PreparedRetentionDeltaBatch, deadline: Deadline) -> Result<Self> {
        deadline.check()?;
        validate_sequence(
            self.watermark,
            batch.expected_previous(),
            batch.commit_seq(),
        )?;
        let count = u64::try_from(batch.len())
            .map_err(|_| limit("retention delta lineage mutation count exceeds u64"))?;
        let mut hasher = blake3::Hasher::new();
        hasher.update(LINEAGE_CONTEXT);
        hasher.update(&self.digest);
        hasher.update(&batch.expected_previous().0.to_be_bytes());
        hasher.update(&batch.commit_seq().0.to_be_bytes());
        hasher.update(&count.to_be_bytes());
        for mutation in batch.mutations() {
            deadline.check()?;
            hasher.update(&[mutation.table() as u8]);
            update_bytes(&mut hasher, mutation.encoded_key())?;
            match mutation.encoded_value() {
                Some(value) => {
                    hasher.update(&[1]);
                    update_bytes(&mut hasher, value)?;
                }
                None => {
                    hasher.update(&[0]);
                }
            }
        }
        deadline.check()?;
        Ok(Self {
            watermark: batch.commit_seq(),
            digest: *hasher.finalize().as_bytes(),
        })
    }
}

fn update_bytes(hasher: &mut blake3::Hasher, bytes: &[u8]) -> Result<()> {
    let length = u64::try_from(bytes.len())
        .map_err(|_| limit("retention delta lineage field exceeds u64"))?;
    hasher.update(&length.to_be_bytes());
    hasher.update(bytes);
    Ok(())
}
