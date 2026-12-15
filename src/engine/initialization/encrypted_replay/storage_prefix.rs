//! Provisional streaming proof reusable with an independently captured S.
use super::*;
use cognivium_storage_api::SnapshotReader;

pub(in crate::engine::initialization) struct StoragePrefixProof {
    proof: RecoveryProof,
    source: authority::AuthorityProjectionSourceDigest,
    storage_head: u64,
    expected_wal_head: u64,
}

impl StoragePrefixProof {
    pub(in crate::engine::initialization) fn new(
        storage_head: u64,
        expected_wal_head: u64,
        config: &RecoveryConfig,
        page_codecs: PageCodecRuntime,
        proof_memory: RecoveryProofMemory,
    ) -> Result<Self> {
        Ok(Self {
            proof: RecoveryProof::new_with_resources(config, page_codecs, proof_memory)?,
            source: authority::AuthorityProjectionSourceDigest::empty(),
            storage_head,
            expected_wal_head,
        })
    }

    /// Output remains provisional until the caller's complete pack/WAL scan
    /// authenticates successfully and finish verifies the original Storage S.
    pub(in crate::engine::initialization) fn append(
        &mut self,
        record: &DurableRecord,
    ) -> Result<()> {
        let digest = self.proof.append_with_digest(record)?;
        if record.commit_seq() <= self.storage_head {
            self.source.append_digest(record.commit_seq(), digest)?;
        }
        Ok(())
    }

    pub(in crate::engine::initialization) fn finish(
        mut self,
        snapshot: &dyn SnapshotReader,
        authenticated_wal_head: u64,
    ) -> Result<u64> {
        if authenticated_wal_head != self.expected_wal_head
            || self.storage_head > authenticated_wal_head
        {
            return Err(Error::Corruption {
                offset: 0,
                reason: "encrypted Storage head exceeds authenticated WAL coverage".into(),
            });
        }
        self.proof.checkpoint(snapshot, self.storage_head)?;
        if self.source.head() != self.storage_head {
            return Err(Error::Corruption {
                offset: 0,
                reason: "encrypted Storage projection source does not reach its durable head"
                    .into(),
            });
        }
        authority::validate_captured_coverage(snapshot, self.storage_head, self.source.digest())?;
        self.proof.complete_verification();
        Ok(self.storage_head)
    }
}
