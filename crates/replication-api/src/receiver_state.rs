use cognivium_common::{Digest, Result};
use serde::{Deserialize, Serialize};

use crate::{
    BatchAdmission, ReplicationBatch, ReplicationSeed, ReplicationTermTransition, SourceId,
    conflict, invalid, update_digest, update_string, validate_digest,
};

/// Durable authority for the package chain installed by one replica.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ReplicationReceiverState {
    pub seed: ReplicationSeed,
    pub source_id: SourceId,
    pub installed_head: u64,
    pub term: u64,
    pub last_package_digest: Digest,
    pub revision: u64,
}

impl ReplicationReceiverState {
    pub fn from_seed(seed: ReplicationSeed) -> Result<Self> {
        seed.validate()?;
        let digest = seed.canonical_digest();
        Ok(Self {
            installed_head: seed.base_commit_seq,
            term: seed.term,
            last_package_digest: digest,
            source_id: seed.source_id.clone(),
            revision: 1,
            seed,
        })
    }

    pub fn validate(&self) -> Result<()> {
        self.seed.validate()?;
        validate_digest(&self.last_package_digest, "receiver state package")?;
        if self.term < self.seed.term
            || self.installed_head < self.seed.base_commit_seq
            || self.revision == 0
            || (self.term == self.seed.term && self.source_id != self.seed.source_id)
            || (self.installed_head == self.seed.base_commit_seq
                && self.last_package_digest != self.seed.canonical_digest())
        {
            return Err(invalid(
                "replication receiver state is internally inconsistent",
            ));
        }
        Ok(())
    }

    pub fn admit(&self, batch: &ReplicationBatch) -> Result<BatchAdmission> {
        self.validate()?;
        batch.validate()?;
        if batch.lineage_id != self.seed.lineage_id
            || batch.source_id != self.source_id
            || batch.seed_digest != self.seed.canonical_digest()
        {
            return Err(conflict(
                "REPLICA_SOURCE_MISMATCH",
                "replication source or seed differs",
            ));
        }
        if batch.term != self.term {
            let code = if batch.term < self.term {
                "REPLICA_TERM_STALE"
            } else {
                "REPLICA_TERM_TRANSITION_REQUIRED"
            };
            return Err(conflict(code, "replication term is not the installed term"));
        }
        if batch.last_commit_seq == self.installed_head
            && batch.package_digest == self.last_package_digest
        {
            return Ok(BatchAdmission::AlreadyInstalled);
        }
        let expected_first = self
            .installed_head
            .checked_add(1)
            .ok_or_else(|| invalid("installed replication head is exhausted"))?;
        if batch.first_commit_seq != expected_first
            || batch.previous_package_digest != self.last_package_digest
        {
            return Err(conflict(
                "REPLICA_CONTINUITY",
                "replication batch has a gap, overlap or digest-chain mismatch",
            ));
        }
        Ok(BatchAdmission::Install)
    }

    pub fn advance_term(&mut self, transition: &ReplicationTermTransition) -> Result<()> {
        self.validate()?;
        validate_digest(&transition.last_package_digest, "term transition package")?;
        validate_digest(&transition.seed_digest, "term transition seed")?;
        if transition.lineage_id != self.seed.lineage_id
            || transition.previous_source_id != self.source_id
            || transition.previous_term != self.term
            || transition.next_term <= transition.previous_term
            || transition.installed_head != self.installed_head
            || transition.last_package_digest != self.last_package_digest
            || transition.seed_digest != self.seed.canonical_digest()
        {
            return Err(conflict(
                "REPLICA_TERM_TRANSITION",
                "replication term transition does not fence the installed state",
            ));
        }
        let next_revision = self
            .revision
            .checked_add(1)
            .ok_or_else(|| invalid("receiver revision overflows"))?;
        self.source_id = transition.next_source_id.clone();
        self.term = transition.next_term;
        self.revision = next_revision;
        Ok(())
    }

    pub fn install(&mut self, batch: &ReplicationBatch) -> Result<BatchAdmission> {
        let admission = self.admit(batch)?;
        if admission == BatchAdmission::Install {
            let next_revision = self
                .revision
                .checked_add(1)
                .ok_or_else(|| invalid("receiver revision overflows"))?;
            self.installed_head = batch.last_commit_seq;
            self.last_package_digest = batch.package_digest.clone();
            self.revision = next_revision;
        }
        Ok(admission)
    }

    pub fn canonical_digest(&self) -> Digest {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"cognivium-replication-receiver-state-v1\0");
        update_digest(&mut hasher, &self.seed.canonical_digest());
        update_string(&mut hasher, self.source_id.as_str());
        hasher.update(&self.term.to_be_bytes());
        hasher.update(&self.installed_head.to_be_bytes());
        update_digest(&mut hasher, &self.last_package_digest);
        hasher.update(&self.revision.to_be_bytes());
        Digest::from_blake3_bytes(*hasher.finalize().as_bytes())
    }
}
