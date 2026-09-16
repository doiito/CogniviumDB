use cognivium_common::{Digest, Result};
use serde::{Deserialize, Serialize};

use crate::{
    BatchAdmission, ReplicationBatch, ReplicationSeed, ReplicationTermTransition, SourceId,
    conflict, invalid, update_digest, update_string, validate_digest,
};

/// Durable authority for one source-side replication package chain.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ReplicationSourceState {
    pub seed: ReplicationSeed,
    pub source_id: SourceId,
    pub term: u64,
    pub exported_head: u64,
    pub last_package_digest: Digest,
    pub revision: u64,
}

impl ReplicationSourceState {
    pub fn from_seed(seed: ReplicationSeed) -> Result<Self> {
        seed.validate()?;
        let digest = seed.canonical_digest();
        Ok(Self {
            source_id: seed.source_id.clone(),
            term: seed.term,
            exported_head: seed.base_commit_seq,
            last_package_digest: digest,
            revision: 1,
            seed,
        })
    }

    pub fn validate(&self) -> Result<()> {
        self.seed.validate()?;
        validate_digest(&self.last_package_digest, "source state package")?;
        if self.term < self.seed.term
            || self.exported_head < self.seed.base_commit_seq
            || self.revision == 0
            || (self.term == self.seed.term && self.source_id != self.seed.source_id)
            || (self.exported_head == self.seed.base_commit_seq
                && self.last_package_digest != self.seed.canonical_digest())
        {
            return Err(invalid(
                "replication source state is internally inconsistent",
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
                "REPLICATION_SOURCE_MISMATCH",
                "replication package source or seed differs from source state",
            ));
        }
        if batch.term != self.term {
            let code = if batch.term < self.term {
                "REPLICATION_TERM_STALE"
            } else {
                "REPLICATION_TERM_TRANSITION_REQUIRED"
            };
            return Err(conflict(code, "replication package term is not current"));
        }
        if batch.last_commit_seq == self.exported_head
            && batch.package_digest == self.last_package_digest
        {
            return Ok(BatchAdmission::AlreadyInstalled);
        }
        let expected_first = self
            .exported_head
            .checked_add(1)
            .ok_or_else(|| invalid("exported replication head is exhausted"))?;
        if batch.first_commit_seq != expected_first
            || batch.previous_package_digest != self.last_package_digest
        {
            return Err(conflict(
                "REPLICATION_SOURCE_CONTINUITY",
                "replication package has a gap, overlap or digest-chain mismatch",
            ));
        }
        Ok(BatchAdmission::Install)
    }

    pub fn install(&mut self, batch: &ReplicationBatch) -> Result<BatchAdmission> {
        let admission = self.admit(batch)?;
        if admission == BatchAdmission::Install {
            let next_revision = self
                .revision
                .checked_add(1)
                .ok_or_else(|| invalid("replication source revision overflows"))?;
            self.exported_head = batch.last_commit_seq;
            self.last_package_digest = batch.package_digest.clone();
            self.revision = next_revision;
        }
        Ok(admission)
    }

    pub fn advance_term(&mut self, transition: &ReplicationTermTransition) -> Result<()> {
        self.validate()?;
        validate_digest(&transition.last_package_digest, "term transition package")?;
        validate_digest(&transition.seed_digest, "term transition seed")?;
        if transition.lineage_id != self.seed.lineage_id
            || transition.previous_source_id != self.source_id
            || transition.previous_term != self.term
            || transition.next_term <= transition.previous_term
            || transition.installed_head != self.exported_head
            || transition.last_package_digest != self.last_package_digest
            || transition.seed_digest != self.seed.canonical_digest()
        {
            return Err(conflict(
                "REPLICATION_SOURCE_TERM_TRANSITION",
                "replication source term transition does not fence current state",
            ));
        }
        let next_revision = self
            .revision
            .checked_add(1)
            .ok_or_else(|| invalid("replication source revision overflows"))?;
        self.source_id = transition.next_source_id.clone();
        self.term = transition.next_term;
        self.revision = next_revision;
        Ok(())
    }

    pub fn canonical_digest(&self) -> Digest {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"cognivium-replication-source-state-v1\0");
        update_digest(&mut hasher, &self.seed.canonical_digest());
        update_string(&mut hasher, self.source_id.as_str());
        hasher.update(&self.term.to_be_bytes());
        hasher.update(&self.exported_head.to_be_bytes());
        update_digest(&mut hasher, &self.last_package_digest);
        hasher.update(&self.revision.to_be_bytes());
        Digest::from_blake3_bytes(*hasher.finalize().as_bytes())
    }
}
