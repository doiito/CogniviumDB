use std::collections::BTreeMap;

use cognivium_common::{Digest, Result};
use serde::{Deserialize, Serialize};

use crate::{
    LineageId, ReplicaId, ReplicationSourceState, SourceId, conflict, invalid, update_digest,
    update_string, validate_digest,
};

pub const MAX_REQUIRED_REPLICAS: usize = 128;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ReplicationAcknowledgement {
    pub replica_id: ReplicaId,
    pub lineage_id: LineageId,
    pub source_id: SourceId,
    pub term: u64,
    pub seed_digest: Digest,
    pub installed_head: u64,
    pub last_package_digest: Digest,
    pub receiver_revision: u64,
}

impl ReplicationAcknowledgement {
    pub fn validate(&self) -> Result<()> {
        validate_digest(&self.seed_digest, "acknowledgement seed")?;
        validate_digest(&self.last_package_digest, "acknowledgement package")?;
        if self.term == 0 || self.receiver_revision == 0 {
            return Err(invalid(
                "replication acknowledgement term or revision is zero",
            ));
        }
        Ok(())
    }

    pub fn canonical_digest(&self) -> Digest {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"cognivium-replication-acknowledgement-v1\0");
        update_string(&mut hasher, self.replica_id.as_str());
        update_string(&mut hasher, self.lineage_id.as_str());
        update_string(&mut hasher, self.source_id.as_str());
        hasher.update(&self.term.to_be_bytes());
        update_digest(&mut hasher, &self.seed_digest);
        hasher.update(&self.installed_head.to_be_bytes());
        update_digest(&mut hasher, &self.last_package_digest);
        hasher.update(&self.receiver_revision.to_be_bytes());
        Digest::from_blake3_bytes(*hasher.finalize().as_bytes())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetentionAdmission {
    Installed,
    AlreadyInstalled,
}

/// Durable source-side set of replicas whose acknowledgements protect package retention.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ReplicationRetentionState {
    pub lineage_id: LineageId,
    pub seed_digest: Digest,
    pub source_id: SourceId,
    pub term: u64,
    pub replicas: BTreeMap<ReplicaId, Option<ReplicationAcknowledgement>>,
    pub revision: u64,
}

impl ReplicationRetentionState {
    pub fn new(source: &ReplicationSourceState) -> Result<Self> {
        source.validate()?;
        Ok(Self {
            lineage_id: source.seed.lineage_id.clone(),
            seed_digest: source.seed.canonical_digest(),
            source_id: source.source_id.clone(),
            term: source.term,
            replicas: BTreeMap::new(),
            revision: 1,
        })
    }

    pub fn validate(&self) -> Result<()> {
        validate_digest(&self.seed_digest, "retention seed")?;
        if self.term == 0 || self.revision == 0 || self.replicas.len() > MAX_REQUIRED_REPLICAS {
            return Err(invalid(
                "replication retention revision or replica count is invalid",
            ));
        }
        for (replica, acknowledgement) in &self.replicas {
            if let Some(acknowledgement) = acknowledgement {
                acknowledgement.validate()?;
                if &acknowledgement.replica_id != replica
                    || acknowledgement.lineage_id != self.lineage_id
                    || acknowledgement.seed_digest != self.seed_digest
                    || acknowledgement.source_id != self.source_id
                    || acknowledgement.term != self.term
                {
                    return Err(invalid(
                        "replication retention acknowledgement identity is inconsistent",
                    ));
                }
            }
        }
        Ok(())
    }

    pub fn register(&mut self, replica: ReplicaId) -> Result<RetentionAdmission> {
        self.validate()?;
        if self.replicas.contains_key(&replica) {
            return Ok(RetentionAdmission::AlreadyInstalled);
        }
        if self.replicas.len() == MAX_REQUIRED_REPLICAS {
            return Err(conflict(
                "REPLICATION_REPLICA_LIMIT",
                "required replica set reached its configured protocol limit",
            ));
        }
        self.revision = next_revision(self.revision)?;
        self.replicas.insert(replica, None);
        Ok(RetentionAdmission::Installed)
    }

    /// Carry the protected membership into a new fenced source term, while
    /// invalidating every acknowledgement from the previous writer epoch.
    pub fn align_source(&mut self, source: &ReplicationSourceState) -> Result<RetentionAdmission> {
        self.validate()?;
        source.validate()?;
        if self.lineage_id != source.seed.lineage_id
            || self.seed_digest != source.seed.canonical_digest()
        {
            return Err(conflict(
                "REPLICATION_RETENTION_IDENTITY",
                "replication retention authority differs from source seed",
            ));
        }
        if self.source_id == source.source_id && self.term == source.term {
            return Ok(RetentionAdmission::AlreadyInstalled);
        }
        if source.term < self.term {
            return Err(conflict(
                "REPLICATION_RETENTION_TERM_STALE",
                "replication source term regresses retention authority",
            ));
        }
        self.source_id = source.source_id.clone();
        self.term = source.term;
        for acknowledgement in self.replicas.values_mut() {
            *acknowledgement = None;
        }
        self.revision = next_revision(self.revision)?;
        Ok(RetentionAdmission::Installed)
    }

    /// Preserve the required replica membership while invalidating every
    /// acknowledgement imported with a restored source authority.
    ///
    /// Restore is an explicit authority transition even when the logical
    /// source identity is unchanged, so it always advances the revision once.
    pub fn reset_for_restore(&mut self, source: &ReplicationSourceState) -> Result<()> {
        self.validate()?;
        source.validate()?;
        if self.lineage_id != source.seed.lineage_id
            || self.seed_digest != source.seed.canonical_digest()
        {
            return Err(conflict(
                "REPLICATION_RETENTION_IDENTITY",
                "replication retention authority differs from restored source seed",
            ));
        }
        if source.term < self.term {
            return Err(conflict(
                "REPLICATION_RETENTION_TERM_STALE",
                "restored replication source term regresses retention authority",
            ));
        }
        self.source_id = source.source_id.clone();
        self.term = source.term;
        for acknowledgement in self.replicas.values_mut() {
            *acknowledgement = None;
        }
        self.revision = next_revision(self.revision)?;
        Ok(())
    }

    pub fn acknowledge(
        &mut self,
        source: &ReplicationSourceState,
        acknowledgement: ReplicationAcknowledgement,
        authoritative_digest: &Digest,
    ) -> Result<RetentionAdmission> {
        self.validate()?;
        source.validate()?;
        acknowledgement.validate()?;
        if self.lineage_id != source.seed.lineage_id
            || self.seed_digest != source.seed.canonical_digest()
            || acknowledgement.lineage_id != self.lineage_id
            || acknowledgement.seed_digest != self.seed_digest
            || acknowledgement.source_id != source.source_id
            || self.source_id != source.source_id
            || self.term != source.term
        {
            return Err(conflict(
                "REPLICATION_ACK_IDENTITY",
                "replication acknowledgement identity differs from source authority",
            ));
        }
        if acknowledgement.term != source.term {
            return Err(conflict(
                if acknowledgement.term < source.term {
                    "REPLICATION_ACK_TERM_STALE"
                } else {
                    "REPLICATION_ACK_TERM_FUTURE"
                },
                "replication acknowledgement term is not current",
            ));
        }
        if acknowledgement.installed_head < source.seed.base_commit_seq
            || acknowledgement.installed_head > source.exported_head
            || acknowledgement.last_package_digest != *authoritative_digest
        {
            return Err(conflict(
                "REPLICATION_ACK_PROOF",
                "replication acknowledgement head or digest lacks source proof",
            ));
        }
        let slot = self
            .replicas
            .get(&acknowledgement.replica_id)
            .ok_or_else(|| {
                conflict(
                    "REPLICATION_REPLICA_UNKNOWN",
                    "replication acknowledgement is from an unregistered replica",
                )
            })?;
        if let Some(current) = slot {
            if current == &acknowledgement {
                return Ok(RetentionAdmission::AlreadyInstalled);
            }
            if acknowledgement.installed_head < current.installed_head
                || acknowledgement.receiver_revision <= current.receiver_revision
                || (acknowledgement.installed_head == current.installed_head
                    && acknowledgement.last_package_digest != current.last_package_digest)
            {
                return Err(conflict(
                    "REPLICATION_ACK_REGRESSION",
                    "replication acknowledgement regresses or forks receiver progress",
                ));
            }
        }
        self.revision = next_revision(self.revision)?;
        self.replicas
            .insert(acknowledgement.replica_id.clone(), Some(acknowledgement));
        Ok(RetentionAdmission::Installed)
    }

    pub fn reclamation_floor(&self) -> Result<Option<u64>> {
        self.validate()?;
        if self.replicas.is_empty() || self.replicas.values().any(Option::is_none) {
            return Ok(None);
        }
        Ok(self
            .replicas
            .values()
            .filter_map(|value| value.as_ref().map(|ack| ack.installed_head))
            .min())
    }

    pub fn canonical_digest(&self) -> Digest {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"cognivium-replication-retention-state-v1\0");
        update_string(&mut hasher, self.lineage_id.as_str());
        update_digest(&mut hasher, &self.seed_digest);
        update_string(&mut hasher, self.source_id.as_str());
        hasher.update(&self.term.to_be_bytes());
        hasher.update(&(self.replicas.len() as u64).to_be_bytes());
        for (replica, acknowledgement) in &self.replicas {
            update_string(&mut hasher, replica.as_str());
            match acknowledgement {
                Some(value) => {
                    hasher.update(&[1]);
                    update_digest(&mut hasher, &value.canonical_digest());
                }
                None => {
                    hasher.update(&[0]);
                }
            }
        }
        hasher.update(&self.revision.to_be_bytes());
        Digest::from_blake3_bytes(*hasher.finalize().as_bytes())
    }
}

fn next_revision(revision: u64) -> Result<u64> {
    revision
        .checked_add(1)
        .ok_or_else(|| invalid("replication retention revision overflows"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ReplicationSeed, SourceId};

    fn source() -> ReplicationSourceState {
        ReplicationSourceState::from_seed(ReplicationSeed {
            lineage_id: LineageId::parse("lineage").unwrap(),
            source_id: SourceId::parse("source").unwrap(),
            term: 1,
            base_commit_seq: 10,
            backup_manifest_digest: Digest::blake3(b"backup"),
        })
        .unwrap()
    }

    fn acknowledgement(
        source: &ReplicationSourceState,
        replica: &str,
    ) -> ReplicationAcknowledgement {
        ReplicationAcknowledgement {
            replica_id: ReplicaId::parse(replica).unwrap(),
            lineage_id: source.seed.lineage_id.clone(),
            source_id: source.source_id.clone(),
            term: source.term,
            seed_digest: source.seed.canonical_digest(),
            installed_head: source.seed.base_commit_seq,
            last_package_digest: source.seed.canonical_digest(),
            receiver_revision: 1,
        }
    }

    #[test]
    fn all_required_replicas_must_acknowledge_before_a_floor_exists() {
        let source = source();
        let mut state = ReplicationRetentionState::new(&source).unwrap();
        assert_eq!(state.reclamation_floor().unwrap(), None);
        for replica in ["a", "b"] {
            state.register(ReplicaId::parse(replica).unwrap()).unwrap();
        }
        let ack = acknowledgement(&source, "a");
        state
            .acknowledge(&source, ack.clone(), &ack.last_package_digest)
            .unwrap();
        assert_eq!(state.reclamation_floor().unwrap(), None);
        let ack = acknowledgement(&source, "b");
        state
            .acknowledge(&source, ack.clone(), &ack.last_package_digest)
            .unwrap();
        assert_eq!(state.reclamation_floor().unwrap(), Some(10));
    }

    #[test]
    fn acknowledgement_rejects_unknown_identity_and_regression() {
        let source = source();
        let mut state = ReplicationRetentionState::new(&source).unwrap();
        let ack = acknowledgement(&source, "replica");
        assert_eq!(
            state
                .acknowledge(&source, ack.clone(), &ack.last_package_digest)
                .unwrap_err()
                .code,
            "REPLICATION_REPLICA_UNKNOWN"
        );
        state.register(ack.replica_id.clone()).unwrap();
        state
            .acknowledge(&source, ack.clone(), &ack.last_package_digest)
            .unwrap();
        let mut regressed = ack;
        regressed.receiver_revision = 0;
        assert_eq!(
            state
                .acknowledge(&source, regressed, &source.seed.canonical_digest())
                .unwrap_err()
                .code,
            "INVALID_REPLICATION"
        );
    }

    #[test]
    fn new_source_term_keeps_membership_but_invalidates_every_old_acknowledgement() {
        let source = source();
        let mut state = ReplicationRetentionState::new(&source).unwrap();
        let replica = ReplicaId::parse("replica").unwrap();
        state.register(replica.clone()).unwrap();
        let ack = acknowledgement(&source, "replica");
        state
            .acknowledge(&source, ack.clone(), &ack.last_package_digest)
            .unwrap();
        assert_eq!(state.reclamation_floor().unwrap(), Some(10));

        let mut next = source.clone();
        next.source_id = SourceId::parse("promoted").unwrap();
        next.term = 2;
        next.revision += 1;
        assert_eq!(
            state.align_source(&next).unwrap(),
            RetentionAdmission::Installed
        );
        assert_eq!(state.replicas.get(&replica), Some(&None));
        assert_eq!(state.reclamation_floor().unwrap(), None);
        assert_eq!(
            state
                .acknowledge(&next, ack.clone(), &ack.last_package_digest)
                .unwrap_err()
                .code,
            "REPLICATION_ACK_IDENTITY"
        );
    }

    #[test]
    fn restore_reset_always_advances_once_and_clears_acknowledgements() {
        let source = source();
        let mut state = ReplicationRetentionState::new(&source).unwrap();
        let replica = ReplicaId::parse("replica").unwrap();
        state.register(replica.clone()).unwrap();
        let ack = acknowledgement(&source, "replica");
        state
            .acknowledge(&source, ack.clone(), &ack.last_package_digest)
            .unwrap();
        let before = state.revision;

        state.reset_for_restore(&source).unwrap();

        assert_eq!(state.revision, before + 1);
        assert_eq!(state.replicas.get(&replica), Some(&None));
        assert_eq!(state.reclamation_floor().unwrap(), None);
        let reset_again = state.revision;
        state.reset_for_restore(&source).unwrap();
        assert_eq!(state.revision, reset_again + 1);
    }
}
