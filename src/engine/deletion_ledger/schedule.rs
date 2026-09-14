//! Canonical ordered rows for pending physical deletion obligations.

use cognivium_deletion_api::{
    DeletionDomain, DeletionObligationState, DeletionRecord, validate_deletion_id,
    validate_successor,
};
use cognivium_storage_api::SnapshotRow;
use cognivium_storage_api::{Mutation, MutationOperation};
use cognivium_types::{ResourceId, TenantId};
use serde::{Deserialize, Serialize};

use crate::Error;
use crate::Result;
use crate::engine::persistence::{corrupt_message, integration_corruption};

pub(in crate::engine) const TYPE_URL: &str = "cognivium.deletion.pending.v1";
const KEY_PREFIX: &str = "system:deletion-pending:1";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(in crate::engine) struct PendingDeletionEntry {
    pub format_version: u16,
    pub tenant_id: String,
    pub deletion_id: String,
    pub domain: DeletionDomain,
    pub next_at_millis: i64,
    pub source_commit_seq: u64,
    pub expected_revision: u64,
    pub expected_revision_commit_seq: u64,
    pub attempt: u32,
}

impl PendingDeletionEntry {
    fn from_record(record: &DeletionRecord, domain: DeletionDomain) -> Result<Self> {
        let entry = Self {
            format_version: 1,
            tenant_id: record.intent.tenant_id.clone(),
            deletion_id: record.deletion_id.clone(),
            domain,
            next_at_millis: record.intent.artifact.retention_until,
            source_commit_seq: record.intent.source_commit_seq,
            expected_revision: record.revision,
            expected_revision_commit_seq: record.revision_commit_seq,
            attempt: 0,
        };
        entry.validate()?;
        Ok(entry)
    }

    fn validate(&self) -> Result<()> {
        TenantId::parse(&self.tenant_id)
            .map_err(|_| corrupt_message("deletion schedule tenant is invalid"))?;
        validate_deletion_id(&self.deletion_id).map_err(integration_corruption)?;
        if self.format_version != 1
            || !self.domain.is_physical()
            || self.next_at_millis <= 0
            || self.source_commit_seq == 0
            || self.expected_revision == 0
            || self.expected_revision_commit_seq < self.source_commit_seq
        {
            return Err(corrupt_message("deletion schedule entry is invalid"));
        }
        Ok(())
    }

    pub(super) fn key(&self) -> Result<ResourceId> {
        self.validate()?;
        let tenant = contextual_digest(b"cognivium.deletion.schedule.tenant.v1\0", &self.tenant_id);
        let deletion = contextual_digest(b"cognivium.deletion.schedule.id.v1\0", &self.deletion_id);
        ResourceId::parse(format!(
            "{KEY_PREFIX}:{:02x}:{:016x}:{:016x}:{tenant}:{deletion}",
            domain_code(self.domain),
            ordered_i64(self.next_at_millis),
            self.source_commit_seq,
        ))
        .map_err(integration_corruption)
    }
}

pub(in crate::engine) fn initial_mutations(record: &DeletionRecord) -> Result<Vec<Mutation>> {
    record.validate().map_err(integration_corruption)?;
    let mut mutations = Vec::new();
    mutations
        .try_reserve_exact(DeletionDomain::ALL.len() - 1)
        .map_err(|_| corrupt_message("deletion schedule allocation failed"))?;
    for domain in DeletionDomain::ALL {
        if domain.is_physical() {
            mutations.push(put(&PendingDeletionEntry::from_record(record, domain)?)?);
        }
    }
    mutations.sort_by(|left, right| left.resource_id.cmp(&right.resource_id));
    Ok(mutations)
}

pub(in crate::engine) fn transition_mutations(
    previous: &DeletionRecord,
    next: &DeletionRecord,
) -> Result<Vec<Mutation>> {
    validate_successor(previous, next).map_err(integration_corruption)?;
    let mut mutations = Vec::new();
    mutations
        .try_reserve_exact((DeletionDomain::ALL.len() - 1) * 2)
        .map_err(|_| corrupt_message("deletion schedule allocation failed"))?;
    let establishing_hold = previous.hold.is_none() && next.hold.is_some();
    let releasing_hold = previous.hold.is_some() && next.hold.is_none();
    for (before, after) in previous.obligations.iter().zip(&next.obligations) {
        if !before.domain.is_physical() || before.state == DeletionObligationState::Acknowledged {
            continue;
        }
        let old = PendingDeletionEntry::from_record(previous, before.domain)?;
        if establishing_hold {
            mutations.push(delete(&old)?);
            mutations.push(super::retry::delete_mutation(next, after.domain)?);
        } else if releasing_hold {
            mutations.push(put(&PendingDeletionEntry::from_record(
                next,
                after.domain,
            )?)?);
        } else if after.state == DeletionObligationState::Acknowledged {
            mutations.push(delete(&old)?);
            mutations.push(super::retry::delete_mutation(next, after.domain)?);
        } else {
            mutations.push(put(&PendingDeletionEntry::from_record(
                next,
                after.domain,
            )?)?);
        }
    }
    mutations.sort_by(|left, right| left.resource_id.cmp(&right.resource_id));
    Ok(mutations)
}

fn put(entry: &PendingDeletionEntry) -> Result<Mutation> {
    Ok(Mutation {
        resource_id: entry.key()?,
        type_url: TYPE_URL.into(),
        schema_version: 1,
        operation: MutationOperation::Put,
        payload: serde_json::to_vec(entry)?,
    })
}

fn delete(entry: &PendingDeletionEntry) -> Result<Mutation> {
    Ok(Mutation {
        resource_id: entry.key()?,
        type_url: TYPE_URL.into(),
        schema_version: 1,
        operation: MutationOperation::Delete,
        payload: Vec::new(),
    })
}

pub(in crate::engine) fn decode(row: &SnapshotRow) -> Result<PendingDeletionEntry> {
    let entry: PendingDeletionEntry = serde_json::from_slice(&row.payload)
        .map_err(|error| corrupt_message(format!("deletion schedule JSON is invalid: {error}")))?;
    if row.type_url != TYPE_URL
        || row.schema_version != 1
        || row.resource_id != entry.key()?
        || row.commit_seq.0 != entry.expected_revision_commit_seq
    {
        return Err(Error::Corruption {
            offset: 0,
            reason: "deletion schedule physical and logical identity disagree".into(),
        });
    }
    Ok(entry)
}

pub(super) fn due_range(
    domain: DeletionDomain,
    cutoff_millis: i64,
) -> Result<(ResourceId, ResourceId)> {
    if !domain.is_physical() || cutoff_millis <= 0 {
        return Err(Error::InvalidInput(
            "deletion schedule requires a physical domain and positive cutoff".into(),
        ));
    }
    let code = domain_code(domain);
    let lower = ResourceId::parse(format!("{KEY_PREFIX}:{code:02x}:{:016x}", ordered_i64(1)))
        .map_err(integration_corruption)?;
    let upper = match cutoff_millis.checked_add(1) {
        Some(exclusive) => ResourceId::parse(format!(
            "{KEY_PREFIX}:{code:02x}:{:016x}",
            ordered_i64(exclusive)
        )),
        None => ResourceId::parse(format!("{KEY_PREFIX}:{:02x}", code + 1)),
    }
    .map_err(integration_corruption)?;
    Ok((lower, upper))
}

fn ordered_i64(value: i64) -> u64 {
    (value as u64) ^ (1_u64 << 63)
}

pub(super) fn domain_code(domain: DeletionDomain) -> u8 {
    match domain {
        DeletionDomain::AuthorityStorage => 1,
        DeletionDomain::WalPitr => 2,
        DeletionDomain::SecondaryIndexes => 3,
        DeletionDomain::Cache => 4,
        DeletionDomain::SnapshotLeases => 5,
        DeletionDomain::Backups => 6,
        DeletionDomain::LogicalVisibility => 7,
    }
}

pub(super) fn contextual_digest(context: &[u8], value: &str) -> String {
    let mut hasher = blake3::Hasher::new();
    hasher.update(context);
    hasher.update(&(value.len() as u64).to_le_bytes());
    hasher.update(value.as_bytes());
    hasher.finalize().to_hex().to_string()
}

#[cfg(test)]
mod tests {
    use cognivium_common::Digest;
    use cognivium_deletion_api::{
        DeletionArtifactIdentity, DeletionProof, DeletionProofKind, DeletionTargetKind,
        DeletionTargetRef, acknowledge_domain, establish_hold, initial_retention_record,
        release_hold, summarize_targets,
    };

    use super::*;
    use cognivium_types::CommitSeq;

    fn record() -> DeletionRecord {
        initial_retention_record(
            "tenant-a",
            7,
            DeletionArtifactIdentity {
                artifact_id: "artifact-a".into(),
                artifact_version: 1,
                artifact_system_from: 2,
                retention_until: 100,
                retention_class: "short".into(),
            },
            summarize_targets(
                "tenant-a",
                [DeletionTargetRef {
                    kind: DeletionTargetKind::Artifact,
                    tenant_id: "tenant-a",
                    id: "artifact-a",
                    version: 1,
                    system_from: 2,
                }],
            )
            .unwrap(),
        )
        .unwrap()
    }

    #[test]
    fn initial_rows_are_six_ordered_strict_and_round_trip() {
        let record = record();
        let mutations = initial_mutations(&record).unwrap();
        assert_eq!(mutations.len(), 6);
        assert!(
            mutations
                .windows(2)
                .all(|pair| pair[0].resource_id < pair[1].resource_id)
        );
        for mutation in mutations {
            assert_eq!(mutation.operation, MutationOperation::Put);
            let row = SnapshotRow {
                resource_id: mutation.resource_id,
                commit_seq: CommitSeq(7),
                type_url: mutation.type_url,
                schema_version: mutation.schema_version,
                payload: mutation.payload,
            };
            let decoded = decode(&row).unwrap();
            assert!(decoded.domain.is_physical());
            assert_eq!(decoded.expected_revision, 1);
        }
    }

    #[test]
    fn acknowledgement_deletes_one_and_advances_other_pending_rows() {
        let previous = record();
        let next = acknowledge_domain(
            &previous,
            9,
            DeletionDomain::Cache,
            DeletionProof {
                kind: DeletionProofKind::CacheEpoch,
                through_commit_seq: 8,
                provider: "cache.v1".into(),
                digest: Digest::blake3(b"cache"),
            },
        )
        .unwrap();
        let mutations = transition_mutations(&previous, &next).unwrap();
        assert_eq!(mutations.len(), 7);
        assert_eq!(
            mutations
                .iter()
                .filter(|mutation| mutation.operation == MutationOperation::Delete)
                .count(),
            2
        );
        for mutation in mutations
            .iter()
            .filter(|mutation| mutation.operation == MutationOperation::Put)
        {
            let row = SnapshotRow {
                resource_id: mutation.resource_id.clone(),
                commit_seq: CommitSeq(9),
                type_url: mutation.type_url.clone(),
                schema_version: mutation.schema_version,
                payload: mutation.payload.clone(),
            };
            assert_eq!(decode(&row).unwrap().expected_revision, 2);
        }
    }

    #[test]
    fn hold_removes_schedule_and_retry_then_release_restores_only_pending_domains() {
        let previous = record();
        let held = establish_hold(&previous, 8, "legal.v1", Digest::blake3(b"reason")).unwrap();
        let mutations = transition_mutations(&previous, &held).unwrap();
        assert_eq!(mutations.len(), 12);
        assert!(
            mutations
                .iter()
                .all(|mutation| mutation.operation == MutationOperation::Delete)
        );
        assert_eq!(
            mutations
                .iter()
                .filter(|mutation| mutation.type_url == TYPE_URL)
                .count(),
            6
        );
        assert_eq!(
            mutations
                .iter()
                .filter(|mutation| {
                    mutation.type_url == crate::engine::deletion_ledger::retry::TYPE_URL
                })
                .count(),
            6
        );
        let released = release_hold(&held, 9).unwrap();
        let mutations = transition_mutations(&held, &released).unwrap();
        assert_eq!(mutations.len(), 6);
        assert!(
            mutations
                .iter()
                .all(|mutation| mutation.operation == MutationOperation::Put)
        );
        assert!(
            mutations
                .iter()
                .all(|mutation| mutation.type_url == TYPE_URL)
        );
    }

    #[test]
    fn payload_or_key_tampering_fails_closed() {
        let mutation = initial_mutations(&record()).unwrap().remove(0);
        let row = SnapshotRow {
            resource_id: mutation.resource_id.clone(),
            commit_seq: CommitSeq(7),
            type_url: mutation.type_url.clone(),
            schema_version: mutation.schema_version,
            payload: mutation.payload.clone(),
        };
        let mut forged_key = row.clone();
        forged_key.resource_id = ResourceId::parse("forged").unwrap();
        assert!(decode(&forged_key).is_err());
        let mut forged_payload = row;
        forged_payload.payload[0] ^= 0xff;
        assert!(decode(&forged_payload).is_err());
    }

    #[test]
    fn due_ranges_include_only_the_requested_physical_domain_and_cutoff() {
        let record = record();
        for domain in DeletionDomain::ALL {
            if !domain.is_physical() {
                continue;
            }
            let key = PendingDeletionEntry::from_record(&record, domain)
                .unwrap()
                .key()
                .unwrap();
            let (lower, upper) = due_range(domain, 100).unwrap();
            assert!(lower <= key && key < upper);
            let (_, before) = due_range(domain, 99).unwrap();
            assert!(key >= before);
            let (_, maximum) = due_range(domain, i64::MAX).unwrap();
            assert!(key < maximum);
            for other in DeletionDomain::ALL {
                if other.is_physical() && other != domain {
                    let other_key = PendingDeletionEntry::from_record(&record, other)
                        .unwrap()
                        .key()
                        .unwrap();
                    assert!(other_key < lower || other_key >= upper);
                }
            }
        }
        assert!(due_range(DeletionDomain::LogicalVisibility, 100).is_err());
        assert!(due_range(DeletionDomain::Cache, 0).is_err());
    }
}
