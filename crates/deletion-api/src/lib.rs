#![forbid(unsafe_code)]

use cognivium_common::{Digest, Result, StableError};
use cognivium_types::{ResourceId, TenantId};
use serde::{Deserialize, Serialize};

mod provider;
pub use provider::{
    DeletionProofEvidence, DeletionProofProvider, DeletionProofReceipt, DeletionProofRegistry,
    DeletionProofRequest, VerifiedDeletionProof,
};

const TARGET_DIGEST_CONTEXT: &[u8] = b"cognivium.deletion.targets.v1\0";
const ID_DIGEST_CONTEXT: &[u8] = b"cognivium.deletion.id.v1\0";
const LOGICAL_PROOF_CONTEXT: &[u8] = b"cognivium.deletion.logical-proof.v1\0";
const LOGICAL_PROOF_PROVIDER: &str = "builtin.commit.visibility.v1";
pub const DELETION_RECORD_FORMAT_VERSION: u16 = 1;
pub const MAX_DELETION_TARGETS: u32 = 100_001;

#[repr(u8)]
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum DeletionTargetKind {
    Artifact = 1,
    Chunk = 2,
    Claim = 3,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeletionTargetRef<'a> {
    pub kind: DeletionTargetKind,
    pub tenant_id: &'a str,
    pub id: &'a str,
    pub version: u64,
    pub system_from: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct DeletionTargetSummary {
    pub digest: Digest,
    pub artifacts: u32,
    pub chunks: u32,
    pub claims: u32,
}

/// Streaming canonical target accumulator. It retains only the previous key,
/// making memory independent of the number of dependencies.
#[derive(Debug)]
pub struct DeletionTargetDigestBuilder {
    tenant_id: String,
    hasher: blake3::Hasher,
    previous: Option<(DeletionTargetKind, String, u64, u64)>,
    artifacts: u32,
    chunks: u32,
    claims: u32,
    total: u32,
}

impl DeletionTargetDigestBuilder {
    pub fn new(tenant_id: &str) -> Result<Self> {
        TenantId::parse(tenant_id).map_err(|_| invalid("deletion tenant is invalid"))?;
        let mut hasher = blake3::Hasher::new();
        hasher.update(TARGET_DIGEST_CONTEXT);
        Ok(Self {
            tenant_id: tenant_id.to_owned(),
            hasher,
            previous: None,
            artifacts: 0,
            chunks: 0,
            claims: 0,
            total: 0,
        })
    }

    pub fn push(&mut self, target: DeletionTargetRef<'_>) -> Result<()> {
        if target.tenant_id != self.tenant_id {
            return Err(invalid("deletion target crosses the intent tenant"));
        }
        ResourceId::parse(target.id).map_err(|_| invalid("deletion target ID is invalid"))?;
        if target.version == 0 || target.system_from == 0 {
            return Err(invalid("deletion target version is invalid"));
        }
        let key = (
            target.kind,
            target.id.to_owned(),
            target.version,
            target.system_from,
        );
        if self.previous.as_ref().is_some_and(|prior| prior >= &key) {
            return Err(invalid("deletion targets are not canonical"));
        }
        self.previous = Some(key);
        self.total = checked_count(self.total)?;
        if self.total > MAX_DELETION_TARGETS {
            return Err(invalid("deletion target count exceeds the hard limit"));
        }
        match target.kind {
            DeletionTargetKind::Artifact => self.artifacts = checked_count(self.artifacts)?,
            DeletionTargetKind::Chunk => self.chunks = checked_count(self.chunks)?,
            DeletionTargetKind::Claim => self.claims = checked_count(self.claims)?,
        }
        self.hasher.update(&[target.kind as u8]);
        hash_field(&mut self.hasher, target.tenant_id)?;
        hash_field(&mut self.hasher, target.id)?;
        self.hasher.update(&target.version.to_le_bytes());
        self.hasher.update(&target.system_from.to_le_bytes());
        Ok(())
    }

    pub fn finish(self) -> Result<DeletionTargetSummary> {
        if self.artifacts != 1 {
            return Err(invalid(
                "deletion target set must contain exactly one Artifact",
            ));
        }
        Ok(DeletionTargetSummary {
            digest: Digest {
                algorithm: "blake3".into(),
                value: self.hasher.finalize().to_hex().to_string(),
            },
            artifacts: self.artifacts,
            chunks: self.chunks,
            claims: self.claims,
        })
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DeletionTrigger {
    RetentionExpired,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct DeletionArtifactIdentity {
    pub artifact_id: String,
    pub artifact_version: u64,
    pub artifact_system_from: u64,
    pub retention_until: i64,
    pub retention_class: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct DeletionIntent {
    pub tenant_id: String,
    pub source_commit_seq: u64,
    pub trigger: DeletionTrigger,
    pub artifact: DeletionArtifactIdentity,
    pub targets: DeletionTargetSummary,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum DeletionDomain {
    AuthorityStorage,
    WalPitr,
    SecondaryIndexes,
    Cache,
    SnapshotLeases,
    Backups,
    LogicalVisibility,
}

impl DeletionDomain {
    pub const ALL: [Self; 7] = [
        Self::AuthorityStorage,
        Self::WalPitr,
        Self::SecondaryIndexes,
        Self::Cache,
        Self::SnapshotLeases,
        Self::Backups,
        Self::LogicalVisibility,
    ];

    pub const fn proof_kind(self) -> DeletionProofKind {
        match self {
            Self::AuthorityStorage => DeletionProofKind::CompactionCoverage,
            Self::WalPitr => DeletionProofKind::WalRetentionBoundary,
            Self::SecondaryIndexes => DeletionProofKind::IndexWatermark,
            Self::Cache => DeletionProofKind::CacheEpoch,
            Self::SnapshotLeases => DeletionProofKind::LeaseFloor,
            Self::Backups => DeletionProofKind::BackupInventory,
            Self::LogicalVisibility => DeletionProofKind::LogicalCommit,
        }
    }

    pub const fn is_physical(self) -> bool {
        !matches!(self, Self::LogicalVisibility)
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DeletionObligationState {
    Pending,
    Acknowledged,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DeletionProofKind {
    LogicalCommit,
    CompactionCoverage,
    WalRetentionBoundary,
    IndexWatermark,
    CacheEpoch,
    LeaseFloor,
    BackupInventory,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct DeletionProof {
    pub kind: DeletionProofKind,
    pub through_commit_seq: u64,
    pub provider: String,
    pub digest: Digest,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct DeletionObligation {
    pub domain: DeletionDomain,
    pub state: DeletionObligationState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proof: Option<DeletionProof>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct DeletionHold {
    pub source: String,
    pub established_at: u64,
    pub reason_digest: Digest,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct DeletionRecord {
    pub format_version: u16,
    pub deletion_id: String,
    pub revision: u64,
    pub revision_commit_seq: u64,
    pub intent: DeletionIntent,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hold: Option<DeletionHold>,
    pub obligations: Vec<DeletionObligation>,
}

impl DeletionRecord {
    pub fn validate(&self) -> Result<()> {
        validate_intent(&self.intent)?;
        if self.format_version != DELETION_RECORD_FORMAT_VERSION
            || self.revision == 0
            || self.revision_commit_seq < self.intent.source_commit_seq
            || validate_deletion_id(&self.deletion_id).is_err()
            || self.deletion_id != deletion_id(&self.intent)
            || self.obligations.len() != DeletionDomain::ALL.len()
        {
            return Err(invalid("deletion record identity or revision is invalid"));
        }
        for (obligation, expected) in self.obligations.iter().zip(DeletionDomain::ALL) {
            if obligation.domain != expected {
                return Err(invalid(
                    "deletion obligations are incomplete, duplicated, or out of order",
                ));
            }
            match (obligation.state, &obligation.proof) {
                (DeletionObligationState::Pending, None) => {}
                (DeletionObligationState::Acknowledged, Some(proof)) => {
                    validate_proof(&self.intent, obligation.domain, proof)?;
                    if proof.through_commit_seq > self.revision_commit_seq {
                        return Err(invalid("deletion proof is newer than its durable revision"));
                    }
                }
                _ => {
                    return Err(invalid("deletion obligation state and proof disagree"));
                }
            }
        }
        if let Some(hold) = &self.hold
            && (hold.source.trim().is_empty()
                || hold.source.len() > 256
                || hold.established_at < self.intent.source_commit_seq
                || !valid_digest(&hold.reason_digest))
        {
            return Err(invalid("deletion hold is invalid"));
        }
        Ok(())
    }

    pub fn is_complete(&self) -> bool {
        self.validate().is_ok()
            && self.hold.is_none()
            && self.obligations.iter().all(|obligation| {
                obligation.state == DeletionObligationState::Acknowledged
                    && obligation.proof.is_some()
            })
    }
}

/// Builds one canonical successor by acknowledging exactly one pending domain.
///
/// Physical evidence must already have been verified by the domain provider;
/// this pure kernel enforces the shared durable state-machine invariants.
pub fn acknowledge_domain(
    previous: &DeletionRecord,
    revision_commit_seq: u64,
    domain: DeletionDomain,
    proof: DeletionProof,
) -> Result<DeletionRecord> {
    previous.validate()?;
    if previous.hold.is_some()
        || domain == DeletionDomain::LogicalVisibility
        || revision_commit_seq <= previous.revision_commit_seq
        || proof.through_commit_seq > revision_commit_seq
    {
        return Err(invalid("deletion acknowledgement boundary is invalid"));
    }
    validate_proof(&previous.intent, domain, &proof)?;
    let revision = previous
        .revision
        .checked_add(1)
        .ok_or_else(|| invalid("deletion revision exhausted"))?;
    let mut next = previous.clone();
    let obligation = next
        .obligations
        .iter_mut()
        .find(|obligation| obligation.domain == domain)
        .ok_or_else(|| invalid("deletion acknowledgement domain is missing"))?;
    if obligation.state != DeletionObligationState::Pending || obligation.proof.is_some() {
        return Err(invalid("deletion acknowledgement domain is not pending"));
    }
    obligation.state = DeletionObligationState::Acknowledged;
    obligation.proof = Some(proof);
    next.revision = revision;
    next.revision_commit_seq = revision_commit_seq;
    validate_successor(previous, &next)?;
    Ok(next)
}

/// Builds a revision that freezes every unchanged deletion obligation.
pub fn establish_hold(
    previous: &DeletionRecord,
    revision_commit_seq: u64,
    source: impl Into<String>,
    reason_digest: Digest,
) -> Result<DeletionRecord> {
    previous.validate()?;
    let source = source.into();
    if previous.hold.is_some()
        || previous.is_complete()
        || revision_commit_seq <= previous.revision_commit_seq
        || source.trim() != source
        || source.is_empty()
        || source.len() > 256
        || !valid_digest(&reason_digest)
    {
        return Err(invalid("deletion hold establishment is invalid"));
    }
    let mut next = previous.clone();
    next.revision = previous
        .revision
        .checked_add(1)
        .ok_or_else(|| invalid("deletion revision exhausted"))?;
    next.revision_commit_seq = revision_commit_seq;
    next.hold = Some(DeletionHold {
        source,
        established_at: revision_commit_seq,
        reason_digest,
    });
    validate_successor(previous, &next)?;
    Ok(next)
}

/// Builds a revision that releases an existing hold without changing proofs.
pub fn release_hold(previous: &DeletionRecord, revision_commit_seq: u64) -> Result<DeletionRecord> {
    previous.validate()?;
    if previous.hold.is_none() || revision_commit_seq <= previous.revision_commit_seq {
        return Err(invalid("deletion hold release is invalid"));
    }
    let mut next = previous.clone();
    next.revision = previous
        .revision
        .checked_add(1)
        .ok_or_else(|| invalid("deletion revision exhausted"))?;
    next.revision_commit_seq = revision_commit_seq;
    next.hold = None;
    validate_successor(previous, &next)?;
    Ok(next)
}

/// Validates one append-only acknowledgement or legal-hold transition.
pub fn validate_successor(previous: &DeletionRecord, next: &DeletionRecord) -> Result<()> {
    previous.validate()?;
    next.validate()?;
    if next.format_version != previous.format_version
        || next.deletion_id != previous.deletion_id
        || next.intent != previous.intent
        || next.revision
            != previous
                .revision
                .checked_add(1)
                .ok_or_else(|| invalid("deletion revision exhausted"))?
        || next.revision_commit_seq <= previous.revision_commit_seq
    {
        return Err(invalid(
            "deletion successor identity or sequence is invalid",
        ));
    }
    let mut acknowledgements = 0_u8;
    for (before, after) in previous.obligations.iter().zip(&next.obligations) {
        if before.domain != after.domain {
            return Err(invalid("deletion successor domain order changed"));
        }
        match (before.state, after.state) {
            (DeletionObligationState::Pending, DeletionObligationState::Pending) => {
                if before != after {
                    return Err(invalid("pending deletion obligation changed"));
                }
            }
            (DeletionObligationState::Pending, DeletionObligationState::Acknowledged) => {
                acknowledgements = acknowledgements
                    .checked_add(1)
                    .ok_or_else(|| invalid("deletion acknowledgement count overflow"))?;
            }
            (DeletionObligationState::Acknowledged, DeletionObligationState::Acknowledged) => {
                if before != after {
                    return Err(invalid("acknowledged deletion proof changed"));
                }
            }
            (DeletionObligationState::Acknowledged, DeletionObligationState::Pending) => {
                return Err(invalid("acknowledged deletion obligation regressed"));
            }
        }
    }
    match (&previous.hold, &next.hold) {
        (None, None) if acknowledgements == 1 => {}
        (None, Some(hold))
            if acknowledgements == 0
                && hold.established_at == next.revision_commit_seq
                && previous
                    .obligations
                    .iter()
                    .any(|item| item.state == DeletionObligationState::Pending) => {}
        (Some(_), None) if acknowledgements == 0 => {}
        _ => {
            return Err(invalid(
                "deletion successor must contain exactly one acknowledgement or hold transition",
            ));
        }
    }
    Ok(())
}

pub fn validate_deletion_id(value: &str) -> Result<()> {
    let Some(rest) = value.strip_prefix("deletion:") else {
        return Err(invalid("deletion ID prefix is invalid"));
    };
    let Some((sequence, digest)) = rest.split_once(':') else {
        return Err(invalid("deletion ID shape is invalid"));
    };
    if sequence.len() != 20
        || !sequence.bytes().all(|byte| byte.is_ascii_digit())
        || sequence.parse::<u64>().ok().is_none_or(|value| value == 0)
        || digest.len() != 64
        || !digest
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(invalid("deletion ID is invalid"));
    }
    Ok(())
}

pub fn summarize_targets<'a>(
    tenant_id: &str,
    targets: impl IntoIterator<Item = DeletionTargetRef<'a>>,
) -> Result<DeletionTargetSummary> {
    let mut builder = DeletionTargetDigestBuilder::new(tenant_id)?;
    for target in targets {
        builder.push(target)?;
    }
    builder.finish()
}

pub fn initial_retention_record(
    tenant_id: &str,
    source_commit_seq: u64,
    artifact: DeletionArtifactIdentity,
    targets: DeletionTargetSummary,
) -> Result<DeletionRecord> {
    let intent = DeletionIntent {
        tenant_id: tenant_id.to_owned(),
        source_commit_seq,
        trigger: DeletionTrigger::RetentionExpired,
        artifact,
        targets,
    };
    validate_intent(&intent)?;
    let deletion_id = deletion_id(&intent);
    let proof = logical_proof(&intent);
    let obligations = DeletionDomain::ALL
        .into_iter()
        .map(|domain| {
            if domain == DeletionDomain::LogicalVisibility {
                DeletionObligation {
                    domain,
                    state: DeletionObligationState::Acknowledged,
                    proof: Some(proof.clone()),
                }
            } else {
                DeletionObligation {
                    domain,
                    state: DeletionObligationState::Pending,
                    proof: None,
                }
            }
        })
        .collect();
    let record = DeletionRecord {
        format_version: DELETION_RECORD_FORMAT_VERSION,
        deletion_id,
        revision: 1,
        revision_commit_seq: source_commit_seq,
        intent,
        hold: None,
        obligations,
    };
    record.validate()?;
    Ok(record)
}

pub fn deletion_id(intent: &DeletionIntent) -> String {
    let mut hasher = blake3::Hasher::new();
    hasher.update(ID_DIGEST_CONTEXT);
    hasher.update(&intent.source_commit_seq.to_le_bytes());
    hash_field_infallible(&mut hasher, &intent.tenant_id);
    hash_field_infallible(&mut hasher, &intent.artifact.artifact_id);
    hasher.update(&intent.artifact.artifact_version.to_le_bytes());
    hasher.update(&intent.artifact.artifact_system_from.to_le_bytes());
    hash_field_infallible(&mut hasher, &intent.targets.digest.value);
    format!(
        "deletion:{:020}:{}",
        intent.source_commit_seq,
        hasher.finalize().to_hex()
    )
}

fn validate_intent(intent: &DeletionIntent) -> Result<()> {
    TenantId::parse(&intent.tenant_id).map_err(|_| invalid("deletion tenant is invalid"))?;
    ResourceId::parse(&intent.artifact.artifact_id)
        .map_err(|_| invalid("deletion Artifact ID is invalid"))?;
    let target_count = u64::from(intent.targets.artifacts)
        .checked_add(u64::from(intent.targets.chunks))
        .and_then(|count| count.checked_add(u64::from(intent.targets.claims)))
        .ok_or_else(|| invalid("deletion target count overflow"))?;
    if intent.source_commit_seq == 0
        || intent.artifact.artifact_version == 0
        || intent.artifact.artifact_system_from == 0
        || intent.artifact.retention_until <= 0
        || intent.artifact.retention_class.trim().is_empty()
        || intent.artifact.retention_class.len() > 256
        || intent.targets.artifacts != 1
        || target_count > u64::from(MAX_DELETION_TARGETS)
        || !valid_digest(&intent.targets.digest)
    {
        return Err(invalid("deletion intent is invalid"));
    }
    Ok(())
}

fn validate_proof(
    intent: &DeletionIntent,
    domain: DeletionDomain,
    proof: &DeletionProof,
) -> Result<()> {
    if proof.through_commit_seq < intent.source_commit_seq
        || proof.provider.trim().is_empty()
        || proof.provider.len() > 256
        || !valid_digest(&proof.digest)
    {
        return Err(invalid("deletion proof is invalid"));
    }
    let expected_kind = domain.proof_kind();
    if proof.kind != expected_kind {
        return Err(invalid("deletion proof kind does not match its domain"));
    }
    if domain == DeletionDomain::LogicalVisibility && proof != &logical_proof(intent) {
        return Err(invalid("logical deletion proof is not canonical"));
    }
    Ok(())
}

fn logical_proof(intent: &DeletionIntent) -> DeletionProof {
    let mut hasher = blake3::Hasher::new();
    hasher.update(LOGICAL_PROOF_CONTEXT);
    hasher.update(&intent.source_commit_seq.to_le_bytes());
    hash_field_infallible(&mut hasher, &deletion_id(intent));
    hash_field_infallible(&mut hasher, &intent.targets.digest.value);
    DeletionProof {
        kind: DeletionProofKind::LogicalCommit,
        through_commit_seq: intent.source_commit_seq,
        provider: LOGICAL_PROOF_PROVIDER.into(),
        digest: Digest {
            algorithm: "blake3".into(),
            value: hasher.finalize().to_hex().to_string(),
        },
    }
}

fn checked_count(value: u32) -> Result<u32> {
    value
        .checked_add(1)
        .ok_or_else(|| invalid("deletion target count overflow"))
}

fn hash_field(hasher: &mut blake3::Hasher, value: &str) -> Result<()> {
    let length = u64::try_from(value.len()).map_err(|_| invalid("deletion field is too long"))?;
    hasher.update(&length.to_le_bytes());
    hasher.update(value.as_bytes());
    Ok(())
}

fn hash_field_infallible(hasher: &mut blake3::Hasher, value: &str) {
    let length = u64::try_from(value.len()).expect("x86-64/ARM64 string length fits u64");
    hasher.update(&length.to_le_bytes());
    hasher.update(value.as_bytes());
}

fn valid_digest(digest: &Digest) -> bool {
    digest.algorithm == "blake3"
        && digest.value.len() == 64
        && digest
            .value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn invalid(message: impl Into<String>) -> StableError {
    StableError::new("DELETION_RECORD_INVALID", message)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn targets<'a>() -> Vec<DeletionTargetRef<'a>> {
        vec![
            DeletionTargetRef {
                kind: DeletionTargetKind::Artifact,
                tenant_id: "tenant-a",
                id: "artifact:1",
                version: 2,
                system_from: 9,
            },
            DeletionTargetRef {
                kind: DeletionTargetKind::Chunk,
                tenant_id: "tenant-a",
                id: "chunk:1",
                version: 4,
                system_from: 10,
            },
            DeletionTargetRef {
                kind: DeletionTargetKind::Claim,
                tenant_id: "tenant-a",
                id: "claim:1",
                version: 11,
                system_from: 11,
            },
        ]
    }

    fn record() -> DeletionRecord {
        initial_retention_record(
            "tenant-a",
            12,
            DeletionArtifactIdentity {
                artifact_id: "artifact:1".into(),
                artifact_version: 2,
                artifact_system_from: 9,
                retention_until: 1_000,
                retention_class: "short".into(),
            },
            summarize_targets("tenant-a", targets()).unwrap(),
        )
        .unwrap()
    }

    #[test]
    fn initial_record_is_deterministic_pending_and_not_complete() {
        let first = record();
        let second = record();
        assert_eq!(first, second);
        assert!(first.validate().is_ok());
        assert!(!first.is_complete());
        assert_eq!(first.obligations.len(), 7);
        assert_eq!(
            first
                .obligations
                .iter()
                .filter(|item| item.state == DeletionObligationState::Acknowledged)
                .count(),
            1
        );
    }

    #[test]
    fn order_duplicates_and_cross_tenant_are_rejected() {
        let mut reversed = targets();
        reversed.swap(1, 2);
        assert!(summarize_targets("tenant-a", reversed).is_err());
        let mut duplicate = targets();
        duplicate.insert(2, duplicate[1]);
        assert!(summarize_targets("tenant-a", duplicate).is_err());
        let mut cross_tenant = targets();
        cross_tenant[1].tenant_id = "tenant-b";
        assert!(summarize_targets("tenant-a", cross_tenant).is_err());
    }

    #[test]
    fn forged_identity_obligation_and_logical_proof_fail_closed() {
        let mut value = record();
        value.deletion_id.push('0');
        assert!(value.validate().is_err());

        let mut value = record();
        value.obligations.swap(0, 1);
        assert!(value.validate().is_err());

        let mut value = record();
        let logical = value.obligations.last_mut().unwrap();
        logical.proof.as_mut().unwrap().through_commit_seq += 1;
        assert!(value.validate().is_err());
        assert!(!value.is_complete());

        let mut value = record();
        value.obligations.clear();
        assert!(!value.is_complete());

        let mut value = record();
        value.intent.targets.chunks = MAX_DELETION_TARGETS;
        assert!(value.validate().is_err());
    }

    #[test]
    fn successor_acknowledges_one_domain_without_mutating_history() {
        let previous = record();
        let proof = DeletionProof {
            kind: DeletionProofKind::CacheEpoch,
            through_commit_seq: 12,
            provider: "test.cache.v1".into(),
            digest: Digest::blake3(b"cache-proof"),
        };
        let next = acknowledge_domain(&previous, 13, DeletionDomain::Cache, proof.clone()).unwrap();
        assert_eq!(next.revision, 2);
        assert_eq!(next.revision_commit_seq, 13);
        assert_eq!(previous.revision, 1);
        assert_eq!(
            next.obligations
                .iter()
                .find(|item| item.domain == DeletionDomain::Cache)
                .unwrap()
                .proof
                .as_ref(),
            Some(&proof)
        );
        assert!(validate_successor(&previous, &next).is_ok());
        assert!(!next.is_complete());
    }

    #[test]
    fn legal_hold_establishes_and_releases_without_changing_obligations() {
        let previous = record();
        let held = establish_hold(
            &previous,
            13,
            "legal.case.v1",
            Digest::blake3(b"confidential reason"),
        )
        .unwrap();
        assert_eq!(held.revision, 2);
        assert_eq!(held.obligations, previous.obligations);
        assert_eq!(held.hold.as_ref().unwrap().established_at, 13);
        assert!(
            acknowledge_domain(
                &held,
                14,
                DeletionDomain::Cache,
                DeletionProof {
                    kind: DeletionProofKind::CacheEpoch,
                    through_commit_seq: 13,
                    provider: "cache.v1".into(),
                    digest: Digest::blake3(b"proof"),
                },
            )
            .is_err()
        );
        let released = release_hold(&held, 14).unwrap();
        assert_eq!(released.revision, 3);
        assert_eq!(released.obligations, previous.obligations);
        assert!(released.hold.is_none());
        assert!(establish_hold(&held, 14, "other", Digest::blake3(b"x")).is_err());
        assert!(release_hold(&previous, 13).is_err());
    }

    #[test]
    fn successor_rejects_future_multi_domain_regression_and_identity_drift() {
        let previous = record();
        let cache = DeletionProof {
            kind: DeletionProofKind::CacheEpoch,
            through_commit_seq: 13,
            provider: "test.cache.v1".into(),
            digest: Digest::blake3(b"cache-proof"),
        };
        assert!(acknowledge_domain(&previous, 12, DeletionDomain::Cache, cache.clone()).is_err());
        assert!(
            acknowledge_domain(
                &previous,
                13,
                DeletionDomain::LogicalVisibility,
                cache.clone()
            )
            .is_err()
        );

        let next = acknowledge_domain(&previous, 13, DeletionDomain::Cache, cache).unwrap();
        let mut drifted = next.clone();
        drifted.intent.artifact.retention_class.push_str("-forged");
        drifted.deletion_id = deletion_id(&drifted.intent);
        assert!(validate_successor(&previous, &drifted).is_err());

        let mut multiple = next.clone();
        let authority = multiple
            .obligations
            .iter_mut()
            .find(|item| item.domain == DeletionDomain::AuthorityStorage)
            .unwrap();
        authority.state = DeletionObligationState::Acknowledged;
        authority.proof = Some(DeletionProof {
            kind: DeletionProofKind::CompactionCoverage,
            through_commit_seq: 12,
            provider: "test.storage.v1".into(),
            digest: Digest::blake3(b"storage-proof"),
        });
        assert!(validate_successor(&previous, &multiple).is_err());

        let mut regressed = next.clone();
        let logical = regressed.obligations.last_mut().unwrap();
        logical.state = DeletionObligationState::Pending;
        logical.proof = None;
        assert!(validate_successor(&previous, &regressed).is_err());

        let mut future = next;
        future
            .obligations
            .iter_mut()
            .find(|item| item.domain == DeletionDomain::Cache)
            .unwrap()
            .proof
            .as_mut()
            .unwrap()
            .through_commit_seq = 14;
        assert!(future.validate().is_err());
    }
}
