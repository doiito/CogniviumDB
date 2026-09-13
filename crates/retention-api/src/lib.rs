#![forbid(unsafe_code)]

mod memory;

pub use cognivium_resource_api::ArtifactRetentionCursor;
pub use memory::{
    ArtifactRetentionEntry, ChunkRetentionEntry, ClaimRetentionEntry, EvidenceRetentionEntry,
    InMemoryRetentionProvider, RetentionOracleSnapshot,
};

use std::collections::BTreeSet;

use cognivium_common::{Digest, ResourceBudget, Result, StableError};
use cognivium_types::{CommitSeq, Generation, ProviderId, ResourceId, TenantId};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum RetentionCapability {
    DueSchedule,
    ArtifactChunkReverseLookup,
    ArtifactEvidenceReverseLookup,
    EvidenceClaimReverseLookup,
    PersistentGeneration,
    FullArtifactScrub,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RetentionCapabilitySet {
    pub capabilities: BTreeSet<RetentionCapability>,
}

impl RetentionCapabilitySet {
    pub fn memory_oracle() -> Self {
        Self {
            capabilities: BTreeSet::from([
                RetentionCapability::DueSchedule,
                RetentionCapability::ArtifactChunkReverseLookup,
                RetentionCapability::ArtifactEvidenceReverseLookup,
                RetentionCapability::EvidenceClaimReverseLookup,
            ]),
        }
    }

    pub fn production_ready(&self) -> bool {
        self.capabilities
            .contains(&RetentionCapability::PersistentGeneration)
            && self
                .capabilities
                .contains(&RetentionCapability::FullArtifactScrub)
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct RetentionFormatVersion {
    pub major: u16,
    pub minor: u16,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RetentionDescriptor {
    pub provider: ProviderId,
    pub format: RetentionFormatVersion,
    pub generation: Generation,
    pub capabilities: RetentionCapabilitySet,
    pub config_digest: Digest,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct RetentionWatermark {
    pub base_seq: CommitSeq,
    pub delta_seq: CommitSeq,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ArtifactRetentionCandidate {
    pub tenant: TenantId,
    pub artifact_id: ResourceId,
    pub artifact_version: u64,
    pub artifact_system_from: CommitSeq,
    pub retention_until: i64,
    pub retention_class: String,
}

impl ArtifactRetentionCandidate {
    pub fn cursor(&self) -> ArtifactRetentionCursor {
        ArtifactRetentionCursor {
            retention_until: self.retention_until,
            artifact_id: self.artifact_id.as_str().to_owned(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct ChunkRetentionDependency {
    pub chunk_id: ResourceId,
    pub chunk_version: u64,
    pub chunk_system_from: CommitSeq,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct ClaimRetentionDependency {
    pub claim_id: ResourceId,
    pub claim_system_from: CommitSeq,
    pub evidence_id: ResourceId,
    pub evidence_system_from: CommitSeq,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RetentionDependency {
    Chunk(ChunkRetentionDependency),
    Claim(ClaimRetentionDependency),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetentionDependencyLimits {
    pub max_dependencies: usize,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct RetentionDependencySummary {
    pub chunks: usize,
    pub claims: usize,
}

impl RetentionDependencySummary {
    pub fn total(self) -> Result<usize> {
        self.chunks.checked_add(self.claims).ok_or_else(|| {
            StableError::new(
                "RETENTION_COUNT_OVERFLOW",
                "retention dependency count overflow",
            )
        })
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct RetentionMemoryEstimate {
    pub retained_bytes: u64,
    pub operation_peak_bytes: u64,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct RetentionVerificationReport {
    pub checked_artifacts: u64,
    pub checked_dependencies: u64,
    pub checked_pages: u64,
    pub checked_bytes: u64,
    pub full_artifact: bool,
}

pub trait RetentionDependencySink {
    fn emit(&mut self, dependency: RetentionDependency) -> Result<()>;
}

impl<F> RetentionDependencySink for F
where
    F: FnMut(RetentionDependency) -> Result<()>,
{
    fn emit(&mut self, dependency: RetentionDependency) -> Result<()> {
        self(dependency)
    }
}

pub trait RetentionProvider: Send + Sync + std::fmt::Debug {
    fn descriptor(&self) -> &RetentionDescriptor;
    fn watermark(&self) -> RetentionWatermark;
    fn memory_estimate(&self) -> Result<RetentionMemoryEstimate>;

    fn due_artifacts(
        &self,
        tenant: &TenantId,
        cutoff: i64,
        after: Option<&ArtifactRetentionCursor>,
        limit: usize,
        budget: &mut ResourceBudget,
    ) -> Result<Vec<ArtifactRetentionCandidate>>;

    fn dependencies(
        &self,
        tenant: &TenantId,
        artifact_id: &ResourceId,
        snapshot: CommitSeq,
        limits: RetentionDependencyLimits,
        budget: &mut ResourceBudget,
        sink: &mut dyn RetentionDependencySink,
    ) -> Result<RetentionDependencySummary>;

    fn verify(&self, budget: &mut ResourceBudget) -> Result<RetentionVerificationReport>;
}

pub fn validate_due_page(
    tenant: &TenantId,
    cutoff: i64,
    after: Option<&ArtifactRetentionCursor>,
    limit: usize,
    candidates: &[ArtifactRetentionCandidate],
) -> Result<()> {
    if limit == 0 || candidates.len() > limit {
        return Err(contract_error(
            "retention provider exceeded candidate limit",
        ));
    }
    let mut previous = after.map(|cursor| (cursor.retention_until, cursor.artifact_id.as_str()));
    for candidate in candidates {
        if &candidate.tenant != tenant
            || candidate.retention_until <= 0
            || candidate.retention_until > cutoff
            || candidate.artifact_version == 0
            || candidate.artifact_system_from.0 == 0
            || candidate.retention_class.trim().is_empty()
        {
            return Err(contract_error(
                "retention provider returned invalid candidate",
            ));
        }
        let key = (candidate.retention_until, candidate.artifact_id.as_str());
        if previous.is_some_and(|value| key <= value) {
            return Err(contract_error(
                "retention provider candidates are duplicated or out of order",
            ));
        }
        previous = Some(key);
    }
    Ok(())
}

pub fn validate_dependency_stream(
    limits: RetentionDependencyLimits,
    dependencies: &[RetentionDependency],
) -> Result<RetentionDependencySummary> {
    if limits.max_dependencies == 0 || dependencies.len() > limits.max_dependencies {
        return Err(contract_error(
            "retention provider exceeded dependency limit",
        ));
    }
    let mut previous: Option<&RetentionDependency> = None;
    let mut previous_chunk: Option<&ResourceId> = None;
    let mut previous_claim: Option<&ResourceId> = None;
    let mut summary = RetentionDependencySummary::default();
    for dependency in dependencies {
        if previous.is_some_and(|value| dependency <= value) {
            return Err(contract_error(
                "retention dependencies are duplicated or out of order",
            ));
        }
        match dependency {
            RetentionDependency::Chunk(item)
                if item.chunk_version > 0 && item.chunk_system_from.0 > 0 =>
            {
                if previous_chunk.is_some_and(|value| item.chunk_id <= *value) {
                    return Err(contract_error(
                        "retention chunk dependencies are duplicated or out of order",
                    ));
                }
                previous_chunk = Some(&item.chunk_id);
                summary.chunks += 1;
            }
            RetentionDependency::Claim(item)
                if item.evidence_system_from.0 > 0 && item.claim_system_from.0 > 0 =>
            {
                if previous_claim.is_some_and(|value| item.claim_id <= *value) {
                    return Err(contract_error(
                        "retention claim dependencies are duplicated or out of order",
                    ));
                }
                previous_claim = Some(&item.claim_id);
                summary.claims += 1;
            }
            _ => {
                return Err(contract_error(
                    "retention provider returned invalid dependency",
                ));
            }
        }
        previous = Some(dependency);
    }
    Ok(summary)
}

fn contract_error(message: &'static str) -> StableError {
    StableError::new("RETENTION_PROVIDER_CONTRACT", message)
}

#[cfg(test)]
mod tests;
