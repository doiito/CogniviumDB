use std::collections::{BTreeMap, BTreeSet};
use std::mem::size_of;

use cognivium_common::{ResourceBudget, Result, StableError};
use cognivium_types::{CommitSeq, ResourceId, TenantId};

use crate::{
    ArtifactRetentionCandidate, ArtifactRetentionCursor, ChunkRetentionDependency,
    ClaimRetentionDependency, RetentionCapability, RetentionDependency, RetentionDependencyLimits,
    RetentionDependencySink, RetentionDependencySummary, RetentionDescriptor,
    RetentionMemoryEstimate, RetentionProvider, RetentionVerificationReport, RetentionWatermark,
    validate_due_page,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArtifactRetentionEntry {
    pub candidate: ArtifactRetentionCandidate,
    pub legal_hold: bool,
    pub deleted: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChunkRetentionEntry {
    pub tenant: TenantId,
    pub artifact_id: ResourceId,
    pub dependency: ChunkRetentionDependency,
    pub deleted: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EvidenceRetentionEntry {
    pub tenant: TenantId,
    pub artifact_id: ResourceId,
    pub artifact_version: u64,
    pub artifact_system_from: CommitSeq,
    pub evidence_id: ResourceId,
    pub evidence_system_from: CommitSeq,
    pub deleted: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimRetentionEntry {
    pub tenant: TenantId,
    pub evidence_id: ResourceId,
    pub claim_id: ResourceId,
    pub claim_system_from: CommitSeq,
    pub eligible_for_expiry: bool,
    pub deleted: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RetentionOracleSnapshot {
    pub artifacts: Vec<ArtifactRetentionEntry>,
    pub chunks: Vec<ChunkRetentionEntry>,
    pub evidence: Vec<EvidenceRetentionEntry>,
    pub claims: Vec<ClaimRetentionEntry>,
}

#[derive(Debug)]
pub struct InMemoryRetentionProvider {
    descriptor: RetentionDescriptor,
    watermark: RetentionWatermark,
    schedule: BTreeMap<(TenantId, i64, ResourceId), ArtifactRetentionCandidate>,
    dependencies: BTreeMap<(TenantId, ResourceId), BTreeSet<RetentionDependency>>,
    retained_bytes: u64,
}

impl InMemoryRetentionProvider {
    pub fn from_snapshot(
        descriptor: RetentionDescriptor,
        watermark: RetentionWatermark,
        snapshot: RetentionOracleSnapshot,
    ) -> Result<Self> {
        if descriptor
            .capabilities
            .capabilities
            .contains(&RetentionCapability::PersistentGeneration)
            || descriptor
                .capabilities
                .capabilities
                .contains(&RetentionCapability::FullArtifactScrub)
        {
            return Err(StableError::new(
                "RETENTION_ORACLE_CAPABILITY",
                "memory oracle cannot advertise persistent production capabilities",
            ));
        }
        for required in [
            RetentionCapability::DueSchedule,
            RetentionCapability::ArtifactChunkReverseLookup,
            RetentionCapability::ArtifactEvidenceReverseLookup,
            RetentionCapability::EvidenceClaimReverseLookup,
        ] {
            if !descriptor.capabilities.capabilities.contains(&required) {
                return Err(StableError::new(
                    "RETENTION_ORACLE_CAPABILITY",
                    "memory oracle descriptor omits a required capability",
                ));
            }
        }
        if watermark.base_seq > watermark.delta_seq {
            return Err(StableError::new(
                "RETENTION_WATERMARK_INVALID",
                "retention base watermark exceeds delta watermark",
            ));
        }

        let mut schedule = BTreeMap::new();
        let mut dependencies: BTreeMap<_, BTreeSet<_>> = BTreeMap::new();
        let mut artifact_versions = BTreeMap::new();
        for entry in snapshot.artifacts {
            validate_candidate(&entry.candidate, watermark.delta_seq)?;
            let authority_key = (
                entry.candidate.tenant.clone(),
                entry.candidate.artifact_id.clone(),
            );
            if artifact_versions
                .insert(
                    authority_key,
                    (
                        entry.candidate.artifact_version,
                        entry.candidate.artifact_system_from,
                    ),
                )
                .is_some()
            {
                return Err(duplicate("artifact"));
            }
            if !entry.deleted && !entry.legal_hold {
                let key = (
                    entry.candidate.tenant.clone(),
                    entry.candidate.retention_until,
                    entry.candidate.artifact_id.clone(),
                );
                if schedule.insert(key, entry.candidate).is_some() {
                    return Err(duplicate("artifact schedule"));
                }
            }
        }

        let mut chunk_ids = BTreeSet::new();
        for entry in snapshot.chunks {
            if entry.dependency.chunk_version == 0
                || entry.dependency.chunk_system_from.0 == 0
                || entry.dependency.chunk_system_from > watermark.delta_seq
            {
                return Err(invalid("chunk dependency has an invalid version"));
            }
            if !chunk_ids.insert((entry.tenant.clone(), entry.dependency.chunk_id.clone())) {
                return Err(duplicate("chunk"));
            }
            if !entry.deleted {
                if !artifact_versions
                    .contains_key(&(entry.tenant.clone(), entry.artifact_id.clone()))
                {
                    return Err(invalid("chunk dependency references missing artifact"));
                }
                dependencies
                    .entry((entry.tenant, entry.artifact_id))
                    .or_default()
                    .insert(RetentionDependency::Chunk(entry.dependency));
            }
        }

        let mut evidence = BTreeMap::new();
        for entry in snapshot.evidence {
            if entry.artifact_version == 0
                || entry.artifact_system_from.0 == 0
                || entry.evidence_system_from.0 == 0
                || entry.evidence_system_from > watermark.delta_seq
            {
                return Err(invalid("evidence dependency has an invalid version"));
            }
            let key = (entry.tenant.clone(), entry.evidence_id.clone());
            if !entry.deleted {
                let Some((version, system_from)) =
                    artifact_versions.get(&(entry.tenant.clone(), entry.artifact_id.clone()))
                else {
                    return Err(invalid("evidence dependency references missing artifact"));
                };
                if *version != entry.artifact_version || *system_from != entry.artifact_system_from
                {
                    return Err(invalid(
                        "evidence dependency does not bind the current artifact version",
                    ));
                }
            }
            if evidence.insert(key, entry).is_some() {
                return Err(duplicate("evidence"));
            }
        }

        let mut claim_ids = BTreeSet::new();
        for claim in snapshot.claims {
            if claim.claim_system_from.0 == 0 || claim.claim_system_from > watermark.delta_seq {
                return Err(invalid("claim dependency has an invalid version"));
            }
            if !claim_ids.insert((claim.tenant.clone(), claim.claim_id.clone())) {
                return Err(duplicate("claim"));
            }
            if claim.deleted || !claim.eligible_for_expiry {
                continue;
            }
            let evidence_key = (claim.tenant.clone(), claim.evidence_id.clone());
            let Some(link) = evidence.get(&evidence_key) else {
                return Err(invalid("claim dependency references missing evidence"));
            };
            if link.deleted {
                continue;
            }
            dependencies
                .entry((link.tenant.clone(), link.artifact_id.clone()))
                .or_default()
                .insert(RetentionDependency::Claim(ClaimRetentionDependency {
                    claim_id: claim.claim_id,
                    claim_system_from: claim.claim_system_from,
                    evidence_id: claim.evidence_id,
                    evidence_system_from: link.evidence_system_from,
                }));
        }

        let retained_bytes = estimate_retained_bytes(&schedule, &dependencies)?;
        Ok(Self {
            descriptor,
            watermark,
            schedule,
            dependencies,
            retained_bytes,
        })
    }
}

impl RetentionProvider for InMemoryRetentionProvider {
    fn descriptor(&self) -> &RetentionDescriptor {
        &self.descriptor
    }

    fn watermark(&self) -> RetentionWatermark {
        self.watermark
    }

    fn memory_estimate(&self) -> Result<RetentionMemoryEstimate> {
        Ok(RetentionMemoryEstimate {
            retained_bytes: self.retained_bytes,
            operation_peak_bytes: 0,
        })
    }

    fn due_artifacts(
        &self,
        tenant: &TenantId,
        cutoff: i64,
        after: Option<&ArtifactRetentionCursor>,
        limit: usize,
        budget: &mut ResourceBudget,
    ) -> Result<Vec<ArtifactRetentionCandidate>> {
        budget.check_deadline()?;
        if cutoff <= 0 || limit == 0 {
            return Err(invalid("due artifact cutoff and limit must be positive"));
        }
        let mut output = Vec::with_capacity(limit.min(self.schedule.len()));
        for ((entry_tenant, deadline, artifact_id), candidate) in &self.schedule {
            if entry_tenant != tenant || *deadline > cutoff {
                continue;
            }
            if after.is_some_and(|cursor| {
                (*deadline, artifact_id.as_str())
                    <= (cursor.retention_until, cursor.artifact_id.as_str())
            }) {
                continue;
            }
            if output.len() == limit {
                break;
            }
            budget.consume_candidates(1)?;
            output.push(candidate.clone());
        }
        validate_due_page(tenant, cutoff, after, limit, &output)?;
        Ok(output)
    }

    fn dependencies(
        &self,
        tenant: &TenantId,
        artifact_id: &ResourceId,
        snapshot: CommitSeq,
        limits: RetentionDependencyLimits,
        budget: &mut ResourceBudget,
        sink: &mut dyn RetentionDependencySink,
    ) -> Result<RetentionDependencySummary> {
        budget.check_deadline()?;
        if snapshot != self.watermark.delta_seq {
            return Err(StableError::new(
                "RETENTION_SNAPSHOT_MISMATCH",
                "retention dependency snapshot does not match provider watermark",
            ));
        }
        if limits.max_dependencies == 0 {
            return Err(invalid("dependency limit must be positive"));
        }
        let Some(entries) = self
            .dependencies
            .get(&(tenant.clone(), artifact_id.clone()))
        else {
            return Ok(RetentionDependencySummary::default());
        };
        if entries.len() > limits.max_dependencies {
            return Err(StableError::new(
                "RETENTION_DEPENDENCY_LIMIT",
                "artifact dependencies exceed the bounded request limit",
            ));
        }
        let mut summary = RetentionDependencySummary::default();
        for dependency in entries {
            budget.consume_candidates(1)?;
            match dependency {
                RetentionDependency::Chunk(_) => summary.chunks += 1,
                RetentionDependency::Claim(_) => summary.claims += 1,
            }
            sink.emit(dependency.clone())?;
        }
        Ok(summary)
    }

    fn verify(&self, budget: &mut ResourceBudget) -> Result<RetentionVerificationReport> {
        let mut dependencies = 0_u64;
        for entries in self.dependencies.values() {
            budget.consume_candidates(entries.len())?;
            dependencies = dependencies
                .checked_add(entries.len() as u64)
                .ok_or_else(|| invalid("verification dependency count overflow"))?;
        }
        budget.consume_candidates(self.schedule.len())?;
        Ok(RetentionVerificationReport {
            checked_artifacts: self.schedule.len() as u64,
            checked_dependencies: dependencies,
            checked_pages: 0,
            checked_bytes: 0,
            full_artifact: false,
        })
    }
}

fn validate_candidate(candidate: &ArtifactRetentionCandidate, watermark: CommitSeq) -> Result<()> {
    if candidate.artifact_version == 0
        || candidate.artifact_system_from.0 == 0
        || candidate.artifact_system_from > watermark
        || candidate.retention_until <= 0
        || candidate.retention_class.trim().is_empty()
    {
        return Err(invalid("artifact retention candidate is invalid"));
    }
    Ok(())
}

fn estimate_retained_bytes(
    schedule: &BTreeMap<(TenantId, i64, ResourceId), ArtifactRetentionCandidate>,
    dependencies: &BTreeMap<(TenantId, ResourceId), BTreeSet<RetentionDependency>>,
) -> Result<u64> {
    let mut bytes = 0_usize;
    for ((tenant, _, artifact), candidate) in schedule {
        bytes = bytes
            .checked_add(size_of::<ArtifactRetentionCandidate>())
            .and_then(|value| value.checked_add(tenant.allocation_bytes()))
            .and_then(|value| value.checked_add(artifact.allocation_bytes()))
            .and_then(|value| value.checked_add(candidate.retention_class.capacity()))
            .ok_or_else(|| invalid("memory estimate overflow"))?;
    }
    for ((tenant, artifact), entries) in dependencies {
        bytes = bytes
            .checked_add(size_of::<(TenantId, ResourceId)>())
            .and_then(|value| value.checked_add(tenant.allocation_bytes()))
            .and_then(|value| value.checked_add(artifact.allocation_bytes()))
            .and_then(|value| {
                value.checked_add(
                    entries
                        .len()
                        .saturating_mul(size_of::<RetentionDependency>()),
                )
            })
            .ok_or_else(|| invalid("memory estimate overflow"))?;
    }
    u64::try_from(bytes).map_err(|_| invalid("memory estimate exceeds u64"))
}

fn duplicate(kind: &'static str) -> StableError {
    StableError::new(
        "RETENTION_ORACLE_DUPLICATE",
        format!("duplicate {kind} in retention oracle snapshot"),
    )
}

fn invalid(message: &'static str) -> StableError {
    StableError::new("RETENTION_ORACLE_INVALID", message)
}
