use std::cmp::Ordering;

use cognivium_common::{
    MemoryReservation, ResourceBudget, Result, SharedMemoryBudget, StableError,
};
use cognivium_index_api::ArtifactRangeSnapshot;
use cognivium_page_codec::PageCodecRuntime;
use cognivium_retention_api::{
    ArtifactRetentionCandidate, ArtifactRetentionCursor, ChunkRetentionDependency,
    ClaimRetentionDependency, RetentionCapability, RetentionDependency, RetentionDependencyLimits,
    RetentionDependencySink, RetentionDependencySummary, RetentionDescriptor,
    RetentionMemoryEstimate, RetentionProvider, RetentionVerificationReport, RetentionWatermark,
    validate_dependency_stream, validate_due_page,
};
use cognivium_types::{CommitSeq, ResourceId, TenantId};

use crate::format::{RetentionKey, RetentionRecord, RetentionTable};
use crate::generation::{
    RetentionGenerationFiles, RetentionScrubResources, scrub_retention_generation,
};
use crate::query::RetentionRange;

use super::config::{PagedRetentionProviderConfig, contract, limit};
use super::memory::{PagedRetentionMemoryPlan, plan_paged_retention_memory};
use super::table::ProviderTable;

#[derive(Debug, Clone)]
pub struct PagedRetentionResources {
    memory: SharedMemoryBudget,
    codecs: PageCodecRuntime,
}

impl PagedRetentionResources {
    pub fn new(memory: SharedMemoryBudget, codecs: PageCodecRuntime) -> Result<Self> {
        if !codecs.shares_session_memory(&memory) {
            return Err(contract(
                "paged retention provider and codec sessions must share one memory account",
            ));
        }
        Ok(Self { memory, codecs })
    }

    pub fn memory(&self) -> &SharedMemoryBudget {
        &self.memory
    }

    pub fn codecs(&self) -> &PageCodecRuntime {
        &self.codecs
    }
}

#[derive(Debug)]
pub struct PagedRetentionProvider {
    descriptor: RetentionDescriptor,
    watermark: RetentionWatermark,
    config: PagedRetentionProviderConfig,
    resources: PagedRetentionResources,
    memory_plan: PagedRetentionMemoryPlan,
    schedule: ProviderTable,
    chunk: ProviderTable,
    evidence: ProviderTable,
    claim: ProviderTable,
    _artifact: ArtifactRangeSnapshot,
    _retained_memory: MemoryReservation,
}

impl PagedRetentionProvider {
    pub fn open(
        descriptor: RetentionDescriptor,
        artifact: ArtifactRangeSnapshot,
        config: PagedRetentionProviderConfig,
        resources: PagedRetentionResources,
        budget: &mut ResourceBudget,
    ) -> Result<Self> {
        config.validate()?;
        validate_binding(&descriptor, &artifact, config)?;
        let files = RetentionGenerationFiles::from_snapshot(&artifact)?;
        let memory_plan = plan_paged_retention_memory(config, resources.codecs())?;
        let mut memory = resources
            .memory()
            .reserve(memory_plan.open_owned_peak_bytes)?;
        let query = config.queries;
        let mut schedule_tree = crate::format::TreeReadSession::new(query.tree_reads)?;
        let mut schedule_data = crate::format::DataReadSession::new(
            query.data_reads,
            resources.codecs().clone(),
            config.generation.schedule.data,
        )?;
        let mut chunk_tree = crate::format::TreeReadSession::new(query.tree_reads)?;
        let mut chunk_data = crate::format::DataReadSession::new(
            query.data_reads,
            resources.codecs().clone(),
            config.generation.chunk.data,
        )?;
        let mut evidence_tree = crate::format::TreeReadSession::new(query.tree_reads)?;
        let mut evidence_data = crate::format::DataReadSession::new(
            query.data_reads,
            resources.codecs().clone(),
            config.generation.evidence.data,
        )?;
        let mut claim_tree = crate::format::TreeReadSession::new(query.tree_reads)?;
        let mut claim_data = crate::format::DataReadSession::new(
            query.data_reads,
            resources.codecs().clone(),
            config.generation.claim.data,
        )?;
        let schedule = ProviderTable::open(
            &files,
            config.generation.schedule,
            budget,
            &mut schedule_tree,
            &mut schedule_data,
        )?;
        let chunk = ProviderTable::open(
            &files,
            config.generation.chunk,
            budget,
            &mut chunk_tree,
            &mut chunk_data,
        )?;
        let evidence = ProviderTable::open(
            &files,
            config.generation.evidence,
            budget,
            &mut evidence_tree,
            &mut evidence_data,
        )?;
        let claim = ProviderTable::open(
            &files,
            config.generation.claim,
            budget,
            &mut claim_tree,
            &mut claim_data,
        )?;
        memory.shrink(
            memory_plan
                .open_owned_peak_bytes
                .checked_sub(memory_plan.retained_owned_bytes)
                .ok_or_else(|| contract("paged retention retained memory exceeds open peak"))?,
        )?;
        Ok(Self {
            watermark: RetentionWatermark {
                base_seq: CommitSeq(config.generation.base_seq()),
                delta_seq: CommitSeq(config.generation.base_seq()),
            },
            descriptor,
            config,
            resources,
            memory_plan,
            schedule,
            chunk,
            evidence,
            claim,
            _artifact: artifact,
            _retained_memory: memory,
        })
    }

    pub const fn memory_plan(&self) -> PagedRetentionMemoryPlan {
        self.memory_plan
    }

    fn reserve_due(&self) -> Result<MemoryReservation> {
        self.resources
            .memory()
            .reserve(self.memory_plan.due_owned_peak_bytes)
    }

    fn reserve_dependencies(&self) -> Result<MemoryReservation> {
        self.resources
            .memory()
            .reserve(self.memory_plan.dependency_owned_peak_bytes)
    }

    fn reserve_verify(&self) -> Result<MemoryReservation> {
        self.resources
            .memory()
            .reserve(self.memory_plan.verify_owned_peak_bytes)
    }
}

impl RetentionProvider for PagedRetentionProvider {
    fn descriptor(&self) -> &RetentionDescriptor {
        &self.descriptor
    }

    fn watermark(&self) -> RetentionWatermark {
        self.watermark
    }

    fn memory_estimate(&self) -> Result<RetentionMemoryEstimate> {
        Ok(RetentionMemoryEstimate {
            retained_bytes: self.memory_plan.retained_bytes,
            operation_peak_bytes: self.memory_plan.operation_peak_bytes,
        })
    }

    fn due_artifacts(
        &self,
        tenant: &TenantId,
        cutoff: i64,
        after: Option<&ArtifactRetentionCursor>,
        requested_limit: usize,
        budget: &mut ResourceBudget,
    ) -> Result<Vec<ArtifactRetentionCandidate>> {
        validate_due_request(
            cutoff,
            after,
            requested_limit,
            self.config.queries.maximum_due_results,
        )?;
        if after.is_some_and(|cursor| cursor.retention_until > cutoff) {
            return Ok(Vec::new());
        }
        let _memory = self.reserve_due()?;
        let (mut tree_reads, mut data_reads) = self.schedule.sessions(
            self.resources.codecs().clone(),
            self.config.queries.tree_reads,
            self.config.queries.data_reads,
        )?;
        let continuation =
            after.map(|cursor| (cursor.retention_until, cursor.artifact_id.as_str()));
        let mut cursor = self.schedule.cursor(
            RetentionRange::schedule_page(tenant.as_str(), cutoff, continuation)?,
            budget,
            &mut tree_reads,
            &mut data_reads,
            self.config.queries.range,
        )?;
        let mut output = Vec::new();
        output
            .try_reserve_exact(requested_limit)
            .map_err(|_| limit("paged retention due result allocation failed"))?;
        while output.len() < requested_limit {
            let Some(record) = cursor.next_record(budget)? else {
                break;
            };
            let RetentionRecord::Schedule { key, value } = record else {
                return Err(corrupt("schedule query returned another table kind"));
            };
            if value.legal_hold {
                continue;
            }
            let RetentionKey::Schedule {
                tenant,
                retention_until,
                artifact_id,
            } = key
            else {
                return Err(corrupt("schedule record contains another key kind"));
            };
            output.push(ArtifactRetentionCandidate {
                tenant: TenantId::parse(tenant)?,
                artifact_id: ResourceId::parse(artifact_id)?,
                artifact_version: value.artifact_version,
                artifact_system_from: CommitSeq(value.artifact_system_from),
                retention_until,
                retention_class: value.retention_class,
            });
        }
        validate_due_page(tenant, cutoff, after, requested_limit, &output)?;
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
        if snapshot != self.watermark.delta_seq {
            return Err(StableError::new(
                "RETENTION_SNAPSHOT_MISMATCH",
                "retention dependency snapshot does not match provider watermark",
            ));
        }
        if limits.max_dependencies == 0
            || limits.max_dependencies > self.config.queries.maximum_dependencies
        {
            return Err(limit(
                "paged retention dependency request exceeds its hard limit",
            ));
        }
        let _memory = self.reserve_dependencies()?;
        let query = self.config.queries;
        let (mut chunk_tree, mut chunk_data) = self.chunk.sessions(
            self.resources.codecs().clone(),
            query.tree_reads,
            query.data_reads,
        )?;
        let (mut evidence_tree, mut evidence_data) = self.evidence.sessions(
            self.resources.codecs().clone(),
            query.tree_reads,
            query.data_reads,
        )?;
        let (mut claim_tree, mut claim_data) = self.claim.sessions(
            self.resources.codecs().clone(),
            query.tree_reads,
            query.data_reads,
        )?;
        let mut output = Vec::new();
        output
            .try_reserve_exact(limits.max_dependencies)
            .map_err(|_| limit("paged retention dependency allocation failed"))?;

        let mut chunks = self.chunk.cursor(
            RetentionRange::relationships(
                RetentionTable::Chunk,
                tenant.as_str(),
                artifact_id.as_str(),
            )?,
            budget,
            &mut chunk_tree,
            &mut chunk_data,
            query.range,
        )?;
        while let Some(record) = chunks.next_record(budget)? {
            let RetentionRecord::Chunk { key, value } = record else {
                return Err(corrupt("chunk query returned another table kind"));
            };
            let RetentionKey::Chunk { chunk_id, .. } = key else {
                return Err(corrupt("chunk record contains another key kind"));
            };
            push_dependency(
                &mut output,
                limits.max_dependencies,
                RetentionDependency::Chunk(ChunkRetentionDependency {
                    chunk_id: ResourceId::parse(chunk_id)?,
                    chunk_version: value.chunk_version,
                    chunk_system_from: CommitSeq(value.chunk_system_from),
                }),
            )?;
        }

        let mut evidence = self.evidence.cursor(
            RetentionRange::relationships(
                RetentionTable::Evidence,
                tenant.as_str(),
                artifact_id.as_str(),
            )?,
            budget,
            &mut evidence_tree,
            &mut evidence_data,
            query.range,
        )?;
        while let Some(record) = evidence.next_record(budget)? {
            let RetentionRecord::Evidence { key, value } = record else {
                return Err(corrupt("evidence query returned another table kind"));
            };
            let RetentionKey::Evidence { evidence_id, .. } = key else {
                return Err(corrupt("evidence record contains another key kind"));
            };
            let mut claims = self.claim.cursor(
                RetentionRange::relationships(
                    RetentionTable::Claim,
                    tenant.as_str(),
                    &evidence_id,
                )?,
                budget,
                &mut claim_tree,
                &mut claim_data,
                query.range,
            )?;
            while let Some(record) = claims.next_record(budget)? {
                let RetentionRecord::Claim { key, value: claim } = record else {
                    return Err(corrupt("claim query returned another table kind"));
                };
                if !claim.eligible_for_expiry {
                    continue;
                }
                let RetentionKey::Claim { claim_id, .. } = key else {
                    return Err(corrupt("claim record contains another key kind"));
                };
                push_dependency(
                    &mut output,
                    limits.max_dependencies,
                    RetentionDependency::Claim(ClaimRetentionDependency {
                        claim_id: ResourceId::parse(claim_id)?,
                        claim_system_from: CommitSeq(claim.claim_system_from),
                        evidence_id: ResourceId::parse(evidence_id.clone())?,
                        evidence_system_from: CommitSeq(value.evidence_system_from),
                    }),
                )?;
            }
        }
        output.sort();
        let summary = validate_dependency_stream(limits, &output)?;
        for dependency in output {
            sink.emit(dependency)?;
        }
        Ok(summary)
    }

    fn verify(&self, budget: &mut ResourceBudget) -> Result<RetentionVerificationReport> {
        let _memory = self.reserve_verify()?;
        let resources = RetentionScrubResources::new(
            self.resources.memory().clone(),
            self.resources.codecs().clone(),
        )?;
        let report = scrub_retention_generation(
            &self._artifact,
            &resources,
            self.config.verification,
            budget,
        )?;
        if !report.full_artifact {
            return Err(contract(
                "paged retention verification did not prove the full artifact",
            ));
        }
        let checked_bytes = report
            .sequential_read_bytes
            .checked_add(report.manifest_digest_read_bytes)
            .and_then(|value| value.checked_add(report.relationship_read_bytes))
            .ok_or_else(|| limit("paged retention verification byte count overflow"))?;
        Ok(RetentionVerificationReport {
            checked_artifacts: report.checked_artifacts,
            checked_dependencies: report.checked_dependencies,
            checked_pages: report.checked_pages,
            checked_bytes,
            full_artifact: true,
        })
    }
}

fn validate_binding(
    descriptor: &RetentionDescriptor,
    artifact: &ArtifactRangeSnapshot,
    config: PagedRetentionProviderConfig,
) -> Result<()> {
    let seed = &artifact.manifest.body.seed;
    let required = [
        RetentionCapability::DueSchedule,
        RetentionCapability::ArtifactChunkReverseLookup,
        RetentionCapability::ArtifactEvidenceReverseLookup,
        RetentionCapability::EvidenceClaimReverseLookup,
        RetentionCapability::PersistentGeneration,
        RetentionCapability::FullArtifactScrub,
    ];
    if descriptor.format.major != 1
        || descriptor.format.minor != 0
        || descriptor.provider != seed.provider
        || descriptor.format.major != seed.format.major
        || descriptor.format.minor != seed.format.minor
        || descriptor.generation != seed.key.generation
        || descriptor.generation.0 != config.generation.generation()
        || descriptor.config_digest != seed.config_digest
        || descriptor.canonical_digest() != seed.descriptor_digest
        || seed.watermark.base_seq.0 != config.generation.base_seq()
        || seed.watermark.delta_seq != seed.watermark.base_seq
        || required
            .iter()
            .any(|capability| !descriptor.capabilities.capabilities.contains(capability))
    {
        return Err(contract(
            "paged retention descriptor, manifest, capabilities, or watermark disagree",
        ));
    }
    Ok(())
}

fn validate_due_request(
    cutoff: i64,
    after: Option<&ArtifactRetentionCursor>,
    requested: usize,
    maximum: usize,
) -> Result<()> {
    if cutoff <= 0 || requested == 0 || requested > maximum {
        return Err(limit("paged retention due request exceeds its hard limit"));
    }
    if let Some(cursor) = after
        && (cursor.retention_until <= 0 || ResourceId::parse(cursor.artifact_id.clone()).is_err())
    {
        return Err(contract("paged retention due cursor is invalid"));
    }
    Ok(())
}

fn push_dependency(
    output: &mut Vec<RetentionDependency>,
    maximum: usize,
    dependency: RetentionDependency,
) -> Result<()> {
    if output.len().cmp(&maximum) != Ordering::Less {
        return Err(StableError::new(
            "RETENTION_DEPENDENCY_LIMIT",
            "artifact dependencies exceed the bounded request limit",
        ));
    }
    output.push(dependency);
    Ok(())
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_RETENTION_PROVIDER_CORRUPT", message)
}
