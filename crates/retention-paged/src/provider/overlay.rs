use std::sync::Arc;

use cognivium_common::{ResourceBudget, Result, StableError};
use cognivium_page_codec::PageCodecRuntime;
use cognivium_retention_api::delta::{RetentionDeltaTarget, RetentionMutableProvider};
use cognivium_retention_api::{
    ArtifactRetentionCandidate, ArtifactRetentionCursor, ChunkRetentionDependency,
    ClaimRetentionDependency, RetentionDependency, RetentionDependencyLimits,
    RetentionDependencySink, RetentionDependencySummary, RetentionDescriptor,
    RetentionMemoryEstimate, RetentionProvider, RetentionVerificationReport, RetentionWatermark,
    validate_due_page,
};
use cognivium_types::{CommitSeq, ResourceId, TenantId};

use crate::delta::{RetentionDeltaBatch, RetentionDeltaSnapshot, RetentionDeltaStore};
use crate::format::{
    DataReadSession, RetentionKey, RetentionRecord, RetentionTable, TreeReadSession,
};
use crate::query::RetentionRange;

use super::implementation::PagedRetentionProvider;
use super::merge::MergedRetentionCursor;
use super::semantics::{corrupt, finish_dependencies, push_dependency, validate_due_request};
use super::table::ProviderTable;

#[derive(Debug)]
pub struct PagedRetentionOverlayProvider {
    base: Arc<PagedRetentionProvider>,
    delta: Arc<RetentionDeltaStore>,
}

#[derive(Debug)]
pub struct PagedRetentionOverlayOpen {
    pub provider: PagedRetentionOverlayProvider,
    pub base_verification: RetentionVerificationReport,
}

impl RetentionMutableProvider for PagedRetentionOverlayProvider {
    fn delta_target(&self) -> &dyn RetentionDeltaTarget {
        self.delta.as_ref()
    }
}

impl PagedRetentionOverlayProvider {
    pub fn open(
        base: Arc<PagedRetentionProvider>,
        delta: Arc<RetentionDeltaStore>,
        budget: &mut ResourceBudget,
    ) -> Result<Self> {
        Ok(Self::open_with_report(base, delta, budget)?.provider)
    }

    /// Opens and fully verifies an overlay while preserving the base scrub
    /// receipt. Runtime catalog binding can consume this receipt instead of
    /// issuing a second full sequential artifact scan.
    pub fn open_with_report(
        base: Arc<PagedRetentionProvider>,
        delta: Arc<RetentionDeltaStore>,
        budget: &mut ResourceBudget,
    ) -> Result<PagedRetentionOverlayOpen> {
        let base_watermark = base.watermark();
        if base_watermark.base_seq != base_watermark.delta_seq
            || delta.base_seq() != base_watermark.base_seq
            || delta.watermark() < delta.base_seq()
            || !delta.shares_parent_memory(base.resources().memory())
        {
            return Err(contract(
                "paged retention base, delta watermark, or parent memory disagree",
            ));
        }
        let base_verification = base.verify(budget)?;
        if !base_verification.full_artifact {
            return Err(contract(
                "paged retention base verification is not a full artifact proof",
            ));
        }
        let snapshot = delta.snapshot()?;
        delta.verify_snapshot(&snapshot, budget)?;
        Ok(PagedRetentionOverlayOpen {
            provider: Self { base, delta },
            base_verification,
        })
    }

    pub fn apply(&self, batch: &RetentionDeltaBatch) -> Result<RetentionWatermark> {
        let delta_seq = self.delta.apply(batch)?;
        Ok(RetentionWatermark {
            base_seq: self.delta.base_seq(),
            delta_seq,
        })
    }

    pub fn delta(&self) -> &Arc<RetentionDeltaStore> {
        &self.delta
    }

    fn composite_memory_estimate(&self) -> Result<RetentionMemoryEstimate> {
        let base = self.base.memory_estimate()?;
        let delta_retained = u64::try_from(self.delta.memory_usage().used)
            .map_err(|_| contract("retention delta memory exceeds u64"))?;
        let config = self.delta.config();
        let delta_operation = config
            .read_scratch_bytes(2)?
            .max(config.verify_scratch_bytes()?);
        Ok(RetentionMemoryEstimate {
            retained_bytes: base
                .retained_bytes
                .checked_add(delta_retained)
                .ok_or_else(|| contract("retention retained memory estimate overflow"))?,
            operation_peak_bytes: base
                .operation_peak_bytes
                .checked_add(
                    u64::try_from(delta_operation)
                        .map_err(|_| contract("retention operation memory exceeds u64"))?,
                )
                .ok_or_else(|| contract("retention operation memory estimate overflow"))?,
        })
    }
}

impl RetentionProvider for PagedRetentionOverlayProvider {
    fn descriptor(&self) -> &RetentionDescriptor {
        self.base.descriptor()
    }

    fn watermark(&self) -> RetentionWatermark {
        RetentionWatermark {
            base_seq: self.delta.base_seq(),
            delta_seq: self.delta.watermark(),
        }
    }

    fn memory_estimate(&self) -> Result<RetentionMemoryEstimate> {
        self.composite_memory_estimate()
    }

    fn due_artifacts(
        &self,
        tenant: &TenantId,
        cutoff: i64,
        after: Option<&ArtifactRetentionCursor>,
        requested_limit: usize,
        budget: &mut ResourceBudget,
    ) -> Result<Vec<ArtifactRetentionCandidate>> {
        let config = self.base.config();
        validate_due_request(
            cutoff,
            after,
            requested_limit,
            config.queries.maximum_due_results,
        )?;
        if after.is_some_and(|cursor| cursor.retention_until > cutoff) {
            return Ok(Vec::new());
        }
        let delta = self.delta.snapshot()?;
        let _base_memory = self.base.reserve_due()?;
        let _delta_memory = self.delta.reserve_read(1)?;
        let table = self.base.table(RetentionTable::Schedule);
        let (mut tree, mut data) = table.sessions(
            self.base.resources().codecs().clone(),
            config.queries.tree_reads,
            config.queries.data_reads,
        )?;
        let continuation =
            after.map(|cursor| (cursor.retention_until, cursor.artifact_id.as_str()));
        let range = RetentionRange::schedule_page(tenant.as_str(), cutoff, continuation)?;
        let mut cursor = merged_cursor(
            table,
            &delta,
            range,
            budget,
            &mut tree,
            &mut data,
            config.queries.range,
        )?;
        let mut output = Vec::new();
        output
            .try_reserve_exact(requested_limit)
            .map_err(|_| contract("paged retention due result allocation failed"))?;
        while output.len() < requested_limit {
            let Some(record) = cursor.next_record(budget)? else {
                break;
            };
            let RetentionRecord::Schedule { key, value } = record else {
                return Err(corrupt("schedule overlay returned another table kind"));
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
                return Err(corrupt("schedule overlay contains another key kind"));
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
        let delta = self.delta.snapshot()?;
        if snapshot != delta.watermark() {
            return Err(StableError::new(
                "RETENTION_SNAPSHOT_MISMATCH",
                "retention dependency snapshot does not match provider watermark",
            ));
        }
        let config = self.base.config();
        if limits.max_dependencies == 0
            || limits.max_dependencies > config.queries.maximum_dependencies
        {
            return Err(contract(
                "paged retention dependency request exceeds its hard limit",
            ));
        }
        let _base_memory = self.base.reserve_dependencies()?;
        let _delta_memory = self.delta.reserve_read(2)?;
        let codecs = self.base.resources().codecs().clone();
        let (mut chunk_tree, mut chunk_data) = sessions(
            self.base.table(RetentionTable::Chunk),
            codecs.clone(),
            config,
        )?;
        let (mut evidence_tree, mut evidence_data) = sessions(
            self.base.table(RetentionTable::Evidence),
            codecs.clone(),
            config,
        )?;
        let (mut claim_tree, mut claim_data) =
            sessions(self.base.table(RetentionTable::Claim), codecs, config)?;
        let mut output = Vec::new();
        output
            .try_reserve_exact(limits.max_dependencies)
            .map_err(|_| contract("paged retention dependency allocation failed"))?;

        let chunk_range = RetentionRange::relationships(
            RetentionTable::Chunk,
            tenant.as_str(),
            artifact_id.as_str(),
        )?;
        let mut chunks = merged_cursor(
            self.base.table(RetentionTable::Chunk),
            &delta,
            chunk_range,
            budget,
            &mut chunk_tree,
            &mut chunk_data,
            config.queries.range,
        )?;
        while let Some(record) = chunks.next_record(budget)? {
            let RetentionRecord::Chunk { key, value } = record else {
                return Err(corrupt("chunk overlay returned another table kind"));
            };
            let RetentionKey::Chunk { chunk_id, .. } = key else {
                return Err(corrupt("chunk overlay contains another key kind"));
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

        let evidence_range = RetentionRange::relationships(
            RetentionTable::Evidence,
            tenant.as_str(),
            artifact_id.as_str(),
        )?;
        let mut evidence = merged_cursor(
            self.base.table(RetentionTable::Evidence),
            &delta,
            evidence_range,
            budget,
            &mut evidence_tree,
            &mut evidence_data,
            config.queries.range,
        )?;
        while let Some(record) = evidence.next_record(budget)? {
            let RetentionRecord::Evidence { key, value } = record else {
                return Err(corrupt("evidence overlay returned another table kind"));
            };
            let RetentionKey::Evidence { evidence_id, .. } = key else {
                return Err(corrupt("evidence overlay contains another key kind"));
            };
            let claim_range = RetentionRange::relationships(
                RetentionTable::Claim,
                tenant.as_str(),
                &evidence_id,
            )?;
            let mut claims = merged_cursor(
                self.base.table(RetentionTable::Claim),
                &delta,
                claim_range,
                budget,
                &mut claim_tree,
                &mut claim_data,
                config.queries.range,
            )?;
            while let Some(record) = claims.next_record(budget)? {
                let RetentionRecord::Claim { key, value: claim } = record else {
                    return Err(corrupt("claim overlay returned another table kind"));
                };
                if !claim.eligible_for_expiry {
                    continue;
                }
                let RetentionKey::Claim { claim_id, .. } = key else {
                    return Err(corrupt("claim overlay contains another key kind"));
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
        let (output, summary) = finish_dependencies(limits, output)?;
        for dependency in output {
            sink.emit(dependency)?;
        }
        Ok(summary)
    }

    fn verify(&self, budget: &mut ResourceBudget) -> Result<RetentionVerificationReport> {
        let delta = self.delta.snapshot()?;
        let report = self.base.verify(budget)?;
        if !report.full_artifact {
            return Err(contract(
                "paged retention base verification is not a full artifact proof",
            ));
        }
        self.delta.verify_snapshot(&delta, budget)?;
        Ok(report)
    }
}

fn sessions(
    table: &ProviderTable,
    codecs: PageCodecRuntime,
    config: super::config::PagedRetentionProviderConfig,
) -> Result<(TreeReadSession, DataReadSession)> {
    table.sessions(codecs, config.queries.tree_reads, config.queries.data_reads)
}

fn merged_cursor<'a>(
    table: &'a ProviderTable,
    delta: &RetentionDeltaSnapshot,
    range: RetentionRange,
    budget: &mut ResourceBudget,
    tree: &'a mut TreeReadSession,
    data: &'a mut DataReadSession,
    limits: crate::query::RetentionRangeLimits,
) -> Result<MergedRetentionCursor<'a>> {
    let delta_cursor = delta.range(&range);
    let base_cursor = table.cursor(range, budget, tree, data, limits)?;
    Ok(MergedRetentionCursor::new(base_cursor, delta_cursor))
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_RETENTION_OVERLAY_CONTRACT", message)
}
